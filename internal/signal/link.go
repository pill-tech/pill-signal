package signal

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	mstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/store"
)

// Phases of a sign-in, printed as PILL_SIGNAL_PHASE=<phase>.
const (
	PhaseWaitingScan  = "waiting_scan"
	PhaseLinked       = "linked"
	PhaseTransferring = "transferring_history"
	PhaseReady        = "ready"
)

// qrLife is how long a code is shown. Signal's servers close one after a
// minute; Signal's own desktop app makes a new one after 45 seconds.
var qrLife = 45 * time.Second

// LinkOptions is how to link.
type LinkOptions struct {
	// DeviceName is what the member's phone lists this device as.
	DeviceName string
	// Timeout is how long codes are shown before giving up.
	Timeout time.Duration
	// Code is given each code's address; Phase each step.
	Code  func(address string)
	Phase func(phase string)
}

const deviceNameMost = 50

// Link pairs this store with the account of whoever scans the code, as one
// more of its devices, and leaves the keys in the store.
func Link(ctx context.Context, st *store.Store, log zerolog.Logger, opt LinkOptions) error {
	name := []rune(opt.DeviceName)
	if len(name) > deviceNameMost {
		name = name[:deviceNameMost]
	}
	told := log
	if log.GetLevel() > zerolog.InfoLevel {
		// signalmeow calls every code that runs out an error. What matters of
		// them is returned from here.
		told = zerolog.Nop()
	}
	ctx, cancel := context.WithTimeout(told.WithContext(ctx), opt.Timeout)
	defer cancel()
	opt.Phase(PhaseWaitingScan)
	failures := 0
	for {
		data, shown, err := linkOnce(ctx, st, string(name), opt.Code)
		switch {
		case err == nil:
			if data.ACI == uuid.Nil {
				return fault.New(fault.LinkRejected, "Signal did not say which account was linked")
			}
			if err = Settle(ctx, st); err != nil {
				return err
			}
			opt.Phase(PhaseLinked)
			return nil
		case ctx.Err() != nil:
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return fault.New(fault.LinkExpired, "no phone scanned a code in time")
			}
			return ctx.Err()
		case errors.Is(err, errCodeExpired):
			failures = 0
		default:
			var f *fault.Fault
			if errors.As(err, &f) {
				return err
			}
			if shown {
				failures = 0
			}
			if failures++; failures >= 5 {
				return fault.New(fault.Network, "could not get a code from Signal: %v", err)
			}
			log.Info().Err(err).Msg("Failed to get a code, trying again")
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(failures) * time.Second):
			}
		}
	}
}

var errCodeExpired = errors.New("the code expired")

// linkOnce shows one code and, if it is scanned, sees the link through.
func linkOnce(parent context.Context, st *store.Store, name string, code func(string)) (data *mstore.DeviceData, shown bool, err error) {
	// Its own context: ending it is how a code is taken back.
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	steps := signalmeow.PerformProvisioning(ctx, st.Devices, name, true)
	life := time.NewTimer(qrLife)
	defer life.Stop()
	expired := life.C
	scanned := false
	for {
		select {
		case step, ok := <-steps:
			if !ok {
				return nil, shown, errors.New("linking ended without an answer")
			}
			switch step.State {
			case signalmeow.StateProvisioningURLReceived:
				address, err := linkAddress(step.ProvisioningURL)
				if err != nil {
					return nil, shown, err
				}
				code(address)
				shown = true
				life.Reset(qrLife)
			case signalmeow.StateProvisioningProcessingResponse:
				// Scanned: from here on it is seen through, never replaced.
				scanned, expired = true, nil
				step.AllowContinue()
			case signalmeow.StateProvisioningDataReceived:
				return step.ProvisioningData, shown, nil
			default:
				if scanned {
					return nil, shown, linkFault(step.Err)
				}
				return nil, shown, step.Err
			}
		case <-expired:
			return nil, shown, errCodeExpired
		case <-parent.Done():
			return nil, shown, parent.Err()
		}
	}
}

// linkFault says why Signal refused a link. The statuses are those of its
// server's PUT /v1/devices/link.
func linkFault(err error) error {
	var refused signalmeow.DeviceLinkError
	if !errors.As(err, &refused) {
		return fault.New(fault.LinkRejected, "linking failed after the code was scanned: %v", err)
	}
	switch refused.StatusCode {
	case 411:
		return fault.New(fault.DeviceLimit, "this Signal account already has 5 linked devices: remove one on the phone, then link again")
	case 403:
		return fault.New(fault.LinkExpired, "the code was no longer good: scan a new one")
	case 409:
		return fault.New(fault.LinkRejected, "the account uses something this version does not support yet")
	case 413, 429:
		return fault.New(fault.RateLimited, "Signal is limiting links for now: try again in a few minutes")
	}
	return fault.New(fault.LinkRejected, "Signal refused the link (status %d)", refused.StatusCode)
}

var addressRe = regexp.MustCompile(`^[A-Za-z0-9_=-]{1,128}$`)

// linkAddress checks the address a code holds and writes it one way:
// sgnl://linkdevice?uuid=…&pub_key=…&capabilities=…, percent-encoded.
// uuid is Signal's name for it: servers now give an opaque id, no UUID. The
// last part is what lets the phone offer its history.
func linkAddress(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "sgnl" || u.Host != "linkdevice" {
		return "", errors.New("not a link address")
	}
	q := u.Query()
	id, key := q.Get("uuid"), q.Get("pub_key")
	if !addressRe.MatchString(id) {
		return "", errors.New("the link address has no usable id")
	}
	// A Curve25519 public key: its type, 5, and 32 bytes.
	if b, err := base64.StdEncoding.DecodeString(key); err != nil || len(b) != 33 || b[0] != 5 {
		return "", errors.New("the link address has no usable key")
	}
	out := "sgnl://linkdevice?uuid=" + url.QueryEscape(id) + "&pub_key=" + url.QueryEscape(key)
	if c := q.Get("capabilities"); c != "" {
		out += "&capabilities=" + url.QueryEscape(c)
	}
	return out, nil
}

// Settle makes the store the linked account's own: another account's
// messages and keys go, and a marker of an earlier revoked link does too. It
// is run after linking and again on every start, as a process can end
// between the link and this.
func Settle(ctx context.Context, st *store.Store) error {
	acc, err := st.Account(ctx)
	if err != nil || acc == nil || !acc.Usable {
		return err
	}
	before, err := st.Meta(ctx, store.MetaLinkedACI)
	if err != nil {
		return err
	}
	if before != "" && before != acc.ACI {
		if err = st.Wipe(ctx); err != nil {
			return err
		}
	}
	if err = st.ForgetOtherDevices(ctx, acc.ACI); err != nil {
		return err
	}
	if err = store.ClearRevoked(st.Dir()); err != nil {
		return err
	}
	device, err := uuid.Parse(acc.ACI)
	if err != nil {
		return fmt.Errorf("the store holds a device without an account: %w", err)
	}
	d, err := st.Devices.DeviceByACI(ctx, device)
	if err != nil {
		return err
	}
	history := acc.History
	switch {
	case d != nil && d.EphemeralBackupKey != nil:
		history = store.HistoryPending
	case before != acc.ACI || history == "" || history == store.HistoryPending:
		history = store.HistoryDeclined
	}
	if err = st.SetMeta(ctx, store.MetaHistory, history); err != nil {
		return err
	}
	return st.SetMeta(ctx, store.MetaLinkedACI, acc.ACI)
}

// Unlink takes this device off the account, ends the session and forgets the
// device's keys.
func (s *Session) Unlink(ctx context.Context) error {
	err := s.Client.Unlink(ctx)
	s.Close(closeWait)
	if err != nil {
		return fault.New(fault.Network, "Signal did not take the device off the account: %v", err)
	}
	return Forget(context.WithoutCancel(ctx), s.Store)
}

// Forget removes the device's keys from the store. Messages stay readable,
// but none with a timer: no sync will be there to remove it. No session may
// be using the store.
func Forget(ctx context.Context, st *store.Store) error {
	return errors.Join(
		st.ForgetOtherDevices(ctx, ""),
		st.ForgetDisappearing(ctx),
		st.SetMeta(ctx, store.MetaLinkedUsername, ""),
		store.ClearRevoked(st.Dir()),
	)
}
