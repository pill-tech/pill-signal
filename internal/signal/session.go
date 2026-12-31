// Package signal joins signalmeow (Signal's protocol, over official
// libsignal) to the local store: linking, history transfer, sync and sends.
package signal

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/store"
)

// SetVersion names this client to Signal's servers.
func SetVersion(version string) {
	if agent := "pill-signal/" + version + " " + web.BaseUserAgent; web.UserAgent != agent {
		web.UserAgent = agent
	}
}

// Session is one linked device's connection. Whoever makes one holds the
// store's lock.
type Session struct {
	Store  *store.Store
	Client *signalmeow.Client
	log    zerolog.Logger
	self   string
	quiet  *hush
	stop   context.CancelFunc

	// connected is closed at the first full connection, over when the
	// session cannot go on; err then says why.
	connected chan struct{}
	over      chan struct{}
	overOnce  sync.Once
	err       error

	queueEmpty     chan struct{}
	queueEmptyOnce sync.Once
	lastEvent      atomic.Int64

	dir directory
	// mediaDue wakes the media worker.
	mediaDue chan struct{}

	sendMu sync.Mutex
	lastTS int64
}

// Open loads the linked device from the store.
func Open(ctx context.Context, st *store.Store, log zerolog.Logger) (*Session, error) {
	if err := Settle(ctx, st); err != nil {
		return nil, err
	}
	acc, err := st.Account(ctx)
	if err != nil {
		return nil, err
	} else if acc == nil {
		return nil, fault.New(fault.NotLinked, "this store is not linked to a Signal account")
	} else if !acc.Usable {
		return nil, errRevoked()
	}
	devices, err := st.Devices.GetAllDevices(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load the device: %w", err)
	}
	for _, device := range devices {
		if device.ACI.String() != acc.ACI {
			continue
		}
		quiet := &hush{}
		log = log.Hook(quiet)
		s := &Session{
			Store: st, log: log, self: acc.ACI, quiet: quiet,
			connected: make(chan struct{}), over: make(chan struct{}), queueEmpty: make(chan struct{}),
			mediaDue: make(chan struct{}, 1),
		}
		s.dir.init()
		s.Client = signalmeow.NewClient(device, log, s.handle)
		return s, nil
	}
	return nil, fault.New(fault.NotLinked, "this store is not linked to a Signal account")
}

func errRevoked() error {
	return fault.New(fault.SessionRevoked, "Signal no longer accepts this linked device: link it again")
}

// Start opens the connection and returns once it is up. Messages waiting on
// the server arrive from then on and are stored as they do.
func (s *Session) Start(ctx context.Context, wait time.Duration) error {
	ctx, s.stop = context.WithCancel(ctx)
	statuses, err := s.Client.StartReceiveLoops(s.log.WithContext(ctx))
	if err != nil {
		return fault.New(fault.Network, "failed to connect to Signal: %v", err)
	}
	go s.watch(statuses)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-s.connected:
		return nil
	case <-s.over:
		return s.err
	case <-timer.C:
		return fault.New(fault.Network, "could not connect to Signal within %s", wait)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Session) watch(statuses <-chan signalmeow.SignalConnectionStatus) {
	up := false
	for status := range statuses {
		switch status.Event {
		case signalmeow.SignalConnectionEventConnected:
			if !up {
				close(s.connected)
				up = true
			}
		case signalmeow.SignalConnectionEventLoggedOut:
			s.end(errRevoked())
		case signalmeow.SignalConnectionEventFatalError:
			s.end(fault.New(fault.Network, "the connection to Signal keeps failing: %v", status.Err))
		}
	}
	s.end(fault.New(fault.Network, "the connection to Signal ended"))
}

func (s *Session) end(err error) {
	s.overOnce.Do(func() {
		s.err = err
		close(s.over)
	})
}

// Over is closed when the session cannot go on.
func (s *Session) Over() <-chan struct{} { return s.over }

// Err says why the session is over.
func (s *Session) Err() error {
	select {
	case <-s.over:
		return s.err
	default:
		return nil
	}
}

// Stop closes the connection, waiting no longer than wait: a supervisor
// gives a process little time to end, and everything kept is already on disk.
//
// signalmeow's own StopReceiveLoops is not used: it clears the connections
// from the client while its key check, which it does not wait for, may still
// be reading them.
func (s *Session) Stop(wait time.Duration) {
	if s.stop == nil {
		return
	}
	// What was cut off by this has nothing to say that helps anyone.
	s.quiet.on.Store(true)
	s.stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Client.AuthedWS.Close()
		_ = s.Client.UnauthedWS.Close()
		_ = s.Client.GRPC.Close()
	}()
	select {
	case <-done:
	case <-time.After(wait):
	}
}

// hush drops log lines once it is on.
type hush struct{ on atomic.Bool }

func (h *hush) Run(e *zerolog.Event, _ zerolog.Level, _ string) {
	if h.on.Load() {
		e.Discard()
	}
}

// Revoke records that Signal dropped this device: no credentials, no message
// with a timer, as no sync will be there to remove it in time, and the
// marker that tells a supervisor not to start again. The credentials go
// before the marker is left: a marker beside working ones is an old one that
// a new link had no time to remove (see Settle).
func (s *Session) Revoke(ctx context.Context, reason string) error {
	return errors.Join(
		s.Client.Store.ClearPassword(ctx),
		s.Client.Store.ClearDeviceKeys(ctx),
		s.Store.ForgetDisappearing(ctx),
		store.MarkRevoked(s.Store.Dir(), reason, time.Now()),
	)
}

// storeWait bounds one event's work in the store.
const storeWait = 2 * time.Minute

// handle stores one event. Its answer is what acknowledges a message: false
// leaves it on Signal's servers to come again.
func (s *Session) handle(raw events.SignalEvent) (ok bool) {
	s.lastEvent.Store(time.Now().UnixMilli())
	defer func() {
		if p := recover(); p != nil {
			// Acknowledged all the same: one message this cannot read must not
			// stop every start from here on.
			s.log.Error().Str("event", fmt.Sprintf("%T", raw)).Str("stack", string(debug.Stack())).Msg("Skipped an event that could not be handled")
			ok = true
		}
	}()
	// Not the connection's context: work begun is finished though it closes.
	ctx, cancel := context.WithTimeout(s.log.WithContext(context.Background()), storeWait)
	defer cancel()
	var err error
	// signalmeow acknowledges a copy of the member's own message whatever is
	// answered, so what may pass is tried again here first.
	for attempt := range 3 {
		if err = s.handleOnce(ctx, raw); err == nil {
			return true
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(attempt+1) * 200 * time.Millisecond):
		}
	}
	s.log.Error().Err(err).Msg("Failed to store an event")
	s.end(fmt.Errorf("the store cannot be written: %w", err))
	return false
}

func (s *Session) handleOnce(ctx context.Context, raw events.SignalEvent) error {
	switch evt := raw.(type) {
	case *events.ChatEvent:
		return s.chatEvent(ctx, evt)
	case *events.DeleteForMe:
		return s.deleteForMe(ctx, evt)
	case *events.MessageRequestResponse:
		return s.requestResponse(ctx, evt)
	case *events.ACIFound:
		return s.Store.MergeChats(ctx, evt.PNI.UUID.String(), evt.ACI.UUID.String())
	case *events.DecryptionError:
		// signalmeow asks the sender's device to send it again.
		s.log.Warn().Stringer("sender", evt.Sender).Uint64("timestamp", evt.Timestamp).Msg("A message could not be decrypted")
	case *events.ProfileKeyChanged:
		s.dir.wantProfile(evt.ACI)
	case *events.QueueEmpty:
		s.queueEmptyOnce.Do(func() { close(s.queueEmpty) })
	case *events.LoggedOut:
		// signalmeow has cleared its keys by now: the link is of no more use.
		s.end(errRevoked())
	}
	// The rest (receipts, calls, typing, identity changes) keeps nothing.
	// An identity change in particular may come from inside a transaction.
	return nil
}

func (s *Session) wakeMedia() {
	select {
	case s.mediaDue <- struct{}{}:
	default:
	}
}
