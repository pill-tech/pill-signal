package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/signal"
	"github.com/pill-tech/pill-signal/internal/store"
)

const (
	// holderBusy is how long the lock's holder waits for the database: a
	// history import is one transaction, and messages come in meanwhile.
	holderBusy  = 15 * time.Minute
	connectWait = 30 * time.Second
	closeWait   = 10 * time.Second
)

// holder runs fn with the store's lock held and the store open to write.
func (a *app) holder(fn func(*store.Store) error) error {
	lock, err := a.lock()
	if err != nil {
		return err
	}
	defer lock.Release()
	return a.held(fn)
}

func (a *app) held(fn func(*store.Store) error) error {
	st, err := store.Open(a.ctx, a.dir, holderBusy)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	return fn(st)
}

func (a *app) phase(name string) { _, _ = fmt.Fprintf(a.errs, "PILL_SIGNAL_PHASE=%s\n", name) }

func (a *app) auth() error {
	if f, ok := a.set["qr-format"]; ok && f != "text" {
		return fault.New(fault.Usage, "--qr-format is text")
	}
	idle, err := a.duration("idle-exit", 5*time.Second, 0, 10*time.Minute)
	if err != nil {
		return err
	}
	timeout, err := a.duration("link-timeout", 10*time.Minute, time.Second, time.Hour)
	if err != nil {
		return err
	}
	name := a.set["device-name"]
	if name == "" {
		name = "pill-signal"
		if host, err := os.Hostname(); err == nil && host != "" {
			name = "Pill on " + host
		}
	}
	return a.holder(func(st *store.Store) error {
		if err := signal.Settle(a.ctx, st); err != nil {
			return err
		}
		acc, err := st.Account(a.ctx)
		if err != nil {
			return err
		}
		fresh := acc == nil || !acc.Usable
		if fresh {
			err = signal.Link(a.ctx, st, a.log, signal.LinkOptions{
				DeviceName: name, Timeout: timeout, Phase: a.phase,
				Code: func(address string) { _, _ = fmt.Fprintln(a.out, address) },
			})
			if err != nil {
				return err
			}
		} else {
			a.phase(signal.PhaseLinked)
		}
		s, err := signal.Open(a.ctx, st, a.log)
		if err != nil {
			return err
		}
		// The names in the phone's own address book come only when asked for.
		s.Client.SyncContactsOnConnect = fresh
		err = s.Sync(a.ctx, signal.SyncOptions{
			Idle: idle, Most: 2 * time.Minute, Linking: true,
			History: func(n int) {
				if n == 0 {
					a.phase(signal.PhaseTransferring)
				} else {
					a.phase(fmt.Sprintf("%s messages=%d", signal.PhaseTransferring, n))
				}
			},
			Ready: func() { a.phase(signal.PhaseReady) },
		})
		if err != nil {
			return err
		}
		if a.is("json") {
			return a.status(st)
		}
		return nil
	})
}

// accountInfo is what auth status prints.
type accountInfo struct {
	Authenticated bool    `json:"authenticated"`
	ACI           *string `json:"aci"`
	Phone         *string `json:"phone"`
	Username      *string `json:"username"`
	DeviceID      *int    `json:"device_id"`
	HistorySynced bool    `json:"history_synced"`
	History       string  `json:"history,omitempty"`
	Revoked       bool    `json:"revoked,omitempty"`
}

func some(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (a *app) authStatus() error {
	err := a.reader(a.status)
	if errors.Is(err, store.ErrNoStore) {
		return a.printStatus(&accountInfo{})
	}
	return err
}

func (a *app) status(st *store.Store) error {
	acc, err := st.Account(a.ctx)
	if err != nil {
		return err
	}
	info := &accountInfo{}
	if acc != nil {
		info = &accountInfo{
			Authenticated: acc.Usable, ACI: &acc.ACI, Phone: some(acc.Phone), Username: some(acc.Username), DeviceID: &acc.DeviceID,
			HistorySynced: acc.History == store.HistoryDone, History: acc.History, Revoked: !acc.Usable,
		}
	}
	return a.printStatus(info)
}

func (a *app) printStatus(info *accountInfo) error {
	return a.print(info, func(line func(string, ...any)) {
		switch {
		case info.Revoked:
			line("Signal unlinked this device: run pill-signal auth to link it again")
		case !info.Authenticated:
			line("not linked")
		default:
			line("linked to %s as device %d", *info.ACI, *info.DeviceID)
			for _, v := range []*string{info.Phone, info.Username} {
				if v != nil {
					line("%s", *v)
				}
			}
		}
	})
}

func (a *app) authLogout() error {
	if !a.exists() {
		return store.ErrNoStore
	}
	return a.holder(func(st *store.Store) error {
		acc, err := st.Account(a.ctx)
		if err != nil {
			return err
		}
		if acc != nil && acc.Usable {
			if err = a.unlink(st); err != nil {
				return err
			}
		} else if err = signal.Forget(a.ctx, st); err != nil {
			return err
		}
		return a.print(map[string]any{"logged_out": true}, func(line func(string, ...any)) { line("logged out") })
	})
}

func (a *app) unlink(st *store.Store) error {
	s, err := signal.Open(a.ctx, st, a.log)
	if err != nil {
		return err
	}
	defer s.Close(closeWait)
	if err = s.Start(a.ctx, connectWait); fault.Is(err, fault.SessionRevoked) {
		// Off the account already: only the keys are left to forget.
		s.Close(closeWait)
		return signal.Forget(a.ctx, st)
	} else if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(a.ctx, connectWait)
	defer cancel()
	return s.Unlink(ctx)
}

func (a *app) sync() error {
	idle, err := a.duration("idle-exit", 5*time.Second, 0, 10*time.Minute)
	if err != nil {
		return err
	}
	if !a.exists() {
		return store.ErrNoStore
	}
	return a.holder(func(st *store.Store) error {
		s, err := signal.Open(a.ctx, st, a.log)
		if err != nil {
			return err
		}
		if err = s.Sync(a.ctx, signal.SyncOptions{Follow: a.is("follow"), Idle: idle, Most: 5 * time.Minute, History: func(int) {}}); err != nil {
			return err
		}
		if a.is("follow") {
			return nil
		}
		return a.print(map[string]any{"synced": true}, func(line func(string, ...any)) { line("up to date") })
	})
}
