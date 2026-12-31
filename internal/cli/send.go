package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/signal"
	"github.com/pill-tech/pill-signal/internal/store"
)

func (a *app) request(op string) (*signal.Request, error) {
	to, err := a.need("to")
	if err != nil {
		return nil, err
	}
	r := &signal.Request{Op: op, To: to, Emoji: a.set["emoji"], Remove: a.is("remove")}
	if a.has("reply-to") {
		if r.ReplyTo, err = a.number("reply-to", 0, 1, 1<<53); err != nil {
			return nil, err
		}
	}
	if a.has("target") {
		if r.Target, err = a.number("target", 0, 1, 1<<53); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (a *app) sendText() error {
	r, err := a.request(signal.OpText)
	if err != nil {
		return err
	}
	r.Text = a.set["message"]
	return a.send(r)
}

func (a *app) sendFile() error {
	r, err := a.request(signal.OpFile)
	if err != nil {
		return err
	}
	path, err := a.need("file")
	if err != nil {
		return err
	} else if !filepath.IsAbs(path) {
		return fault.New(fault.Usage, "--file must be the file's whole path, from /")
	}
	if a.inStore(path) {
		// It holds this device's keys and everyone's messages.
		return fault.New(fault.Refused, "a file of the store's own cannot be sent")
	}
	r.Text = a.set["caption"]
	if !a.exists() {
		return store.ErrNoStore
	}
	if err = store.PrepareDir(a.dir); err != nil {
		return err
	}
	if r.Staged, err = signal.StageFile(a.dir, path); err != nil {
		return err
	}
	defer func() { _ = os.Remove(store.StagedPath(a.dir, r.Staged)) }()
	r.FileName = strings.ToValidUTF8(filepath.Base(path), "_")
	return a.send(r)
}

func (a *app) react() error {
	r, err := a.request(signal.OpReact)
	if err != nil {
		return err
	}
	return a.send(r)
}

func (a *app) edit() error {
	r, err := a.request(signal.OpEdit)
	if err != nil {
		return err
	}
	r.Text = a.set["message"]
	return a.send(r)
}

func (a *app) delete() error {
	r, err := a.request(signal.OpDelete)
	if err != nil {
		return err
	}
	return a.send(r)
}

func (a *app) send(r *signal.Request) error {
	if err := r.Check(); err != nil {
		return err
	}
	timeout, err := a.duration("timeout", time.Minute, 5*time.Second, 10*time.Minute)
	if err != nil {
		return err
	}
	if !a.exists() {
		return store.ErrNoStore
	}
	ctx, cancel := context.WithTimeout(a.ctx, timeout)
	defer cancel()
	sent, err := a.carry(ctx, r, time.Now().Add(timeout))
	if err != nil {
		return err
	}
	return a.print(sent, func(line func(string, ...any)) {
		line("sent %d to %s", sent.Timestamp, sent.ChatID)
		for _, who := range sent.Failed {
			line("not delivered to %s", who)
		}
	})
}

// carry sends over this process's own connection when the store is free, or
// hands the request to the sync that holds it.
func (a *app) carry(ctx context.Context, r *signal.Request, deadline time.Time) (*signal.Sent, error) {
	lock, err := store.TryLock(a.dir)
	if err == nil {
		defer lock.Release()
		return a.sendHeld(ctx, r)
	} else if !errors.Is(err, store.ErrLocked) {
		return nil, err
	}
	return a.handOver(ctx, r, deadline)
}

func (a *app) sendHeld(ctx context.Context, r *signal.Request) (sent *signal.Sent, err error) {
	err = a.held(func(st *store.Store) error {
		s, err := signal.Open(ctx, st, a.log)
		if err != nil {
			return err
		}
		if err = signal.Tidy(ctx, s); err != nil {
			return err
		}
		// Not ctx: the connection outlives the send's own time by a little, so
		// what came in meanwhile is stored and acknowledged.
		live, stop := context.WithCancel(a.ctx)
		defer stop()
		defer s.Stop(stopWait)
		if err = s.Start(live, connectWait); err != nil {
			if fault.Is(err, fault.SessionRevoked) {
				err = errors.Join(err, s.Revoke(context.WithoutCancel(a.ctx), "signal refused this device's credentials"))
			}
			return err
		}
		sent, err = s.Send(ctx, r)
		return err
	})
	return sent, err
}

func (a *app) handOver(ctx context.Context, r *signal.Request, deadline time.Time) (*signal.Sent, error) {
	// A context the timeout does not end: taking a request back, or reading
	// its answer, is what comes after it.
	calm := context.WithoutCancel(a.ctx)
	st, err := store.OpenOutbox(ctx, a.dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = st.Close() }()
	if acc, err := st.Account(ctx); err != nil {
		return nil, err
	} else if acc == nil || !acc.Usable {
		return nil, fault.New(fault.NotLinked, "this store is not linked to a Signal account")
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	id, err := st.Queue(ctx, string(raw), deadline)
	if err != nil {
		return nil, err
	}
	// Past the deadline a request under way is still waited for: its end is
	// worth more than a prompt "unknown".
	grace := time.NewTimer(time.Until(deadline) + 30*time.Second)
	defer grace.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	expired := ctx.Done()
	for {
		select {
		case <-expired:
			expired = nil
			if back, err := st.TakeBack(calm, id); err != nil {
				return nil, err
			} else if back {
				return nil, fault.New(fault.Timeout, "not sent: the running sync did not get to it in time")
			}
		case <-grace.C:
			_ = st.Forget(calm, id)
			return nil, signal.Unknown()
		case <-tick.C:
		}
		state, result, err := st.OutboxState(calm, id)
		if errors.Is(err, store.ErrNotFound) {
			return nil, fault.New(fault.Timeout, "not sent: the running sync did not get to it in time")
		} else if err != nil {
			return nil, err
		}
		if state == store.OutDone {
			_ = st.Forget(calm, id)
			return signal.DecodeAnswer(result)
		}
		if expired == nil {
			continue
		}
		// The sync may have ended meanwhile: then send it here.
		lock, err := store.TryLock(a.dir)
		if errors.Is(err, store.ErrLocked) {
			continue
		} else if err != nil {
			return nil, err
		}
		back, err := st.TakeBack(calm, id)
		if err != nil {
			lock.Release()
			return nil, err
		} else if !back {
			lock.Release()
			// Claimed by a sync that is no more, or answered just now: the
			// next look tells, and the next holder settles the first case.
			if state == store.OutRunning {
				if state, _, err = st.OutboxState(calm, id); err == nil && state == store.OutRunning {
					_ = st.Forget(calm, id)
					return nil, signal.Unknown()
				}
			}
			continue
		}
		defer lock.Release()
		return a.sendHeld(ctx, r)
	}
}
