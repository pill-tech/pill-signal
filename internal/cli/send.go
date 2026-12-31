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
	r.FileName = strings.ToValidUTF8(filepath.Base(path), "_")
	err = a.send(r)
	if !fault.Is(err, fault.OutcomeUnknown) {
		// Otherwise a sync may still be reading it, and removes it after.
		_ = os.Remove(store.StagedPath(a.dir, r.Staged))
	}
	return err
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
			line("not confirmed for %s", who)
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
		// Not ctx: the connection outlives the send's own time by a little, so
		// what came in meanwhile is stored and acknowledged.
		live, stop := context.WithCancel(a.ctx)
		defer stop()
		defer func() {
			s.Close(closeWait)
			if s.Revoked() {
				if err := s.Revoke(context.WithoutCancel(a.ctx)); err != nil {
					a.log.Error().Err(err).Msg("Failed to clear the revoked device's store")
				}
			}
		}()
		if err = signal.Tidy(ctx, s); err != nil {
			return err
		}
		if err = s.Start(live, connectWait); err != nil {
			return err
		}
		sent, err = s.Send(ctx, r)
		return err
	})
	if sent == nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		// Send says for itself what became of a message, so this is from before.
		return nil, signal.NotSent()
	}
	return sent, err
}

// answerWait is how long past its deadline a request under way is still
// waited for: its end is worth more than a prompt "unknown".
var answerWait = 30 * time.Second

// interruptWait is that when the person at the keyboard gave up.
const interruptWait = 5 * time.Second

// handOver has the sync that holds the store send the request.
//
// From the moment it is queued, the sync may send it. So from there on it is
// "not sent" only if the store itself says so: the request was taken back
// before anyone claimed it, or its time ran out unclaimed. Whatever else goes
// wrong, such as a store too busy to answer, is tried again until the wait is
// over, and then the outcome is unknown.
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
	} else if acc == nil {
		return nil, fault.New(fault.NotLinked, "this store is not linked to a Signal account")
	} else if !acc.Usable {
		return nil, fault.New(fault.SessionRevoked, "Signal no longer accepts this linked device: link it again")
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	// calm here too: cut short, it would be in doubt whether it was queued.
	id, err := st.Queue(calm, string(raw), deadline)
	if err != nil {
		return nil, err
	}
	wait := time.NewTimer(time.Until(deadline) + answerWait)
	defer wait.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	late, ended := false, ctx.Done()
	for {
		select {
		case <-ended:
			late, ended = true, nil
			if a.ctx.Err() != nil {
				wait.Reset(interruptWait)
			}
		case <-wait.C:
			return nil, signal.Unknown()
		case <-tick.C:
		}
		state, result, err := st.OutboxState(calm, id)
		switch {
		case errors.Is(err, store.ErrNotFound):
			// Only age removes another's request, and it may have run.
			return nil, signal.Unknown()
		case err != nil:
			continue
		case state == store.OutDone:
			_ = st.Forget(calm, id)
			return signal.DecodeAnswer(result)
		case state == store.OutExpired:
			_ = st.Forget(calm, id)
			return nil, signal.NotSent()
		case late && state == store.OutQueued:
			if back, err := st.TakeBack(calm, id); err == nil && back {
				return nil, signal.NotSent()
			}
		}
		if late {
			continue
		}
		// The sync may have ended meanwhile: then send it here.
		lock, err := store.TryLock(a.dir)
		if err != nil {
			continue
		}
		sent, settled, err := a.takeOver(ctx, st, id, r)
		lock.Release()
		if settled {
			return sent, err
		}
	}
}

// takeOver settles a request whose sync is no more. The caller holds the
// store's lock, so nobody else can be sending it.
func (a *app) takeOver(ctx context.Context, st *store.Store, id int64, r *signal.Request) (sent *signal.Sent, settled bool, err error) {
	calm := context.WithoutCancel(a.ctx)
	back, err := st.TakeBack(calm, id)
	if err != nil {
		return nil, false, nil
	} else if back {
		sent, err = a.sendHeld(ctx, r)
		return sent, true, err
	}
	if state, _, err := st.OutboxState(calm, id); err == nil && state == store.OutRunning {
		_ = st.Forget(calm, id)
		return nil, true, signal.Unknown()
	}
	return nil, false, nil
}
