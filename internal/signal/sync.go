package signal

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/store"
)

// SweepEvery is how often messages past their time are removed.
var SweepEvery = 30 * time.Second

const (
	outboxEvery = 250 * time.Millisecond
	sendWait    = 90 * time.Second
	// closeWait is how long a session has to end of its own accord, stopWait
	// when it was told to: pill-node kills a process 3 seconds after that.
	closeWait = 10 * time.Second
	stopWait  = 2 * time.Second
)

// SyncOptions is how long to stay.
type SyncOptions struct {
	// Follow stays until ctx ends. Otherwise the sync ends once what waited
	// on the server is in and nothing came for Idle.
	Follow bool
	Idle   time.Duration
	// Most bounds a sync that does not follow: the wait for a connection, and
	// then what comes after the history. A transfer is not cut short.
	Most time.Duration
	// Linking: the member is there with their phone, so when it asks to link
	// again, this device is taken off for a new code.
	Linking bool
	// History is told how a transfer still open gets on.
	History func(messages int)
	// Ready is called once, when the first try at the history is over and the
	// sync is current.
	Ready func()
}

// Tidy removes what is past its time or left behind by a process that was
// killed. It runs before anything else does, connected or not.
func Tidy(ctx context.Context, s *Session) error {
	if _, err := s.Store.Sweep(ctx); err != nil {
		return err
	}
	return errors.Join(s.Store.CollectGarbage(ctx), s.Store.ResetOutbox(ctx, UnknownAnswer()))
}

// Sync keeps the store current until ctx ends (nil), what waited is in (nil,
// without Follow), or the session is over (why). The session is closed when
// it returns.
func (s *Session) Sync(parent context.Context, opt SyncOptions) error {
	if err := Tidy(parent, s); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	// From the first moment, not once connected: a machine with no network
	// still has to let messages go in time.
	s.run(ctx, s.runSweeper)
	err := s.sync(ctx, opt)
	cancel()
	wait := closeWait
	if parent.Err() != nil {
		// Told to end: there is little time.
		wait = stopWait
	}
	if s.Revoked() {
		wait = revokeWait
	}
	s.Close(wait)
	// Only now that nothing else writes.
	end, stop := context.WithTimeout(context.WithoutCancel(parent), storeWait)
	defer stop()
	switch {
	case opt.Linking && fault.Is(err, fault.RelinkRequested):
		// Before what follows: taken off the account, it is refused as well.
		return errors.Join(err, Forget(end, s.Store))
	case s.Revoked():
		return errors.Join(s.Err(), s.Revoke(end))
	}
	return err
}

// run starts work that ends with ctx, and that Close waits for.
func (s *Session) run(ctx context.Context, fn func(context.Context)) {
	s.work.Go(func() { fn(ctx) })
}

func (s *Session) sync(ctx context.Context, opt SyncOptions) error {
	// A first connection that fails is tried again without end by signalmeow
	// itself; the sweeper and the store's readers do not wait for it.
	wait := opt.Most
	if opt.Follow {
		wait = 365 * 24 * time.Hour
	}
	if err := s.Start(ctx, wait); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	for _, work := range []func(context.Context){s.runOutbox, s.runDirectory, s.runMedia} {
		s.run(ctx, work)
	}
	tried := make(chan error)
	s.run(ctx, func(ctx context.Context) {
		s.RefreshDirectory(ctx)
		s.bringHistory(ctx, opt.History, tried)
	})
	var most <-chan time.Time
	ready := false
	idle := time.NewTicker(200 * time.Millisecond)
	defer idle.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.over:
			return s.err
		case err := <-tried:
			if fault.Is(err, fault.RelinkRequested) {
				if opt.Linking {
					if uerr := s.Client.Unlink(ctx); uerr != nil {
						s.log.Warn().Err(uerr).Msg("Failed to take the device back off the account")
					}
					return err
				}
				err = s.closeHistory(ctx, store.HistoryFailed)
			}
			if err != nil && ctx.Err() == nil {
				// The link stands, and the archive's key is kept: it is tried
				// again, here or by the next start.
				s.log.Warn().Err(err).Msg("The phone's history is not in yet")
			}
			if ready {
				continue
			}
			ready = true
			// Idle and Most count from here.
			s.lastEvent.Store(time.Now().UnixMilli())
			if !opt.Follow {
				t := time.NewTimer(opt.Most)
				defer t.Stop()
				most = t.C
			}
			if opt.Ready != nil {
				opt.Ready()
			}
		case <-most:
			return nil
		case <-idle.C:
			if opt.Follow || !ready {
				continue
			}
			select {
			case <-s.queueEmpty:
			default:
				continue
			}
			if time.Since(time.UnixMilli(s.lastEvent.Load())) >= opt.Idle {
				return nil
			}
		}
	}
}

func (s *Session) runSweeper(ctx context.Context) {
	tick := time.NewTicker(SweepEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if _, err := s.Store.Sweep(ctx); err != nil && ctx.Err() == nil {
				s.log.Error().Err(err).Msg("Failed to remove expired messages")
			}
		}
	}
}

// runOutbox sends what other processes hand over.
func (s *Session) runOutbox(ctx context.Context) {
	tick := time.NewTicker(outboxEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		for ctx.Err() == nil {
			id, raw, err := s.Store.Claim(ctx)
			if err != nil {
				if ctx.Err() == nil {
					s.log.Warn().Err(err).Msg("Failed to read the outbox")
				}
				break
			} else if id == 0 {
				break
			}
			s.answer(ctx, id, raw)
		}
	}
}

func (s *Session) answer(ctx context.Context, id int64, raw string) {
	var r Request
	var sent *Sent
	err := json.Unmarshal([]byte(raw), &r)
	if err == nil {
		sendCtx, cancel := context.WithTimeout(ctx, sendWait)
		sent, err = s.Send(sendCtx, &r)
		cancel()
		if r.Staged != "" {
			// Its sender leaves the file to whoever claimed it.
			_ = os.Remove(store.StagedPath(s.Store.Dir(), r.Staged))
		}
	}
	s.keep("answer", func(ctx context.Context) error { return s.Store.Answer(ctx, id, encodeAnswer(sent, err)) })
}
