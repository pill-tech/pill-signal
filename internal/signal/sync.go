package signal

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/store"
)

// SweepEvery is how often messages past their time are removed.
var SweepEvery = 30 * time.Second

const (
	outboxEvery = 250 * time.Millisecond
	sendWait    = 90 * time.Second
	stopWait    = 2 * time.Second
)

// SyncOptions is how long to stay.
type SyncOptions struct {
	// Follow stays until ctx ends. Otherwise the sync ends once what waited
	// on the server is in and nothing came for Idle.
	Follow bool
	Idle   time.Duration
	// Most bounds a sync that does not follow.
	Most time.Duration
	// History is told how a transfer still open gets on.
	History func(messages int)
	// Ready is called once, when the history is in and the sync is current.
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
// without Follow), or the session is over (why).
func (s *Session) Sync(parent context.Context, opt SyncOptions) error {
	if err := Tidy(parent, s); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	swept := make(chan struct{})
	// From the first moment, not once connected: a machine with no network
	// still has to let messages go in time.
	go func() {
		defer close(swept)
		s.runSweeper(ctx)
	}()
	err := s.sync(ctx, opt)
	cancel()
	s.Stop(stopWait)
	<-swept
	if fault.Is(err, fault.SessionRevoked) {
		end, stop := context.WithTimeout(context.WithoutCancel(parent), storeWait)
		defer stop()
		err = errors.Join(err, s.Revoke(end, "signal refused this device's credentials"))
	}
	return err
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
	for _, run := range []func(context.Context){s.runOutbox, s.runDirectory, s.runMedia} {
		go run(ctx)
	}
	current := make(chan error, 1)
	go func() {
		s.RefreshDirectory(ctx)
		current <- s.TransferHistory(ctx, opt.History)
	}()
	var most <-chan time.Time
	if !opt.Follow {
		t := time.NewTimer(opt.Most)
		defer t.Stop()
		most = t.C
	}
	ready := false
	idle := time.NewTicker(200 * time.Millisecond)
	defer idle.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.over:
			return s.err
		case err := <-current:
			if fault.Is(err, fault.RelinkRequested) {
				if !opt.Follow {
					// The member is there, linking: start over with a new code.
					if uerr := s.Unlink(ctx); uerr != nil {
						s.log.Warn().Err(uerr).Msg("Failed to take the device back off the account")
						return errors.Join(err, Forget(ctx, s.Store))
					}
					return err
				}
				err = s.closeHistory(ctx, store.HistoryFailed)
			}
			if err != nil {
				// The link stands, and the archive's key is kept: the next
				// start tries again.
				s.log.Warn().Err(err).Msg("The phone's history is not in yet")
			}
			ready = true
			// Idle counts from here.
			s.lastEvent.Store(time.Now().UnixMilli())
			if most != nil {
				t := time.NewTimer(opt.Most)
				defer t.Stop()
				most = t.C
			}
			if opt.Ready != nil {
				opt.Ready()
			}
		case <-most:
			if ready {
				return nil
			}
			// A transfer is not cut short: Most bounds only the wait after it.
			most = nil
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
	}
	s.keep("answer", func(ctx context.Context) error { return s.Store.Answer(ctx, id, encodeAnswer(sent, err)) })
}
