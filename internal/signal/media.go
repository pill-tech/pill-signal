package signal

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
	"unicode/utf8"

	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/store"
)

const (
	// fileMost is the largest file Signal carries.
	fileMost = 100 << 20
	// longTextMost is the longest text one message carries.
	longTextMost = 64 << 10
	mediaWorkers = 3
	mediaEvery   = time.Minute
	mediaWait    = 10 * time.Minute
)

// Download gets a file from Signal's servers into f, decrypted and checked
// against the hash its sender gave. It needs no sign-in.
func Download(ctx context.Context, a *store.Attachment, f *os.File) error {
	_, err := download(ctx, a, f)
	return err
}

func download(ctx context.Context, a *store.Attachment, into *os.File) ([]byte, error) {
	if !fetchable(a) {
		return nil, signalmeow.ErrAttachmentNotFound
	} else if a.Size > fileMost {
		return nil, store.ErrTooLarge
	}
	digest, plaintext := a.Digest, false
	if len(digest) == 0 {
		digest, plaintext = a.PlaintextHash, true
	}
	return signalmeow.DownloadAttachment(ctx, a.CDNID, a.CDNKey, a.CDNNumber, a.Key, digest, plaintext, a.Size, into)
}

// Unavailable: no later try will get the file either.
func Unavailable(err error) bool {
	return errors.Is(err, signalmeow.ErrAttachmentNotFound) || errors.Is(err, signalmeow.ErrInvalidDigestForAttachment) ||
		errors.Is(err, signalmeow.ErrInvalidMACForAttachment) || errors.Is(err, store.ErrTooLarge)
}

// runMedia caches files as messages come in, until ctx ends.
func (s *Session) runMedia(ctx context.Context) {
	tick := time.NewTicker(mediaEvery)
	defer tick.Stop()
	for {
		due, err := s.Store.PendingMedia(ctx, 4*mediaWorkers)
		if err != nil && ctx.Err() == nil {
			s.log.Warn().Err(err).Msg("Failed to list files to fetch")
		}
		if len(due) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			case <-s.mediaDue:
			}
			continue
		}
		var wg sync.WaitGroup
		slots := make(chan struct{}, mediaWorkers)
		for _, a := range due {
			slots <- struct{}{}
			wg.Go(func() {
				defer func() { <-slots }()
				s.cache(ctx, a)
			})
		}
		wg.Wait()
		if ctx.Err() != nil {
			return
		}
	}
}

func (s *Session) cache(parent context.Context, a *store.Attachment) {
	ctx, cancel := context.WithTimeout(s.log.WithContext(parent), mediaWait)
	defer cancel()
	err := s.cacheOnce(ctx, a)
	if err == nil || parent.Err() != nil {
		return
	}
	s.log.Info().Err(err).Msg("Failed to fetch a file")
	// Put off in the store, or the next listing would name it at once again.
	if err = s.Store.MediaFailed(parent, a.ID, Unavailable(err)); err != nil && parent.Err() == nil {
		s.log.Warn().Err(err).Msg("Failed to put a file off")
		select {
		case <-parent.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *Session) cacheOnce(ctx context.Context, a *store.Attachment) error {
	if a.LongText {
		if a.Size > longTextMost {
			return store.ErrTooLarge
		}
		body, err := download(ctx, a, nil)
		if err != nil {
			return err
		} else if !utf8.Valid(body) {
			return signalmeow.ErrAttachmentNotFound
		}
		return s.Store.SetLongText(ctx, a.ID, string(body))
	}
	f, err := s.Store.TempMedia()
	if err != nil {
		return err
	}
	if err = Download(ctx, a, f); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return err
	}
	return s.Store.KeepMedia(ctx, a.ID, f)
}

func tooLarge() error {
	return fault.New(fault.Refused, "the file is over Signal's limit of %d MB", fileMost>>20)
}

func fileError(err error) error {
	if errors.Is(err, store.ErrTooLarge) {
		return tooLarge()
	}
	return fault.New(fault.Usage, "cannot read the file: %v", err)
}

// StageFile copies a file to send into the store.
func StageFile(dir, path string) (string, error) {
	staged, err := store.Stage(dir, path, fileMost)
	if err != nil {
		return "", fileError(err)
	}
	return staged, nil
}

var errNoFile = fmt.Errorf("%w: the file to send is gone", os.ErrNotExist)
