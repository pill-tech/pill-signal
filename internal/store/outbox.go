package store

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

// A device has one connection to Signal, so while a sync holds it, a send is
// handed over through the outbox table: a row is queued, claimed by the
// lock's holder, and answered in place. No socket is opened for it.
//
// A row runs at most once. Its writer takes it back before it is claimed, or
// waits for the answer; it is never claimed after its deadline. Only its
// writer, or age, removes a row: one that is missing says nothing of whether
// its message was sent.

// States of an outbox row.
const (
	OutQueued  = "queued"
	OutRunning = "running"
	OutDone    = "done"
	// OutExpired: its deadline passed before anyone claimed it. It was not
	// sent and will not be.
	OutExpired = "expired"
)

// outKeep is how long past its deadline an answer waits to be read. Its
// writer looks for it for half a minute.
const outKeep = 10 * time.Minute

// Queue adds a request to the outbox.
func (s *Store) Queue(ctx context.Context, request string, deadline time.Time) (int64, error) {
	res, err := s.db.Exec(ctx, "INSERT INTO outbox (state, deadline, request) VALUES ('queued', $1, $2)", deadline.UnixMilli(), request)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// OutboxState reads where a request got to and, once done, its answer.
func (s *Store) OutboxState(ctx context.Context, id int64) (state, result string, err error) {
	err = s.db.QueryRow(ctx, "SELECT state, result FROM outbox WHERE id=$1", id).Scan(&state, &result)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return
}

// TakeBack removes a request nobody claimed yet, and says whether it did.
func (s *Store) TakeBack(ctx context.Context, id int64) (bool, error) {
	res, err := s.db.Exec(ctx, "DELETE FROM outbox WHERE id=$1 AND state='queued'", id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// Forget removes a request and its answer.
func (s *Store) Forget(ctx context.Context, id int64) error {
	_, err := s.db.Exec(ctx, "DELETE FROM outbox WHERE id=$1", id)
	return err
}

// Claim takes the oldest queued request in time to run, id 0 when none is.
func (s *Store) Claim(ctx context.Context) (id int64, request string, err error) {
	// The plain read first: this runs several times a second, and a write
	// transaction each time would hold up everyone else.
	var waiting bool
	if err = s.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM outbox WHERE state='queued')").Scan(&waiting); err != nil || !waiting {
		return 0, "", err
	}
	err = s.Txn(ctx, func(ctx context.Context) error {
		// The clock is read here, with the write lock held: waiting for it can
		// take minutes, and a deadline may pass meanwhile.
		if err := s.expireRequests(ctx); err != nil {
			return err
		}
		err := s.db.QueryRow(ctx, `
			UPDATE outbox SET state='running' WHERE id=(SELECT id FROM outbox WHERE state='queued' ORDER BY id LIMIT 1)
			RETURNING id, request
		`).Scan(&id, &request)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		return 0, "", err
	}
	return id, request, nil
}

// expireRequests settles requests nobody claimed in time as not sent.
func (s *Store) expireRequests(ctx context.Context) error {
	_, err := s.db.Exec(ctx, "UPDATE outbox SET state='expired', request='' WHERE state='queued' AND deadline<=$1", s.nowMS())
	return err
}

// pruneOutbox removes answers whose writers are long gone.
func (s *Store) pruneOutbox(ctx context.Context) error {
	_, err := s.db.Exec(ctx, "DELETE FROM outbox WHERE state IN ('done', 'expired') AND deadline<=$1", s.nowMS()-outKeep.Milliseconds())
	return err
}

// Answer finishes a claimed request.
func (s *Store) Answer(ctx context.Context, id int64, result string) error {
	_, err := s.db.Exec(ctx, "UPDATE outbox SET state='done', request='', result=$2 WHERE id=$1", id, result)
	return err
}

// ResetOutbox settles what an earlier holder left: a request it was running
// when it ended has an unknown outcome, said so to whoever still waits.
// Answers not read yet stay for their writers.
func (s *Store) ResetOutbox(ctx context.Context, unknown string) error {
	return s.Txn(ctx, func(ctx context.Context) error {
		if err := s.expireRequests(ctx); err != nil {
			return err
		}
		if err := s.pruneOutbox(ctx); err != nil {
			return err
		}
		_, err := s.db.Exec(ctx, "UPDATE outbox SET state='done', request='', result=$1 WHERE state='running'", unknown)
		return err
	})
}

// Stage copies a file to send into the store, where the process that sends
// it can read it whatever folders it is confined to.
func Stage(dir, path string, most int64) (staged string, err error) {
	// Looked at before it is opened: opening a pipe would wait for a writer.
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	} else if !info.Mode().IsRegular() {
		return "", errors.New("not a regular file")
	} else if info.Size() > most {
		return "", ErrTooLarge
	}
	in, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = in.Close() }()
	out, err := os.CreateTemp(filepath.Join(dir, outboxDir), "*")
	if err != nil {
		return "", err
	}
	n, err := io.Copy(out, io.LimitReader(in, most+1))
	if err == nil && n > most {
		err = ErrTooLarge
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(out.Name())
		return "", err
	}
	return filepath.Base(out.Name()), nil
}

// ErrTooLarge: a file is over Signal's limit.
var ErrTooLarge = errors.New("the file is too large for Signal")

// StagedPath is where a staged file is. The name is one path element.
func StagedPath(dir, staged string) string {
	return filepath.Join(dir, outboxDir, filepath.Base(staged))
}
