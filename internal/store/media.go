package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

const tmpPrefix = ".part-"

func (s *Store) blobPath(blob string) string { return filepath.Join(s.dir, mediaDir, blob) }

const attachmentColumns = `id, idx, long_text, content_type, file_name, size, width, height, flags,
	cdn_id, cdn_key, cdn_number, key, digest, plaintext_hash, state, blob`

func scanAttachment(row interface{ Scan(...any) error }) (*Attachment, error) {
	var a Attachment
	err := row.Scan(&a.ID, &a.Index, &a.LongText, &a.ContentType, &a.FileName, &a.Size, &a.Width, &a.Height, &a.Flags,
		&a.CDNID, &a.CDNKey, &a.CDNNumber, &a.Key, &a.Digest, &a.PlaintextHash, &a.State, &a.Blob)
	return &a, err
}

func (s *Store) attachments(ctx context.Context, message int64) ([]*Attachment, error) {
	return s.attachmentList(ctx, "SELECT "+attachmentColumns+" FROM attachments WHERE message=$1 ORDER BY idx", message)
}

// Attachments lists a found message's files.
func (s *Store) Attachments(ctx context.Context, ref *Ref) ([]*Attachment, error) {
	return s.attachments(ctx, ref.Row)
}

func (s *Store) attachmentList(ctx context.Context, query string, params ...any) ([]*Attachment, error) {
	rows, err := s.db.Query(ctx, query, params...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []*Attachment
	for rows.Next() {
		a, err := scanAttachment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// PendingMedia lists files due to be cached: the rest of long texts first,
// as a message is cut short without it, then the newest.
func (s *Store) PendingMedia(ctx context.Context, limit int) ([]*Attachment, error) {
	return s.attachmentList(ctx, `
		SELECT `+attachmentColumns+` FROM attachments
		WHERE state='pending' AND retry_at<=$1 AND message IN (SELECT rowid FROM messages m WHERE `+visible+`)
		ORDER BY long_text DESC, message DESC, idx LIMIT $2
	`, s.nowMS(), limit)
}

// MediaFailed puts a file's next try off, further each time, and gives up on
// one that failed often: it can still be asked for by hand.
func (s *Store) MediaFailed(ctx context.Context, id int64, gone bool) error {
	if gone {
		_, err := s.db.Exec(ctx, "UPDATE attachments SET state='gone' WHERE id=$1", id)
		return err
	}
	_, err := s.db.Exec(ctx, `
		UPDATE attachments SET attempts=attempts+1, retry_at=$2 + (60000 << MIN(attempts, 8)),
			state=CASE WHEN attempts>=9 THEN 'remote' ELSE state END
		WHERE id=$1
	`, id, s.nowMS())
	return err
}

// TempMedia opens a new private file beside the cached ones.
func (s *Store) TempMedia() (*os.File, error) {
	return os.CreateTemp(filepath.Join(s.dir, mediaDir), tmpPrefix+"*")
}

// KeepMedia moves a finished download into the cache under its content's
// hash. If its message is gone by now, so is the file.
func (s *Store) KeepMedia(ctx context.Context, id int64, f *os.File) error {
	defer func() {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}()
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	blob := hex.EncodeToString(h.Sum(nil))
	s.mediaMu.Lock()
	defer s.mediaMu.Unlock()
	return s.Txn(ctx, func(ctx context.Context) error {
		res, err := s.db.Exec(ctx, "UPDATE attachments SET state='cached', blob=$2 WHERE id=$1 AND state='pending'", id, blob)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err
		}
		// Named inside the transaction: a crash here leaves a file without a
		// row, which CollectGarbage finds, never a row without its file.
		return os.Rename(f.Name(), s.blobPath(blob))
	})
}

// SetLongText puts a long message's whole text in place of its beginning,
// unless an edit replaced it since.
func (s *Store) SetLongText(ctx context.Context, id int64, text string) error {
	return s.Txn(ctx, func(ctx context.Context) error {
		if _, err := s.db.Exec(ctx, `
			UPDATE messages SET text=$2 WHERE rowid=(SELECT message FROM attachments WHERE id=$1 AND long_text=1 AND state='pending')
		`, id, text); err != nil {
			return err
		}
		_, err := s.db.Exec(ctx, "UPDATE attachments SET state='gone' WHERE id=$1 AND long_text=1 AND state='pending'", id)
		return err
	})
}

// Media finds a message's file by the message's id.
func (s *Store) Media(ctx context.Context, messageID string, index int) (*Attachment, error) {
	a, err := scanAttachment(s.db.QueryRow(ctx, `
		SELECT `+attachmentColumns+` FROM attachments
		WHERE long_text=0 AND idx=$3 AND message=(SELECT m.rowid FROM messages m WHERE m.id=$2 AND `+visible+`)
	`, s.nowMS(), messageID, index))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return a, err
}

// OpenBlob opens a cached file.
func (s *Store) OpenBlob(a *Attachment) (*os.File, error) {
	if a.State != AttCached || !blobRe.MatchString(a.Blob) {
		return nil, os.ErrNotExist
	}
	return os.Open(s.blobPath(a.Blob))
}

// MediaWindow is how long Signal's servers keep a file.
const MediaWindow = 45 * 24 * time.Hour

// FirstMedia is the index of a message's first file.
func (s *Store) FirstMedia(ctx context.Context, messageID string) (index int, err error) {
	err = s.db.QueryRow(ctx, `
		SELECT idx FROM attachments
		WHERE long_text=0 AND message=(SELECT m.rowid FROM messages m WHERE m.id=$2 AND `+visible+`) ORDER BY idx LIMIT 1
	`, s.nowMS(), messageID).Scan(&index)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return
}
