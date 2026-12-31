package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Sweep removes every message past its time, with its files, and any file no
// message names any more. It reports how many messages went.
func (s *Store) Sweep(ctx context.Context) (int64, error) {
	res, err := s.db.Exec(ctx, "DELETE FROM messages WHERE expires_at IS NOT NULL AND expires_at<=$1", s.nowMS())
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	// Noted at once: a later step that fails must not leave it in the log.
	if n > 0 {
		s.Unsettle()
	}
	if res, err = s.db.Exec(ctx, "DELETE FROM held_changes WHERE expires_at IS NOT NULL AND expires_at<=$1", s.nowMS()); err != nil {
		return n, err
	}
	held, err := res.RowsAffected()
	if err != nil {
		return n, err
	}
	if held > 0 {
		s.Unsettle()
	}
	if err = s.pruneOutbox(ctx); err != nil {
		return n, err
	}
	s.dropStaged()
	return n, s.settle(ctx, n+held > 0)
}

// ForgetDisappearing removes every message with a timer, due or not, and
// what was held for a history that cannot come any more. It is for a store no
// sync will sweep again: signed out, or revoked.
func (s *Store) ForgetDisappearing(ctx context.Context) error {
	if _, err := s.db.Exec(ctx, "DELETE FROM messages WHERE expires_at IS NOT NULL"); err != nil {
		return err
	}
	s.Unsettle()
	if err := s.DropHeld(ctx); err != nil {
		return err
	}
	return s.settle(ctx, true)
}

// Wipe removes everything kept of an account: for a store linked to another.
func (s *Store) Wipe(ctx context.Context) error {
	err := s.Txn(ctx, func(ctx context.Context) error {
		for _, table := range []string{"messages", "chats", "groups", "usernames", "outbox", "held_changes", "meta"} {
			if _, err := s.db.Exec(ctx, "DELETE FROM "+table); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.Unsettle()
	return s.settle(ctx, true)
}

// ForgetOtherDevices removes the keys of every account but one ("" for all).
func (s *Store) ForgetOtherDevices(ctx context.Context, keep string) error {
	_, err := s.db.Exec(ctx, "DELETE FROM signalmeow_device WHERE aci_uuid<>$1", keep)
	return err
}

// ForgetKeys removes everything secret of the linked account and its device,
// and the plain text of messages signalmeow had decrypted and not handed on.
// The device's row stays, without its secrets: who was linked can still be
// told, and signalmeow's contacts hang on it. They stay too, without the keys
// to their profiles.
func (s *Store) ForgetKeys(ctx context.Context) error {
	err := s.Txn(ctx, func(ctx context.Context) error {
		if _, err := s.db.Exec(ctx, `
			UPDATE signalmeow_device SET password='', aci_identity_key_pair=x'', pni_identity_key_pair=x'',
				master_key=NULL, account_record=NULL, account_entropy_pool=NULL,
				ephemeral_backup_key=NULL, media_root_backup_key=NULL, auth_credential_salt=NULL
		`); err != nil {
			return err
		}
		if _, err := s.db.Exec(ctx, "UPDATE signalmeow_recipients SET profile_key=NULL"); err != nil {
			return err
		}
		for _, table := range []string{
			"signalmeow_sessions", "signalmeow_pre_keys", "signalmeow_kyber_pre_keys", "signalmeow_sender_keys",
			"signalmeow_outbound_sender_key_info", "signalmeow_groups", "signalmeow_event_buffer",
		} {
			if _, err := s.db.Exec(ctx, "DELETE FROM "+table); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		s.Unsettle()
	}
	return err
}

// Unsettle notes that something was removed and is still in the log, for the
// next sweep to empty. It is called after the removal is committed: before,
// a sweep in between would take it for done.
func (s *Store) Unsettle() { s.unsettled.Store(true) }

// settle unlinks files nothing names and, after a removal, empties the
// write-ahead log: what was removed would stay readable there otherwise.
func (s *Store) settle(ctx context.Context, removed bool) error {
	if removed {
		s.Unsettle()
	}
	if err := s.dropOrphans(ctx); err != nil {
		return err
	}
	// Taken before the log is emptied, so a removal meanwhile is not missed.
	if !s.unsettled.Swap(false) {
		return nil
	}
	emptied, err := s.emptyLog(ctx)
	if !emptied {
		s.Unsettle()
	}
	return err
}

// logWait is how long emptying the log waits for readers. It keeps writers
// out meanwhile, so it gives up soon; the next sweep tries again.
const logWait = 2 * time.Second

func (s *Store) emptyLog(ctx context.Context) (bool, error) {
	conn, err := s.db.RawDB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close() }()
	var usual int
	if err = conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&usual); err != nil {
		return false, err
	}
	var is int
	if err = conn.QueryRowContext(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", logWait.Milliseconds())).Scan(&is); err != nil {
		return false, err
	}
	var busy, log, done int
	err = conn.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &log, &done)
	back := conn.QueryRowContext(context.WithoutCancel(ctx), fmt.Sprintf("PRAGMA busy_timeout = %d", usual)).Scan(&is)
	if IsBusy(err) {
		return false, back
	}
	return err == nil && busy == 0, errors.Join(err, back)
}

func (s *Store) dropOrphans(ctx context.Context) error {
	s.mediaMu.Lock()
	defer s.mediaMu.Unlock()
	orphans, err := s.strings(ctx, "SELECT blob FROM orphans")
	if err != nil {
		return err
	}
	for _, blob := range orphans {
		var used bool
		if err = s.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM attachments WHERE blob=$1)", blob).Scan(&used); err != nil {
			return err
		}
		if !used {
			if err = os.Remove(s.blobPath(blob)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if _, err = s.db.Exec(ctx, "DELETE FROM orphans WHERE blob=$1", blob); err != nil {
			return err
		}
	}
	return nil
}

var blobRe = regexp.MustCompile(`^[0-9a-f]{64}$`)

// CollectGarbage removes files a process that was killed left behind: half
// downloads, blobs never given a row, and files of sends long over. Only the
// lock's holder calls it, before it starts any work of its own.
func (s *Store) CollectGarbage(ctx context.Context) error {
	entries, err := os.ReadDir(filepath.Join(s.dir, mediaDir))
	if err != nil {
		return err
	}
	known, err := s.strings(ctx, "SELECT DISTINCT blob FROM attachments WHERE blob<>''")
	if err != nil {
		return err
	}
	used := make(map[string]bool, len(known))
	for _, blob := range known {
		used[blob] = true
	}
	for _, e := range entries {
		name := e.Name()
		if (blobRe.MatchString(name) && !used[name]) || strings.HasPrefix(name, tmpPrefix) {
			_ = os.Remove(filepath.Join(s.dir, mediaDir, name))
		}
	}
	s.dropStaged()
	return nil
}

// dropStaged removes files of sends long over, whose senders were killed.
func (s *Store) dropStaged() {
	entries, err := os.ReadDir(filepath.Join(s.dir, outboxDir))
	if err != nil {
		return
	}
	for _, e := range entries {
		if info, err := e.Info(); err == nil && s.now().Sub(info.ModTime()) > time.Hour {
			_ = os.Remove(filepath.Join(s.dir, outboxDir, e.Name()))
		}
	}
}
