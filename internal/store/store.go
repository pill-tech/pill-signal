// Package store is a profile's local state: one folder (0700) holding
// signal.db (SQLite in WAL mode with an FTS5 index), a media cache and the
// lock that lets one process at a time talk to Signal.
//
// signal.db holds both signalmeow's own protocol tables (signalmeow_*) and
// the tables of this package. They share one database so an incoming message
// and the ratchet step that decrypted it live and die together.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mattn/go-sqlite3"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/util/dbutil"
)

const (
	dbFile      = "signal.db"
	mediaDir    = "media"
	outboxDir   = "outbox"
	revokedFile = "SESSION_REVOKED"
	lockFile    = "sync.lock"
)

var (
	// ErrNoStore: the folder holds no signal.db.
	ErrNoStore = errors.New("this store is not linked to a Signal account")
	// ErrStoreVersion: signal.db was written by another version.
	ErrStoreVersion = errors.New("the store was written by another version of pill-signal: run sync once to bring it up to date")
)

// Store is an open profile store.
type Store struct {
	dir string
	db  *dbutil.Database
	// version is the schema's: schemaVersion, or older in a store opened
	// without the lock.
	version int
	// Devices is signalmeow's container: keys, sessions, recipients.
	Devices *store.Container
	// mediaMu keeps a blob's rename into place and its row together against
	// the sweeper that removes blobs no row names.
	mediaMu sync.Mutex
	// unsettled: something was removed and the log not emptied since.
	unsettled atomic.Bool
	// now is the clock, replaced in tests.
	now func() time.Time
}

// DefaultDir is where a store lives when --store names none.
func DefaultDir() (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "pill-signal"), nil
}

// PrepareDir makes the store folder, private to its owner.
func PrepareDir(dir string) error {
	for _, d := range []string{dir, filepath.Join(dir, mediaDir), filepath.Join(dir, outboxDir)} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
		if err := os.Chmod(d, 0o700); err != nil {
			return err
		}
	}
	return nil
}

func dsn(path string, params map[string]string) string {
	q := url.Values{}
	for k, v := range params {
		q.Set(k, v)
	}
	return (&url.URL{Scheme: "file", Opaque: (&url.URL{Path: path}).EscapedPath(), RawQuery: q.Encode()}).String()
}

// Open opens the store to write, creating or upgrading it. The caller holds
// the store's lock. busy is how long a write waits for another writer: long
// for whoever holds the lock, as a history import is one long transaction.
func Open(ctx context.Context, dir string, busy time.Duration) (*Store, error) {
	if err := PrepareDir(dir); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, dbFile)
	// Made here first so it is private from its first byte, whatever the umask.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	_ = f.Close()
	s, err := open(dir, map[string]string{
		"_journal_mode":  "WAL",
		"_synchronous":   "NORMAL",
		"_foreign_keys":  "on",
		"_secure_delete": "on",
		"_txlock":        "immediate",
		"_busy_timeout":  strconv.FormatInt(busy.Milliseconds(), 10),
	})
	if err != nil {
		return nil, err
	}
	if err = s.migrate(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	// An earlier process may have ended before it emptied the log.
	s.Unsettle()
	for _, name := range []string{dbFile, dbFile + "-wal", dbFile + "-shm"} {
		if err = os.Chmod(filepath.Join(dir, name), 0o600); err != nil && !errors.Is(err, os.ErrNotExist) {
			_ = s.Close()
			return nil, err
		}
	}
	return s, nil
}

// OpenReader opens an existing store for reads: every connection refuses to
// change the database (query_only). It takes no lock.
func OpenReader(ctx context.Context, dir string) (*Store, error) {
	return openExisting(ctx, dir, map[string]string{"_query_only": "on", "_busy_timeout": "5000"})
}

// OpenOutbox opens an existing store for a process that hands a send to the
// one holding the lock: it writes nothing but outbox rows.
func OpenOutbox(ctx context.Context, dir string) (*Store, error) {
	return openExisting(ctx, dir, map[string]string{
		"_foreign_keys": "on", "_secure_delete": "on", "_txlock": "immediate", "_busy_timeout": "5000",
	})
}

func openExisting(ctx context.Context, dir string, params map[string]string) (*Store, error) {
	info, err := os.Stat(filepath.Join(dir, dbFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNoStore
	} else if err != nil {
		return nil, err
	} else if info.Size() == 0 {
		return nil, ErrNoStore
	}
	params["mode"] = "rw"
	s, err := open(dir, params)
	if err != nil {
		return nil, err
	}
	var version int
	if err = s.db.QueryRow(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("failed to read the store: %w", err)
	} else if version == 0 {
		_ = s.Close()
		return nil, ErrNoStore
	} else if version < oldestRead || version > schemaVersion {
		_ = s.Close()
		return nil, ErrStoreVersion
	}
	s.version = version
	return s, nil
}

func open(dir string, params map[string]string) (*Store, error) {
	raw, err := sql.Open(driver, dsn(filepath.Join(dir, dbFile), params))
	if err != nil {
		return nil, err
	}
	raw.SetMaxOpenConns(4)
	raw.SetMaxIdleConns(4)
	db, err := dbutil.NewWithDB(raw, "sqlite3")
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	return &Store{dir: dir, db: db, version: schemaVersion, Devices: store.NewStore(db, dbutil.NoopLogger), now: time.Now}, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// Dir is the store's folder.
func (s *Store) Dir() string { return s.dir }

func (s *Store) nowMS() int64 { return s.now().UnixMilli() }

// Txn runs fn in one write transaction, or in the one ctx already carries.
func (s *Store) Txn(ctx context.Context, fn func(ctx context.Context) error) error {
	return s.db.DoTxn(ctx, nil, fn)
}

// IsBusy: another process holds the database's write lock.
func IsBusy(err error) bool {
	var se sqlite3.Error
	return errors.As(err, &se) && (se.Code == sqlite3.ErrBusy || se.Code == sqlite3.ErrLocked)
}

// Meta reads one of the store's settings, "" when unset.
func (s *Store) Meta(ctx context.Context, key string) (string, error) {
	var v string
	err := s.db.QueryRow(ctx, "SELECT value FROM meta WHERE key=$1", key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

// SetMeta keeps one of the store's settings.
func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	_, err := s.db.Exec(ctx, "INSERT INTO meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value=excluded.value", key, value)
	return err
}

// Settings kept in meta.
const (
	MetaLinkedACI      = "linked_aci"
	MetaLinkedUsername = "linked_username"
	// MetaHistory is how far the history transfer got: one of the History
	// states, "" before a link.
	MetaHistory = "history_transfer_state"
)

// States of the history transfer.
const (
	HistoryPending  = "pending"
	HistoryDone     = "done"
	HistoryDeclined = "declined"
	HistoryFailed   = "failed"
)

// RevokedPath is the marker of a session Signal no longer accepts.
func RevokedPath(dir string) string { return filepath.Join(dir, revokedFile) }

// Revoked says whether the store's session was revoked.
func Revoked(dir string) bool {
	_, err := os.Lstat(RevokedPath(dir))
	return err == nil
}

// MarkRevoked leaves the marker: written beside and renamed, so it is whole
// or not there.
func MarkRevoked(dir, reason string, at time.Time) error {
	tmp := RevokedPath(dir) + ".tmp"
	if err := os.WriteFile(tmp, []byte(at.UTC().Format(time.RFC3339)+" "+reason+"\n"), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, RevokedPath(dir))
}

// ClearRevoked removes the marker after a new link.
func ClearRevoked(dir string) error {
	err := os.Remove(RevokedPath(dir))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// Account is the linked account, as the store knows it.
type Account struct {
	ACI      string
	PNI      string
	Phone    string
	Username string
	DeviceID int
	// Usable: the store still holds the device's credentials.
	Usable  bool
	History string
}

// Account reads the linked account, nil when there is none.
func (s *Store) Account(ctx context.Context) (*Account, error) {
	var a Account
	err := s.db.QueryRow(ctx, `
		SELECT aci_uuid, pni_uuid, number, device_id, password <> ''
		FROM signalmeow_device ORDER BY password <> '' DESC, rowid DESC LIMIT 1
	`).Scan(&a.ACI, &a.PNI, &a.Phone, &a.DeviceID, &a.Usable)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	if a.PNI == nilUUID {
		a.PNI = ""
	}
	if a.Username, err = s.Meta(ctx, MetaLinkedUsername); err != nil {
		return nil, err
	}
	a.History, err = s.Meta(ctx, MetaHistory)
	return &a, err
}

// MasterKey reads the key of the account's contact list, nil until it came.
// It is read from the store as signalmeow may be writing its own copy.
func (s *Store) MasterKey(ctx context.Context) (key []byte, err error) {
	err = s.db.QueryRow(ctx, "SELECT master_key FROM signalmeow_device WHERE password<>'' LIMIT 1").Scan(&key)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return key, err
}

const nilUUID = "00000000-0000-0000-0000-000000000000"
