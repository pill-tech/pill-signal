package store

import (
	"context"
	"fmt"
	"slices"
)

// schemaVersion is kept in PRAGMA user_version; signalmeow keeps its own in
// its signalmeow_version table.
//
// 2: the search index takes the characters of unspaced scripts one by one.
const schemaVersion = 2

// oldestRead is the oldest version reads and the outbox work with as it is,
// so that a new pill-signal can be used before its first sync, or beside an
// old one's.
const oldestRead = 1

// Times are Unix milliseconds in UTC. A message is known by who sent it and
// when they say they did (sent_at), as Signal itself names messages. That
// time is the sender's word, so it orders nothing: at does, which is the
// same unless it strays from when Signal's servers took the message.
var schema = []string{
	`CREATE TABLE meta (
		key   TEXT PRIMARY KEY,
		value TEXT NOT NULL
	) WITHOUT ROWID`,

	// chat_id is an ACI, "PNI:<uuid>" for a phone number whose account is
	// not known yet, or a group's identifier in base64.
	`CREATE TABLE chats (
		chat_id              TEXT PRIMARY KEY,
		kind                 TEXT NOT NULL CHECK (kind IN ('direct', 'group')),
		archived             INTEGER NOT NULL DEFAULT 0,
		expire_timer         INTEGER NOT NULL DEFAULT 0,
		expire_timer_version INTEGER NOT NULL DEFAULT 0
	) WITHOUT ROWID`,

	`CREATE TABLE groups (
		group_id           TEXT PRIMARY KEY,
		title              TEXT NOT NULL DEFAULT '',
		description        TEXT NOT NULL DEFAULT '',
		revision           INTEGER NOT NULL DEFAULT 0,
		announcements_only INTEGER NOT NULL DEFAULT 0,
		members            TEXT NOT NULL DEFAULT '[]',
		updated_at         INTEGER NOT NULL
	) WITHOUT ROWID`,

	`CREATE TABLE usernames (
		aci      TEXT PRIMARY KEY,
		username TEXT NOT NULL
	) WITHOUT ROWID`,

	// One row a person whichever identity they came under: signalmeow merges
	// an ACI and a PNI into one recipient once Signal proves they match.
	`CREATE VIEW contacts AS
		SELECT r.aci_uuid AS aci, r.pni_uuid AS pni, r.e164_number AS phone,
			COALESCE(u.username, '') AS username,
			r.nickname AS nickname, r.contact_name AS contact_name, r.profile_name AS profile_name,
			COALESCE(NULLIF(r.nickname, ''), NULLIF(r.contact_name, ''), NULLIF(r.profile_name, ''),
				NULLIF(u.username, ''), NULLIF(r.e164_number, ''), '') AS name,
			r.blocked AS blocked
		FROM signalmeow_recipients r LEFT JOIN usernames u ON u.aci = r.aci_uuid`,

	`CREATE TABLE messages (
		rowid              INTEGER PRIMARY KEY,
		id                 TEXT NOT NULL UNIQUE,
		chat_id            TEXT NOT NULL,
		sender             TEXT NOT NULL,
		from_me            INTEGER NOT NULL,
		sent_at            INTEGER NOT NULL,
		at                 INTEGER NOT NULL,
		target_at          INTEGER NOT NULL,
		received_at        INTEGER NOT NULL,
		media_type         TEXT NOT NULL DEFAULT '',
		text               TEXT NOT NULL DEFAULT '',
		quote_author       TEXT NOT NULL DEFAULT '',
		quote_at           INTEGER NOT NULL DEFAULT 0,
		edited_at          INTEGER,
		deleted            INTEGER NOT NULL DEFAULT 0,
		expires_in_seconds INTEGER,
		expires_at         INTEGER,
		CHECK ((expires_in_seconds IS NULL) = (expires_at IS NULL))
	)`,
	`CREATE INDEX messages_chat ON messages (chat_id, at)`,
	`CREATE INDEX messages_at ON messages (at)`,
	`CREATE INDEX messages_expiry ON messages (expires_at) WHERE expires_at IS NOT NULL`,

	// Every timestamp a message can be named by: its own and each edit's.
	`CREATE TABLE message_times (
		sender  TEXT NOT NULL,
		at      INTEGER NOT NULL,
		message INTEGER NOT NULL REFERENCES messages (rowid) ON DELETE CASCADE,
		PRIMARY KEY (sender, at)
	) WITHOUT ROWID`,
	`CREATE INDEX message_times_message ON message_times (message)`,

	// state: pending (to be cached), cached (blob names media/<blob>),
	// remote (on Signal's servers, not cached), gone (nowhere to get it).
	// An id is never given twice: a download that ends after its row was
	// replaced must not find another one under its number.
	`CREATE TABLE attachments (
		id             INTEGER PRIMARY KEY AUTOINCREMENT,
		message        INTEGER NOT NULL REFERENCES messages (rowid) ON DELETE CASCADE,
		idx            INTEGER NOT NULL,
		long_text      INTEGER NOT NULL DEFAULT 0,
		content_type   TEXT NOT NULL DEFAULT '',
		file_name      TEXT NOT NULL DEFAULT '',
		size           INTEGER NOT NULL DEFAULT 0,
		width          INTEGER NOT NULL DEFAULT 0,
		height         INTEGER NOT NULL DEFAULT 0,
		flags          INTEGER NOT NULL DEFAULT 0,
		cdn_id         INTEGER NOT NULL DEFAULT 0,
		cdn_key        TEXT NOT NULL DEFAULT '',
		cdn_number     INTEGER NOT NULL DEFAULT 0,
		key            BLOB,
		digest         BLOB,
		plaintext_hash BLOB,
		state          TEXT NOT NULL CHECK (state IN ('pending', 'cached', 'remote', 'gone')),
		blob           TEXT NOT NULL DEFAULT '',
		attempts       INTEGER NOT NULL DEFAULT 0,
		retry_at       INTEGER NOT NULL DEFAULT 0,
		UNIQUE (message, idx)
	)`,
	`CREATE INDEX attachments_blob ON attachments (blob) WHERE blob <> ''`,
	`CREATE INDEX attachments_pending ON attachments (retry_at) WHERE state = 'pending'`,

	// Blobs a removed row named. Whatever removes a message (its timer, its
	// sender, the member) lands here, and the sweeper unlinks the file once
	// no other row names it, also after a crash in between.
	`CREATE TABLE orphans (
		blob TEXT PRIMARY KEY
	) WITHOUT ROWID`,
	`CREATE TRIGGER attachments_orphan AFTER DELETE ON attachments WHEN old.blob <> '' BEGIN
		INSERT INTO orphans (blob) VALUES (old.blob) ON CONFLICT DO NOTHING;
	END`,

	`CREATE TABLE reactions (
		message INTEGER NOT NULL REFERENCES messages (rowid) ON DELETE CASCADE,
		sender  TEXT NOT NULL,
		emoji   TEXT NOT NULL,
		sent_at INTEGER NOT NULL,
		PRIMARY KEY (message, sender)
	) WITHOUT ROWID`,

	// Edits, deletions and reactions that came while the phone's history was
	// still on its way, to be made again once it is in: see Change.
	`CREATE TABLE held_changes (
		id         INTEGER PRIMARY KEY,
		change     TEXT NOT NULL,
		expires_at INTEGER
	)`,

	// An id is never given twice: a sender that slept must not read the
	// answer to another's request as its own.
	`CREATE TABLE outbox (
		id       INTEGER PRIMARY KEY AUTOINCREMENT,
		state    TEXT NOT NULL CHECK (state IN ('queued', 'running', 'done', 'expired')),
		deadline INTEGER NOT NULL,
		request  TEXT NOT NULL,
		result   TEXT NOT NULL DEFAULT ''
	)`,
}

// searchSchema is the search index over the texts of messages.
var searchSchema = []string{
	`CREATE VIEW messages_search AS SELECT rowid, search_text(text) AS text FROM messages`,
	`CREATE VIRTUAL TABLE messages_fts USING fts5 (
		text, content='messages_search', content_rowid='rowid',
		tokenize='unicode61 remove_diacritics 2 tokenchars ''` + markChars() + `'''
	)`,
	// A removed text leaves the index's own pages too, not only its results.
	`INSERT INTO messages_fts (messages_fts, rank) VALUES ('secure-delete', 1)`,
	`CREATE TRIGGER messages_fts_insert AFTER INSERT ON messages BEGIN
		INSERT INTO messages_fts (rowid, text) VALUES (new.rowid, search_text(new.text));
	END`,
	`CREATE TRIGGER messages_fts_delete AFTER DELETE ON messages BEGIN
		INSERT INTO messages_fts (messages_fts, rowid, text) VALUES ('delete', old.rowid, search_text(old.text));
	END`,
	`CREATE TRIGGER messages_fts_update AFTER UPDATE OF text ON messages BEGIN
		INSERT INTO messages_fts (messages_fts, rowid, text) VALUES ('delete', old.rowid, search_text(old.text));
		INSERT INTO messages_fts (rowid, text) VALUES (new.rowid, search_text(new.text));
	END`,
}

// fromVersion1 makes the search index anew from the messages.
var fromVersion1 = slices.Concat([]string{
	`DROP TRIGGER messages_fts_insert`,
	`DROP TRIGGER messages_fts_delete`,
	`DROP TRIGGER messages_fts_update`,
	`DROP TABLE messages_fts`,
}, searchSchema, []string{
	`INSERT INTO messages_fts (messages_fts) VALUES ('rebuild')`,
})

func (s *Store) migrate(ctx context.Context) error {
	if err := s.Devices.Upgrade(ctx); err != nil {
		return fmt.Errorf("failed to prepare the protocol store: %w", err)
	}
	return s.Txn(ctx, func(ctx context.Context) error {
		var version int
		if err := s.db.QueryRow(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
		var steps []string
		switch version {
		case schemaVersion:
			return nil
		case 0:
			steps = slices.Concat(schema, searchSchema)
		case 1:
			steps = fromVersion1
		default:
			return fmt.Errorf("signal.db is version %d, newer than this pill-signal's %d", version, schemaVersion)
		}
		for _, stmt := range steps {
			if _, err := s.db.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("failed to bring the store to version %d: %w", schemaVersion, err)
			}
		}
		_, err := s.db.Exec(ctx, fmt.Sprintf("PRAGMA user_version = %d", schemaVersion))
		return err
	})
}
