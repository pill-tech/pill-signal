package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

// Media types a message can have; "" is plain text.
const (
	MediaImage    = "image"
	MediaVideo    = "video"
	MediaAudio    = "audio"
	MediaDocument = "document"
	MediaSticker  = "sticker"
	MediaContact  = "contact"
	MediaPoll     = "poll"
	MediaPayment  = "payment"
	MediaGift     = "gift"
	// MediaViewOnce is a message its sender let be seen once: kept as the
	// fact that one came, never its content.
	MediaViewOnce    = "view_once"
	MediaUnsupported = "unsupported"
)

// NewMessage is a message to store.
type NewMessage struct {
	ChatID string
	Group  bool
	Sender string
	FromMe bool
	SentAt int64
	// At orders the message; SentAt when 0.
	At         int64
	ReceivedAt int64
	MediaType  string
	Text       string
	// Quote names the message this one answers. Its words are not kept: it
	// may be gone before this one is.
	QuoteAuthor string
	QuoteAt     int64
	// ExpiresIn is the message's disappearing timer, 0 for none. The clock
	// starts at ExpireStart, or at At if that is not known.
	ExpiresIn   uint32
	ExpireStart int64
	// EditedAt is the time of the newest edit, when it came with one.
	EditedAt int64
	// OtherTimes are the times of older edits.
	OtherTimes  []int64
	Deleted     bool
	Attachments []Attachment
	Reactions   []Reaction
}

// Attachment is one file of a message and where Signal keeps it.
type Attachment struct {
	ID            int64
	Index         int
	LongText      bool
	ContentType   string
	FileName      string
	Size          uint32
	Width, Height uint32
	Flags         uint32
	CDNID         uint64
	CDNKey        string
	CDNNumber     uint32
	Key           []byte
	Digest        []byte
	PlaintextHash []byte
	// State is pending, cached, remote or gone.
	State string
	Blob  string
}

// States of an attachment.
const (
	AttPending = "pending"
	AttCached  = "cached"
	AttRemote  = "remote"
	AttGone    = "gone"
)

// Reaction is one person's emoji on a message.
type Reaction struct {
	Sender string
	Emoji  string
	SentAt int64
}

// MessageID names a message: its sender's ACI and when they sent it.
func MessageID(sender string, sentAt int64) string { return fmt.Sprintf("%s:%d", sender, sentAt) }

// expiry says when a disappearing message must be gone. Signal starts an
// incoming message's clock when it is read; this store cannot know that for
// every device, so it counts from when the message was sent, which is never
// later than any other copy's. A start in the future (a sender's fast clock)
// counts as now.
func (s *Store) expiry(m *NewMessage) (in, at *int64) {
	if m.ExpiresIn == 0 {
		return nil, nil
	}
	start := m.ExpireStart
	if start == 0 {
		start = m.At
	}
	start = min(start, s.nowMS())
	seconds := int64(m.ExpiresIn)
	end := start + seconds*1000
	return &seconds, &end
}

// EnsureChat makes a chat's row if there is none.
func (s *Store) EnsureChat(ctx context.Context, chatID string, group bool) error {
	_, err := s.db.Exec(ctx, "INSERT INTO chats (chat_id, kind) VALUES ($1, $2) ON CONFLICT DO NOTHING", chatID, chatKind(group))
	return err
}

func chatKind(group bool) string {
	if group {
		return "group"
	}
	return "direct"
}

// SetExpireTimer keeps a chat's disappearing timer. Direct chats version it:
// an older version never replaces a newer. version 0 is a client that does
// not version, taken as it comes.
func (s *Store) SetExpireTimer(ctx context.Context, chatID string, group bool, seconds, version uint32) error {
	if err := s.EnsureChat(ctx, chatID, group); err != nil {
		return err
	}
	_, err := s.db.Exec(ctx, `
		UPDATE chats SET expire_timer=$2, expire_timer_version=MAX(expire_timer_version, $3)
		WHERE chat_id=$1 AND ($3=0 OR $3>=expire_timer_version)
	`, chatID, seconds, version)
	return err
}

// ExpireTimer reads a chat's disappearing timer.
func (s *Store) ExpireTimer(ctx context.Context, chatID string) (seconds, version uint32, err error) {
	err = s.db.QueryRow(ctx, "SELECT expire_timer, expire_timer_version FROM chats WHERE chat_id=$1", chatID).Scan(&seconds, &version)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

// SetArchived keeps whether a chat is archived.
func (s *Store) SetArchived(ctx context.Context, chatID string, archived bool) error {
	_, err := s.db.Exec(ctx, "UPDATE chats SET archived=$2 WHERE chat_id=$1", chatID, archived)
	return err
}

// AddMessage stores a message once: one already there, or already expired,
// is passed over. It reports whether it was stored.
func (s *Store) AddMessage(ctx context.Context, m *NewMessage) (added bool, err error) {
	if m.ChatID == "" || m.Sender == "" || m.SentAt <= 0 {
		return false, errors.New("a message needs a chat, a sender and a time")
	}
	if m.At == 0 {
		m.At = m.SentAt
	}
	expiresIn, expiresAt := s.expiry(m)
	if expiresAt != nil && *expiresAt <= s.nowMS() {
		return false, nil
	}
	if m.Deleted {
		// A tombstone keeps nothing that has to disappear.
		expiresIn, expiresAt = nil, nil
	}
	err = s.Txn(ctx, func(ctx context.Context) error {
		if err := s.EnsureChat(ctx, m.ChatID, m.Group); err != nil {
			return err
		}
		target := m.SentAt
		var editedAt *int64
		if m.EditedAt > 0 {
			target, editedAt = m.EditedAt, &m.EditedAt
		}
		var row int64
		// The time may already name a message under another id: an edit's own
		// time, delivered twice.
		err := s.db.QueryRow(ctx, "SELECT message FROM message_times WHERE sender=$1 AND at=$2", m.Sender, m.SentAt).Scan(&row)
		if err == nil {
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		err = s.db.QueryRow(ctx, `
			INSERT INTO messages (id, chat_id, sender, from_me, sent_at, at, target_at, received_at, media_type, text,
				quote_author, quote_at, edited_at, deleted, expires_in_seconds, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
			ON CONFLICT DO NOTHING RETURNING rowid
		`, MessageID(m.Sender, m.SentAt), m.ChatID, m.Sender, m.FromMe, m.SentAt, m.At, target, m.ReceivedAt, m.MediaType, m.Text,
			m.QuoteAuthor, m.QuoteAt, editedAt, m.Deleted, expiresIn, expiresAt).Scan(&row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}
		added = true
		for _, at := range append([]int64{m.SentAt, target}, m.OtherTimes...) {
			if err = s.addTime(ctx, m.Sender, at, row); err != nil {
				return err
			}
		}
		if err = s.addAttachments(ctx, row, m.Attachments); err != nil {
			return err
		}
		for _, r := range m.Reactions {
			if err = s.putReaction(ctx, row, r); err != nil {
				return err
			}
		}
		return nil
	})
	return added && err == nil, err
}

func (s *Store) addTime(ctx context.Context, sender string, at, row int64) error {
	_, err := s.db.Exec(ctx, "INSERT INTO message_times (sender, at, message) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", sender, at, row)
	return err
}

func (s *Store) addAttachments(ctx context.Context, row int64, atts []Attachment) error {
	for i, a := range atts {
		if a.State == "" {
			a.State = AttPending
		}
		if a.CDNID > math.MaxInt64 {
			// SQLite's integers are signed; such an id is not one Signal gives.
			a.State, a.CDNID = AttGone, 0
		}
		_, err := s.db.Exec(ctx, `
			INSERT INTO attachments (message, idx, long_text, content_type, file_name, size, width, height, flags,
				cdn_id, cdn_key, cdn_number, key, digest, plaintext_hash, state, blob)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		`, row, i, a.LongText, a.ContentType, a.FileName, a.Size, a.Width, a.Height, a.Flags,
			a.CDNID, a.CDNKey, a.CDNNumber, a.Key, a.Digest, a.PlaintextHash, a.State, a.Blob)
		if err != nil {
			return err
		}
	}
	return nil
}

// Ref is a stored message something points at.
type Ref struct {
	Row       int64
	ID        string
	ChatID    string
	Sender    string
	FromMe    bool
	SentAt    int64
	TargetAt  int64
	Text      string
	MediaType string
	QuoteBy   string
	QuoteAt   int64
}

// Find looks a message up by its sender and any time it went by. It never
// finds an expired or deleted one.
func (s *Store) Find(ctx context.Context, sender string, at int64) (*Ref, error) {
	return s.findWhere(ctx, "t.sender=$2 AND t.at=$3", sender, at)
}

// FindInChat looks a message up in a chat by any time it went by, whoever
// sent it. A time two people share there is refused as unclear.
func (s *Store) FindInChat(ctx context.Context, chat *Chat, at int64) (*Ref, error) {
	var found *Ref
	for _, id := range chat.IDs {
		rows, err := s.db.Query(ctx, refQuery+"t.at=$2 AND m.chat_id=$3", s.nowMS(), at, id)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			r, err := scanRef(rows)
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			if found != nil && found.Row != r.Row {
				_ = rows.Close()
				return nil, fmt.Errorf("two messages in this chat were sent at %d", at)
			}
			found = r
		}
		if err = rows.Close(); err != nil {
			return nil, err
		} else if err = rows.Err(); err != nil {
			return nil, err
		}
	}
	if found == nil {
		return nil, fmt.Errorf("%w: no message sent at %d in this chat", ErrNotFound, at)
	}
	return found, nil
}

const refQuery = `
	SELECT m.rowid, m.id, m.chat_id, m.sender, m.from_me, m.sent_at, m.target_at, m.text, m.media_type, m.quote_author, m.quote_at
	FROM message_times t INNER JOIN messages m ON m.rowid=t.message
	WHERE m.deleted=0 AND (m.expires_at IS NULL OR m.expires_at>$1) AND `

func scanRef(row interface{ Scan(...any) error }) (*Ref, error) {
	var r Ref
	err := row.Scan(&r.Row, &r.ID, &r.ChatID, &r.Sender, &r.FromMe, &r.SentAt, &r.TargetAt, &r.Text, &r.MediaType, &r.QuoteBy, &r.QuoteAt)
	return &r, err
}

func (s *Store) findWhere(ctx context.Context, where string, args ...any) (*Ref, error) {
	r, err := scanRef(s.db.QueryRow(ctx, refQuery+where, append([]any{s.nowMS()}, args...)...))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	return r, nil
}

// removing notes that a removal was committed, for the next sweep to empty
// the log of what it removed.
func (s *Store) removing(err error) error {
	if err == nil {
		s.Unsettle()
	}
	return err
}

// EditMessage replaces a message's words with its sender's newer ones. The
// timer stays the first version's. An edit older than one already applied is
// kept only as another time the message goes by.
func (s *Store) EditMessage(ctx context.Context, sender string, targetAt, editedAt int64, text string, atts []Attachment) error {
	return s.removing(s.Txn(ctx, func(ctx context.Context) error {
		ref, err := s.Find(ctx, sender, targetAt)
		if err != nil {
			return err
		}
		if err = s.addTime(ctx, sender, editedAt, ref.Row); err != nil {
			return err
		}
		if editedAt <= ref.TargetAt {
			return nil
		}
		if _, err = s.db.Exec(ctx, "UPDATE messages SET text=$2, target_at=$3, edited_at=$3 WHERE rowid=$1", ref.Row, text, editedAt); err != nil {
			return err
		}
		// An edit carries the whole message: the files it names are the ones
		// it has now. The same file again keeps its cached copy.
		old, err := s.attachments(ctx, ref.Row)
		if err != nil {
			return err
		}
		for i := range atts {
			for _, o := range old {
				if o.CDNKey == atts[i].CDNKey && o.CDNID == atts[i].CDNID && o.State == AttCached {
					atts[i].State, atts[i].Blob = o.State, o.Blob
				}
			}
		}
		if _, err = s.db.Exec(ctx, "DELETE FROM attachments WHERE message=$1", ref.Row); err != nil {
			return err
		}
		return s.addAttachments(ctx, ref.Row, atts)
	}))
}

// RemoteDelete blanks a message its sender (or a group's admin) deleted for
// everyone. A tombstone stays so a later copy does not bring it back.
func (s *Store) RemoteDelete(ctx context.Context, sender string, targetAt int64) error {
	return s.removing(s.Txn(ctx, func(ctx context.Context) error {
		ref, err := s.Find(ctx, sender, targetAt)
		if err != nil {
			return err
		}
		for _, q := range []string{
			"DELETE FROM attachments WHERE message=$1",
			"DELETE FROM reactions WHERE message=$1",
			`UPDATE messages SET deleted=1, text='', media_type='', quote_author='', quote_at=0,
				expires_in_seconds=NULL, expires_at=NULL WHERE rowid=$1`,
		} {
			if _, err = s.db.Exec(ctx, q, ref.Row); err != nil {
				return err
			}
		}
		return nil
	}))
}

// RemoveMessage forgets a message the member deleted for themselves.
func (s *Store) RemoveMessage(ctx context.Context, sender string, at int64) error {
	_, err := s.db.Exec(ctx, "DELETE FROM messages WHERE rowid=(SELECT message FROM message_times WHERE sender=$1 AND at=$2)", sender, at)
	return s.removing(err)
}

// RemoveChat forgets a chat's messages up to a time, and the chat itself
// when none is left.
func (s *Store) RemoveChat(ctx context.Context, chatID string, upTo int64) error {
	return s.removing(s.Txn(ctx, func(ctx context.Context) error {
		if _, err := s.db.Exec(ctx, "DELETE FROM messages WHERE chat_id=$1 AND sent_at<=$2", chatID, upTo); err != nil {
			return err
		}
		_, err := s.db.Exec(ctx, "DELETE FROM chats WHERE chat_id=$1 AND NOT EXISTS (SELECT 1 FROM messages WHERE chat_id=$1)", chatID)
		return err
	}))
}

func (s *Store) putReaction(ctx context.Context, row int64, r Reaction) error {
	_, err := s.db.Exec(ctx, `
		INSERT INTO reactions (message, sender, emoji, sent_at) VALUES ($1, $2, $3, $4)
		ON CONFLICT (message, sender) DO UPDATE SET emoji=excluded.emoji, sent_at=excluded.sent_at WHERE excluded.sent_at>=reactions.sent_at
	`, row, r.Sender, r.Emoji, r.SentAt)
	return err
}

// React sets or takes back one person's reaction to a message.
func (s *Store) React(ctx context.Context, author string, targetAt int64, r Reaction, remove bool) error {
	return s.Txn(ctx, func(ctx context.Context) error {
		ref, err := s.Find(ctx, author, targetAt)
		if err != nil {
			return err
		}
		if remove {
			_, err = s.db.Exec(ctx, "DELETE FROM reactions WHERE message=$1 AND sender=$2 AND sent_at<=$3", ref.Row, r.Sender, r.SentAt)
			return err
		}
		return s.putReaction(ctx, ref.Row, r)
	})
}

// RemoveAttachment forgets one file of a message, known by the hash of its
// encrypted or its plain content.
func (s *Store) RemoveAttachment(ctx context.Context, sender string, at int64, digest, plaintextHash []byte) error {
	_, err := s.db.Exec(ctx, `
		DELETE FROM attachments WHERE message=(SELECT message FROM message_times WHERE sender=$1 AND at=$2)
			AND ((length($3)=32 AND digest=$3) OR (length($4)=32 AND plaintext_hash=$4))
	`, sender, at, digest, plaintextHash)
	return s.removing(err)
}

// MergeKnown moves chats kept under a phone number to accounts since known.
func (s *Store) MergeKnown(ctx context.Context) error {
	pnis, err := s.strings(ctx, `
		SELECT pni FROM contacts WHERE aci IS NOT NULL AND pni IS NOT NULL AND 'PNI:' || pni IN (SELECT chat_id FROM chats)
	`)
	if err != nil {
		return err
	}
	for _, pni := range pnis {
		c, err := s.contactWhere(ctx, "pni=$1", pni)
		if err != nil {
			return err
		} else if c != nil && c.ACI != "" {
			if err = s.MergeChats(ctx, pni, c.ACI); err != nil {
				return err
			}
		}
	}
	return nil
}

// PutGroup keeps a group as read from Signal, with its timer.
func (s *Store) PutGroup(ctx context.Context, g *Group) error {
	members, err := json.Marshal(g.Members)
	if err != nil {
		return err
	}
	return s.Txn(ctx, func(ctx context.Context) error {
		res, err := s.db.Exec(ctx, `
			INSERT INTO groups (group_id, title, description, revision, announcements_only, members, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (group_id) DO UPDATE SET title=excluded.title, description=excluded.description, revision=excluded.revision,
				announcements_only=excluded.announcements_only, members=excluded.members, updated_at=excluded.updated_at
				WHERE excluded.revision>=groups.revision
		`, g.ID, g.Title, g.Description, g.Revision, g.AnnouncementsOnly, string(members), s.nowMS())
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err
		}
		return s.SetExpireTimer(ctx, g.ID, true, g.ExpireTimer, 0)
	})
}

// Group reads one group, nil when it was never fetched.
func (s *Store) Group(ctx context.Context, id string) (*Group, error) {
	groups, err := s.groupsWhere(ctx, "WHERE g.group_id=$1", id)
	if err != nil || len(groups) == 0 {
		return nil, err
	}
	return groups[0], nil
}

// Groups lists the groups, by title.
func (s *Store) Groups(ctx context.Context) ([]*Group, error) {
	return s.groupsWhere(ctx, "ORDER BY g.title COLLATE NOCASE, g.group_id")
}

func (s *Store) groupsWhere(ctx context.Context, tail string, args ...any) ([]*Group, error) {
	rows, err := s.db.Query(ctx, `
		SELECT g.group_id, g.title, g.description, g.revision, g.announcements_only, g.members, COALESCE(c.expire_timer, 0)
		FROM groups g LEFT JOIN chats c ON c.chat_id=g.group_id `+tail, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []*Group{}
	for rows.Next() {
		var g Group
		var members string
		if err = rows.Scan(&g.ID, &g.Title, &g.Description, &g.Revision, &g.AnnouncementsOnly, &members, &g.ExpireTimer); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(members), &g.Members); err != nil {
			return nil, err
		}
		out = append(out, &g)
	}
	return out, rows.Err()
}

// UnreadGroups lists the groups the account is in that were never fetched.
func (s *Store) UnreadGroups(ctx context.Context) ([]string, error) {
	return s.strings(ctx, `
		SELECT group_identifier FROM signalmeow_groups
		WHERE group_identifier NOT IN (SELECT group_id FROM groups)
	`)
}

func (s *Store) strings(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var v string
		if err = rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// rfc3339 writes a stored time: UTC, to the millisecond Signal keeps.
func rfc3339(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z") }
