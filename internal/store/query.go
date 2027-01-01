package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// visible is what every read adds: a message past its time is never
// returned, even if no sync has run to remove it. $1 is now.
const visible = "m.deleted=0 AND (m.expires_at IS NULL OR m.expires_at>$1)"

// Message is a message as commands print it.
type Message struct {
	ID       string `json:"id"`
	ChatID   string `json:"chat_id"`
	ChatName string `json:"chat_name"`
	ChatKind string `json:"chat_kind"`
	// Sender is the ACI of who sent it.
	Sender      string           `json:"sender"`
	SenderName  string           `json:"sender_name"`
	IsFromMe    bool             `json:"is_from_me"`
	Text        *string          `json:"text"`
	MediaType   string           `json:"media_type,omitempty"`
	Attachments []AttachmentInfo `json:"attachments,omitempty"`
	Reactions   []ReactionInfo   `json:"reactions,omitempty"`
	ReplyTo     *ReplyTo         `json:"reply_to,omitempty"`
	// Timestamp is the message's own time, which edit, react, delete and a
	// reply name it by. CreatedAt is when it was sent.
	Timestamp        int64  `json:"timestamp"`
	CreatedAt        string `json:"created_at"`
	EditedAt         string `json:"edited_at,omitempty"`
	ExpiresInSeconds *int64 `json:"expires_in_seconds,omitempty"`
	ExpiresAt        string `json:"expires_at,omitempty"`

	row, at int64
}

// AttachmentInfo describes a message's file.
type AttachmentInfo struct {
	Index       int    `json:"index"`
	ContentType string `json:"content_type"`
	FileName    string `json:"file_name,omitempty"`
	Size        uint32 `json:"size"`
	Width       uint32 `json:"width,omitempty"`
	Height      uint32 `json:"height,omitempty"`
	// Available: it is cached here or still on Signal's servers.
	Available bool `json:"available"`
}

// ReactionInfo is a reaction to a message.
type ReactionInfo struct {
	Sender     string `json:"sender"`
	SenderName string `json:"sender_name"`
	Emoji      string `json:"emoji"`
}

// ReplyTo names the message another one answers.
type ReplyTo struct {
	ID        string `json:"id"`
	Sender    string `json:"sender"`
	Timestamp int64  `json:"timestamp"`
}

const messageColumns = `m.rowid, m.id, m.chat_id, m.sender, m.from_me, m.text, m.media_type, m.quote_author, m.quote_at,
	m.target_at, m.at, m.edited_at, m.expires_in_seconds, m.expires_at, COALESCE(c.kind, 'direct')`

const messageFrom = " FROM messages m LEFT JOIN chats c ON c.chat_id=m.chat_id "

// ListOptions narrows a listing of messages.
type ListOptions struct {
	Chat *Chat
	// After and Before bound the time sent, both left out themselves; 0 is
	// no bound.
	After, Before int64
	Asc           bool
	Limit         int
}

// Page is one page of messages.
type Page struct {
	Messages []*Message `json:"messages"`
	HasMore  bool       `json:"has_more"`
	// NextAfter (oldest first) or NextBefore (newest first) reads on.
	NextAfter  string `json:"next_after,omitempty"`
	NextBefore string `json:"next_before,omitempty"`
}

type args struct{ list []any }

func (a *args) add(v any) string {
	a.list = append(a.list, v)
	return fmt.Sprintf("$%d", len(a.list))
}

func (a *args) chat(chat *Chat) string {
	if chat == nil {
		return ""
	}
	in := make([]string, len(chat.IDs))
	for i, id := range chat.IDs {
		in[i] = a.add(id)
	}
	return " AND m.chat_id IN (" + strings.Join(in, ", ") + ")"
}

// List reads messages by when they were sent. A page never ends between two
// messages of one time, so reading on from its last time misses none; it may
// for that be longer than the limit.
func (s *Store) List(ctx context.Context, opt ListOptions) (*Page, error) {
	a := &args{list: []any{s.nowMS()}}
	bounded := visible + a.chat(opt.Chat)
	if opt.After > 0 {
		bounded += " AND m.at>" + a.add(opt.After)
	}
	if opt.Before > 0 {
		bounded += " AND m.at<" + a.add(opt.Before)
	}
	dir := "DESC"
	if opt.Asc {
		dir = "ASC"
	}
	order := " ORDER BY m.at " + dir + ", m.rowid " + dir
	msgs, err := s.messages(ctx, "SELECT "+messageColumns+messageFrom+"WHERE "+bounded+order+" LIMIT "+a.add(opt.Limit+1), a.list...)
	if err != nil {
		return nil, err
	}
	page := &Page{Messages: msgs}
	if len(msgs) <= opt.Limit {
		return page, s.fill(ctx, page.Messages)
	}
	last := msgs[opt.Limit-1].at
	msgs = msgs[:opt.Limit]
	b := &args{list: []any{s.nowMS()}}
	same := visible + b.chat(opt.Chat) + " AND m.at=" + b.add(last)
	ties, err := s.messages(ctx, "SELECT "+messageColumns+messageFrom+"WHERE "+same+order, b.list...)
	if err != nil {
		return nil, err
	}
	for len(msgs) > 0 && msgs[len(msgs)-1].at == last {
		msgs = msgs[:len(msgs)-1]
	}
	page.Messages = append(msgs, ties...)
	c := &args{list: []any{s.nowMS()}}
	beyond := visible + c.chat(opt.Chat)
	if opt.Asc {
		beyond += " AND m.at>" + c.add(last)
		if opt.Before > 0 {
			beyond += " AND m.at<" + c.add(opt.Before)
		}
	} else {
		beyond += " AND m.at<" + c.add(last)
		if opt.After > 0 {
			beyond += " AND m.at>" + c.add(opt.After)
		}
	}
	if err = s.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM messages m WHERE "+beyond+")", c.list...).Scan(&page.HasMore); err != nil {
		return nil, err
	}
	if page.HasMore && opt.Asc {
		page.NextAfter = rfc3339(last)
	} else if page.HasMore {
		page.NextBefore = rfc3339(last)
	}
	return page, s.fill(ctx, page.Messages)
}

// ftsQuery turns what a person typed into an FTS5 query: every word must be
// there, each matching from its start, or anywhere for the scripts spaced takes
// apart. Nothing typed is read as FTS5 syntax.
func (s *Store) ftsQuery(in string) string {
	var out []string
	for _, word := range strings.Fields(strings.ReplaceAll(in, "\x00", " ")) {
		if s.version > 1 {
			word = spaced(word)
		}
		out = append(out, `"`+strings.ReplaceAll(word, `"`, `""`)+`"*`)
	}
	return strings.Join(out, " ")
}

// Search finds messages by their words, newest first.
func (s *Store) Search(ctx context.Context, query string, chat *Chat, limit int) ([]*Message, error) {
	match := s.ftsQuery(query)
	if match == "" {
		return nil, errors.New("nothing to search for")
	}
	a := &args{list: []any{s.nowMS()}}
	q := "SELECT " + messageColumns + " FROM messages_fts f INNER JOIN messages m ON m.rowid=f.rowid LEFT JOIN chats c ON c.chat_id=m.chat_id " +
		"WHERE f.messages_fts MATCH " + a.add(match) + " AND " + visible + a.chat(chat) +
		" ORDER BY m.at DESC LIMIT " + a.add(limit)
	msgs, err := s.messages(ctx, q, a.list...)
	if err != nil {
		return nil, err
	}
	return msgs, s.fill(ctx, msgs)
}

func (s *Store) messages(ctx context.Context, query string, params ...any) ([]*Message, error) {
	rows, err := s.db.Query(ctx, query, params...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []*Message{}
	for rows.Next() {
		var m Message
		var text, quoteBy string
		var quoteAt int64
		var editedAt, expiresIn, expiresAt sql.NullInt64
		if err = rows.Scan(&m.row, &m.ID, &m.ChatID, &m.Sender, &m.IsFromMe, &text, &m.MediaType, &quoteBy, &quoteAt,
			&m.Timestamp, &m.at, &editedAt, &expiresIn, &expiresAt, &m.ChatKind); err != nil {
			return nil, err
		}
		if text != "" {
			m.Text = &text
		}
		m.CreatedAt = rfc3339(m.at)
		if quoteAt != 0 {
			m.ReplyTo = &ReplyTo{ID: MessageID(quoteBy, quoteAt), Sender: quoteBy, Timestamp: quoteAt}
		}
		if editedAt.Valid {
			m.EditedAt = rfc3339(editedAt.Int64)
		}
		if expiresAt.Valid {
			m.ExpiresInSeconds = &expiresIn.Int64
			m.ExpiresAt = rfc3339(expiresAt.Int64)
		}
		out = append(out, &m)
	}
	return out, rows.Err()
}

// names looks up what to call accounts and chats, each once.
type names struct {
	s     *Store
	self  string
	known map[string]string
}

func (s *Store) names(ctx context.Context) (*names, error) {
	n := &names{s: s, known: map[string]string{}}
	acc, err := s.Account(ctx)
	if err != nil {
		return nil, err
	} else if acc != nil {
		n.self = acc.ACI
	}
	return n, nil
}

func (n *names) person(ctx context.Context, id string) (string, error) {
	if name, ok := n.known[id]; ok {
		return name, nil
	}
	var c *Contact
	var err error
	if pni, ok := strings.CutPrefix(id, PNIPrefix); ok {
		c, err = n.s.contactWhere(ctx, "pni=$1", pni)
	} else {
		c, err = n.s.contactWhere(ctx, "aci=$1", id)
	}
	if err != nil {
		return "", err
	}
	name := ""
	if c != nil {
		name = c.Name
	}
	n.known[id] = name
	return name, nil
}

func (n *names) chat(ctx context.Context, id, kind string) (string, error) {
	if kind != "group" {
		if id == n.self {
			return "Note to Self", nil
		}
		return n.person(ctx, id)
	}
	if name, ok := n.known[id]; ok {
		return name, nil
	}
	var title string
	err := n.s.db.QueryRow(ctx, "SELECT title FROM groups WHERE group_id=$1", id).Scan(&title)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	n.known[id] = title
	return title, nil
}

// fill adds names, files and reactions to messages read.
func (s *Store) fill(ctx context.Context, msgs []*Message) error {
	if len(msgs) == 0 {
		return nil
	}
	n, err := s.names(ctx)
	if err != nil {
		return err
	}
	for _, m := range msgs {
		if m.ChatName, err = n.chat(ctx, m.ChatID, m.ChatKind); err != nil {
			return err
		}
		if m.SenderName, err = n.person(ctx, m.Sender); err != nil {
			return err
		}
		atts, err := s.attachments(ctx, m.row)
		if err != nil {
			return err
		}
		for _, a := range atts {
			if !a.LongText {
				m.Attachments = append(m.Attachments, AttachmentInfo{
					Index: a.Index, ContentType: a.ContentType, FileName: a.FileName, Size: a.Size,
					Width: a.Width, Height: a.Height, Available: a.State != AttGone,
				})
			}
		}
		if err = s.fillReactions(ctx, n, m); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) fillReactions(ctx context.Context, n *names, m *Message) error {
	rows, err := s.db.Query(ctx, "SELECT sender, emoji FROM reactions WHERE message=$1 ORDER BY sent_at", m.row)
	if err != nil {
		return err
	}
	for rows.Next() {
		var r ReactionInfo
		if err = rows.Scan(&r.Sender, &r.Emoji); err != nil {
			_ = rows.Close()
			return err
		}
		m.Reactions = append(m.Reactions, r)
	}
	if err = rows.Close(); err != nil {
		return err
	} else if err = rows.Err(); err != nil {
		return err
	}
	for i := range m.Reactions {
		if m.Reactions[i].SenderName, err = n.person(ctx, m.Reactions[i].Sender); err != nil {
			return err
		}
	}
	return nil
}

// ChatInfo is a chat as commands print it.
type ChatInfo struct {
	ID          string   `json:"chat_id"`
	Kind        string   `json:"kind"`
	Name        string   `json:"name"`
	Phone       string   `json:"phone,omitempty"`
	Username    string   `json:"username,omitempty"`
	Archived    bool     `json:"archived,omitempty"`
	ExpireTimer uint32   `json:"expire_timer_seconds"`
	LastAt      string   `json:"last_message_at"`
	Last        *Message `json:"last_message"`
}

// Chats lists chats with a message to show, the latest first.
func (s *Store) Chats(ctx context.Context, limit int) ([]*ChatInfo, error) {
	rows, err := s.db.Query(ctx, `
		SELECT l.chat_id, l.kind, l.archived, l.expire_timer, l.last FROM (
			SELECT c.chat_id, c.kind, c.archived, c.expire_timer, (
				SELECT m.rowid FROM messages m WHERE m.chat_id=c.chat_id AND `+visible+` ORDER BY m.at DESC, m.rowid DESC LIMIT 1
			) AS last FROM chats c
		) l INNER JOIN messages lm ON lm.rowid=l.last ORDER BY lm.at DESC LIMIT $2
	`, s.nowMS(), limit)
	if err != nil {
		return nil, err
	}
	out := []*ChatInfo{}
	var last []int64
	for rows.Next() {
		var c ChatInfo
		var row int64
		if err = rows.Scan(&c.ID, &c.Kind, &c.Archived, &c.ExpireTimer, &row); err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, &c)
		last = append(last, row)
	}
	if err = rows.Close(); err != nil {
		return nil, err
	} else if err = rows.Err(); err != nil {
		return nil, err
	}
	n, err := s.names(ctx)
	if err != nil {
		return nil, err
	}
	kept := out[:0]
	for i, c := range out {
		msgs, err := s.messages(ctx, "SELECT "+messageColumns+messageFrom+"WHERE "+visible+" AND m.rowid=$2", s.nowMS(), last[i])
		if err != nil {
			return nil, err
		} else if len(msgs) == 0 {
			// It expired between the two reads.
			continue
		}
		if err = s.fill(ctx, msgs); err != nil {
			return nil, err
		}
		c.Last, c.LastAt = msgs[0], msgs[0].CreatedAt
		if c.Name, err = n.chat(ctx, c.ID, c.Kind); err != nil {
			return nil, err
		}
		if c.Kind == "direct" {
			if contact, err := s.ResolveContact(ctx, c.ID); err == nil {
				c.Phone, c.Username = contact.Phone, contact.Username
			} else if !errors.Is(err, ErrNotFound) {
				return nil, err
			}
		}
		kept = append(kept, c)
	}
	return kept, nil
}
