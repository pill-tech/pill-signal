package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"
)

// ErrNotFound: nothing in the store matches what was asked for.
var ErrNotFound = errors.New("not found")

// PNIPrefix starts the id of a person known by phone number alone.
const PNIPrefix = "PNI:"

// Contact is one person, under every identity Signal has for them. Any of
// phone and username may be empty: an account needs neither to be shared.
type Contact struct {
	ACI      string `json:"aci,omitempty"`
	PNI      string `json:"pni,omitempty"`
	Phone    string `json:"phone,omitempty"`
	Username string `json:"username,omitempty"`
	Name     string `json:"name"`
	Blocked  bool   `json:"blocked,omitempty"`
}

// ID is the contact's chat id.
func (c *Contact) ID() string {
	if c.ACI != "" {
		return c.ACI
	}
	return PNIPrefix + c.PNI
}

const contactColumns = `COALESCE(aci, ''), COALESCE(pni, ''), phone, username, name, blocked`

func scanContact(row interface{ Scan(...any) error }) (*Contact, error) {
	var c Contact
	err := row.Scan(&c.ACI, &c.PNI, &c.Phone, &c.Username, &c.Name, &c.Blocked)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return &c, nil
}

func (s *Store) contactWhere(ctx context.Context, where string, arg any) (*Contact, error) {
	return scanContact(s.db.QueryRow(ctx, "SELECT "+contactColumns+" FROM contacts WHERE "+where+" LIMIT 1", arg))
}

// Contacts lists everyone the account knows a name, number or username of.
func (s *Store) Contacts(ctx context.Context) ([]*Contact, error) {
	rows, err := s.db.Query(ctx, "SELECT "+contactColumns+" FROM contacts WHERE name <> '' ORDER BY name COLLATE NOCASE, aci, pni")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []*Contact{}
	for rows.Next() {
		c, err := scanContact(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// IdentKind is what an identifier a person typed looks like.
type IdentKind int

const (
	IdentUnknown IdentKind = iota
	IdentACI
	IdentPNI
	IdentPhone
	IdentUsername
	IdentGroup
)

var (
	phoneRe    = regexp.MustCompile(`^\+[1-9][0-9]{6,14}$`)
	phoneTrim  = strings.NewReplacer(" ", "", "-", "", "(", "", ")", "", ".", "")
	usernameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{2,31}\.[0-9]{2,9}$`)
	allDigits  = regexp.MustCompile(`^[0-9]+$`)
)

// ParseIdent reads an identifier: an ACI, PNI:<uuid>, a phone number, an
// @username or a group id. It returns the one spelling the store keeps.
func ParseIdent(in string) (IdentKind, string) {
	in = strings.TrimSpace(in)
	if in == "" {
		return IdentUnknown, ""
	}
	if len(in) == 36 {
		if u, err := uuid.Parse(in); err == nil {
			return IdentACI, u.String()
		}
	}
	if len(in) == len(PNIPrefix)+36 && strings.EqualFold(in[:len(PNIPrefix)], PNIPrefix) {
		if u, err := uuid.Parse(in[len(PNIPrefix):]); err == nil {
			return IdentPNI, u.String()
		}
	}
	if name := strings.TrimPrefix(in, "@"); usernameRe.MatchString(name) {
		return IdentUsername, name
	}
	phone := phoneTrim.Replace(in)
	if rest, ok := strings.CutPrefix(phone, "00"); ok {
		phone = "+" + rest
	} else if allDigits.MatchString(phone) {
		phone = "+" + phone
	}
	if phoneRe.MatchString(phone) {
		return IdentPhone, phone
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.RawURLEncoding} {
		if raw, err := enc.DecodeString(in); err == nil && len(raw) == 32 {
			return IdentGroup, base64.StdEncoding.EncodeToString(raw)
		}
	}
	return IdentUnknown, in
}

// Chat names a conversation. IDs holds every id its messages may be kept
// under: a person first written to by number has some under their PNI.
type Chat struct {
	ID      string
	IDs     []string
	Group   bool
	Contact *Contact
}

func directChat(c *Contact) *Chat {
	chat := &Chat{ID: c.ID(), IDs: []string{c.ID()}, Contact: c}
	if c.ACI != "" && c.PNI != "" {
		chat.IDs = append(chat.IDs, PNIPrefix+c.PNI)
	}
	return chat
}

// ResolveContact finds a person by any identity, ErrNotFound when the store
// knows none such.
func (s *Store) ResolveContact(ctx context.Context, in string) (*Contact, error) {
	kind, value := ParseIdent(in)
	var c *Contact
	var err error
	switch kind {
	case IdentACI:
		// A bare UUID may be a PNI someone copied without its prefix.
		if c, err = s.contactWhere(ctx, "aci=$1", value); err == nil && c == nil {
			c, err = s.contactWhere(ctx, "pni=$1", value)
		}
	case IdentPNI:
		c, err = s.contactWhere(ctx, "pni=$1", value)
	case IdentPhone:
		// Where a number moved between accounts, the one with an ACI is current.
		c, err = s.contactWhere(ctx, "phone=$1 ORDER BY aci IS NULL", value)
	case IdentUsername:
		c, err = s.contactWhere(ctx, "username=$1 COLLATE NOCASE", value)
	default:
		return nil, fmt.Errorf("%q is not an ACI, phone number or @username", in)
	}
	if err != nil {
		return nil, err
	} else if c == nil {
		return nil, fmt.Errorf("%w: no contact %s", ErrNotFound, in)
	}
	return c, nil
}

// ResolveChat finds a conversation by a person's identity or a group's id.
// An ACI, PNI or group the store has no contact for is still taken as it is.
func (s *Store) ResolveChat(ctx context.Context, in string) (*Chat, error) {
	kind, value := ParseIdent(in)
	switch kind {
	case IdentGroup:
		return &Chat{ID: value, IDs: []string{value}, Group: true}, nil
	case IdentUnknown:
		return nil, fmt.Errorf("%q is not an ACI, phone number, @username or group id", in)
	}
	c, err := s.ResolveContact(ctx, in)
	if errors.Is(err, ErrNotFound) {
		switch kind {
		case IdentACI:
			return directChat(&Contact{ACI: value}), nil
		case IdentPNI:
			return directChat(&Contact{PNI: value}), nil
		}
	}
	if err != nil {
		return nil, err
	}
	return directChat(c), nil
}

// SetUsername keeps a person's username, or forgets it when empty.
func (s *Store) SetUsername(ctx context.Context, aci, username string) error {
	if username == "" {
		_, err := s.db.Exec(ctx, "DELETE FROM usernames WHERE aci=$1", aci)
		return err
	}
	// A username is one account's at a time: whoever had it before let it go.
	if _, err := s.db.Exec(ctx, "DELETE FROM usernames WHERE username=$1 COLLATE NOCASE AND aci<>$2", username, aci); err != nil {
		return err
	}
	_, err := s.db.Exec(ctx, "INSERT INTO usernames (aci, username) VALUES ($1, $2) ON CONFLICT (aci) DO UPDATE SET username=excluded.username", aci, username)
	return err
}

// NameOf is what to call an account: "" when nothing is known.
func (s *Store) NameOf(ctx context.Context, aci string) (string, error) {
	c, err := s.contactWhere(ctx, "aci=$1", aci)
	if err != nil || c == nil {
		return "", err
	}
	return c.Name, nil
}

// MergeChats moves what was kept under a phone-number identity to the
// account it turned out to be.
func (s *Store) MergeChats(ctx context.Context, pni, aci string) error {
	from := PNIPrefix + pni
	return s.Txn(ctx, func(ctx context.Context) error {
		for _, q := range []string{
			`INSERT INTO chats (chat_id, kind, archived, expire_timer, expire_timer_version)
				SELECT $2, kind, archived, expire_timer, expire_timer_version FROM chats WHERE chat_id=$1
				ON CONFLICT (chat_id) DO UPDATE SET expire_timer=excluded.expire_timer, expire_timer_version=excluded.expire_timer_version
				WHERE excluded.expire_timer_version > chats.expire_timer_version`,
			`UPDATE messages SET chat_id=$2 WHERE chat_id=$1`,
			`DELETE FROM chats WHERE chat_id=$1 AND $2<>''`,
		} {
			if _, err := s.db.Exec(ctx, q, from, aci); err != nil {
				return err
			}
		}
		return nil
	})
}

// GroupMember is one member of a group.
type GroupMember struct {
	ACI   string `json:"aci"`
	Name  string `json:"name,omitempty"`
	Admin bool   `json:"admin"`
}

// Group is a group as last read from Signal.
type Group struct {
	ID                string        `json:"group_id"`
	Title             string        `json:"title"`
	Description       string        `json:"description,omitempty"`
	Revision          uint32        `json:"revision"`
	AnnouncementsOnly bool          `json:"announcements_only,omitempty"`
	ExpireTimer       uint32        `json:"expire_timer_seconds"`
	Members           []GroupMember `json:"members"`
}

// Admin says whether an account administers the group.
func (g *Group) Admin(aci string) bool {
	for _, m := range g.Members {
		if m.ACI == aci {
			return m.Admin
		}
	}
	return false
}
