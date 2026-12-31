package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
)

// Kinds of Change.
const (
	ChangeEdit   = "edit"
	ChangeDelete = "delete"
	ChangeReact  = "react"
	// The next three are what the member removed for themselves elsewhere.
	ChangeForget     = "forget"
	ChangeForgetFile = "forget_file"
	ChangeForgetChat = "forget_chat"
)

// Change is something that happened to a message sent before.
//
// The phone packs its history when the device is linked, and it can take an
// hour to come. A change in that time is to a message this store may not have
// yet, and that comes with the history as it was before. So until the history
// is in, changes are kept as well as made, and made again when it is.
type Change struct {
	Kind string `json:"kind"`
	// Author and At name the message. For a chat, At is up to when its
	// messages go.
	Author string `json:"author,omitempty"`
	At     int64  `json:"at"`
	// Chat is where the change was made. If set, the message must be there.
	Chat string `json:"chat,omitempty"`

	// Of an edit. ExpiresIn is the message's timer: the new words go with it.
	EditedAt    int64        `json:"edited_at,omitempty"`
	Text        string       `json:"text,omitempty"`
	Attachments []Attachment `json:"attachments,omitempty"`
	ExpiresIn   uint32       `json:"expires_in,omitempty"`

	// Of a reaction.
	Reaction Reaction `json:"reaction,omitzero"`
	Remove   bool     `json:"remove,omitempty"`

	// Of a file.
	Digest        []byte `json:"digest,omitempty"`
	PlaintextHash []byte `json:"plaintext_hash,omitempty"`
}

// Apply makes a change, and keeps it if the history that is still to come may
// hold its message. A change to a message nobody knows is passed over.
func (s *Store) Apply(ctx context.Context, c *Change) error {
	return s.removing(s.Txn(ctx, func(ctx context.Context) error {
		// One transaction: the history cannot come in between looking for the
		// message and keeping the change.
		settled, err := s.change(ctx, c)
		if err != nil || settled {
			return err
		}
		if pending, err := s.HistoryPending(ctx); err != nil || !pending {
			return err
		}
		raw, err := json.Marshal(c)
		if err != nil {
			return err
		}
		var expiresAt *int64
		if c.ExpiresIn > 0 {
			at := min(c.At, s.nowMS()) + int64(c.ExpiresIn)*1000
			expiresAt = &at
		}
		_, err = s.db.Exec(ctx, "INSERT INTO held_changes (change, expires_at) VALUES ($1, $2)", string(raw), expiresAt)
		return err
	}))
}

// change makes a change once. settled: it is in the store for good, and a
// later copy of the message cannot undo it.
func (s *Store) change(ctx context.Context, c *Change) (settled bool, err error) {
	switch c.Kind {
	case ChangeForget:
		return false, s.RemoveMessage(ctx, c.Author, c.At)
	case ChangeForgetFile:
		return false, s.RemoveAttachment(ctx, c.Author, c.At, c.Digest, c.PlaintextHash)
	case ChangeForgetChat:
		// Looked up now: with the history comes who is behind a number.
		chat, err := s.ResolveChat(ctx, c.Chat)
		if err != nil {
			return false, err
		}
		for _, id := range chat.IDs {
			if err = s.RemoveChat(ctx, id, c.At); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	ref, err := s.Find(ctx, c.Author, c.At)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if c.Chat != "" {
		chat, err := s.ResolveChat(ctx, c.Chat)
		if err != nil {
			return false, err
		} else if !slices.Contains(chat.IDs, ref.ChatID) {
			// Someone who knows of a message elsewhere has no say in it here.
			return true, nil
		}
	}
	switch c.Kind {
	case ChangeEdit:
		err = s.EditMessage(ctx, c.Author, c.At, c.EditedAt, c.Text, c.Attachments)
	case ChangeDelete:
		err = s.RemoteDelete(ctx, c.Author, c.At)
	case ChangeReact:
		err = s.React(ctx, c.Author, c.At, c.Reaction, c.Remove)
	}
	return err == nil, err
}

// HistoryPending says whether the phone's history is still to come.
func (s *Store) HistoryPending(ctx context.Context) (bool, error) {
	state, err := s.Meta(ctx, MetaHistory)
	return state == HistoryPending, err
}

// ApplyHeld makes the changes kept while the history was on its way, in the
// order they came. It is called in the transaction that brings the history.
func (s *Store) ApplyHeld(ctx context.Context) error {
	held, err := s.strings(ctx, "SELECT change FROM held_changes WHERE expires_at IS NULL OR expires_at>$1 ORDER BY id", s.nowMS())
	if err != nil {
		return err
	}
	for _, raw := range held {
		var c Change
		if err = json.Unmarshal([]byte(raw), &c); err != nil {
			return err
		}
		if _, err = s.change(ctx, &c); err != nil {
			return err
		}
	}
	return s.DropHeld(ctx)
}

// DropHeld forgets the changes kept for a history that will not come.
func (s *Store) DropHeld(ctx context.Context) error {
	_, err := s.db.Exec(ctx, "DELETE FROM held_changes")
	return s.removing(err)
}
