package signal

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"

	"github.com/pill-tech/pill-signal/internal/store"
)

// longTextType is the type of the attachment that holds a long message whole.
const longTextType = "text/x-signal-plain"

// clockSlack is how far a sender's clock may stray from Signal's servers'
// before their time is not used to order the message.
const clockSlack = 5 * time.Minute

// orderAt is the time to order a message by: the sender's, unless it strays
// from the server's. Otherwise one message dated years ahead would sit atop
// every list, and move a reader's cursor past everything after it.
func orderAt(sent, server int64) int64 {
	if server <= 0 {
		return min(sent, time.Now().UnixMilli())
	}
	if d := sent - server; d > clockSlack.Milliseconds() || d < -clockSlack.Milliseconds() {
		return server
	}
	return sent
}

// millis reads a time off the wire: 0 for one that is no time.
func millis(ts uint64) int64 {
	if ts > math.MaxInt64/2 {
		return 0
	}
	return int64(ts)
}

// canonicalChat is the id a direct chat's messages are kept under: the
// account's once a phone number's is known.
func (s *Session) canonicalChat(ctx context.Context, id string) (string, error) {
	if !strings.HasPrefix(id, store.PNIPrefix) {
		return id, nil
	}
	chat, err := s.Store.ResolveChat(ctx, id)
	if err != nil {
		return "", err
	}
	return chat.ID, nil
}

func (s *Session) chatEvent(ctx context.Context, evt *events.ChatEvent) error {
	var dm *signalpb.DataMessage
	var editOf int64
	switch content := evt.Event.(type) {
	case *signalpb.DataMessage:
		dm = content
	case *signalpb.EditMessage:
		dm = content.GetDataMessage()
		if editOf = millis(content.GetTargetSentTimestamp()); editOf == 0 {
			return nil
		}
	default:
		return nil
	}
	if dm == nil || evt.Info.Sender == uuid.Nil {
		return nil
	}
	sender := evt.Info.Sender.String()
	fromMe := sender == s.self
	group := dm.GetGroupV2() != nil
	chatID := evt.Info.ChatID
	if group {
		s.dir.wantGroup(chatID, evt.Info.GroupRevision)
	} else {
		var err error
		if chatID, err = s.canonicalChat(ctx, chatID); err != nil {
			return err
		}
	}
	if !fromMe && s.Client.IsProfileStale(evt.Info.Sender, profileAge) {
		s.dir.wantProfile(evt.Info.Sender)
	}
	sentAt := millis(dm.GetTimestamp())
	if sentAt == 0 {
		return nil
	}
	if editOf != 0 {
		mediaType, text, atts := s.convert(ctx, dm)
		if mediaType == store.MediaViewOnce {
			return nil
		}
		err := s.Store.Apply(ctx, &store.Change{
			Kind: store.ChangeEdit, Author: sender, At: editOf, EditedAt: sentAt, Text: text, Attachments: atts, ExpiresIn: dm.GetExpireTimer(),
		})
		s.wakeMedia()
		return err
	}
	switch {
	case dm.Delete != nil:
		// Named by its own sender alone: no one deletes another's message so.
		return s.Store.Apply(ctx, &store.Change{Kind: store.ChangeDelete, Author: sender, At: millis(dm.Delete.GetTargetSentTimestamp())})
	case dm.AdminDelete != nil:
		return s.adminDelete(ctx, dm.AdminDelete, group, chatID, sender, evt.Info.GroupRevision)
	case dm.Reaction != nil:
		r := dm.Reaction
		author, err := signalmeow.ParseStringOrBinaryUUID(r.GetTargetAuthorAci(), r.GetTargetAuthorAciBinary())
		if err != nil {
			return nil
		}
		return s.Store.Apply(ctx, &store.Change{
			Kind: store.ChangeReact, Chat: chatID, Author: author.String(), At: millis(r.GetTargetSentTimestamp()),
			Reaction: store.Reaction{Sender: sender, Emoji: r.GetEmoji(), SentAt: sentAt}, Remove: r.GetRemove(),
		})
	case dm.GetFlags()&uint32(signalpb.DataMessage_EXPIRATION_TIMER_UPDATE) != 0:
		if group {
			return nil
		}
		return s.Store.SetExpireTimer(ctx, chatID, false, dm.GetExpireTimer(), dm.GetExpireTimerVersion())
	}
	mediaType, text, atts := s.convert(ctx, dm)
	if mediaType == "" && text == "" && len(atts) == 0 {
		// A change to the group, a poll's vote, a profile key: no message.
		return nil
	}
	if !group {
		// Each message to a person says the timer as its sender has it. A
		// group's is part of the group.
		if err := s.Store.SetExpireTimer(ctx, chatID, false, dm.GetExpireTimer(), dm.GetExpireTimerVersion()); err != nil {
			return err
		}
	}
	m := &store.NewMessage{
		ChatID: chatID, Group: group, Sender: sender, FromMe: fromMe,
		SentAt: sentAt, At: orderAt(sentAt, millis(evt.Info.ServerTimestamp)), ReceivedAt: time.Now().UnixMilli(),
		MediaType: mediaType, Text: text, Attachments: atts, ExpiresIn: dm.GetExpireTimer(),
	}
	if q := dm.GetQuote(); q != nil {
		if author, err := signalmeow.ParseStringOrBinaryUUID(q.GetAuthorAci(), q.GetAuthorAciBinary()); err == nil {
			m.QuoteAuthor, m.QuoteAt = author.String(), millis(q.GetId())
		}
	}
	_, err := s.Store.AddMessage(ctx, m)
	if err == nil && len(atts) > 0 {
		s.wakeMedia()
	}
	return err
}

func ignoreMissing(err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	return err
}

// adminDelete lets a group's admin delete another member's message there,
// once this device has seen for itself that they are one.
func (s *Session) adminDelete(ctx context.Context, d *signalpb.DataMessage_AdminDelete, group bool, chatID, sender string, revision uint32) error {
	if !group || len(d.GetTargetAuthorAciBinary()) != 16 {
		return nil
	}
	author, at := uuid.UUID(d.GetTargetAuthorAciBinary()).String(), millis(d.GetTargetSentTimestamp())
	// Asked before the message is looked for: a history that comes in between
	// is then found, or taken for one still to come, and never missed.
	pending, err := s.Store.HistoryPending(ctx)
	if err != nil {
		return err
	}
	ref, err := s.Store.Find(ctx, author, at)
	if errors.Is(err, store.ErrNotFound) {
		if !pending {
			return nil
		}
	} else if err != nil {
		return err
	} else if ref.ChatID != chatID {
		return nil
	}
	g, err := s.Store.Group(ctx, chatID)
	if err != nil {
		return err
	}
	if g == nil || g.Revision < revision || !g.Admin(sender) {
		// Everything else that comes in waits for this.
		fetchCtx, cancel := context.WithTimeout(ctx, fetchWait)
		defer cancel()
		if g, err = s.fetchGroup(fetchCtx, chatID, revision); err != nil {
			s.log.Warn().Err(err).Msg("Ignored an admin's deletion: the group could not be read")
			return nil
		}
	}
	if !g.Admin(sender) {
		return nil
	}
	return s.Store.Apply(ctx, &store.Change{Kind: store.ChangeDelete, Chat: chatID, Author: author, At: at})
}

// convert reads what a message says: its kind, its words and its files.
func (s *Session) convert(ctx context.Context, dm *signalpb.DataMessage) (mediaType, text string, atts []store.Attachment) {
	if dm.GetRequiredProtocolVersion() > uint32(signalpb.DataMessage_CURRENT) {
		return store.MediaUnsupported, "", nil
	}
	if dm.GetIsViewOnce() {
		return store.MediaViewOnce, "", nil
	}
	text = renderMentions(dm.GetBody(), dm.GetBodyRanges(), func(aci string) string {
		name, _ := s.Store.NameOf(ctx, aci)
		return name
	})
	for _, p := range dm.GetAttachments() {
		atts = append(atts, attachment(p))
	}
	switch {
	case dm.Sticker != nil:
		mediaType, text = store.MediaSticker, dm.Sticker.GetEmoji()
		if dm.Sticker.Data != nil {
			atts = []store.Attachment{attachment(dm.Sticker.Data)}
		}
	case len(dm.Contact) > 0:
		mediaType, text = store.MediaContact, contactText(dm.Contact)
	case dm.PollCreate != nil:
		mediaType, text = store.MediaPoll, pollText(dm.PollCreate.GetQuestion(), dm.PollCreate.GetOptions())
	case dm.GetPayment().GetNotification() != nil:
		mediaType, text = store.MediaPayment, dm.GetPayment().GetNotification().GetNote()
	case dm.GiftBadge != nil:
		mediaType = store.MediaGift
	default:
		mediaType = mediaTypeOf(atts)
	}
	return
}

func mediaTypeOf(atts []store.Attachment) string {
	for _, a := range atts {
		if a.LongText {
			continue
		}
		major, _, _ := strings.Cut(a.ContentType, "/")
		switch major {
		case "image", "video", "audio":
			return major
		}
		return store.MediaDocument
	}
	return ""
}

func attachment(p *signalpb.AttachmentPointer) store.Attachment {
	a := store.Attachment{
		LongText: p.GetContentType() == longTextType, ContentType: p.GetContentType(), FileName: p.GetFileName(),
		Size: p.GetSize(), Width: p.GetWidth(), Height: p.GetHeight(), Flags: p.GetFlags(),
		CDNID: p.GetCdnId(), CDNKey: p.GetCdnKey(), CDNNumber: p.GetCdnNumber(), Key: p.GetKey(), Digest: p.GetDigest(),
		State: store.AttPending,
	}
	if !fetchable(&a) {
		a.State = store.AttGone
	}
	return a
}

// fetchable: the pointer names a file and all it takes to check it.
func fetchable(a *store.Attachment) bool {
	return (a.CDNID != 0 || a.CDNKey != "") && len(a.Key) == 64 && (len(a.Digest) == 32 || len(a.PlaintextHash) == 32)
}

// renderMentions puts names where a message mentions people: on the wire a
// mention is one placeholder character and a range saying who.
func renderMentions(body string, ranges []*signalpb.BodyRange, name func(aci string) string) string {
	mentions := map[int]string{}
	for _, r := range ranges {
		var id uuid.UUID
		var err error
		switch v := r.GetAssociatedValue().(type) {
		case *signalpb.BodyRange_MentionAci:
			id, err = uuid.Parse(v.MentionAci)
		case *signalpb.BodyRange_MentionAciBinary:
			id, err = uuid.FromBytes(v.MentionAciBinary)
		default:
			continue
		}
		if err == nil && r.GetLength() == 1 {
			mentions[int(r.GetStart())] = id.String()
		}
	}
	if len(mentions) == 0 {
		return body
	}
	// Ranges count UTF-16 units.
	var out strings.Builder
	at := 0
	for _, c := range body {
		if aci, ok := mentions[at]; ok && c == '\uFFFC' {
			who := name(aci)
			if who == "" {
				who = aci
			}
			out.WriteString("@" + who)
		} else {
			out.WriteRune(c)
		}
		at += max(utf16.RuneLen(c), 1)
	}
	return out.String()
}

func contactText(contacts []*signalpb.DataMessage_Contact) string {
	var lines []string
	add := func(v string) {
		if v = strings.TrimSpace(v); v != "" {
			lines = append(lines, v)
		}
	}
	for _, c := range contacts {
		add(c.GetName().GetGivenName() + " " + c.GetName().GetFamilyName())
		add(c.GetOrganization())
		for _, n := range c.GetNumber() {
			add(n.GetValue())
		}
		for _, e := range c.GetEmail() {
			add(e.GetValue())
		}
	}
	return strings.Join(lines, "\n")
}

func pollText(question string, options []string) string {
	return strings.Join(append([]string{question}, prefixed("- ", options)...), "\n")
}

func prefixed(prefix string, in []string) []string {
	out := make([]string, len(in))
	for i, v := range in {
		out[i] = prefix + v
	}
	return out
}

// conversation is the chat a sync message names.
func (s *Session) conversation(ctx context.Context, id *signalpb.ConversationIdentifier) (string, error) {
	var service libsignalgo.ServiceID
	var err error
	switch v := id.GetIdentifier().(type) {
	case *signalpb.ConversationIdentifier_ThreadServiceId:
		service, err = libsignalgo.ServiceIDFromString(v.ThreadServiceId)
	case *signalpb.ConversationIdentifier_ThreadServiceIdBinary:
		service, err = libsignalgo.ServiceIDFromBytes(v.ThreadServiceIdBinary)
	case *signalpb.ConversationIdentifier_ThreadGroupId:
		if len(v.ThreadGroupId) != libsignalgo.GroupIdentifierLength {
			return "", nil
		}
		return base64.StdEncoding.EncodeToString(v.ThreadGroupId), nil
	case *signalpb.ConversationIdentifier_ThreadE164:
		return s.byPhone(ctx, v.ThreadE164)
	default:
		return "", nil
	}
	if err != nil || service.IsEmpty() {
		return "", nil
	}
	return s.canonicalChat(ctx, service.String())
}

func (s *Session) byPhone(ctx context.Context, phone string) (string, error) {
	if kind, _ := store.ParseIdent(phone); kind != store.IdentPhone {
		return "", nil
	}
	c, err := s.Store.ResolveContact(ctx, phone)
	if errors.Is(err, store.ErrNotFound) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	return c.ID(), nil
}

// author is who sent the message a sync message names, "" when unclear.
func (s *Session) author(ctx context.Context, m *signalpb.AddressableMessage) (string, error) {
	var service libsignalgo.ServiceID
	var err error
	switch v := m.GetAuthor().(type) {
	case *signalpb.AddressableMessage_AuthorServiceId:
		service, err = libsignalgo.ServiceIDFromString(v.AuthorServiceId)
	case *signalpb.AddressableMessage_AuthorServiceIdBinary:
		service, err = libsignalgo.ServiceIDFromBytes(v.AuthorServiceIdBinary)
	case *signalpb.AddressableMessage_AuthorE164:
		return s.byPhone(ctx, v.AuthorE164)
	}
	if err != nil || service.IsEmpty() {
		return "", nil
	}
	return service.String(), nil
}

// deleteForMe follows what the member deleted for themselves on another of
// their devices: gone there is gone here.
func (s *Session) deleteForMe(ctx context.Context, evt *events.DeleteForMe) error {
	for _, d := range evt.GetMessageDeletes() {
		for _, m := range d.GetMessages() {
			if who, err := s.author(ctx, m); err != nil {
				return err
			} else if who == "" {
				continue
			} else if err = s.Store.Apply(ctx, &store.Change{Kind: store.ChangeForget, Author: who, At: millis(m.GetSentTimestamp())}); err != nil {
				return err
			}
		}
	}
	for _, d := range evt.GetAttachmentDeletes() {
		if who, err := s.author(ctx, d.GetTargetMessage()); err != nil {
			return err
		} else if who == "" {
			continue
		} else if err = s.Store.Apply(ctx, &store.Change{
			Kind: store.ChangeForgetFile, Author: who, At: millis(d.GetTargetMessage().GetSentTimestamp()),
			Digest: d.GetFallbackDigest(), PlaintextHash: d.GetFallbackPlaintextHash(),
		}); err != nil {
			return err
		}
	}
	for _, d := range evt.GetConversationDeletes() {
		chat, err := s.conversation(ctx, d.GetConversation())
		if err != nil {
			return err
		} else if chat == "" {
			continue
		}
		// What came after the deletion was made stays.
		upTo := int64(0)
		for _, m := range append(d.GetMostRecentMessages(), d.GetMostRecentNonExpiringMessages()...) {
			upTo = max(upTo, millis(m.GetSentTimestamp()))
		}
		if upTo == 0 {
			upTo = millis(evt.Timestamp)
		}
		if err = s.Store.Apply(ctx, &store.Change{Kind: store.ChangeForgetChat, Chat: chat, At: upTo}); err != nil {
			return err
		}
	}
	return nil
}

// requestResponse follows a message request the member deleted elsewhere.
func (s *Session) requestResponse(ctx context.Context, evt *events.MessageRequestResponse) error {
	switch evt.Type {
	case signalpb.SyncMessage_MessageRequestResponse_DELETE, signalpb.SyncMessage_MessageRequestResponse_BLOCK_AND_DELETE:
	default:
		return nil
	}
	chat := ""
	if evt.GroupID != nil {
		chat = evt.GroupID.String()
	} else if evt.ThreadACI != uuid.Nil {
		chat = evt.ThreadACI.String()
	}
	if chat == "" {
		return nil
	}
	return s.Store.Apply(ctx, &store.Change{Kind: store.ChangeForgetChat, Chat: chat, At: millis(evt.Timestamp)})
}
