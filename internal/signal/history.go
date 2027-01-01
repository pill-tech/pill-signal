package signal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	mstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/store"
)

// TransferHistory brings over the history the member's phone offered on
// linking. progress is told how many messages are in so far. It returns nil
// when there is nothing to bring: none was offered, or it is all here.
//
// A transfer cut short is begun again by the next call: the key that opens
// the archive is kept until all of it is stored.
func (s *Session) TransferHistory(ctx context.Context, progress func(messages int)) error {
	key := s.Client.Store.EphemeralBackupKey
	if key == nil {
		return nil
	}
	ctx = s.log.WithContext(ctx)
	progress(0)
	meta, err := s.Client.WaitForTransfer(ctx)
	if errors.Is(err, signalmeow.ErrTransferTimedOut) {
		return s.closeHistory(ctx, store.HistoryFailed)
	} else if err != nil {
		return fmt.Errorf("failed to wait for the phone's history: %w", err)
	}
	switch meta.Error {
	case "":
	case signalmeow.TransferErrorRelinkRequested:
		return fault.New(fault.RelinkRequested, "the phone could not send its history and asked to link again")
	case signalmeow.TransferErrorContinueWithoutUpload:
		return s.closeHistory(ctx, store.HistoryDeclined)
	default:
		return s.closeHistory(ctx, store.HistoryFailed)
	}
	inner := s.Client.Store.BackupStore
	s.Client.Store.BackupStore = newImporter(s, inner, progress)
	defer func() { s.Client.Store.BackupStore = inner }()
	if err = s.Client.FetchAndProcessTransfer(ctx, meta); err != nil {
		// signalmeow drops the key before it commits. The store still has it
		// if that failed, and the next call needs it.
		s.Client.Store.EphemeralBackupKey = key
		return fmt.Errorf("failed to bring the phone's history over: %w", err)
	}
	// Messages deleted since the phone packed them were in it.
	s.Store.Unsettle()
	s.wakeMedia()
	return nil
}

// closeHistory settles that no history comes.
func (s *Session) closeHistory(ctx context.Context, state string) error {
	key := s.Client.Store.EphemeralBackupKey
	s.Client.Store.EphemeralBackupKey = nil
	err := s.Store.Txn(ctx, func(ctx context.Context) error {
		return errors.Join(
			s.Store.SetMeta(ctx, store.MetaHistory, state), s.Store.DropHeld(ctx),
			s.Client.Store.DeviceStore.PutDevice(ctx, &s.Client.Store.DeviceData),
		)
	})
	if err != nil {
		// Nothing is settled: the store still has the key.
		s.Client.Store.EphemeralBackupKey = key
	}
	return err
}

// historyRetry is the first wait before a transfer that failed is tried
// again. Each one after is twice as long, up to historyRetryMost.
var historyRetry = 30 * time.Second

const historyRetryMost = 30 * time.Minute

// bringHistory transfers the history, trying again until it is settled or
// ctx ends. Each try's outcome goes to tried.
func (s *Session) bringHistory(ctx context.Context, progress func(int), tried chan<- error) {
	for wait := historyRetry; ; wait = min(2*wait, historyRetryMost) {
		err := s.TransferHistory(ctx, progress)
		select {
		case tried <- err:
		case <-ctx.Done():
			return
		}
		if err == nil || fault.Is(err, fault.RelinkRequested) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// importer takes the place of signalmeow's store of transferred history: it
// writes each message straight into this store's own tables. signalmeow's
// would keep a second copy that no timer ever removes.
//
// All of it runs inside the one transaction FetchAndProcessTransfer opens,
// which is checked against the archive's MAC before it is committed.
type importer struct {
	mstore.BackupStore
	s        *Session
	progress func(int)

	people   map[uint64]string // recipient id to ACI
	chatOf   map[uint64]string // recipient id to chat id
	groups   map[string]bool
	chats    map[uint64]string // chat id in the archive to chat id
	messages int
	told     time.Time
}

func newImporter(s *Session, inner mstore.BackupStore, progress func(int)) *importer {
	return &importer{
		BackupStore: inner, s: s, progress: progress,
		people: map[uint64]string{}, chatOf: map[uint64]string{}, groups: map[string]bool{}, chats: map[uint64]string{},
	}
}

func (im *importer) AddBackupRecipient(ctx context.Context, r *backuppb.Recipient) error {
	// signalmeow's own bookkeeping of names, numbers and keys. The row it
	// also adds goes in RecalculateChatCounts.
	if err := im.BackupStore.AddBackupRecipient(ctx, r); err != nil {
		return err
	}
	switch dest := r.Destination.(type) {
	case *backuppb.Recipient_Self:
		im.people[r.Id], im.chatOf[r.Id] = im.s.self, im.s.self
	case *backuppb.Recipient_Contact:
		return im.contact(ctx, r.Id, dest.Contact)
	case *backuppb.Recipient_Group:
		return im.group(ctx, r.Id, dest.Group)
	}
	return nil
}

func uuidOf(b []byte) uuid.UUID {
	if len(b) != 16 {
		return uuid.Nil
	}
	return uuid.UUID(b)
}

func (im *importer) contact(ctx context.Context, id uint64, c *backuppb.Contact) error {
	aci, pni := uuidOf(c.Aci), uuidOf(c.Pni)
	switch {
	case aci != uuid.Nil:
		im.people[id], im.chatOf[id] = aci.String(), aci.String()
		if err := im.s.Store.SetUsername(ctx, aci.String(), c.GetUsername()); err != nil {
			return err
		}
	case pni != uuid.Nil:
		im.chatOf[id] = store.PNIPrefix + pni.String()
	default:
		return nil
	}
	name := strings.TrimSpace(c.GetSystemGivenName() + " " + c.GetSystemFamilyName())
	nickname := strings.TrimSpace(c.GetNickname().GetGiven() + " " + c.GetNickname().GetFamily())
	if name == "" && nickname == "" {
		return nil
	}
	_, err := im.s.Client.Store.RecipientStore.LoadAndUpdateRecipient(ctx, aci, pni, func(r *types.Recipient) (bool, error) {
		changed := false
		if name != "" && r.ContactName != name {
			r.ContactName, changed = name, true
		}
		if nickname != "" && r.Nickname != nickname {
			r.Nickname, changed = nickname, true
		}
		return changed, nil
	})
	return err
}

func (im *importer) group(ctx context.Context, id uint64, g *backuppb.Group) error {
	if len(g.MasterKey) != libsignalgo.GroupMasterKeyLength {
		return nil
	}
	gid, err := libsignalgo.GroupMasterKey(g.MasterKey).GroupIdentifier()
	if err != nil {
		return fmt.Errorf("failed to derive a group's id: %w", err)
	}
	chat := gid.String()
	im.chatOf[id], im.groups[chat] = chat, true
	snap := g.GetSnapshot()
	if snap == nil {
		return nil
	}
	out := &store.Group{
		ID: chat, Title: snap.GetTitle().GetTitle(), Description: snap.GetDescription().GetDescriptionText(),
		Revision: snap.GetVersion(), AnnouncementsOnly: snap.GetAnnouncementsOnly(),
		ExpireTimer: snap.GetDisappearingMessagesTimer().GetDisappearingMessagesDuration(), Members: []store.GroupMember{},
	}
	for _, m := range snap.GetMembers() {
		if aci := uuidOf(m.GetUserId()); aci != uuid.Nil {
			out.Members = append(out.Members, store.GroupMember{ACI: aci.String(), Admin: m.GetRole() == backuppb.Group_Member_ADMINISTRATOR})
		}
	}
	return im.s.Store.PutGroup(ctx, out)
}

func (im *importer) AddBackupChat(ctx context.Context, c *backuppb.Chat) error {
	chat, ok := im.chatOf[c.RecipientId]
	if !ok {
		return nil
	}
	im.chats[c.Id] = chat
	group := im.groups[chat]
	var err error
	if group {
		err = im.s.Store.EnsureChat(ctx, chat, true)
	} else {
		err = im.s.Store.SetExpireTimer(ctx, chat, false, uint32(c.GetExpirationTimerMs()/1000), c.GetExpireTimerVersion())
	}
	if err != nil {
		return err
	}
	return im.s.Store.SetArchived(ctx, chat, c.GetArchived())
}

func (im *importer) AddBackupChatItem(ctx context.Context, item *backuppb.ChatItem) error {
	chat, ok := im.chats[item.ChatId]
	sender, known := im.people[item.AuthorId]
	if !ok || !known {
		return nil
	}
	m := &store.NewMessage{
		ChatID: chat, Group: im.groups[chat], Sender: sender, FromMe: sender == im.s.self,
		SentAt: millis(item.DateSent), ReceivedAt: millis(max(item.GetIncoming().GetDateReceived(), item.GetOutgoing().GetDateReceived())),
		ExpireStart: millis(item.GetExpireStartDate()),
	}
	if m.SentAt == 0 {
		return nil
	}
	if ms := item.GetExpiresInMs(); ms > 0 {
		// Rounded up: a timer under a second is still a timer.
		m.ExpiresIn = uint32(min((ms+999)/1000, 1<<32-1))
	}
	if n := len(item.Revisions); n > 0 {
		// The item is the newest edit; its first version is the message.
		m.EditedAt, m.SentAt = m.SentAt, millis(item.Revisions[0].GetDateSent())
		for _, rev := range item.Revisions[1:] {
			m.OtherTimes = append(m.OtherTimes, millis(rev.GetDateSent()))
		}
		if m.SentAt == 0 {
			return nil
		}
	}
	now := time.Now().UnixMilli()
	m.At = min(m.SentAt, now)
	if m.ReceivedAt == 0 {
		m.ReceivedAt = m.At
	} else {
		m.At = min(m.At, m.ReceivedAt)
	}
	if !im.fill(ctx, m, item) {
		return nil
	}
	added, err := im.s.Store.AddMessage(ctx, m)
	if err != nil {
		return err
	}
	if added && !m.Deleted {
		im.messages++
	}
	if time.Since(im.told) >= time.Second {
		im.told = time.Now()
		im.progress(im.messages)
	}
	return nil
}

// fill reads what an archived message says, false for one that says nothing.
func (im *importer) fill(ctx context.Context, m *store.NewMessage, item *backuppb.ChatItem) bool {
	uploaded := func(fp *backuppb.FilePointer) time.Time {
		if ts := millis(fp.GetLocatorInfo().GetTransitTierUploadTimestamp()); ts > 0 {
			return time.UnixMilli(ts)
		}
		return time.UnixMilli(m.At)
	}
	var reactions []*backuppb.Reaction
	switch it := item.Item.(type) {
	case *backuppb.ChatItem_StandardMessage:
		sm := it.StandardMessage
		reactions = sm.Reactions
		m.Text = renderMentions(sm.GetText().GetBody(), mentions(sm.GetText().GetBodyRanges()), func(aci string) string {
			name, _ := im.s.Store.NameOf(ctx, aci)
			return name
		})
		if sm.LongText != nil {
			a := archived(sm.LongText, 0, uploaded(sm.LongText))
			a.LongText = true
			m.Attachments = append(m.Attachments, a)
		}
		for _, att := range sm.Attachments {
			if att.GetPointer() != nil {
				m.Attachments = append(m.Attachments, archived(att.Pointer, att.Flag, uploaded(att.Pointer)))
			}
		}
		m.MediaType = mediaTypeOf(m.Attachments)
		if q := sm.Quote; q != nil && q.TargetSentTimestamp != nil {
			if author, ok := im.people[q.AuthorId]; ok {
				m.QuoteAuthor, m.QuoteAt = author, millis(q.GetTargetSentTimestamp())
			}
		}
		if m.Text == "" && len(m.Attachments) == 0 {
			return false
		}
	case *backuppb.ChatItem_ContactMessage:
		reactions = it.ContactMessage.Reactions
		m.MediaType, m.Text = store.MediaContact, archivedContact(it.ContactMessage.GetContact())
	case *backuppb.ChatItem_StickerMessage:
		reactions = it.StickerMessage.Reactions
		m.MediaType, m.Text = store.MediaSticker, it.StickerMessage.GetSticker().GetEmoji()
		if data := it.StickerMessage.GetSticker().GetData(); data != nil {
			m.Attachments = []store.Attachment{archived(data, 0, uploaded(data))}
		}
	case *backuppb.ChatItem_Poll:
		reactions = it.Poll.Reactions
		var options []string
		for _, o := range it.Poll.Options {
			options = append(options, o.GetOption())
		}
		m.MediaType, m.Text = store.MediaPoll, pollText(it.Poll.GetQuestion(), options)
	case *backuppb.ChatItem_PaymentNotification:
		m.MediaType, m.Text = store.MediaPayment, it.PaymentNotification.GetNote()
	case *backuppb.ChatItem_GiftBadge:
		m.MediaType = store.MediaGift
	case *backuppb.ChatItem_ViewOnceMessage:
		reactions = it.ViewOnceMessage.Reactions
		m.MediaType = store.MediaViewOnce
	case *backuppb.ChatItem_RemoteDeletedMessage, *backuppb.ChatItem_AdminDeletedMessage:
		m.Deleted = true
	default:
		return false
	}
	for _, r := range reactions {
		if who, ok := im.people[r.AuthorId]; ok {
			m.Reactions = append(m.Reactions, store.Reaction{Sender: who, Emoji: r.Emoji, SentAt: millis(r.SentTimestamp)})
		}
	}
	return true
}

func archived(fp *backuppb.FilePointer, flag backuppb.MessageAttachment_Flag, uploaded time.Time) store.Attachment {
	loc := fp.GetLocatorInfo()
	a := store.Attachment{
		ContentType: fp.GetContentType(), FileName: fp.GetFileName(), Size: loc.GetSize(), Width: fp.GetWidth(), Height: fp.GetHeight(),
		CDNKey: loc.GetTransitCdnKey(), CDNNumber: loc.GetTransitCdnNumber(), Key: loc.GetKey(),
		Digest: loc.GetEncryptedDigest(), PlaintextHash: loc.GetPlaintextHash(), State: store.AttPending,
	}
	switch flag {
	case backuppb.MessageAttachment_VOICE_MESSAGE:
		a.Flags = uint32(signalpb.AttachmentPointer_VOICE_MESSAGE)
	case backuppb.MessageAttachment_BORDERLESS:
		a.Flags = uint32(signalpb.AttachmentPointer_BORDERLESS)
	case backuppb.MessageAttachment_GIF:
		a.Flags = uint32(signalpb.AttachmentPointer_GIF)
	}
	if !fetchable(&a) || time.Since(uploaded) > store.MediaWindow {
		a.State = store.AttGone
	}
	return a
}

func mentions(ranges []*backuppb.BodyRange) []*signalpb.BodyRange {
	var out []*signalpb.BodyRange
	for _, r := range ranges {
		if v, ok := r.GetAssociatedValue().(*backuppb.BodyRange_MentionAci); ok {
			out = append(out, &signalpb.BodyRange{
				Start: &r.Start, Length: &r.Length,
				AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: v.MentionAci},
			})
		}
	}
	return out
}

func archivedContact(c *backuppb.ContactAttachment) string {
	var lines []string
	add := func(v string) {
		if v = strings.TrimSpace(v); v != "" {
			lines = append(lines, v)
		}
	}
	add(c.GetName().GetGivenName() + " " + c.GetName().GetFamilyName())
	add(c.GetOrganization())
	for _, n := range c.GetNumber() {
		add(n.GetValue())
	}
	for _, e := range c.GetEmail() {
		add(e.GetValue())
	}
	return strings.Join(lines, "\n")
}

// RecalculateChatCounts is the last thing asked of a transfer, when every
// message is in and before it is committed.
func (im *importer) RecalculateChatCounts(ctx context.Context) error {
	im.progress(im.messages)
	return errors.Join(im.ClearBackup(ctx), im.s.Store.ApplyHeld(ctx), im.s.Store.SetMeta(ctx, store.MetaHistory, store.HistoryDone))
}
