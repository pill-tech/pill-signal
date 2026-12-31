package signal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"  // reads a picture's size
	_ "image/jpeg" // reads a picture's size
	_ "image/png"  // reads a picture's size
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/store"
)

// Kinds of request.
const (
	OpText   = "text"
	OpFile   = "file"
	OpReact  = "react"
	OpEdit   = "edit"
	OpDelete = "delete"
)

// Request is one thing to send. It is what the outbox carries as JSON.
type Request struct {
	Op   string `json:"op"`
	To   string `json:"to"`
	Text string `json:"text,omitempty"`
	// ReplyTo and Target are message times, as messages list prints them.
	ReplyTo int64 `json:"reply_to,omitempty"`
	Target  int64 `json:"target,omitempty"`
	// Staged is the file's name in the store, FileName what to call it.
	Staged   string `json:"staged,omitempty"`
	FileName string `json:"file_name,omitempty"`
	Emoji    string `json:"emoji,omitempty"`
	Remove   bool   `json:"remove,omitempty"`
}

// Sent is what came of a request.
type Sent struct {
	ID        string `json:"id,omitempty"`
	ChatID    string `json:"chat_id"`
	Timestamp int64  `json:"timestamp"`
	CreatedAt string `json:"created_at"`
	// Delivered counts who Signal took it for, Failed who it did not, in a
	// group.
	Delivered int      `json:"delivered,omitempty"`
	Failed    []string `json:"failed,omitempty"`
}

const (
	// inlineTextMost is how much text goes in the message itself: Signal
	// carries the rest as a file.
	inlineTextMost = 2 << 10
	// changeWindow is how long after sending Signal's apps still take an
	// edit or a deletion.
	changeWindow = 24 * time.Hour
)

// Check refuses a request that could never be sent, before anything connects.
func (r *Request) Check() error {
	switch kind, _ := store.ParseIdent(r.To); {
	case kind == store.IdentUnknown:
		return fault.New(fault.Usage, "--to must be an ACI, phone number, @username or group id")
	case kind == store.IdentPhone && !strings.HasPrefix(strings.TrimSpace(r.To), "+"):
		// Without its country code a number is someone else's in another one.
		return fault.New(fault.Usage, "--to must start with + and the country code when it is a phone number")
	}
	if !utf8.ValidString(r.Text) || !utf8.ValidString(r.Emoji) {
		return fault.New(fault.Usage, "the text is not valid UTF-8")
	}
	if len(r.Text) > longTextMost {
		return fault.New(fault.Refused, "the text is over Signal's limit of %d KB", longTextMost>>10)
	}
	switch r.Op {
	case OpText, OpEdit:
		if strings.TrimSpace(r.Text) == "" {
			return fault.New(fault.Usage, "--message is empty")
		}
	case OpFile:
		if r.Staged == "" {
			return fault.New(fault.Usage, "--file is empty")
		}
	case OpReact:
		if r.Emoji == "" || len(r.Emoji) > 64 {
			return fault.New(fault.Usage, "--emoji must be one emoji")
		}
	case OpDelete:
	default:
		return fault.New(fault.Usage, "unknown request %q", r.Op)
	}
	if r.Op != OpText && r.Op != OpFile && r.Target <= 0 {
		return fault.New(fault.Usage, "--target must be a message's timestamp")
	}
	return nil
}

// timestamp is a new message's time: now, and never one used before, as it
// is part of the message's name.
func (s *Session) timestamp() int64 {
	s.lastTS = max(time.Now().UnixMilli(), s.lastTS+1)
	return s.lastTS
}

// flight is how far a request got. It is what tells "not sent" from "not
// known": up to begin nothing of the message has left this machine, and once
// it is called off nothing will.
type flight struct{ state atomic.Int32 }

const (
	flightBegun = iota + 1
	flightCalledOff
)

func (f *flight) begin() bool   { return f.state.CompareAndSwap(0, flightBegun) }
func (f *flight) callOff() bool { return f.state.CompareAndSwap(0, flightCalledOff) }
func (f *flight) begun() bool   { return f.state.Load() == flightBegun }

var errCalledOff = errors.New("called off before it was sent")

// Send carries a request out. If ctx ends before the message is on its way,
// it is not sent; if after, and before Signal answers, whether it was sent is
// not known. The error says which.
func (s *Session) Send(ctx context.Context, r *Request) (*Sent, error) {
	if err := r.Check(); err != nil {
		return nil, err
	}
	type answer struct {
		sent *Sent
		err  error
	}
	done := make(chan answer, 1)
	f := &flight{}
	settle := func(a answer) (*Sent, error) { return a.sent, sendFault(a.err, f.begun(), isGroup(r.To)) }
	// signalmeow does not give up a request it wrote when its context ends.
	go func() {
		s.sendMu.Lock()
		defer s.sendMu.Unlock()
		sent, err := s.send(s.log.WithContext(ctx), r, f)
		done <- answer{sent, err}
	}()
	select {
	case a := <-done:
		return settle(a)
	case <-ctx.Done():
		if f.callOff() {
			return nil, NotSent()
		}
		return nil, Unknown()
	case <-s.over:
		if f.callOff() {
			return nil, s.err
		}
		select {
		case a := <-done:
			return settle(a)
		case <-time.After(time.Second):
			return nil, Unknown()
		}
	}
}

// Unknown is the answer when a send was begun and its end not seen.
func Unknown() *fault.Fault {
	return fault.New(fault.OutcomeUnknown, "Signal did not confirm it in time: it may have been sent, so check the chat before trying again")
}

// NotSent is the answer when a request's time was up before it was begun.
func NotSent() *fault.Fault {
	return fault.New(fault.Timeout, "not sent: there was not enough time to begin")
}

func isGroup(to string) bool {
	kind, _ := store.ParseIdent(to)
	return kind == store.IdentGroup
}

// sendFault says what an error means for the message. Once it was begun,
// only Signal's plain refusals mean it was not sent. signalmeow sends again
// when an answer is lost, so any other error can follow a message that was
// taken.
func sendFault(err error, begun, group bool) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, signalmeow.ErrUnregisteredUser):
		return fault.New(fault.NotFound, "that account is no longer on Signal")
	case errors.Is(err, signalmeow.ErrRateLimited) && (!begun || !group):
		// In a group it may be one member's answer, and another's was lost.
		return fault.New(fault.RateLimited, "Signal is limiting this account's messages for now: %v", err)
	case begun:
		f := Unknown()
		f.Msg += fmt.Sprintf(" (%v)", err)
		return f
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return NotSent()
	case errors.Is(err, store.ErrNotFound):
		return fault.New(fault.NotFound, "%v", err)
	}
	return err
}

type target struct {
	chat    *store.Chat
	service libsignalgo.ServiceID
	group   *store.Group
	flight  *flight
}

func (s *Session) send(ctx context.Context, r *Request, f *flight) (*Sent, error) {
	to, err := s.reach(ctx, r.To)
	if err != nil {
		return nil, err
	}
	to.flight = f
	switch r.Op {
	case OpText, OpFile:
		return s.sendNew(ctx, to, r)
	case OpEdit:
		return s.sendEdit(ctx, to, r)
	case OpReact:
		return s.sendReaction(ctx, to, r)
	default:
		return s.sendDelete(ctx, to, r)
	}
}

// reach finds who to send to, asking Signal for a number or username this
// store does not know.
func (s *Session) reach(ctx context.Context, in string) (*target, error) {
	chat, err := s.Store.ResolveChat(ctx, in)
	if errors.Is(err, store.ErrNotFound) {
		if err = s.lookUp(ctx, in); err == nil {
			chat, err = s.Store.ResolveChat(ctx, in)
		}
	}
	if err != nil {
		return nil, err
	}
	to := &target{chat: chat}
	if chat.Group {
		revision := uint32(0)
		if g, err := s.Store.Group(ctx, chat.ID); err != nil {
			return nil, err
		} else if g != nil {
			revision = g.Revision
		}
		if to.group, err = s.fetchGroup(ctx, chat.ID, revision); errors.Is(err, signalmeow.ErrGroupMasterKeyNotFound) {
			return nil, fault.New(fault.NotFound, "this account is not in that group")
		} else if err != nil {
			return nil, fault.New(fault.Network, "failed to read the group: %v", err)
		}
		if to.group.AnnouncementsOnly && !to.group.Admin(s.self) {
			return nil, fault.New(fault.Refused, "only admins can send to this group")
		}
		return to, nil
	}
	to.service, err = libsignalgo.ServiceIDFromString(chat.ID)
	return to, err
}

func (s *Session) lookUp(ctx context.Context, in string) error {
	kind, value := store.ParseIdent(in)
	switch kind {
	case store.IdentPhone:
		number, err := strconv.ParseUint(strings.TrimPrefix(value, "+"), 10, 64)
		if err != nil {
			return fault.New(fault.Usage, "%q is not a phone number", in)
		}
		found, err := s.Client.LookupPhone(ctx, number)
		if err != nil {
			return fault.New(fault.Network, "failed to look the number up: %v", err)
		}
		who := found[number]
		if who.ACI == uuid.Nil && who.PNI == uuid.Nil {
			return fault.New(fault.NotFound, "%s is not on Signal, or cannot be found by number", value)
		}
		_, err = s.Client.Store.RecipientStore.UpdateRecipientE164(ctx, who.ACI, who.PNI, value)
		return err
	case store.IdentUsername:
		service, err := s.Client.ResolveUsername(ctx, value)
		if err != nil {
			return fault.New(fault.Network, "failed to look the username up: %v", err)
		} else if service.Type != libsignalgo.ServiceIDTypeACI || service.IsEmpty() {
			return fault.New(fault.NotFound, "no one on Signal has the username %s", value)
		}
		if _, err = s.Client.Store.RecipientStore.LoadAndUpdateRecipient(ctx, service.UUID, uuid.Nil, nil); err != nil {
			return err
		}
		return s.Store.SetUsername(ctx, service.UUID.String(), value)
	}
	return store.ErrNotFound
}

// deliver hands a message to Signal and says who it was taken for.
func (s *Session) deliver(ctx context.Context, to *target, content *signalpb.Content, sent *Sent) error {
	if !to.flight.begin() {
		return errCalledOff
	}
	if to.chat.Group {
		res, err := s.Client.SendGroupMessage(ctx, types.GroupIdentifier(to.chat.ID), content)
		if err != nil {
			return err
		}
		sent.Delivered = len(res.SuccessfullySentTo)
		for _, f := range res.FailedToSendTo {
			sent.Failed = append(sent.Failed, f.Recipient.String())
		}
		if sent.Delivered == 0 && len(sent.Failed) > 0 {
			return res.FailureError()
		}
		return nil
	}
	res := s.Client.SendMessage(ctx, to.service, content)
	if !res.WasSuccessful {
		if res.Error == nil {
			// signalmeow does not say why a note to oneself failed.
			return errors.New("no reason was given")
		}
		return res.Error
	}
	sent.Delivered = 1
	return nil
}

// withTimer gives a message its chat's disappearing timer. Sent without, it
// would turn the timer off for everyone in a direct chat.
func (s *Session) withTimer(ctx context.Context, to *target, dm *signalpb.DataMessage) error {
	if to.group != nil {
		if to.group.ExpireTimer > 0 {
			dm.ExpireTimer = &to.group.ExpireTimer
		}
		return nil
	}
	seconds, version, err := s.Store.ExpireTimer(ctx, to.chat.ID)
	if err != nil {
		return err
	}
	if seconds > 0 {
		dm.ExpireTimer = &seconds
	}
	if version > 0 {
		dm.ExpireTimerVersion = &version
	}
	return nil
}

func (s *Session) sendNew(ctx context.Context, to *target, r *Request) (*Sent, error) {
	dm := &signalpb.DataMessage{}
	if r.ReplyTo > 0 {
		ref, err := s.Store.FindInChat(ctx, to.chat, r.ReplyTo)
		if err != nil {
			return nil, err
		}
		if dm.Quote, err = quote(ref); err != nil {
			return nil, err
		}
	}
	if r.Op == OpFile {
		p, err := s.upload(ctx, r)
		if err != nil {
			return nil, err
		}
		dm.Attachments = []*signalpb.AttachmentPointer{p}
	}
	if err := s.withTimer(ctx, to, dm); err != nil {
		return nil, err
	}
	if err := s.setBody(ctx, dm, r.Text); err != nil {
		return nil, err
	}
	at := s.timestamp()
	dm.Timestamp = proto.Uint64(uint64(at))
	sent := &Sent{ID: store.MessageID(s.self, at), ChatID: to.chat.ID, Timestamp: at, CreatedAt: rfc3339(at)}
	if err := s.deliver(ctx, to, signalmeow.WrapDataMessage(dm), sent); err != nil {
		return nil, err
	}
	m := &store.NewMessage{
		ChatID: to.chat.ID, Group: to.chat.Group, Sender: s.self, FromMe: true, SentAt: at, ReceivedAt: at,
		Text: r.Text, ExpiresIn: dm.GetExpireTimer(),
	}
	for _, p := range dm.Attachments {
		if a := attachment(p); !a.LongText {
			m.Attachments = append(m.Attachments, a)
		}
	}
	m.MediaType = mediaTypeOf(m.Attachments)
	if q := dm.Quote; q != nil {
		m.QuoteAuthor, m.QuoteAt = uuid.UUID(q.AuthorAciBinary).String(), int64(q.GetId())
	}
	s.keep("message", func(ctx context.Context) error {
		_, err := s.Store.AddMessage(ctx, m)
		return err
	})
	s.wakeMedia()
	return sent, nil
}

// keep stores what was sent. It is sent by now: failing to write it down is
// logged, never told as a failure to send.
func (s *Session) keep(what string, fn func(ctx context.Context) error) {
	if !s.storing.enter() {
		return
	}
	defer s.storing.leave()
	ctx, cancel := context.WithTimeout(s.log.WithContext(context.Background()), storeWait)
	defer cancel()
	if err := fn(ctx); err != nil {
		s.log.Error().Err(err).Str("what", what).Msg("Sent, but failed to keep it in the store")
	}
}

func quote(ref *store.Ref) (*signalpb.DataMessage_Quote, error) {
	author, err := uuid.Parse(ref.Sender)
	if err != nil {
		return nil, err
	}
	return &signalpb.DataMessage_Quote{
		Id: proto.Uint64(uint64(ref.TargetAt)), AuthorAciBinary: author[:], Text: proto.String(ref.Text),
		Type: signalpb.DataMessage_Quote_NORMAL.Enum(),
	}, nil
}

// setBody puts text in a message, a long one's whole in a file beside its
// beginning as Signal's apps do.
func (s *Session) setBody(ctx context.Context, dm *signalpb.DataMessage, text string) error {
	if text == "" {
		return nil
	}
	if len(text) <= inlineTextMost {
		dm.Body = &text
		return nil
	}
	p, err := s.Client.UploadAttachment(ctx, []byte(text))
	if err != nil {
		return fault.New(fault.Network, "failed to upload the text: %v", err)
	}
	p.ContentType = proto.String(longTextType)
	dm.Attachments = append([]*signalpb.AttachmentPointer{p}, dm.Attachments...)
	dm.Body = proto.String(cutText(text, inlineTextMost))
	return nil
}

// cutText is the longest beginning of text within most bytes that splits no
// character.
func cutText(text string, most int) string {
	if len(text) <= most {
		return text
	}
	for most > 0 && !utf8.RuneStart(text[most]) {
		most--
	}
	return text[:most]
}

func (s *Session) upload(ctx context.Context, r *Request) (*signalpb.AttachmentPointer, error) {
	body, err := os.ReadFile(store.StagedPath(s.Store.Dir(), r.Staged))
	if err != nil {
		return nil, errNoFile
	} else if len(body) == 0 {
		return nil, fault.New(fault.Refused, "the file is empty")
	}
	// Read before the upload: it may pad the same bytes in place.
	kind := contentType(r.FileName, body)
	size, _, sizeErr := image.DecodeConfig(bytes.NewReader(body))
	p, err := s.Client.UploadAttachment(ctx, body)
	if err != nil {
		return nil, fault.New(fault.Network, "failed to upload the file: %v", err)
	}
	p.ContentType, p.FileName = &kind, proto.String(r.FileName)
	if sizeErr == nil && strings.HasPrefix(kind, "image/") && size.Width > 0 && size.Height > 0 {
		p.Width, p.Height = proto.Uint32(uint32(size.Width)), proto.Uint32(uint32(size.Height))
	}
	return p, nil
}

func contentType(name string, body []byte) string {
	for _, kind := range []string{mime.TypeByExtension(strings.ToLower(filepath.Ext(name))), http.DetectContentType(body)} {
		if kind, _, err := mime.ParseMediaType(kind); err == nil && kind != "" && kind != longTextType {
			return kind
		}
	}
	return "application/octet-stream"
}

// own finds the member's own message to change, still young enough.
func (s *Session) own(ctx context.Context, to *target, at int64, what string) (*store.Ref, error) {
	ref, err := s.Store.FindInChat(ctx, to.chat, at)
	if err != nil {
		return nil, err
	} else if !ref.FromMe {
		return nil, fault.New(fault.Refused, "only your own messages can be %s", what)
	} else if time.Since(time.UnixMilli(ref.SentAt)) > changeWindow {
		return nil, fault.New(fault.Refused, "a message can be %s for 24 hours after it was sent", what)
	}
	return ref, nil
}

func (s *Session) sendEdit(ctx context.Context, to *target, r *Request) (*Sent, error) {
	ref, err := s.own(ctx, to, r.Target, "edited")
	if err != nil {
		return nil, err
	}
	switch ref.MediaType {
	case "", store.MediaImage, store.MediaVideo, store.MediaAudio, store.MediaDocument:
	default:
		return nil, fault.New(fault.Refused, "a %s message cannot be edited", strings.ReplaceAll(ref.MediaType, "_", " "))
	}
	// An edit is the whole message again: without its files and the message
	// it answers, it would take them away.
	dm := &signalpb.DataMessage{}
	files, err := s.Store.Attachments(ctx, ref)
	if err != nil {
		return nil, err
	}
	var kept []store.Attachment
	for _, a := range files {
		if a.LongText {
			continue
		}
		if len(a.Digest) != 32 || !fetchable(a) {
			return nil, fault.New(fault.Refused, "this message's file is no longer on Signal's servers, so its text cannot be edited")
		}
		dm.Attachments = append(dm.Attachments, pointer(a))
		kept = append(kept, *a)
	}
	if ref.QuoteAt > 0 {
		quoted, err := s.Store.Find(ctx, ref.QuoteBy, ref.QuoteAt)
		if errors.Is(err, store.ErrNotFound) {
			quoted, err = &store.Ref{Sender: ref.QuoteBy, TargetAt: ref.QuoteAt}, nil
		}
		if err != nil {
			return nil, err
		}
		if dm.Quote, err = quote(quoted); err != nil {
			return nil, err
		}
		dm.Quote.Id = proto.Uint64(uint64(ref.QuoteAt))
	}
	if err = s.withTimer(ctx, to, dm); err != nil {
		return nil, err
	}
	if err = s.setBody(ctx, dm, r.Text); err != nil {
		return nil, err
	}
	at := s.timestamp()
	dm.Timestamp = proto.Uint64(uint64(at))
	sent := &Sent{ID: ref.ID, ChatID: to.chat.ID, Timestamp: at, CreatedAt: rfc3339(at)}
	err = s.deliver(ctx, to, signalmeow.WrapEditMessage(&signalpb.EditMessage{TargetSentTimestamp: proto.Uint64(uint64(ref.TargetAt)), DataMessage: dm}), sent)
	if err != nil {
		return nil, err
	}
	s.keep("edit", func(ctx context.Context) error {
		return ignoreMissing(s.Store.EditMessage(ctx, s.self, ref.TargetAt, at, r.Text, kept))
	})
	return sent, nil
}

func pointer(a *store.Attachment) *signalpb.AttachmentPointer {
	p := &signalpb.AttachmentPointer{
		ContentType: &a.ContentType, Key: a.Key, Digest: a.Digest, Size: &a.Size, CdnNumber: &a.CDNNumber,
	}
	if a.CDNKey != "" {
		p.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnKey{CdnKey: a.CDNKey}
	} else {
		p.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnId{CdnId: a.CDNID}
	}
	if a.FileName != "" {
		p.FileName = &a.FileName
	}
	if a.Width > 0 && a.Height > 0 {
		p.Width, p.Height = &a.Width, &a.Height
	}
	if a.Flags > 0 {
		p.Flags = &a.Flags
	}
	return p
}

func (s *Session) sendReaction(ctx context.Context, to *target, r *Request) (*Sent, error) {
	ref, err := s.Store.FindInChat(ctx, to.chat, r.Target)
	if err != nil {
		return nil, err
	}
	author, err := uuid.Parse(ref.Sender)
	if err != nil {
		return nil, err
	}
	at := s.timestamp()
	dm := &signalpb.DataMessage{
		Timestamp:               proto.Uint64(uint64(at)),
		RequiredProtocolVersion: proto.Uint32(uint32(signalpb.DataMessage_REACTIONS)),
		Reaction: &signalpb.DataMessage_Reaction{
			Emoji: &r.Emoji, Remove: &r.Remove, TargetAuthorAciBinary: author[:], TargetSentTimestamp: proto.Uint64(uint64(ref.TargetAt)),
		},
	}
	sent := &Sent{ID: ref.ID, ChatID: to.chat.ID, Timestamp: at, CreatedAt: rfc3339(at)}
	if err = s.deliver(ctx, to, signalmeow.WrapDataMessage(dm), sent); err != nil {
		return nil, err
	}
	s.keep("reaction", func(ctx context.Context) error {
		return ignoreMissing(s.Store.React(ctx, ref.Sender, ref.TargetAt, store.Reaction{Sender: s.self, Emoji: r.Emoji, SentAt: at}, r.Remove))
	})
	return sent, nil
}

func (s *Session) sendDelete(ctx context.Context, to *target, r *Request) (*Sent, error) {
	ref, err := s.own(ctx, to, r.Target, "deleted")
	if err != nil {
		return nil, err
	}
	at := s.timestamp()
	dm := &signalpb.DataMessage{
		Timestamp: proto.Uint64(uint64(at)),
		Delete:    &signalpb.DataMessage_Delete{TargetSentTimestamp: proto.Uint64(uint64(ref.TargetAt))},
	}
	sent := &Sent{ID: ref.ID, ChatID: to.chat.ID, Timestamp: at, CreatedAt: rfc3339(at)}
	if err = s.deliver(ctx, to, signalmeow.WrapDataMessage(dm), sent); err != nil {
		return nil, err
	}
	s.keep("deletion", func(ctx context.Context) error {
		return ignoreMissing(s.Store.RemoteDelete(ctx, s.self, ref.TargetAt))
	})
	return sent, nil
}

func rfc3339(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z") }

// Answer is an outbox row's result: one of the two.
type Answer struct {
	Sent *Sent  `json:"sent,omitempty"`
	Code string `json:"code,omitempty"`
	Msg  string `json:"msg,omitempty"`
}

func encodeAnswer(sent *Sent, err error) string {
	a := Answer{Sent: sent}
	if err != nil {
		f := fault.Of(err)
		a = Answer{Code: f.Code, Msg: f.Msg}
	}
	out, _ := json.Marshal(a)
	return string(out)
}

// UnknownAnswer is encoded for requests an earlier holder never finished.
func UnknownAnswer() string { return encodeAnswer(nil, Unknown()) }

// DecodeAnswer reads an outbox row's result.
func DecodeAnswer(raw string) (*Sent, error) {
	var a Answer
	if err := json.Unmarshal([]byte(raw), &a); err != nil {
		return nil, err
	}
	if a.Sent == nil {
		return nil, &fault.Fault{Code: a.Code, Msg: a.Msg}
	}
	return a.Sent, nil
}
