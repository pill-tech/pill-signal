package signal

import (
	"context"
	"errors"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/signaltest"
	"github.com/pill-tech/pill-signal/internal/store"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "s"), 5*time.Second)
	check(t, err)
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func scan(t *testing.T, srv *signaltest.Server, address string, offer signaltest.Offer) {
	for range 200 {
		if srv.Scan(address, offer) == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Error("the code could not be scanned")
}

// linked links a store and opens its session, not connected.
func linked(t *testing.T, srv *signaltest.Server, a *signaltest.Account) *Session {
	t.Helper()
	st := openStore(t)
	check(t, Link(t.Context(), st, zerolog.Nop(), LinkOptions{
		DeviceName: "test", Timeout: 20 * time.Second, Phase: func(string) {},
		Code: func(address string) { go scan(t, srv, address, signaltest.Offer{Account: a}) },
	}))
	s, err := Open(t.Context(), st, zerolog.Nop())
	check(t, err)
	return s
}

func TestLinkAddress(t *testing.T) {
	const good = "sgnl://linkdevice?capabilities=backup5%2Cnopni2&pub_key=BQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&uuid=d6c0c4b1-0000-4000-8000-000000000000"
	got, err := linkAddress(good)
	check(t, err)
	if want := "sgnl://linkdevice?uuid=d6c0c4b1-0000-4000-8000-000000000000&pub_key=BQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&capabilities=backup5%2Cnopni2"; got != want {
		t.Errorf("got %s", got)
	}
	if got, err = linkAddress(strings.Replace(good, "d6c0c4b1-0000-4000-8000-000000000000", "A5Np_x-Zq0", 1)); err != nil || !strings.Contains(got, "uuid=A5Np_x-Zq0&") {
		t.Errorf("an opaque id: %q %v", got, err)
	}
	for _, bad := range []string{
		"", "https://signal.org/?uuid=a&pub_key=b", strings.Replace(good, "linkdevice", "evil", 1), strings.Replace(good, "BQAA", "BAAA", 1),
		strings.Replace(good, "uuid=d6", "uuid=%0Ad6", 1), strings.Replace(good, "uuid=", "id=", 1),
	} {
		if got, err := linkAddress(bad); err == nil {
			t.Errorf("%q gave %q", bad, got)
		}
	}
}

func TestACodeIsReplacedAndScannedLater(t *testing.T) {
	was := qrLife
	qrLife = 300 * time.Millisecond
	defer func() { qrLife = was }()
	srv := signaltest.New(t)
	a := srv.NewAccount("+15550100", "")
	st := openStore(t)
	var codes []string
	var phases []string
	check(t, Link(t.Context(), st, zerolog.Nop(), LinkOptions{
		DeviceName: strings.Repeat("é", 80), Timeout: 20 * time.Second, Phase: func(p string) { phases = append(phases, p) },
		Code: func(address string) {
			codes = append(codes, address)
			if u, err := url.Parse(address); err != nil || u.Query().Get("uuid") == "" || strings.ContainsAny(address, " \n") {
				t.Errorf("code %q", address)
			}
			if len(codes) == 3 {
				go scan(t, srv, address, signaltest.Offer{Account: a})
			}
		},
	}))
	if len(codes) != 3 || codes[0] == codes[1] || strings.Join(phases, " ") != "waiting_scan linked" {
		t.Errorf("%d codes, phases %v", len(codes), phases)
	}
}

func TestNoOneScans(t *testing.T) {
	signaltest.New(t)
	err := Link(t.Context(), openStore(t), zerolog.Nop(), LinkOptions{DeviceName: "x", Timeout: 400 * time.Millisecond, Phase: func(string) {}, Code: func(string) {}})
	if !fault.Is(err, fault.LinkExpired) {
		t.Errorf("%v", err)
	}
}

func TestMentions(t *testing.T) {
	name := func(aci string) string {
		if strings.HasPrefix(aci, "2") {
			return "Ann"
		}
		return ""
	}
	ann := uuid.MustParse("22222222-2222-4222-8222-222222222222")
	at := func(start uint32) *signalpb.BodyRange {
		return &signalpb.BodyRange{Start: &start, Length: proto.Uint32(1), AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: ann[:]}}
	}
	// An emoji is two units long on the wire.
	if got := renderMentions("😀 \uFFFC hi \uFFFC", []*signalpb.BodyRange{at(3), at(8)}, name); got != "😀 @Ann hi @Ann" {
		t.Errorf("got %q", got)
	}
	if got := renderMentions("plain", []*signalpb.BodyRange{at(1), at(99)}, name); got != "plain" {
		t.Errorf("got %q", got)
	}
}

func TestOrderAt(t *testing.T) {
	now := time.Now().UnixMilli()
	year := (365 * 24 * time.Hour).Milliseconds()
	for _, c := range []struct{ sent, server, want int64 }{
		{now, now, now}, {now - 60_000, now, now - 60_000}, {now + 60_000, now, now + 60_000}, {now + 9*year, now, now}, {1, now, now}, {now - 5, 0, now - 5},
	} {
		if got := orderAt(c.sent, c.server); got != c.want {
			t.Errorf("%d by a server at %d: %d", c.sent-now, c.server-now, got-now)
		}
	}
	if orderAt(now+year, 0) > time.Now().UnixMilli() {
		t.Error("the future came through")
	}
	if millis(1<<63) != 0 || millis(1<<64-1) != 0 {
		t.Error("a time that is none was taken")
	}
}

func TestCutText(t *testing.T) {
	if got := cutText("aé", 2); got != "a" {
		t.Errorf("%q", got)
	}
	if got := cutText("abc", 3); got != "abc" {
		t.Errorf("%q", got)
	}
}

func TestContentType(t *testing.T) {
	for name, want := range map[string]string{"a.PNG": "image/png", "noext": "text/plain", "a.weird-ext": "text/plain"} {
		if got := contentType(name, []byte("hello")); got != want {
			t.Errorf("%s: %s", name, got)
		}
	}
}

// TestHostileEvents: whatever a message holds, it is taken or passed over,
// and never stops the ones after it.
func TestHostileEvents(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	ann, now := uuid.New(), uint64(time.Now().UnixMilli())
	info := events.MessageInfo{Sender: ann, ChatID: ann.String(), ServerTimestamp: now}
	group := events.MessageInfo{Sender: ann, ChatID: "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=", ServerTimestamp: now}
	self := s.Client.Store.ACI
	dm := func(m *signalpb.DataMessage) *signalpb.DataMessage {
		if m.Timestamp == nil {
			now++
			m.Timestamp = proto.Uint64(now)
		}
		return m
	}
	mine := now
	check(t, s.chatEvent(t.Context(), &events.ChatEvent{Info: events.MessageInfo{Sender: self, ChatID: ann.String(), ServerTimestamp: now}, Event: dm(&signalpb.DataMessage{Timestamp: &mine, Body: proto.String("mine")})}))
	short := make([]byte, 3)
	for i, raw := range []events.SignalEvent{
		&events.ChatEvent{Info: info, Event: (*signalpb.DataMessage)(nil)},
		&events.ChatEvent{Info: info, Event: &signalpb.DataMessage{}},
		&events.ChatEvent{Info: info, Event: &signalpb.EditMessage{}},
		&events.ChatEvent{Info: info, Event: dm(&signalpb.DataMessage{Timestamp: proto.Uint64(1<<64 - 1), Body: proto.String("x")})},
		&events.ChatEvent{Info: info, Event: dm(&signalpb.DataMessage{Attachments: []*signalpb.AttachmentPointer{{}, {Key: short, Digest: short, AttachmentIdentifier: &signalpb.AttachmentPointer_CdnId{CdnId: 1<<64 - 1}}}})},
		&events.ChatEvent{Info: info, Event: dm(&signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{TargetAuthorAciBinary: short}})},
		// Someone else's message is not theirs to delete or edit.
		&events.ChatEvent{Info: info, Event: dm(&signalpb.DataMessage{Delete: &signalpb.DataMessage_Delete{TargetSentTimestamp: &mine}})},
		&events.ChatEvent{Info: info, Event: &signalpb.EditMessage{TargetSentTimestamp: &mine, DataMessage: dm(&signalpb.DataMessage{Body: proto.String("changed")})}},
		&events.ChatEvent{Info: info, Event: dm(&signalpb.DataMessage{AdminDelete: &signalpb.DataMessage_AdminDelete{TargetAuthorAciBinary: self[:], TargetSentTimestamp: &mine}})},
		&events.ChatEvent{Info: group, Event: dm(&signalpb.DataMessage{GroupV2: &signalpb.GroupContextV2{}, AdminDelete: &signalpb.DataMessage_AdminDelete{TargetAuthorAciBinary: self[:], TargetSentTimestamp: &mine}})},
		&events.DeleteForMe{SyncMessage_DeleteForMe: &signalpb.SyncMessage_DeleteForMe{
			MessageDeletes:      []*signalpb.SyncMessage_DeleteForMe_MessageDeletes{{Messages: []*signalpb.AddressableMessage{{}}}},
			ConversationDeletes: []*signalpb.SyncMessage_DeleteForMe_ConversationDelete{{}},
			AttachmentDeletes:   []*signalpb.SyncMessage_DeleteForMe_AttachmentDelete{{}},
		}},
	} {
		if !s.handle(raw) {
			t.Fatalf("event %d was not taken: %v", i, s.Err())
		}
	}
	chat, err := s.Store.ResolveChat(t.Context(), ann.String())
	check(t, err)
	page, err := s.Store.List(t.Context(), store.ListOptions{Chat: chat, Limit: 10, Asc: true})
	check(t, err)
	if len(page.Messages) != 2 || page.Messages[0].Text == nil || *page.Messages[0].Text != "mine" || page.Messages[1].Attachments[0].Available {
		t.Errorf("%d messages: %+v", len(page.Messages), page.Messages)
	}
}

func TestAnUnwritableStoreEndsTheSession(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	check(t, s.Store.Close())
	ann := uuid.New()
	evt := &events.ChatEvent{
		Info:  events.MessageInfo{Sender: ann, ChatID: ann.String()},
		Event: &signalpb.DataMessage{Timestamp: proto.Uint64(uint64(time.Now().UnixMilli())), Body: proto.String("x")},
	}
	if s.handle(evt) {
		t.Error("acknowledged a message that was not stored")
	}
	if s.Err() == nil {
		t.Error("the session went on")
	}
}

func TestSendFaults(t *testing.T) {
	lost := errors.New("retried 3 times, giving up")
	for _, c := range []struct {
		err          error
		begun, group bool
		want         string
	}{
		{signalmeow.ErrRateLimited, false, false, fault.RateLimited},
		{signalmeow.ErrRateLimited, true, false, fault.RateLimited},
		{signalmeow.ErrRateLimited, true, true, fault.OutcomeUnknown},
		{signalmeow.ErrUnregisteredUser, true, false, fault.NotFound},
		{lost, true, false, fault.OutcomeUnknown},
		{lost, true, true, fault.OutcomeUnknown},
		{lost, false, false, fault.Internal},
		{context.DeadlineExceeded, true, false, fault.OutcomeUnknown},
		{context.DeadlineExceeded, false, false, fault.Timeout},
		{store.ErrNotFound, false, false, fault.NotFound},
	} {
		if got := fault.Of(sendFault(c.err, c.begun, c.group)).Code; got != c.want {
			t.Errorf("%v, begun %v, group %v: %s", c.err, c.begun, c.group, got)
		}
	}
	sent, err := DecodeAnswer(encodeAnswer(&Sent{ChatID: "c", Timestamp: 5}, nil))
	if err != nil || sent.Timestamp != 5 {
		t.Errorf("%+v %v", sent, err)
	}
	if _, err = DecodeAnswer(UnknownAnswer()); !fault.Is(err, fault.OutcomeUnknown) {
		t.Error(err)
	}
}
