package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/pill-tech/pill-signal/internal/signal"
	"github.com/pill-tech/pill-signal/internal/signaltest"
	"github.com/pill-tech/pill-signal/internal/store"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// buffer is a writer two goroutines may share.
type buffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// box is one profile's store and the command line over it.
type box struct {
	t   *testing.T
	srv *signaltest.Server
	dir string
	env map[string]string
}

func newBox(t *testing.T, srv *signaltest.Server) *box {
	return &box{t: t, srv: srv, dir: filepath.Join(t.TempDir(), "profile")}
}

func (b *box) getenv(name string) string { return b.env[name] }

func (b *box) run(args ...string) (out, errs string, code int) {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(b.t.Context(), time.Minute)
	defer cancel()
	var o, e buffer
	code = Run(ctx, "0.0.0-test", append([]string{"--store", b.dir}, args...), b.getenv, &o, &e)
	return o.String(), e.String(), code
}

// ok runs a command that must work, and reads its data into v.
func (b *box) ok(v any, args ...string) {
	b.t.Helper()
	out, errs, code := b.run(append([]string{"--json"}, args...)...)
	if code != 0 {
		b.t.Fatalf("%v: exit %d\n%s%s", args, code, out, errs)
	}
	var page struct {
		Success bool
		Data    json.RawMessage
	}
	if err := json.Unmarshal([]byte(out), &page); err != nil || !page.Success {
		b.t.Fatalf("%v printed %q: %v", args, out, err)
	}
	if v != nil {
		check(b.t, json.Unmarshal(page.Data, v))
	}
}

// fails runs a command that must not work, and checks its code and status.
func (b *box) fails(code string, exit int, args ...string) {
	b.t.Helper()
	out, errs, got := b.run(append([]string{"--json"}, args...)...)
	var page struct {
		Success bool
		Code    string
		Error   string
	}
	if err := json.Unmarshal([]byte(out), &page); err != nil || page.Success || page.Code != code || got != exit || page.Error == "" {
		b.t.Errorf("%v: exit %d, %s\n%s", args, got, out, errs)
	}
}

// link runs auth and has the phone scan its first code.
func (b *box) link(offer signaltest.Offer, args ...string) (errs string, code int) {
	b.t.Helper()
	r, w := io.Pipe()
	go func() {
		lines := bufio.NewScanner(r)
		for lines.Scan() {
			address := lines.Text()
			if !strings.HasPrefix(address, "sgnl://linkdevice?uuid=") || !strings.Contains(address, "&pub_key=") {
				b.t.Errorf("printed %q", address)
				continue
			}
			for range 200 {
				if b.srv.Scan(address, offer) == nil {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(b.t.Context(), time.Minute)
	defer cancel()
	var e buffer
	code = Run(ctx, "0.0.0-test", append([]string{"--store", b.dir, "auth", "--qr-format", "text", "--device-name", "Pill on test", "--idle-exit", "300ms"}, args...), b.getenv, w, &e)
	_ = w.Close()
	return e.String(), code
}

func (b *box) mustLink(offer signaltest.Offer) string {
	b.t.Helper()
	errs, code := b.link(offer)
	if code != 0 {
		b.t.Fatalf("auth: exit %d\n%s", code, errs)
	}
	return errs
}

// follow runs sync --follow until stop, which returns how it ended. It holds
// the store by the time this returns.
func (b *box) follow() (stop func() int, ended <-chan int) {
	ctx, cancel := context.WithCancel(b.t.Context())
	done := make(chan int, 1)
	var e buffer
	go func() {
		done <- Run(ctx, "0.0.0-test", []string{"--store", b.dir, "sync", "--follow", "--quiet"}, b.getenv, io.Discard, &e)
	}()
	stop = sync.OnceValue(func() int {
		cancel()
		select {
		case code := <-done:
			return code
		case <-time.After(20 * time.Second):
			b.t.Errorf("sync did not stop\n%s", e.String())
			return -1
		}
	})
	b.t.Cleanup(func() { cancel() })
	eventually(b.t, "sync holds the store", func() bool {
		lock, err := store.TryLock(b.dir)
		lock.Release()
		return errors.Is(err, store.ErrLocked)
	})
	return stop, done
}

type message struct {
	ID, Text, Sender string
	ChatID           string `json:"chat_id"`
	ChatName         string `json:"chat_name"`
	ChatKind         string `json:"chat_kind"`
	SenderName       string `json:"sender_name"`
	IsFromMe         bool   `json:"is_from_me"`
	MediaType        string `json:"media_type"`
	Timestamp        int64
	CreatedAt        string `json:"created_at"`
	EditedAt         string `json:"edited_at"`
	ExpiresIn        int64  `json:"expires_in_seconds"`
	ExpiresAt        string `json:"expires_at"`
	Reactions        []struct{ Emoji, Sender string }
	Attachments      []struct{ Available bool }
	ReplyTo          *struct{ ID string } `json:"reply_to"`
}

func (b *box) list(args ...string) []message {
	b.t.Helper()
	var page struct{ Messages []message }
	b.ok(&page, append([]string{"messages", "list", "--asc"}, args...)...)
	return page.Messages
}

func words(msgs []message) string {
	var out []string
	for _, m := range msgs {
		out = append(out, m.Text)
	}
	return strings.Join(out, "|")
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("never: %s", what)
}

func ms(at time.Time) uint64 { return uint64(at.UnixMilli()) }

type historyFrames struct{ frames []*backuppb.Frame }

func (h *historyFrames) person(id uint64, c *backuppb.Contact) {
	h.frames = append(h.frames, &backuppb.Frame{Item: &backuppb.Frame_Recipient{Recipient: &backuppb.Recipient{Id: id, Destination: &backuppb.Recipient_Contact{Contact: c}}}})
}

func (h *historyFrames) self(id uint64) {
	h.frames = append(h.frames, &backuppb.Frame{Item: &backuppb.Frame_Recipient{Recipient: &backuppb.Recipient{Id: id, Destination: &backuppb.Recipient_Self{Self: &backuppb.Self{}}}}})
}

func (h *historyFrames) chat(c *backuppb.Chat) {
	h.frames = append(h.frames, &backuppb.Frame{Item: &backuppb.Frame_Chat{Chat: c}})
}

func (h *historyFrames) item(i *backuppb.ChatItem) {
	h.frames = append(h.frames, &backuppb.Frame{Item: &backuppb.Frame_ChatItem{ChatItem: i}})
}

func (h *historyFrames) text(chat, author uint64, at time.Time, body string) *backuppb.ChatItem {
	i := &backuppb.ChatItem{ChatId: chat, AuthorId: author, DateSent: ms(at), Item: &backuppb.ChatItem_StandardMessage{StandardMessage: &backuppb.StandardMessage{Text: &backuppb.Text{Body: body}}}}
	h.item(i)
	return i
}

func filePointer(f signaltest.File, kind string, uploaded time.Time) *backuppb.FilePointer {
	return &backuppb.FilePointer{ContentType: &kind, LocatorInfo: &backuppb.FilePointer_LocatorInfo{
		Key: f.Key, Size: f.Size, TransitCdnKey: &f.CDNKey, TransitCdnNumber: proto.Uint32(3), TransitTierUploadTimestamp: proto.Uint64(ms(uploaded)),
		IntegrityCheck: &backuppb.FilePointer_LocatorInfo_PlaintextHash{PlaintextHash: f.PlaintextHash},
	}}
}

func TestLinkingBringsTheHistory(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	alice := srv.NewAccount("+15550100", "alice.01")
	ann, stranger := uuid.New(), uuid.New()
	alice.Contacts = []*signalpb.ContactRecord{{Aci: ann.String(), Username: "ann.42", GivenName: "Ann", E164: "+15550101"}}
	masterKey := bytes.Repeat([]byte{7}, 32)
	now := time.Now()

	h := &historyFrames{}
	h.self(1)
	h.person(2, &backuppb.Contact{Aci: ann[:], E164: proto.Uint64(15550101), Username: proto.String("ann.42"), SystemGivenName: "Ann", SystemFamilyName: "Lee"})
	h.person(3, &backuppb.Contact{Aci: stranger[:], ProfileGivenName: proto.String("Sam")})
	h.frames = append(h.frames, &backuppb.Frame{Item: &backuppb.Frame_Recipient{Recipient: &backuppb.Recipient{Id: 4, Destination: &backuppb.Recipient_Group{Group: &backuppb.Group{
		MasterKey: masterKey, Snapshot: &backuppb.Group_GroupSnapshot{
			Title:   &backuppb.Group_GroupAttributeBlob{Content: &backuppb.Group_GroupAttributeBlob_Title{Title: "Trip"}},
			Version: 3, Members: []*backuppb.Group_Member{{UserId: alice.ACI[:], Role: backuppb.Group_Member_ADMINISTRATOR}, {UserId: ann[:]}},
		},
	}}}}})
	h.chat(&backuppb.Chat{Id: 10, RecipientId: 2, ExpirationTimerMs: proto.Uint64(3_600_000), ExpireTimerVersion: 4})
	h.chat(&backuppb.Chat{Id: 11, RecipientId: 4})
	old := now.Add(-400 * 24 * time.Hour)
	h.text(10, 2, old, "an old invoice")
	h.text(10, 1, now.Add(-3*time.Hour), "my answer").GetStandardMessage().Reactions = []*backuppb.Reaction{{Emoji: "👍", AuthorId: 2, SentTimestamp: ms(now)}}
	gone := h.text(10, 2, now.Add(-2*time.Hour), "vanishedsecret")
	gone.ExpireStartDate, gone.ExpiresInMs = proto.Uint64(ms(now.Add(-90*time.Minute))), proto.Uint64(3_600_000)
	live := h.text(10, 2, now.Add(-50*time.Minute), "still here")
	live.ExpireStartDate, live.ExpiresInMs = proto.Uint64(ms(now.Add(-10*time.Minute))), proto.Uint64(3_600_000)
	edited := h.text(10, 2, now.Add(-30*time.Minute), "after the edit")
	edited.Revisions = []*backuppb.ChatItem{{DateSent: ms(now.Add(-40 * time.Minute))}}
	picture, stale, long := srv.PutFile([]byte("picture bytes")), srv.PutFile([]byte("old")), srv.PutFile([]byte(strings.Repeat("long text ", 500)+"needle"))
	pic := h.text(11, 3, now.Add(-20*time.Minute), "look")
	pic.GetStandardMessage().Attachments = []*backuppb.MessageAttachment{
		{Pointer: filePointer(picture, "image/jpeg", now)}, {Pointer: filePointer(stale, "image/jpeg", now.Add(-46*24*time.Hour))},
	}
	h.text(11, 2, now.Add(-10*time.Minute), "long text").GetStandardMessage().LongText = filePointer(long, "text/x-signal-plain", now)
	h.item(&backuppb.ChatItem{ChatId: 11, AuthorId: 2, DateSent: ms(now.Add(-9 * time.Minute)), Item: &backuppb.ChatItem_RemoteDeletedMessage{RemoteDeletedMessage: &backuppb.RemoteDeletedMessage{}}})
	h.item(&backuppb.ChatItem{ChatId: 11, AuthorId: 2, DateSent: ms(now.Add(-8 * time.Minute)), Item: &backuppb.ChatItem_ViewOnceMessage{ViewOnceMessage: &backuppb.ViewOnceMessage{Attachment: &backuppb.MessageAttachment{Pointer: filePointer(picture, "image/jpeg", now)}}}})
	// Chats and people the archive does not explain are passed over.
	h.text(99, 2, now, "no such chat")
	h.text(11, 99, now, "no such author")

	errs := b.mustLink(signaltest.Offer{Account: alice, History: h.frames})
	at := 0
	for _, phase := range []string{"waiting_scan\n", "linked\n", "transferring_history\n", "transferring_history messages=7\n", "ready\n"} {
		i := strings.Index(errs[at:], "PILL_SIGNAL_PHASE="+phase)
		if i < 0 {
			t.Fatalf("no %q in its place in\n%s", phase, errs)
		}
		at += i
	}

	var status map[string]any
	b.ok(&status, "auth", "status")
	want := map[string]any{"authenticated": true, "aci": alice.ACI.String(), "phone": "+15550100", "username": "alice.01", "device_id": 2.0, "history_synced": true, "history": "done"}
	if fmt.Sprint(status) != fmt.Sprint(want) {
		t.Errorf("status %v", status)
	}

	for _, who := range []string{"+15550101", "@ann.42", ann.String()} {
		msgs := b.list("--chat", who)
		if got := words(msgs); got != "an old invoice|my answer|still here|after the edit" {
			t.Fatalf("chat with %s: %s", who, got)
		}
	}
	msgs := b.list("--chat", ann.String())
	if m := msgs[1]; !m.IsFromMe || m.Reactions[0].Emoji != "👍" || m.ChatName != "Ann Lee" {
		t.Errorf("%+v", m)
	}
	if m := msgs[2]; m.ExpiresIn != 3600 || m.ExpiresAt != time.UnixMilli(int64(ms(now.Add(50*time.Minute)))).UTC().Format("2006-01-02T15:04:05.000Z") {
		t.Errorf("%+v", m)
	}
	if m := msgs[3]; m.ID != fmt.Sprintf("%s:%d", ann, ms(now.Add(-40*time.Minute))) || m.Timestamp != int64(ms(now.Add(-30*time.Minute))) || m.EditedAt == "" {
		t.Errorf("%+v", m)
	}
	gid, err := libsignalgo.GroupMasterKey(masterKey).GroupIdentifier()
	check(t, err)
	group := b.list("--chat", gid.String())
	if len(group) != 3 || group[0].ChatName != "Trip" || group[0].ChatKind != "group" || group[0].SenderName != "Sam" || group[0].MediaType != "image" ||
		!group[0].Attachments[0].Available || group[0].Attachments[1].Available || group[2].MediaType != "view_once" || len(group[2].Attachments) != 0 {
		t.Errorf("%+v", group)
	}

	// The rest of a long text and the pictures are fetched after the link.
	b.ok(nil, "sync", "--idle-exit", "1s")
	eventually(t, "the long text is whole", func() bool {
		var found struct{ Messages []message }
		b.ok(&found, "messages", "search", "needle")
		return len(found.Messages) == 1
	})
	var found struct{ Messages []message }
	b.ok(&found, "messages", "search", "INVOICE", "--chat", "+15550101")
	if words(found.Messages) != "an old invoice" {
		t.Errorf("search: %s", words(found.Messages))
	}
	// Off the server by now, the picture is in the cache.
	srv.DropBlob(picture.CDNKey)
	srv.DropBlob(stale.CDNKey)
	out := filepath.Join(t.TempDir(), "p.jpg")
	b.ok(nil, "media", "download", "--message", group[0].ID, "--output", out)
	if raw, err := os.ReadFile(out); err != nil || string(raw) != "picture bytes" {
		t.Errorf("%q %v", raw, err)
	}
	b.fails("REFUSED", 7, "media", "download", "--message", group[0].ID, "--output", out)
	b.ok(nil, "media", "download", "--message", group[0].ID, "--output", out, "--force")
	b.fails("USAGE", 2, "media", "download", "--message", group[0].ID, "--output", "p.jpg")
	b.fails("NOT_FOUND", 6, "media", "download", "--message", group[0].ID, "--index", "1", "--output", out+"2")
	b.fails("NOT_FOUND", 6, "media", "download", "--message", group[2].ID, "--output", out+"2")

	var groups struct {
		Groups []struct {
			Title   string
			Members []struct {
				Name  string
				Admin bool
			}
		}
	}
	b.ok(&groups, "groups", "list")
	if len(groups.Groups) != 1 || groups.Groups[0].Title != "Trip" || len(groups.Groups[0].Members) != 2 || groups.Groups[0].Members[1].Name != "Ann Lee" {
		t.Errorf("%+v", groups)
	}
	var people []struct {
		Resolved                   bool
		ACI, Name, Phone, Username string
	}
	b.ok(&people, "contacts", "resolve", "+15550101", "@nobody.99")
	if len(people) != 2 || people[0].ACI != ann.String() || people[0].Username != "ann.42" || people[1].Resolved {
		t.Errorf("%+v", people)
	}
	var chats struct {
		Chats []struct{ Name string }
	}
	b.ok(&chats, "chats", "list")
	if len(chats.Chats) != 2 || chats.Chats[0].Name != "Trip" {
		t.Errorf("%+v", chats)
	}

	// What had expired in the archive never touched the disk for good.
	for _, name := range []string{"signal.db", "signal.db-wal"} {
		raw, err := os.ReadFile(filepath.Join(b.dir, name))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte("vanishedsecret")) {
			t.Errorf("%s holds an expired message", name)
		}
	}
}

func TestHistoryThatFailsIsTriedAgain(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	alice := srv.NewAccount("+15550100", "")
	ann := uuid.New()
	h := &historyFrames{}
	h.self(1)
	h.person(2, &backuppb.Contact{Aci: ann[:]})
	h.chat(&backuppb.Chat{Id: 10, RecipientId: 2})
	h.text(10, 2, time.Now(), "hello")
	key := "archive-" + alice.ACI.String()
	// Whole but for its last byte: nothing of it may be kept.
	offer := signaltest.Offer{Account: alice, History: h.frames}
	srv.Tamper(key)
	errs, code := b.link(offer)
	if code != 0 || !strings.Contains(errs, "PILL_SIGNAL_PHASE=ready") {
		t.Fatalf("exit %d\n%s", code, errs)
	}
	var status struct {
		Authenticated bool
		HistorySynced bool `json:"history_synced"`
		History       string
	}
	b.ok(&status, "auth", "status")
	if !status.Authenticated || status.HistorySynced || status.History != "pending" || len(b.list()) != 0 {
		t.Errorf("%+v", status)
	}
	srv.Untamper(key)
	b.ok(nil, "sync", "--idle-exit", "300ms")
	b.ok(&status, "auth", "status")
	if !status.HistorySynced || words(b.list()) != "hello" {
		t.Errorf("%+v %s", status, words(b.list()))
	}
}

func TestLinksThatDoNotComeAbout(t *testing.T) {
	for _, c := range []struct {
		offer signaltest.Offer
		code  string
		exit  int
	}{
		{signaltest.Offer{Refuse: 411}, "DEVICE_LIMIT_REACHED", 41},
		{signaltest.Offer{Refuse: 403}, "LINK_EXPIRED", 42},
		{signaltest.Offer{Refuse: 429}, "RATE_LIMITED", 10},
		{signaltest.Offer{HistoryError: "RELINK_REQUESTED"}, "RELINK_REQUESTED", 44},
	} {
		t.Run(c.code, func(t *testing.T) {
			srv := signaltest.New(t)
			b := newBox(t, srv)
			c.offer.Account = srv.NewAccount("+15550100", "")
			errs, code := b.link(c.offer)
			if code != c.exit || !strings.Contains(errs, "PILL_SIGNAL_ERROR="+c.code+"\n") || strings.Contains(errs, "PHASE=ready") {
				t.Errorf("exit %d\n%s", code, errs)
			}
			var status struct{ Authenticated bool }
			b.ok(&status, "auth", "status")
			if status.Authenticated || srv.Devices(c.offer.Account) != 0 {
				t.Errorf("%+v, %d devices", status, srv.Devices(c.offer.Account))
			}
		})
	}
}

func TestAnAccountWithoutANumber(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	b.mustLink(signaltest.Offer{Account: srv.NewAccount("", "alice.01"), HistoryError: "CONTINUE_WITHOUT_UPLOAD"})
	var status struct {
		Authenticated   bool
		Phone, Username *string
		HistorySynced   bool `json:"history_synced"`
		History         string
	}
	b.ok(&status, "auth", "status")
	if !status.Authenticated || status.Phone != nil || status.Username == nil || *status.Username != "alice.01" || status.HistorySynced || status.History != "declined" {
		t.Errorf("%+v", status)
	}
	bob := srv.NewPeer(srv.NewAccount("", "bob.02"))
	b.ok(nil, "send", "text", "--to", bob.Account.ACI.String(), "--message", "no numbers here")
	bob.Text("no numbers here")
}

func TestFollowKeepsCurrentAndQuiet(t *testing.T) {
	was := signal.SweepEvery
	signal.SweepEvery = 200 * time.Millisecond
	defer func() { signal.SweepEvery = was }()
	srv := signaltest.New(t)
	b := newBox(t, srv)
	alice := srv.NewAccount("+15550100", "")
	b.mustLink(signaltest.Offer{Account: alice})
	bob := srv.NewPeer(srv.NewAccount("+15550102", ""))
	tablet := srv.NewPeer(alice)
	chat := bob.Account.ACI.String()

	// Sent while nothing runs here: it waits on the server.
	first := bob.Send(alice.ACI, &signalpb.DataMessage{Body: proto.String("waiting")})
	stop, _ := b.follow()
	eventually(t, "the waiting message came", func() bool { return words(b.list("--chat", chat)) == "waiting" })

	edit := bob.Edit(alice.ACI, first, &signalpb.DataMessage{Body: proto.String("waited")})
	bob.Send(alice.ACI, &signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{Emoji: proto.String("🎉"), TargetAuthorAciBinary: bob.Account.ACI[:], TargetSentTimestamp: &edit}})
	oops := bob.Send(alice.ACI, &signalpb.DataMessage{Body: proto.String("oops")})
	eventually(t, "oops came", func() bool { return words(b.list("--chat", chat)) == "waited|oops" })
	bob.Send(alice.ACI, &signalpb.DataMessage{Delete: &signalpb.DataMessage_Delete{TargetSentTimestamp: &oops}})
	eventually(t, "it was edited, reacted to and the other deleted", func() bool {
		m := b.list("--chat", chat)
		return words(m) == "waited" && len(m[0].Reactions) == 1 && m[0].Timestamp == int64(edit)
	})

	// The member's own words from another device, and what they delete there.
	mine := tablet.Send(bob.Account.ACI, &signalpb.DataMessage{Body: proto.String("from the tablet")})
	eventually(t, "own message came", func() bool {
		m := b.list("--chat", chat)
		return words(m) == "waited|from the tablet" && m[1].IsFromMe
	})
	tablet.SendSync(&signalpb.SyncMessage{Content: &signalpb.SyncMessage_DeleteForMe_{DeleteForMe: &signalpb.SyncMessage_DeleteForMe{
		MessageDeletes: []*signalpb.SyncMessage_DeleteForMe_MessageDeletes{{Messages: []*signalpb.AddressableMessage{{
			Author: &signalpb.AddressableMessage_AuthorServiceIdBinary{AuthorServiceIdBinary: alice.ACI[:]}, SentTimestamp: &mine,
		}}}},
	}}})
	eventually(t, "own message was deleted here too", func() bool { return words(b.list("--chat", chat)) == "waited" })

	// A message with a timer, and its file, go in time.
	f := srv.PutFile([]byte("brief"))
	kind := "image/png"
	bob.Send(alice.ACI, &signalpb.DataMessage{Body: proto.String("brief"), ExpireTimer: proto.Uint32(3), ExpireTimerVersion: proto.Uint32(2), Attachments: []*signalpb.AttachmentPointer{{
		AttachmentIdentifier: &signalpb.AttachmentPointer_CdnKey{CdnKey: f.CDNKey}, CdnNumber: proto.Uint32(3), Key: f.Key, Digest: f.Digest, Size: &f.Size, ContentType: &kind,
	}}})
	files := func() int {
		entries, err := os.ReadDir(filepath.Join(b.dir, "media"))
		check(t, err)
		return len(entries)
	}
	eventually(t, "the brief message came with its file", func() bool { return words(b.list("--chat", chat)) == "waited|brief" && files() == 1 })
	eventually(t, "it is gone with its file", func() bool { return words(b.list("--chat", chat)) == "waited" && files() == 0 })

	// Handed to the running sync, with the chat's timer.
	var sent struct {
		Timestamp int64
		ID        string
	}
	b.ok(&sent, "send", "text", "--to", chat, "--message", "over to you", "--reply-to", fmt.Sprint(edit))
	dm := bob.Text("over to you")
	if dm.GetExpireTimer() != 3 || dm.GetExpireTimerVersion() != 2 || dm.GetQuote().GetId() != edit || dm.GetQuote().GetText() != "waited" || int64(dm.GetTimestamp()) != sent.Timestamp {
		t.Errorf("%v", dm)
	}
	tablet.Text("over to you")
	b.fails("NOT_FOUND", 6, "send", "text", "--to", chat, "--message", "x", "--reply-to", "123")
	b.fails("STORE_LOCKED", 5, "sync", "--lock-wait", "0s")
	b.fails("STORE_LOCKED", 5, "auth", "logout", "--lock-wait", "100ms")

	if code := stop(); code != 0 {
		t.Errorf("sync ended with %d", code)
	}
	for _, kind := range bob.Receipts() {
		if kind != signalpb.ReceiptMessage_DELIVERY {
			t.Errorf("sent a %v receipt", kind)
		}
	}
	if bob.Typing() != 0 {
		t.Error("sent a typing notice")
	}
}

func TestSendingAlone(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	alice := srv.NewAccount("+15550100", "")
	b.mustLink(signaltest.Offer{Account: alice})
	bob := srv.NewPeer(srv.NewAccount("+15550102", ""))
	to := bob.Account.ACI.String()

	type result struct {
		ID, ChatID string
		Timestamp  int64
	}
	var text result
	b.ok(&text, "send", "text", "--to", to, "--message", "--read-only is just words")
	bob.Text("--read-only is just words")

	long := strings.Repeat("ä", 3000)
	b.ok(nil, "send", "text", "--to", to, "--message", long)
	dm := bob.Text(strings.Repeat("ä", 1024))
	body, err := signalmeow.DownloadAttachmentWithPointer(t.Context(), dm.Attachments[0], nil, nil)
	if err != nil || string(body) != long || dm.Attachments[0].GetContentType() != "text/x-signal-plain" {
		t.Errorf("long text: %d bytes, %v", len(body), err)
	}

	path := filepath.Join(t.TempDir(), "notes.txt")
	check(t, os.WriteFile(path, []byte("file body"), 0o600))
	var file result
	b.ok(&file, "send", "file", "--to", to, "--file", path, "--caption", "see this")
	dm = bob.Text("see this")
	body, err = signalmeow.DownloadAttachmentWithPointer(t.Context(), dm.Attachments[0], nil, nil)
	if err != nil || string(body) != "file body" || dm.Attachments[0].GetFileName() != "notes.txt" || dm.Attachments[0].GetContentType() != "text/plain" {
		t.Errorf("%q %v %v", body, dm.Attachments, err)
	}
	if left, err := os.ReadDir(filepath.Join(b.dir, "outbox")); err != nil || len(left) != 0 {
		t.Errorf("left %v %v", left, err)
	}

	// An edit keeps the message's file.
	var edit result
	b.ok(&edit, "edit", "--to", to, "--target", fmt.Sprint(file.Timestamp), "--message", "see that")
	em := bob.Next(func(e *events.ChatEvent) bool { _, ok := e.Event.(*signalpb.EditMessage); return ok }).Event.(*signalpb.EditMessage)
	if int64(em.GetTargetSentTimestamp()) != file.Timestamp || em.DataMessage.GetBody() != "see that" || len(em.DataMessage.Attachments) != 1 || edit.ID != file.ID {
		t.Errorf("%v", em)
	}
	b.ok(nil, "react", "--to", to, "--target", fmt.Sprint(edit.Timestamp), "--emoji", "👍")
	r := bob.Next(func(e *events.ChatEvent) bool {
		d, ok := e.Event.(*signalpb.DataMessage)
		return ok && d.Reaction != nil
	}).Event.(*signalpb.DataMessage).Reaction
	if r.GetEmoji() != "👍" || r.GetRemove() || int64(r.GetTargetSentTimestamp()) != edit.Timestamp {
		t.Errorf("%v", r)
	}
	b.ok(nil, "react", "--to", to, "--target", fmt.Sprint(edit.Timestamp), "--emoji", "👍", "--remove")
	b.ok(nil, "delete", "--to", to, "--target", fmt.Sprint(text.Timestamp))
	d := bob.Next(func(e *events.ChatEvent) bool { d, ok := e.Event.(*signalpb.DataMessage); return ok && d.Delete != nil }).Event.(*signalpb.DataMessage).Delete
	if int64(d.GetTargetSentTimestamp()) != text.Timestamp {
		t.Errorf("%v", d)
	}
	msgs := b.list("--chat", to)
	if words(msgs) != long+"|see that" || msgs[1].ID != file.ID || len(msgs[1].Reactions) != 0 || msgs[1].MediaType != "document" {
		t.Errorf("%d messages kept: %+v", len(msgs), msgs[1:])
	}

	theirs := bob.Send(alice.ACI, &signalpb.DataMessage{Body: proto.String("mine")})
	b.ok(nil, "sync", "--idle-exit", "300ms")
	b.fails("REFUSED", 7, "delete", "--to", to, "--target", fmt.Sprint(theirs))
	b.fails("REFUSED", 7, "edit", "--to", to, "--target", fmt.Sprint(theirs), "--message", "x")
	b.fails("NOT_FOUND", 6, "send", "text", "--to", uuid.NewString(), "--message", "x")
	b.fails("USAGE", 2, "send", "text", "--to", "Bob", "--message", "x")
	b.fails("USAGE", 2, "send", "file", "--to", to, "--file", "notes.txt")
	// Not the keys, by any name.
	link := filepath.Join(t.TempDir(), "innocent.txt")
	check(t, os.Symlink(filepath.Join(b.dir, "signal.db"), link))
	for _, path := range []string{link, filepath.Join(b.dir, "signal.db"), filepath.Join(b.dir, "media", "..", "signal.db")} {
		b.fails("REFUSED", 7, "send", "file", "--to", to, "--file", path)
	}

	// To oneself.
	b.ok(nil, "send", "text", "--to", "+15550100", "--message", "note")
	if m := b.list("--chat", alice.ACI.String()); words(m) != "note" || m[0].ChatName != "Note to Self" {
		t.Errorf("%+v", m)
	}
}

func TestARevokedDevice(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	alice := srv.NewAccount("+15550100", "")
	b.mustLink(signaltest.Offer{Account: alice})
	bob := srv.NewPeer(srv.NewAccount("", ""))
	bob.Send(alice.ACI, &signalpb.DataMessage{Body: proto.String("stays")})
	bob.Send(alice.ACI, &signalpb.DataMessage{Body: proto.String("timed"), ExpireTimer: proto.Uint32(86400)})
	b.ok(nil, "sync", "--idle-exit", "500ms")
	if words(b.list()) != "stays|timed" {
		t.Fatalf("got %s", words(b.list()))
	}
	srv.Revoke(alice)
	b.fails("SESSION_REVOKED", 40, "sync", "--follow", "--quiet")
	if _, err := os.Stat(filepath.Join(b.dir, "SESSION_REVOKED")); err != nil {
		t.Error(err)
	}
	// No sync will come to remove the timed one.
	if words(b.list()) != "stays" {
		t.Errorf("got %s", words(b.list()))
	}
	b.fails("SESSION_REVOKED", 40, "sync", "--follow", "--quiet")
	b.fails("SESSION_REVOKED", 40, "send", "text", "--to", bob.Account.ACI.String(), "--message", "x")
	var status struct{ Authenticated, Revoked bool }
	b.ok(&status, "auth", "status")
	if status.Authenticated || !status.Revoked {
		t.Errorf("%+v", status)
	}

	// Linked again, the marker goes and the messages stay.
	b.mustLink(signaltest.Offer{Account: alice})
	b.ok(&status, "auth", "status")
	if _, err := os.Stat(filepath.Join(b.dir, "SESSION_REVOKED")); !os.IsNotExist(err) || words(b.list()) != "stays" {
		t.Errorf("%v %s", err, words(b.list()))
	}
	// Another account's store keeps nothing of this one's.
	srv.Revoke(alice)
	b.fails("SESSION_REVOKED", 40, "sync")
	b.mustLink(signaltest.Offer{Account: srv.NewAccount("+15550109", "")})
	if len(b.list()) != 0 {
		t.Error("one account's messages came with another's")
	}
}

func TestLogout(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	alice := srv.NewAccount("+15550100", "")
	b.mustLink(signaltest.Offer{Account: alice})
	b.ok(nil, "auth", "logout")
	var status struct{ Authenticated, Revoked bool }
	b.ok(&status, "auth", "status")
	if srv.Devices(alice) != 0 || status.Authenticated || status.Revoked {
		t.Errorf("%d devices, %+v", srv.Devices(alice), status)
	}
	b.fails("NOT_LINKED", 4, "sync", "--follow")
	b.fails("NOT_LINKED", 4, "send", "text", "--to", uuid.NewString(), "--message", "x")
	b.ok(nil, "auth", "logout")
}

func TestReadOnlyRefusesBeforeAnything(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	writes := [][]string{
		{"auth"}, {"auth", "logout"}, {"sync"}, {"sync", "--follow", "--quiet"}, {"send", "text", "--to", uuid.NewString(), "--message", "x"},
		{"send", "file"}, {"react"}, {"edit"}, {"delete"},
	}
	for _, args := range writes {
		b.env = map[string]string{ReadOnlyEnv: "1"}
		b.fails("READ_ONLY", 3, args...)
		b.fails("READ_ONLY", 3, append([]string{"--read-only=false"}, args...)...)
		b.env[ReadOnlyEnv] = "readonly-please"
		b.fails("READ_ONLY", 3, args...)
		b.env = nil
		b.fails("READ_ONLY", 3, append(slices.Clone(args), "--read-only")...)
	}
	if _, err := os.Stat(b.dir); !os.IsNotExist(err) {
		t.Errorf("a refused run made the store: %v", err)
	}
	b.mustLink(signaltest.Offer{Account: srv.NewAccount("+15550100", "")})
	before := srv.Requests("")
	b.env = map[string]string{ReadOnlyEnv: "1"}
	for _, args := range [][]string{{"auth", "status"}, {"chats", "list"}, {"messages", "list"}, {"messages", "search", "x"}, {"contacts", "list"}, {"contacts", "resolve", "+15550100"}, {"groups", "list"}} {
		b.ok(nil, args...)
	}
	b.fails("NOT_FOUND", 6, "media", "download", "--message", "x", "--output", "/x")
	b.fails("READ_ONLY", 3, "media", "download", "--message", "x", "--output", "/x", "--force")
	b.fails("REFUSED", 7, "media", "download", "--message", "x", "--output", filepath.Join(b.dir, "media", "x"))
	if srv.Requests("") != before {
		t.Error("a read asked the server something")
	}
	// Every command says which it is.
	for _, c := range commands {
		if refused := slices.ContainsFunc(writes, func(w []string) bool { return strings.HasPrefix(strings.Join(w, " ")+" ", c.path+" ") }); refused == c.reads {
			t.Errorf("%s: reads is %v", c.path, c.reads)
		}
	}
}

func TestSlowSends(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	b.mustLink(signaltest.Offer{Account: srv.NewAccount("+15550100", "")})
	bob := srv.NewPeer(srv.NewAccount("", ""))
	to := bob.Account.ACI.String()
	stop, _ := b.follow()
	b.ok(nil, "send", "text", "--to", to, "--message", "the first one opens the session")
	bob.Text("the first one opens the session")

	// Under way when its time is up, it is waited for all the same.
	srv.Slow(7 * time.Second)
	b.ok(nil, "send", "text", "--to", to, "--message", "slow", "--timeout", "5s")
	stop()
	// Alone, it says it does not know, and never that it was not sent.
	b.fails("OUTCOME_UNKNOWN", 13, "send", "text", "--to", to, "--message", "slower", "--timeout", "5s")
	srv.Slow(0)

	// Whoever holds the store takes no messages: it is taken back unsent.
	lock, err := store.TryLock(b.dir)
	check(t, err)
	defer lock.Release()
	b.fails("TIMEOUT", 12, "send", "text", "--to", to, "--message", "never", "--timeout", "5s")
	for _, m := range b.list("--chat", to) {
		if m.Text == "never" {
			t.Error("kept a message that was not sent")
		}
	}
}
