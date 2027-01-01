package signal

import (
	"context"
	"database/sql"
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/signaltest"
	"github.com/pill-tech/pill-signal/internal/store"
)

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("never: %s", what)
}

// words lists every message in the store, oldest first.
func words(t *testing.T, st *store.Store) string {
	t.Helper()
	page, err := st.List(t.Context(), store.ListOptions{Asc: true, Limit: 100})
	check(t, err)
	var out []string
	for _, m := range page.Messages {
		if m.Text != nil {
			out = append(out, *m.Text)
		}
	}
	return strings.Join(out, "|")
}

// count asks the store's database something this package's own code need not.
func count(t *testing.T, st *store.Store, query string) (n int) {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+filepath.Join(st.Dir(), "signal.db")+"?_busy_timeout=5000&_query_only=on")
	check(t, err)
	defer func() { _ = db.Close() }()
	check(t, db.QueryRow(query).Scan(&n))
	return n
}

func timed(text string) *store.NewMessage {
	now := time.Now().UnixMilli()
	return &store.NewMessage{ChatID: uuid.NewString(), Sender: uuid.NewString(), SentAt: now, ReceivedAt: now, Text: text, ExpiresIn: 86400}
}

func TestCloseWaitsForWhoeverWrites(t *testing.T) {
	srv := signaltest.New(t)
	for name, begin := range map[string]func(s *Session, busy <-chan struct{}){
		"a worker": func(s *Session, busy <-chan struct{}) {
			s.run(t.Context(), func(context.Context) { <-busy })
		},
		"a handler": func(s *Session, busy <-chan struct{}) {
			if !s.storing.enter() {
				t.Fatal("the door is shut")
			}
			go func() {
				<-busy
				s.storing.leave()
			}()
		},
	} {
		s := linked(t, srv, srv.NewAccount("+15550100", ""))
		busy, closed := make(chan struct{}), make(chan bool, 1)
		begin(s, busy)
		go func() { closed <- s.Close(20 * time.Second) }()
		select {
		case <-closed:
			t.Errorf("closed with %s busy", name)
			close(busy)
			continue
		case <-time.After(300 * time.Millisecond):
		}
		close(busy)
		if !<-closed {
			t.Errorf("says %s was left", name)
		}
	}
}

func TestNothingIsTakenAfterClose(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	s.Close(5 * time.Second)
	ann := uuid.New()
	if s.handle(&events.ChatEvent{
		Info:  events.MessageInfo{Sender: ann, ChatID: ann.String()},
		Event: &signalpb.DataMessage{Timestamp: proto.Uint64(uint64(time.Now().UnixMilli())), Body: proto.String("late")},
	}) {
		t.Error("took a message after it was closed")
	}
	s.keep("test", func(context.Context) error {
		t.Error("wrote after it was closed")
		return nil
	})
}

func TestCloseGivesUp(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	stuck := make(chan struct{})
	defer close(stuck)
	s.run(t.Context(), func(context.Context) { <-stuck })
	s.storing.enter()
	began := time.Now()
	if s.Close(300 * time.Millisecond) {
		t.Error("says all ended")
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Errorf("took %v", took)
	}
}

// TestRevokeComesAfterTheLastWrite: a timed message being stored just as the
// device is dropped would otherwise be stored after the others were removed.
func TestRevokeComesAfterTheLastWrite(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	began := make(chan struct{})
	s.run(t.Context(), func(ctx context.Context) {
		s.keep("test", func(ctx context.Context) error {
			close(began)
			time.Sleep(300 * time.Millisecond)
			_, err := s.Store.AddMessage(ctx, timed("too late"))
			return err
		})
	})
	<-began
	check(t, s.Revoke(t.Context()))
	if got := words(t, s.Store); got != "" {
		t.Errorf("left %q", got)
	}
	if !store.Revoked(s.Store.Dir()) {
		t.Error("no marker")
	}
	if n := count(t, s.Store, "SELECT (SELECT COUNT(*) FROM signalmeow_pre_keys)+(SELECT COUNT(*) FROM signalmeow_kyber_pre_keys)"); n != 0 {
		t.Errorf("%d keys left", n)
	}
}

func TestSyncEndsWithNothingRunning(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(time.Second, cancel)
	check(t, s.Sync(ctx, SyncOptions{Follow: true, History: func(int) {}}))
	if !s.Close(0) {
		t.Error("something was still running")
	}
	if s.storing.enter() {
		t.Error("the door is open")
	}
}

// TestARevocationCutShort: whoever lost the credentials ended before it
// cleared the rest. The next to open the store does.
func TestARevocationCutShort(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	_, err := s.Store.AddMessage(t.Context(), timed("timed"))
	check(t, err)
	check(t, s.Client.Store.ClearPassword(t.Context()))
	for range 2 {
		if _, err = Open(t.Context(), s.Store, zerolog.Nop()); fault.Of(err).Code != fault.SessionRevoked {
			t.Fatalf("%v", err)
		}
		if words(t, s.Store) != "" || !store.Revoked(s.Store.Dir()) || count(t, s.Store, "SELECT COUNT(*) FROM signalmeow_device WHERE length(aci_identity_key_pair)>0") != 0 {
			t.Error("the store was left as it was")
		}
	}
}

func TestADeletionThatNamesNoNumber(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	for _, phone := range []string{"", "+", "none", "+1", "0", "@ann.42", uuid.NewString()} {
		evt := &events.DeleteForMe{SyncMessage_DeleteForMe: &signalpb.SyncMessage_DeleteForMe{
			MessageDeletes: []*signalpb.SyncMessage_DeleteForMe_MessageDeletes{{Messages: []*signalpb.AddressableMessage{
				{Author: &signalpb.AddressableMessage_AuthorE164{AuthorE164: phone}, SentTimestamp: proto.Uint64(5)},
			}}},
			ConversationDeletes: []*signalpb.SyncMessage_DeleteForMe_ConversationDelete{{
				Conversation: &signalpb.ConversationIdentifier{Identifier: &signalpb.ConversationIdentifier_ThreadE164{ThreadE164: phone}},
			}},
		}}
		if !s.handle(evt) || s.Err() != nil {
			t.Fatalf("%q ended the session: %v", phone, s.Err())
		}
	}
}

func TestAReactionFromAnotherChat(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	self, ann, eve := s.Client.Store.ACI, uuid.New(), uuid.New()
	at := uint64(time.Now().UnixMilli())
	in := func(sender, chat uuid.UUID, dm *signalpb.DataMessage) {
		t.Helper()
		if !s.handle(&events.ChatEvent{Info: events.MessageInfo{Sender: sender, ChatID: chat.String(), ServerTimestamp: at}, Event: dm}) {
			t.Fatal(s.Err())
		}
	}
	react := func(emoji string) *signalpb.DataMessage {
		return &signalpb.DataMessage{Timestamp: proto.Uint64(at + 1), Reaction: &signalpb.DataMessage_Reaction{
			Emoji: &emoji, TargetAuthorAciBinary: self[:], TargetSentTimestamp: &at,
		}}
	}
	in(self, ann, &signalpb.DataMessage{Timestamp: &at, Body: proto.String("to Ann")})
	in(eve, eve, react("!"))
	in(ann, ann, react("+"))
	page, err := s.Store.List(t.Context(), store.ListOptions{Limit: 10})
	check(t, err)
	if r := page.Messages[0].Reactions; len(r) != 1 || r[0].Emoji != "+" {
		t.Errorf("%+v", r)
	}
}

// TestAnAdminDeleteAsTheHistoryComes: whichever of the two is first, the
// message is gone. The history comes in one transaction, as import does it.
func TestAnAdminDeleteAsTheHistoryComes(t *testing.T) {
	srv := signaltest.New(t)
	s := linked(t, srv, srv.NewAccount("+15550100", ""))
	ctx, admin, author := t.Context(), uuid.New(), uuid.New()
	group := base64.StdEncoding.EncodeToString(make([]byte, 32))
	check(t, s.Store.PutGroup(ctx, &store.Group{ID: group, Members: []store.GroupMember{
		{ACI: admin.String(), Admin: true}, {ACI: author.String()},
	}}))
	remove := func(at int64) {
		if !s.handle(&events.ChatEvent{
			Info: events.MessageInfo{Sender: admin, ChatID: group, ServerTimestamp: uint64(at)},
			Event: &signalpb.DataMessage{
				Timestamp: proto.Uint64(uint64(at) + 1), GroupV2: &signalpb.GroupContextV2{},
				AdminDelete: &signalpb.DataMessage_AdminDelete{TargetAuthorAciBinary: author[:], TargetSentTimestamp: proto.Uint64(uint64(at))},
			},
		}) {
			t.Error(s.Err())
		}
	}
	arrive := func(at int64) {
		check(t, s.Store.Txn(ctx, func(ctx context.Context) error {
			if _, err := s.Store.AddMessage(ctx, &store.NewMessage{
				ChatID: group, Group: true, Sender: author.String(), SentAt: at, ReceivedAt: at, Text: "deleted by an admin",
			}); err != nil {
				return err
			}
			if err := s.Store.ApplyHeld(ctx); err != nil {
				return err
			}
			return s.Store.SetMeta(ctx, store.MetaHistory, store.HistoryDone)
		}))
	}
	start := time.Now().Add(-time.Hour).UnixMilli()

	check(t, s.Store.SetMeta(ctx, store.MetaHistory, store.HistoryPending))
	remove(start)
	if n := count(t, s.Store, "SELECT COUNT(*) FROM held_changes"); n != 1 {
		t.Fatalf("%d changes are kept for the history", n)
	}
	arrive(start)
	if got := words(t, s.Store); got != "" {
		t.Fatalf("the history undid the deletion: %q", got)
	}

	for i := range int64(300) {
		at := start + 10*(i+1)
		check(t, s.Store.SetMeta(ctx, store.MetaHistory, store.HistoryPending))
		done := make(chan struct{})
		go func() {
			defer close(done)
			// Spread over the time a commit takes.
			time.Sleep(time.Duration(i%60) * 20 * time.Microsecond)
			remove(at)
		}()
		arrive(at)
		<-done
		if got := words(t, s.Store); got != "" {
			t.Fatalf("round %d lost the deletion: %q", i, got)
		}
	}
}

func item(at uint64, body string) *backuppb.Frame {
	return &backuppb.Frame{Item: &backuppb.Frame_ChatItem{ChatItem: &backuppb.ChatItem{
		ChatId: 10, AuthorId: 2, DateSent: at,
		Item: &backuppb.ChatItem_StandardMessage{StandardMessage: &backuppb.StandardMessage{Text: &backuppb.Text{Body: body}}},
	}}}
}

// history is one chat with one person.
func history(with uuid.UUID, items ...*backuppb.Frame) []*backuppb.Frame {
	return append([]*backuppb.Frame{
		{Item: &backuppb.Frame_Recipient{Recipient: &backuppb.Recipient{Id: 1, Destination: &backuppb.Recipient_Self{Self: &backuppb.Self{}}}}},
		{Item: &backuppb.Frame_Recipient{Recipient: &backuppb.Recipient{Id: 2, Destination: &backuppb.Recipient_Contact{Contact: &backuppb.Contact{Aci: with[:]}}}}},
		{Item: &backuppb.Frame_Chat{Chat: &backuppb.Chat{Id: 10, RecipientId: 2}}},
	}, items...)
}

// linkedWith links a store whose phone offers this.
func linkedWith(t *testing.T, srv *signaltest.Server, offer signaltest.Offer) *Session {
	t.Helper()
	st := openStore(t)
	check(t, Link(t.Context(), st, zerolog.Nop(), LinkOptions{
		DeviceName: "test", Timeout: 20 * time.Second, Phase: func(string) {},
		Code: func(address string) { go scan(t, srv, address, offer) },
	}))
	s, err := Open(t.Context(), st, zerolog.Nop())
	check(t, err)
	return s
}

// TestChangesBeforeTheHistoryIsIn: the archive is spoiled at first, so it is
// also tried again while the sync runs on.
func TestChangesBeforeTheHistoryIsIn(t *testing.T) {
	was := historyRetry
	historyRetry = 100 * time.Millisecond
	defer func() { historyRetry = was }()
	srv := signaltest.New(t)
	alice := srv.NewAccount("+15550100", "")
	bob := srv.NewPeer(srv.NewAccount("", ""))
	at := uint64(time.Now().Add(-time.Minute).UnixMilli())
	key := "archive-" + alice.ACI.String()
	srv.Tamper(key)
	s := linkedWith(t, srv, signaltest.Offer{Account: alice, History: history(bob.Account.ACI,
		item(at, "deleted by its sender"), item(at+1, "before the edit"), item(at+2, "deleted for me"), item(at+3, "untouched"))})
	tablet := srv.NewPeer(alice)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Sync(ctx, SyncOptions{Follow: true, History: func(int) {}}) }()

	bob.Send(alice.ACI, &signalpb.DataMessage{Delete: &signalpb.DataMessage_Delete{TargetSentTimestamp: &at}})
	bob.Edit(alice.ACI, at+1, &signalpb.DataMessage{Body: proto.String("after the edit")})
	tablet.SendSync(&signalpb.SyncMessage{Content: &signalpb.SyncMessage_DeleteForMe_{DeleteForMe: &signalpb.SyncMessage_DeleteForMe{
		MessageDeletes: []*signalpb.SyncMessage_DeleteForMe_MessageDeletes{{Messages: []*signalpb.AddressableMessage{{
			Author: &signalpb.AddressableMessage_AuthorServiceIdBinary{AuthorServiceIdBinary: bob.Account.ACI[:]}, SentTimestamp: proto.Uint64(at + 2),
		}}}},
	}}})
	eventually(t, "the changes are kept", func() bool { return count(t, s.Store, "SELECT COUNT(*) FROM held_changes") == 3 })
	// Tried again by itself, and not only by the next start.
	eventually(t, "the spoiled history is fetched twice", func() bool { return srv.Requests("GET cdn") >= 2 })
	if got := words(t, s.Store); got != "" {
		t.Fatalf("the spoiled history gave %q", got)
	}
	srv.Untamper(key)
	eventually(t, "the history is in", func() bool { return words(t, s.Store) != "" })
	if got := words(t, s.Store); got != "after the edit|untouched" {
		t.Errorf("got %q", got)
	}
	acc, err := s.Store.Account(t.Context())
	check(t, err)
	if acc.History != store.HistoryDone || count(t, s.Store, "SELECT COUNT(*) FROM held_changes") != 0 {
		t.Errorf("history is %s", acc.History)
	}
	cancel()
	check(t, <-done)
}

// TestAHistoryThatCannotBeCommitted: all of it went well but the commit, by
// when signalmeow has dropped the key in memory. The same session tries again.
func TestAHistoryThatCannotBeCommitted(t *testing.T) {
	for state, offer := range map[string]signaltest.Offer{
		store.HistoryDone:     {History: history(uuid.New(), item(uint64(time.Now().UnixMilli()), "hello"))},
		store.HistoryDeclined: {HistoryError: "CONTINUE_WITHOUT_UPLOAD"},
	} {
		t.Run(state, func(t *testing.T) {
			srv := signaltest.New(t)
			offer.Account = srv.NewAccount("+15550100", "")
			s, ctx := linkedWith(t, srv, offer), t.Context()
			check(t, s.Start(ctx, 20*time.Second))
			defer s.Close(20 * time.Second)
			db, err := sql.Open("sqlite3", "file:"+filepath.Join(s.Store.Dir(), "signal.db")+"?_busy_timeout=5000")
			check(t, err)
			defer func() { _ = db.Close() }()
			// A row that names no other is only refused by the commit.
			_, err = db.Exec(`CREATE TABLE refused (key TEXT REFERENCES meta (key) DEFERRABLE INITIALLY DEFERRED);
				CREATE TRIGGER refuse AFTER UPDATE ON meta WHEN new.value='` + state + `' BEGIN INSERT INTO refused VALUES ('none'); END`)
			check(t, err)
			for range 2 {
				if err = s.TransferHistory(ctx, func(int) {}); err == nil || !strings.Contains(err.Error(), "FOREIGN KEY") {
					t.Fatalf("the commit gave %v", err)
				}
				acc, err := s.Store.Account(ctx)
				check(t, err)
				if acc.History != store.HistoryPending || words(t, s.Store) != "" {
					t.Fatalf("history is %s", acc.History)
				}
			}
			_, err = db.Exec("DROP TRIGGER refuse")
			check(t, err)
			check(t, s.TransferHistory(ctx, func(int) {}))
			acc, err := s.Store.Account(ctx)
			check(t, err)
			if acc.History != state || (words(t, s.Store) == "hello") != (state == store.HistoryDone) {
				t.Errorf("history is %s, with %q", acc.History, words(t, s.Store))
			}
			if s.Client.Store.EphemeralBackupKey != nil ||
				count(t, s.Store, "SELECT COUNT(*) FROM signalmeow_device WHERE ephemeral_backup_key IS NOT NULL") != 0 {
				t.Error("the key is kept past its use")
			}
		})
	}
}

func TestMostCountsFromTheHistorysEnd(t *testing.T) {
	srv := signaltest.New(t)
	alice, ann := srv.NewAccount("+15550100", ""), uuid.New()
	s := linkedWith(t, srv, signaltest.Offer{Account: alice, History: history(ann, item(uint64(time.Now().UnixMilli()), "hello"))})
	srv.DelayHistory(2500 * time.Millisecond)
	done := make(chan error, 1)
	// Never idle for long enough, so only Most can end it.
	go func() {
		done <- s.Sync(t.Context(), SyncOptions{Idle: time.Hour, Most: 2 * time.Second, History: func(int) {}})
	}()
	select {
	case err := <-done:
		check(t, err)
	case <-time.After(20 * time.Second):
		t.Fatal("a history slower than Most left it without an end")
	}
	if got := words(t, s.Store); got != "hello" {
		t.Errorf("the history was cut short: %q", got)
	}
}

func TestRelinkIsOnlyForWhoLinks(t *testing.T) {
	srv := signaltest.New(t)
	alice := srv.NewAccount("+15550100", "")
	s := linkedWith(t, srv, signaltest.Offer{Account: alice, HistoryError: "RELINK_REQUESTED"})
	check(t, s.Sync(t.Context(), SyncOptions{Idle: 100 * time.Millisecond, Most: 10 * time.Second, History: func(int) {}}))
	acc, err := s.Store.Account(t.Context())
	check(t, err)
	if srv.Devices(alice) != 1 || acc == nil || !acc.Usable || acc.History != store.HistoryFailed {
		t.Errorf("%d devices, %+v", srv.Devices(alice), acc)
	}
}

func TestASendCalledOffIsNotSent(t *testing.T) {
	f := &flight{}
	if !f.callOff() || f.begin() || f.begun() {
		t.Error("one called off was begun")
	}
	if f = (&flight{}); !f.begin() || f.callOff() || !f.begun() {
		t.Error("one begun was called off")
	}
}

// TestCloseSettlesWhetherTheDeviceWasDropped: signalmeow clears the
// credentials and closes the connection before it says why.
func TestCloseSettlesWhetherTheDeviceWasDropped(t *testing.T) {
	srv := signaltest.New(t)
	for range 5 {
		s := linked(t, srv, srv.NewAccount("+15550100", ""))
		check(t, s.Start(t.Context(), 20*time.Second))
		check(t, s.Client.Store.ClearPassword(t.Context()))
		s.Close(20 * time.Second)
		if !s.Revoked() {
			t.Fatalf("not said to be dropped: %v", s.Err())
		}
	}
}
