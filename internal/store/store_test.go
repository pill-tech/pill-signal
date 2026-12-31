package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	me  = "11111111-1111-4111-8111-111111111111"
	ann = "22222222-2222-4222-8222-222222222222"
	bob = "33333333-3333-4333-8333-333333333333"
	pni = "44444444-4444-4444-8444-444444444444"
	grp = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newStore(t *testing.T) *Store {
	t.Helper()
	return newStoreWaiting(t, time.Second)
}

func newStoreWaiting(t *testing.T, busy time.Duration) *Store {
	t.Helper()
	s, err := Open(t.Context(), filepath.Join(t.TempDir(), "s p?a#ce"), busy)
	check(t, err)
	t.Cleanup(func() { _ = s.Close() })
	exec(t, s, `INSERT INTO signalmeow_device (aci_uuid, aci_identity_key_pair, registration_id, pni_uuid, pni_identity_key_pair,
		pni_registration_id, device_id, number, password) VALUES ('`+me+`', x'00', 1, '`+nilUUID+`', x'', 1, 2, '+15550100', 'x')`)
	exec(t, s, `INSERT INTO signalmeow_recipients (account_id, aci_uuid, pni_uuid, e164_number, contact_name, profile_name)
		VALUES ('`+me+`', '`+ann+`', '`+pni+`', '+15550101', 'Ann', 'Ann P'), ('`+me+`', '`+bob+`', NULL, '', '', 'Bob')`)
	return s
}

func exec(t *testing.T, s *Store, q string, args ...any) {
	t.Helper()
	_, err := s.db.Exec(t.Context(), q, args...)
	check(t, err)
}

func add(t *testing.T, s *Store, m *NewMessage) bool {
	t.Helper()
	if m.ChatID == "" {
		m.ChatID = ann
	}
	if m.Sender == "" {
		m.Sender = ann
	}
	ok, err := s.AddMessage(t.Context(), m)
	check(t, err)
	return ok
}

func texts(msgs []*Message) string {
	var out []string
	for _, m := range msgs {
		if m.Text == nil {
			out = append(out, "-")
		} else {
			out = append(out, *m.Text)
		}
	}
	return strings.Join(out, ",")
}

func list(t *testing.T, s *Store, opt ListOptions) *Page {
	t.Helper()
	if opt.Limit == 0 {
		opt.Limit = 50
	}
	p, err := s.List(t.Context(), opt)
	check(t, err)
	return p
}

func TestEverythingIsPrivate(t *testing.T) {
	s := newStore(t)
	add(t, s, &NewMessage{SentAt: 1000, Text: "x"})
	seen := 0
	check(t, filepath.Walk(s.dir, func(path string, info os.FileInfo, err error) error {
		check(t, err)
		seen++
		if info.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s is %v", path, info.Mode())
		}
		return nil
	}))
	if seen < 5 {
		t.Errorf("only %d entries: the store is not where it should be", seen)
	}
}

func TestReaderNeverWrites(t *testing.T) {
	s := newStore(t)
	r, err := OpenReader(t.Context(), s.dir)
	check(t, err)
	defer func() { _ = r.Close() }()
	if _, err = r.db.Exec(t.Context(), "DELETE FROM meta"); err == nil {
		t.Error("a reader changed the store")
	}
	if _, err = OpenReader(t.Context(), t.TempDir()); !errors.Is(err, ErrNoStore) {
		t.Errorf("an empty folder: %v", err)
	}
}

func TestExpiredIsNeverReturnedAndThenGone(t *testing.T) {
	s := newStore(t)
	now := time.UnixMilli(1_800_000_000_000)
	s.now = func() time.Time { return now }
	at := now.UnixMilli()
	f, err := s.TempMedia()
	check(t, err)
	_, err = f.WriteString("pixels")
	check(t, err)

	const secret = "zanzibarsecret"
	add(t, s, &NewMessage{SentAt: at, Text: "stays"})
	add(t, s, &NewMessage{SentAt: at + 1, Text: secret, ExpiresIn: 60, Attachments: []Attachment{{ContentType: "image/png", CDNKey: "k"}},
		Reactions: []Reaction{{Sender: me, Emoji: "+", SentAt: at}}})
	due, err := s.PendingMedia(t.Context(), 10)
	check(t, err)
	if len(due) != 1 {
		t.Fatalf("%d files due", len(due))
	}
	check(t, s.KeepMedia(t.Context(), due[0].ID, f))
	id := MessageID(ann, at+1)
	att, err := s.Media(t.Context(), id, 0)
	check(t, err)
	blob := s.blobPath(att.Blob)
	if _, err = os.Stat(blob); err != nil {
		t.Fatal(err)
	}
	m := list(t, s, ListOptions{}).Messages[0]
	if *m.ExpiresInSeconds != 60 || m.ExpiresAt != rfc3339(at+60_000) {
		t.Errorf("timer %d until %s", *m.ExpiresInSeconds, m.ExpiresAt)
	}

	// Past its time and not swept: every read passes over it.
	now = now.Add(60 * time.Second)
	if got := texts(list(t, s, ListOptions{Chat: &Chat{IDs: []string{ann}}}).Messages); got != "stays" {
		t.Errorf("list: %s", got)
	}
	found, err := s.Search(t.Context(), secret, nil, 10)
	check(t, err)
	chats, err := s.Chats(t.Context(), 10)
	check(t, err)
	if len(found) != 0 || texts([]*Message{chats[0].Last}) != "stays" {
		t.Errorf("search found %d, last is %s", len(found), texts([]*Message{chats[0].Last}))
	}
	if _, err = s.Media(t.Context(), id, 0); !errors.Is(err, ErrNotFound) {
		t.Errorf("media: %v", err)
	}
	if _, err = s.FirstMedia(t.Context(), id); !errors.Is(err, ErrNotFound) {
		t.Errorf("first media: %v", err)
	}
	if _, err = s.Find(t.Context(), ann, at+1); !errors.Is(err, ErrNotFound) {
		t.Errorf("find: %v", err)
	}
	if _, err = s.FindInChat(t.Context(), &Chat{IDs: []string{ann}}, at+1); !errors.Is(err, ErrNotFound) {
		t.Errorf("find in chat: %v", err)
	}

	n, err := s.Sweep(t.Context())
	check(t, err)
	if n != 1 {
		t.Errorf("swept %d", n)
	}
	if _, err = os.Stat(blob); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("its file is still there: %v", err)
	}
	for _, table := range []string{"attachments", "reactions", "orphans"} {
		var left int
		check(t, s.db.QueryRow(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&left))
		if left != 0 {
			t.Errorf("%d rows left in %s", left, table)
		}
	}
	// Not in the files either: neither the pages nor the log nor the index.
	check(t, s.Close())
	for _, name := range []string{dbFile, dbFile + "-wal"} {
		raw, err := os.ReadFile(filepath.Join(s.dir, name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(secret)) {
			t.Errorf("%s still holds the message", name)
		}
	}
}

func TestTheLogIsEmptiedOnceReadersAreGone(t *testing.T) {
	const busy = 30 * time.Second
	s := newStoreWaiting(t, busy)
	log := func() int64 {
		info, err := os.Stat(filepath.Join(s.dir, dbFile+"-wal"))
		check(t, err)
		return info.Size()
	}
	add(t, s, &NewMessage{SentAt: 1000, Text: "x"})
	r, err := OpenReader(t.Context(), s.dir)
	check(t, err)
	defer func() { _ = r.Close() }()
	// A reader in the middle of something still sees what is removed.
	rows, err := r.db.Query(t.Context(), "SELECT rowid FROM messages")
	check(t, err)
	if !rows.Next() {
		t.Fatal("nothing to read")
	}
	check(t, s.RemoveMessage(t.Context(), ann, 1000))
	began := time.Now()
	check(t, s.settle(t.Context(), true))
	// It waits for logWait, not for as long as a write may. SQLite counts the
	// sleeps it asks for, not the time they take, so a slow machine can go well
	// past logWait, but a wait for busy is never shorter than busy.
	if took := time.Since(began); took >= busy || log() == 0 {
		t.Errorf("took %v, the log is %d", took, log())
	}
	check(t, rows.Close())
	_, err = s.Sweep(t.Context())
	check(t, err)
	if log() != 0 {
		t.Errorf("the log is still %d", log())
	}
	var wait int
	check(t, s.db.QueryRow(t.Context(), "PRAGMA busy_timeout").Scan(&wait))
	if int64(wait) != busy.Milliseconds() {
		t.Errorf("writers now wait %d", wait)
	}
}

func TestAnExpiredMessageIsNotStored(t *testing.T) {
	s := newStore(t)
	at := time.Now().Add(-time.Hour).UnixMilli()
	if add(t, s, &NewMessage{SentAt: at, Text: "late", ExpiresIn: 60}) {
		t.Error("stored a message past its time")
	}
	// Its clock starts when it is known to have: read a minute ago.
	if !add(t, s, &NewMessage{SentAt: at + 1, Text: "read lately", ExpiresIn: 300, ExpireStart: time.Now().Add(-time.Minute).UnixMilli()}) {
		t.Error("dropped a message with time left")
	}
	// A clock ahead of ours does not lengthen a message's life.
	ahead := time.Now().Add(time.Hour).UnixMilli()
	add(t, s, &NewMessage{SentAt: ahead, Text: "ahead", ExpiresIn: 60})
	var end int64
	check(t, s.db.QueryRow(t.Context(), "SELECT expires_at FROM messages WHERE sent_at=$1", ahead).Scan(&end))
	if end > time.Now().Add(61*time.Second).UnixMilli() {
		t.Error("a fast clock kept a message longer")
	}
}

func TestSharedFileStaysWhileNamed(t *testing.T) {
	s := newStore(t)
	for i := range int64(2) {
		add(t, s, &NewMessage{SentAt: 1000 + i, Attachments: []Attachment{{CDNKey: "k"}}})
	}
	due, err := s.PendingMedia(t.Context(), 10)
	check(t, err)
	for _, a := range due {
		f, err := s.TempMedia()
		check(t, err)
		_, err = f.WriteString("same")
		check(t, err)
		check(t, s.KeepMedia(t.Context(), a.ID, f))
	}
	check(t, s.RemoteDelete(t.Context(), ann, 1000))
	check(t, s.settle(t.Context(), true))
	att, err := s.Media(t.Context(), MessageID(ann, 1001), 0)
	check(t, err)
	f, err := s.OpenBlob(att)
	check(t, err)
	_ = f.Close()
	check(t, s.RemoveMessage(t.Context(), ann, 1001))
	check(t, s.settle(t.Context(), true))
	if _, err = s.OpenBlob(att); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the last one gone, its file is: %v", err)
	}
}

func TestDownloadThatEndsAfterItsMessage(t *testing.T) {
	s := newStore(t)
	add(t, s, &NewMessage{SentAt: 1000, Attachments: []Attachment{{CDNKey: "k"}}})
	due, err := s.PendingMedia(t.Context(), 1)
	check(t, err)
	f, err := s.TempMedia()
	check(t, err)
	check(t, s.RemoveMessage(t.Context(), ann, 1000))
	check(t, s.KeepMedia(t.Context(), due[0].ID, f))
	left, err := os.ReadDir(filepath.Join(s.dir, mediaDir))
	check(t, err)
	if len(left) != 0 {
		t.Errorf("left %v", left)
	}
}

func TestPagesMissNothing(t *testing.T) {
	s := newStore(t)
	want := []string{}
	// Three at each time, read four at a time.
	for i := range int64(12) {
		want = append(want, fmt.Sprint(i))
		add(t, s, &NewMessage{SentAt: 5000 + i, At: 1000 + i/3, Text: fmt.Sprint(i)})
	}
	var got []string
	after := int64(0)
	for range 10 {
		p := list(t, s, ListOptions{Asc: true, Limit: 4, After: after})
		got = append(got, strings.Split(texts(p.Messages), ",")...)
		if !p.HasMore {
			break
		}
		next, err := time.Parse(time.RFC3339Nano, p.NextAfter)
		check(t, err)
		after = next.UnixMilli()
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("read %v", got)
	}
	p := list(t, s, ListOptions{Limit: 3})
	if texts(p.Messages) != "11,10,9" || !p.HasMore || p.NextBefore != rfc3339(1003) || p.NextAfter != "" {
		t.Errorf("newest first: %s %v %q", texts(p.Messages), p.HasMore, p.NextBefore)
	}
	if p = list(t, s, ListOptions{Asc: true, Limit: 12}); p.HasMore || len(p.Messages) != 12 {
		t.Errorf("a full last page says more: %d %v", len(p.Messages), p.HasMore)
	}
	if p = list(t, s, ListOptions{Asc: true, After: 9999}); p.Messages == nil || len(p.Messages) != 0 {
		t.Errorf("an empty page is %v", p.Messages)
	}
}

func TestSearchTakesWordsNotSyntax(t *testing.T) {
	s := newStore(t)
	add(t, s, &NewMessage{SentAt: 1, Text: "Invoice for café tables"})
	add(t, s, &NewMessage{SentAt: 2, Text: "nothing here", ChatID: bob, Sender: bob})
	for q, want := range map[string]int{
		"invoice": 1, "INV": 1, "cafe": 1, "tables invoice": 1, "invoice missing": 0, "nothing": 1,
		`"`: 0, `invoice"*`: 1, "text:invoice": 0, "NOT invoice": 0, "(": 0, "invoice OR nothing": 0, "*": 0,
	} {
		got, err := s.Search(t.Context(), q, nil, 10)
		if err != nil {
			t.Errorf("%q: %v", q, err)
		} else if len(got) != want {
			t.Errorf("%q found %d, not %d", q, len(got), want)
		}
	}
	got, err := s.Search(t.Context(), "nothing", &Chat{IDs: []string{ann}}, 10)
	check(t, err)
	if len(got) != 0 {
		t.Error("found a message of another chat")
	}
}

func TestEditsAndNames(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	add(t, s, &NewMessage{SentAt: 1000, Text: "frist"})
	check(t, s.EditMessage(ctx, ann, 1000, 2000, "first", nil))
	// The second edit names the first's time, and an old one comes late.
	check(t, s.EditMessage(ctx, ann, 2000, 3000, "First!", nil))
	check(t, s.EditMessage(ctx, ann, 1000, 1500, "stale", nil))
	m := list(t, s, ListOptions{}).Messages[0]
	if *m.Text != "First!" || m.ID != MessageID(ann, 1000) || m.Timestamp != 3000 || m.CreatedAt != rfc3339(1000) || m.EditedAt != rfc3339(3000) {
		t.Errorf("%+v", m)
	}
	for _, at := range []int64{1000, 1500, 2000, 3000} {
		if r, err := s.Find(ctx, ann, at); err != nil || r.ID != m.ID {
			t.Errorf("by %d: %v", at, err)
		}
	}
	found, err := s.Search(ctx, "frist", nil, 10)
	check(t, err)
	if len(found) != 0 {
		t.Error("the words before an edit are still found")
	}
	if err = s.EditMessage(ctx, bob, 1000, 4000, "hijack", nil); !errors.Is(err, ErrNotFound) {
		t.Errorf("another person's edit: %v", err)
	}
	if add(t, s, &NewMessage{SentAt: 2000, Text: "the edit again"}) {
		t.Error("an edit's time became a message of its own")
	}
}

func TestDeletedStaysDeleted(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	add(t, s, &NewMessage{SentAt: 1000, Text: "oops", ExpiresIn: 1 << 31})
	if err := s.RemoteDelete(ctx, bob, 1000); !errors.Is(err, ErrNotFound) {
		t.Errorf("another person's deletion: %v", err)
	}
	check(t, s.RemoteDelete(ctx, ann, 1000))
	if add(t, s, &NewMessage{SentAt: 1000, Text: "oops"}) || len(list(t, s, ListOptions{}).Messages) != 0 {
		t.Error("it came back")
	}
	found, err := s.Search(ctx, "oops", nil, 10)
	check(t, err)
	if len(found) != 0 {
		t.Error("its words are still found")
	}
}

func TestReactions(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	add(t, s, &NewMessage{SentAt: 1000, Text: "x"})
	get := func() string {
		out := ""
		for _, r := range list(t, s, ListOptions{}).Messages[0].Reactions {
			out += r.SenderName + r.Emoji
		}
		return out
	}
	check(t, s.React(ctx, ann, 1000, Reaction{bob, "👍", 10}, false))
	check(t, s.React(ctx, ann, 1000, Reaction{bob, "🎉", 20}, false))
	check(t, s.React(ctx, ann, 1000, Reaction{bob, "👍", 15}, false))
	if get() != "Bob🎉" {
		t.Errorf("got %s", get())
	}
	check(t, s.React(ctx, ann, 1000, Reaction{bob, "👍", 12}, true))
	if get() != "Bob🎉" {
		t.Error("an old removal took a newer reaction")
	}
	check(t, s.React(ctx, ann, 1000, Reaction{bob, "🎉", 30}, true))
	if get() != "" {
		t.Errorf("got %s", get())
	}
}

func TestOnePersonUnderEveryIdentity(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	check(t, s.SetUsername(ctx, ann, "Ann.42"))
	for _, in := range []string{ann, strings.ToUpper(ann), "PNI:" + pni, pni, "+15550101", "+1 (555) 01-01", "0015550101", "15550101", "@ann.42", "ANN.42"} {
		if c, err := s.ResolveContact(ctx, in); err != nil || c.ACI != ann || c.Name != "Ann" {
			t.Errorf("%s: %+v %v", in, c, err)
		}
	}
	for _, in := range []string{"@nobody.11", "+15559999"} {
		if _, err := s.ResolveContact(ctx, in); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s: %v", in, err)
		}
	}
	for _, in := range []string{"", "Ann", "@ann", "+0123", "--to", "a/b"} {
		if kind, _ := ParseIdent(in); kind != IdentUnknown {
			t.Errorf("%q is a %v", in, kind)
		}
	}
	urlSafe := strings.NewReplacer("+", "-", "/", "_", "=", "").Replace(grp)
	if c, err := s.ResolveChat(ctx, urlSafe); err != nil || !c.Group || c.ID != grp {
		t.Errorf("group: %+v %v", c, err)
	}
	// A username moves with its new owner.
	check(t, s.SetUsername(ctx, bob, "ann.42"))
	if c, err := s.ResolveContact(ctx, "@ann.42"); err != nil || c.ACI != bob {
		t.Errorf("%+v %v", c, err)
	}

	// Written to by number first, then known by account: one chat.
	add(t, s, &NewMessage{ChatID: PNIPrefix + pni, Sender: me, FromMe: true, SentAt: 1000, Text: "hi"})
	check(t, s.SetExpireTimer(ctx, PNIPrefix+pni, false, 60, 3))
	add(t, s, &NewMessage{SentAt: 2000, Text: "hello"})
	chat, err := s.ResolveChat(ctx, "+15550101")
	check(t, err)
	if got := texts(list(t, s, ListOptions{Asc: true, Chat: chat}).Messages); got != "hi,hello" {
		t.Errorf("before the merge: %s", got)
	}
	check(t, s.MergeKnown(ctx))
	chats, err := s.Chats(ctx, 10)
	check(t, err)
	if len(chats) != 1 || chats[0].ID != ann || chats[0].Phone != "+15550101" || chats[0].ExpireTimer != 60 {
		t.Errorf("%+v", chats[0])
	}
}

func TestTimerVersions(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	set := func(seconds, version, want uint32) {
		t.Helper()
		check(t, s.SetExpireTimer(ctx, ann, false, seconds, version))
		if got, _, err := s.ExpireTimer(ctx, ann); err != nil || got != want {
			t.Errorf("after %d v%d: %d %v", seconds, version, got, err)
		}
	}
	set(60, 2, 60)
	set(5, 1, 60)
	set(30, 2, 30)
	set(0, 3, 0)
	set(10, 0, 10)
}

func TestGroupsKeepTheNewest(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	check(t, s.PutGroup(ctx, &Group{ID: grp, Title: "Trip", Revision: 5, ExpireTimer: 60, Members: []GroupMember{{ACI: ann, Admin: true}, {ACI: bob}}}))
	check(t, s.PutGroup(ctx, &Group{ID: grp, Title: "Old", Revision: 4, ExpireTimer: 0}))
	g, err := s.Group(ctx, grp)
	check(t, err)
	if g.Title != "Trip" || g.ExpireTimer != 60 || !g.Admin(ann) || g.Admin(bob) || g.Admin(me) {
		t.Errorf("%+v", g)
	}
}

func TestLockIsOneProcessAtATime(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "s")
	l, err := TryLock(dir)
	check(t, err)
	if _, err = TryLock(dir); !errors.Is(err, ErrLocked) {
		t.Errorf("a second holder: %v", err)
	}
	time.AfterFunc(150*time.Millisecond, l.Release)
	again, err := WaitLock(t.Context(), dir, 5*time.Second)
	check(t, err)
	again.Release()
}

func TestOutboxRunsOnceAndInTime(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	now := time.UnixMilli(1_800_000_000_000)
	s.now = func() time.Time { return now }
	state := func(id int64) string {
		t.Helper()
		state, _, err := s.OutboxState(ctx, id)
		if errors.Is(err, ErrNotFound) {
			return "missing"
		}
		check(t, err)
		return state
	}
	soon := now.Add(time.Minute)
	a, err := s.Queue(ctx, "a", soon)
	check(t, err)
	b, err := s.Queue(ctx, "b", soon)
	check(t, err)
	late, err := s.Queue(ctx, "secretlate", now.Add(-time.Second))
	check(t, err)
	id, req, err := s.Claim(ctx)
	if err != nil || id != a || req != "a" {
		t.Fatalf("%d %q %v", id, req, err)
	}
	if back, err := s.TakeBack(ctx, a); err != nil || back {
		t.Errorf("took back one under way: %v %v", back, err)
	}
	if back, err := s.TakeBack(ctx, b); err != nil || !back {
		t.Errorf("could not take back one waiting: %v %v", back, err)
	}
	if id, _, err = s.Claim(ctx); err != nil || id != 0 {
		t.Errorf("claimed %d past its deadline, or taken back: %v", id, err)
	}
	if state(late) != OutExpired {
		t.Errorf("one too late is %s", state(late))
	}
	var left string
	check(t, s.db.QueryRow(ctx, "SELECT request FROM outbox WHERE id=$1", late).Scan(&left))
	if left != "" {
		t.Error("kept the words of a request that will not run")
	}

	// Its holder ended without an answer. One answered and not read stays.
	c, err := s.Queue(ctx, "c", soon)
	check(t, err)
	_, _, err = s.Claim(ctx)
	check(t, err)
	check(t, s.Answer(ctx, c, "sent"))
	check(t, s.ResetOutbox(ctx, "unknown"))
	for id, want := range map[int64]string{a: "unknown", c: "sent"} {
		if state, result, err := s.OutboxState(ctx, id); err != nil || state != OutDone || result != want {
			t.Errorf("%d: %s %s %v", id, state, result, err)
		}
	}
	now = soon.Add(outKeep - time.Second)
	check(t, s.ResetOutbox(ctx, "unknown"))
	if state(c) != OutDone {
		t.Error("an answer went before its time")
	}
	now = now.Add(time.Second)
	_, err = s.Sweep(ctx)
	check(t, err)
	if state(a) != "missing" || state(c) != "missing" || state(late) != "missing" {
		t.Error("answers nobody reads stay for good")
	}
	// A sender that slept must not find another's request under its number.
	if d, err := s.Queue(ctx, "d", now.Add(time.Minute)); err != nil || d <= c {
		t.Errorf("number %d was given again: %v", d, err)
	}
}

// writing holds the database's write lock, as a history import does.
func writing(t *testing.T, s *Store) (release func()) {
	t.Helper()
	conn, err := s.db.RawDB.Conn(t.Context())
	check(t, err)
	_, err = conn.ExecContext(t.Context(), "BEGIN IMMEDIATE")
	check(t, err)
	return func() {
		_, err := conn.ExecContext(context.WithoutCancel(t.Context()), "ROLLBACK")
		check(t, err)
		check(t, conn.Close())
	}
}

func TestADeadlineThatPassesWhileTheStoreIsBusy(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	other, err := Open(ctx, s.dir, 10*time.Second)
	check(t, err)
	defer func() { _ = other.Close() }()
	id, err := s.Queue(ctx, "x", time.Now().Add(300*time.Millisecond))
	check(t, err)
	release := writing(t, s)
	time.AfterFunc(700*time.Millisecond, release)
	began := time.Now()
	claimed, _, err := other.Claim(ctx)
	if err != nil || claimed != 0 {
		t.Errorf("claimed %d after its deadline: %v", claimed, err)
	}
	if time.Since(began) < 500*time.Millisecond {
		t.Fatal("the claim did not wait")
	}
	if state, _, err := s.OutboxState(ctx, id); err != nil || state != OutExpired {
		t.Errorf("%s %v", state, err)
	}
}

// inFiles says whether the database's files hold these words.
func inFiles(t *testing.T, s *Store, words string) bool {
	t.Helper()
	for _, name := range []string{dbFile, dbFile + "-wal"} {
		raw, err := os.ReadFile(filepath.Join(s.dir, name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(words)) {
			return true
		}
	}
	return false
}

func TestWhateverIsRemovedLeavesTheFiles(t *testing.T) {
	const words = "zanzibarsecret"
	at := time.Now().UnixMilli()
	for name, remove := range map[string]func(s *Store, ctx context.Context) error{
		"deleted for everyone": func(s *Store, ctx context.Context) error { return s.RemoteDelete(ctx, ann, at) },
		"deleted here":         func(s *Store, ctx context.Context) error { return s.RemoveMessage(ctx, ann, at) },
		"its chat deleted":     func(s *Store, ctx context.Context) error { return s.RemoveChat(ctx, ann, at) },
		"edited":               func(s *Store, ctx context.Context) error { return s.EditMessage(ctx, ann, at, at+1, "new", nil) },
		"its file deleted": func(s *Store, ctx context.Context) error {
			return s.RemoveAttachment(ctx, ann, at, bytes.Repeat([]byte{1}, 32), nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx := newStore(t), t.Context()
			m := &NewMessage{SentAt: at, Text: words}
			if name == "its file deleted" {
				m.Text, m.Attachments = "", []Attachment{{FileName: words, CDNKey: "k", Digest: bytes.Repeat([]byte{1}, 32)}}
			}
			add(t, s, m)
			_, err := s.Sweep(ctx)
			check(t, err)
			if !inFiles(t, s, words) {
				t.Fatal("it was never there")
			}
			check(t, remove(s, ctx))
			if n, err := s.Sweep(ctx); err != nil || n != 0 {
				t.Errorf("%d %v", n, err)
			}
			if inFiles(t, s, words) {
				t.Error("it is still in the files")
			}
		})
	}
}

func TestForgetKeysLeavesNoSecret(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	const words = "bufferedplaintext"
	exec(t, s, `UPDATE signalmeow_device SET pni_uuid='`+pni+`', aci_identity_key_pair=x'01', pni_identity_key_pair=x'01', master_key=x'01', account_record=x'01',
		account_entropy_pool='secretpool', ephemeral_backup_key=x'01', media_root_backup_key=x'01', auth_credential_salt=x'01'`)
	// Both identities have keys, which signalmeow's own clearing leaves out.
	for _, service := range []string{me, PNIPrefix + pni} {
		exec(t, s, "INSERT INTO signalmeow_sessions VALUES ($1, $2, $3, 1, x'01')", me, service, ann)
		exec(t, s, "INSERT INTO signalmeow_pre_keys VALUES ($1, $2, 1, false, x'01')", me, service)
		exec(t, s, "INSERT INTO signalmeow_kyber_pre_keys VALUES ($1, $2, 1, x'01', false)", me, service)
	}
	exec(t, s, "INSERT INTO signalmeow_sender_keys VALUES ($1, $2, 1, 'd', x'01')", me, ann)
	exec(t, s, "INSERT INTO signalmeow_outbound_sender_key_info VALUES ($1, 'g', 'd', '{}')", me)
	exec(t, s, "INSERT INTO signalmeow_event_buffer VALUES ($1, x'01', $2, 1, 1)", me, []byte(words))
	// The keys to the profiles, the account's own among them, and to groups.
	const profileKey, groupKey = "profilekeyprofilekeyprofilekey32", "groupkeygroupkeygroupkeygroupkey"
	exec(t, s, "INSERT INTO signalmeow_recipients (account_id, aci_uuid, profile_name) VALUES ($1, $1, 'Me')", me)
	exec(t, s, "UPDATE signalmeow_recipients SET profile_key=$1", []byte(profileKey))
	exec(t, s, "INSERT INTO signalmeow_groups (account_id, group_identifier, master_key) VALUES ($1, $2, $3)", me, grp, groupKey)
	people := func(where string) (n int) {
		t.Helper()
		check(t, s.db.QueryRow(ctx, "SELECT COUNT(*) FROM signalmeow_recipients WHERE "+where).Scan(&n))
		return n
	}
	known := people("profile_key IS NOT NULL")
	if known < 2 {
		t.Fatalf("%d profile keys to forget", known)
	}

	check(t, s.ForgetKeys(ctx))
	check(t, s.ForgetDisappearing(ctx))
	var secrets int
	check(t, s.db.QueryRow(ctx, `SELECT COUNT(*) FROM signalmeow_device WHERE password<>'' OR length(aci_identity_key_pair)>0
		OR length(pni_identity_key_pair)>0 OR master_key IS NOT NULL OR account_record IS NOT NULL OR account_entropy_pool IS NOT NULL
		OR ephemeral_backup_key IS NOT NULL OR media_root_backup_key IS NOT NULL OR auth_credential_salt IS NOT NULL`).Scan(&secrets))
	if secrets != 0 {
		t.Error("the device keeps a secret")
	}
	for _, table := range []string{"sessions", "pre_keys", "kyber_pre_keys", "sender_keys", "outbound_sender_key_info", "groups", "event_buffer"} {
		var n int
		check(t, s.db.QueryRow(ctx, "SELECT COUNT(*) FROM signalmeow_"+table).Scan(&n))
		if n != 0 {
			t.Errorf("%d rows left in %s", n, table)
		}
	}
	if n := people("profile_key IS NOT NULL"); n != 0 {
		t.Errorf("%d profile keys left", n)
	}
	for _, secret := range []string{words, "secretpool", profileKey, groupKey} {
		if inFiles(t, s, secret) {
			t.Errorf("%s is still in the files", secret)
		}
	}
	// Who it was, and people's names, stay.
	if n := people("true"); n != known {
		t.Errorf("%d of %d people left", n, known)
	}
	acc, err := s.Account(ctx)
	check(t, err)
	if acc == nil || acc.ACI != me || acc.Usable || acc.Phone == "" {
		t.Errorf("%+v", acc)
	}
	if name, err := s.NameOf(ctx, ann); err != nil || name != "Ann" {
		t.Errorf("%q %v", name, err)
	}
}

// TestARemovalIsNotedWhenALaterStepFails: the next sweep that works empties
// the log, though it has nothing to remove itself.
func TestARemovalIsNotedWhenALaterStepFails(t *testing.T) {
	const words = "zanzibarsecret"
	for name, remove := range map[string]func(s *Store, ctx context.Context) error{
		"swept": func(s *Store, ctx context.Context) error {
			s.now = func() time.Time { return time.Now().Add(time.Hour) }
			_, err := s.Sweep(ctx)
			return err
		},
		"signed out": func(s *Store, ctx context.Context) error { return s.ForgetDisappearing(ctx) },
		"wiped":      func(s *Store, ctx context.Context) error { return s.Wipe(ctx) },
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx := newStore(t), t.Context()
			add(t, s, &NewMessage{SentAt: time.Now().UnixMilli(), Text: words, ExpiresIn: 60})
			check(t, s.settle(ctx, true))
			// A file that cannot be unlinked.
			stuck := s.blobPath(strings.Repeat("a", 64))
			check(t, os.MkdirAll(filepath.Join(stuck, "in it"), 0o700))
			exec(t, s, "INSERT INTO orphans (blob) VALUES ($1)", filepath.Base(stuck))
			if err := remove(s, ctx); err == nil {
				t.Fatal("nothing failed")
			}
			check(t, os.RemoveAll(stuck))
			_, err := s.Sweep(ctx)
			check(t, err)
			if inFiles(t, s, words) {
				t.Error("it is still in the files")
			}
		})
	}
}

func TestALongTextThatComesAfterAnEdit(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	long := func() []Attachment { return []Attachment{{LongText: true, CDNKey: "k"}} }
	add(t, s, &NewMessage{SentAt: 1000, Text: "old beginning", Attachments: long()})
	due, err := s.PendingMedia(ctx, 1)
	check(t, err)
	check(t, s.EditMessage(ctx, ann, 1000, 2000, "new beginning", long()))
	now, err := s.PendingMedia(ctx, 1)
	check(t, err)
	if now[0].ID == due[0].ID {
		t.Fatal("the new file has the old one's number")
	}
	check(t, s.SetLongText(ctx, due[0].ID, "old, whole"))
	if got := texts(list(t, s, ListOptions{}).Messages); got != "new beginning" {
		t.Errorf("the edit was undone: %s", got)
	}
	check(t, s.SetLongText(ctx, now[0].ID, "new, whole"))
	check(t, s.SetLongText(ctx, now[0].ID, "twice"))
	if got := texts(list(t, s, ListOptions{}).Messages); got != "new, whole" {
		t.Errorf("got %s", got)
	}
}

func TestChangesWaitForTheHistory(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	at := time.Now().Add(-time.Hour).UnixMilli()
	changes := func() []*Change {
		return []*Change{
			{Kind: ChangeDelete, Author: ann, At: at},
			{Kind: ChangeEdit, Author: ann, At: at + 1, EditedAt: at + 100, Text: "edited"},
			{Kind: ChangeEdit, Author: ann, At: at + 100, EditedAt: at + 200, Text: "edited twice"},
			{Kind: ChangeReact, Chat: ann, Author: ann, At: at + 1, Reaction: Reaction{Sender: bob, Emoji: "+", SentAt: at + 5}},
			{Kind: ChangeForget, Author: ann, At: at + 2},
			{Kind: ChangeForgetChat, Chat: PNIPrefix + pni, At: at + 3},
			// None of these is for these messages.
			{Kind: ChangeReact, Chat: bob, Author: ann, At: at + 1, Reaction: Reaction{Sender: bob, Emoji: "!", SentAt: at + 9}},
			{Kind: ChangeDelete, Author: bob, At: at + 1},
		}
	}
	held := func() (n int) {
		t.Helper()
		check(t, s.db.QueryRow(ctx, "SELECT COUNT(*) FROM held_changes").Scan(&n))
		return n
	}
	history := func(ctx context.Context) {
		put := func(m *NewMessage) {
			t.Helper()
			_, err := s.AddMessage(ctx, m)
			check(t, err)
		}
		for i, m := range []*NewMessage{{Text: "deleted"}, {Text: "first"}, {Text: "forgotten"}} {
			m.SentAt, m.ChatID, m.Sender = at+int64(i), ann, ann
			put(m)
		}
		put(&NewMessage{SentAt: at + 3, Text: "by number", ChatID: PNIPrefix + pni, Sender: me, FromMe: true})
	}

	for _, c := range changes() {
		check(t, s.Apply(ctx, c))
	}
	if held() != 0 {
		t.Error("kept a change though no history is to come")
	}
	check(t, s.SetMeta(ctx, MetaHistory, HistoryPending))
	for _, c := range changes() {
		// Not the chat: it would take the rest with it.
		if c.Kind != ChangeForgetChat {
			check(t, s.Apply(ctx, c))
		}
	}
	check(t, s.Txn(ctx, func(ctx context.Context) error {
		history(ctx)
		return s.ApplyHeld(ctx)
	}))
	msgs := list(t, s, ListOptions{Asc: true}).Messages
	if texts(msgs) != "edited twice,by number" || len(msgs[0].Reactions) != 1 || msgs[0].Reactions[0].Emoji != "+" {
		t.Errorf("%s %+v", texts(msgs), msgs[0].Reactions)
	}
	if held() != 0 {
		t.Error("changes stay after they were made")
	}

	// A chat deleted by a number whose account comes with the history.
	check(t, s.Apply(ctx, &Change{Kind: ChangeForgetChat, Chat: PNIPrefix + pni, At: at + 3}))
	check(t, s.ApplyHeld(ctx))
	if got := texts(list(t, s, ListOptions{}).Messages); got != "" {
		t.Errorf("left %s", got)
	}

	// The words of an edit go with their message's timer, history or not.
	check(t, s.Apply(ctx, &Change{Kind: ChangeEdit, Author: ann, At: at, EditedAt: at + 1, Text: "timedsecret", ExpiresIn: 60}))
	check(t, s.Apply(ctx, &Change{Kind: ChangeEdit, Author: ann, At: time.Now().UnixMilli(), EditedAt: at + 1, Text: "later", ExpiresIn: 60}))
	_, err := s.Sweep(ctx)
	check(t, err)
	if held() != 1 || inFiles(t, s, "timedsecret") {
		t.Errorf("%d held", held())
	}
	check(t, s.ForgetDisappearing(ctx))
	if held() != 0 {
		t.Error("changes stay in a store no history comes to")
	}
}

func TestStage(t *testing.T) {
	s := newStore(t)
	path := filepath.Join(t.TempDir(), "f")
	check(t, os.WriteFile(path, []byte("12345"), 0o644))
	name, err := Stage(s.dir, path, 5)
	check(t, err)
	if raw, err := os.ReadFile(StagedPath(s.dir, "../../"+name)); err != nil || string(raw) != "12345" {
		t.Errorf("%q %v", raw, err)
	}
	if _, err = Stage(s.dir, path, 4); !errors.Is(err, ErrTooLarge) {
		t.Error(err)
	}
	if _, err = Stage(s.dir, t.TempDir(), 4); err == nil {
		t.Error("staged a folder")
	}
}

func TestWipeAndForget(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	add(t, s, &NewMessage{SentAt: 1000, Text: "stays"})
	add(t, s, &NewMessage{SentAt: 2000, Text: "goes", ExpiresIn: 1 << 31})
	check(t, s.ForgetDisappearing(ctx))
	if got := texts(list(t, s, ListOptions{}).Messages); got != "stays" {
		t.Error(got)
	}
	check(t, s.ForgetOtherDevices(ctx, bob))
	if acc, err := s.Account(ctx); err != nil || acc != nil {
		t.Errorf("%v %v", acc, err)
	}
	check(t, s.Wipe(ctx))
	if got := list(t, s, ListOptions{}).Messages; len(got) != 0 {
		t.Error("messages are left")
	}
}

func TestGarbage(t *testing.T) {
	s := newStore(t)
	blob := strings.Repeat("ab", 32)
	for _, name := range []string{blob, tmpPrefix + "1", "notes.txt"} {
		check(t, os.WriteFile(filepath.Join(s.dir, mediaDir, name), nil, 0o600))
	}
	check(t, s.CollectGarbage(context.Background()))
	left, err := os.ReadDir(filepath.Join(s.dir, mediaDir))
	check(t, err)
	if len(left) != 1 || left[0].Name() != "notes.txt" {
		t.Errorf("left %v", left)
	}
}
