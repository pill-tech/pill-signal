package store

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSpaced(t *testing.T) {
	for in, want := range map[string]string{
		"": "", "Invoice for café №5": "Invoice for café №5", "привет, हिन्दी": "привет, हिन्दी",
		"日本語": "日 本 語", "iPhone15を買うA": "iPhone15 を 買 う A", "a日": "a 日",
		// A vowel sign or tone stays with its letter.
		"สวัสดี": "ส วั ส ดี", "ที่นี่": "ที่ นี่", "か\u3099く": "か\u3099 く", "회의": "회 의",
		"日\xff本": "日 \xff 本",
	} {
		if got := spaced(in); got != want {
			t.Errorf("%q gave %q", in, got)
		}
	}
	for _, ranges := range [][]runes{unspaced, marks} {
		for i, r := range ranges {
			if r.last < r.first || i > 0 && r.first <= ranges[i-1].last {
				t.Errorf("%X is out of order", r)
			}
		}
	}
}

var unspacedTexts = []string{
	"明日の会議は東京駅で行います", "我们明天在北京开会讨论预算", "พรุ่งนี้ประชุมที่กรุงเทพ", "주간회의는 내일입니다",
	"ຂ້ອຍຮັກເຈົ້າ", "ខ្ញុំស្រឡាញ់អ្នក", "မင်္ဂလာပါ", "𠮷野家で牛丼", "新しいiPhone15を買う",
}

// found is the texts a search gives, oldest first.
func found(t *testing.T, s *Store, query string) string {
	t.Helper()
	msgs, err := s.Search(t.Context(), query, nil, 100)
	check(t, err)
	var out []string
	for _, m := range msgs {
		out = append([]string{*m.Text}, out...)
	}
	return strings.Join(out, "|")
}

// intact has FTS5 compare its index with the messages.
func intact(t *testing.T, s *Store) {
	t.Helper()
	exec(t, s, "INSERT INTO messages_fts (messages_fts, rank) VALUES ('integrity-check', 1)")
}

func searchesInside(t *testing.T, s *Store) {
	t.Helper()
	for _, text := range unspacedTexts {
		// Any run of whole characters finds its text, and only that.
		parts := strings.Fields(spaced(text))
		for from := range parts {
			for to := from + 2; to <= len(parts); to++ {
				if q := strings.Join(parts[from:to], ""); strings.Contains(text, q) && found(t, s, q) != text {
					t.Errorf("%s in %s found %q", q, text, found(t, s, q))
				}
			}
		}
	}
	for q, want := range map[string]string{
		"会議": unspacedTexts[0], "北京": unspacedTexts[1], "ประชุม": unspacedTexts[2], "회의": unspacedTexts[3],
		"会議 東京": unspacedTexts[0], "東京 北京": "", "議会": "", "京": unspacedTexts[0] + "|" + unspacedTexts[1],
		"iphone15": unspacedTexts[8], "IPHONE": unspacedTexts[8], "15": "",
		// Typed up to a letter whose vowel sign is still to come, and one
		// that has another.
		"ประช": unspacedTexts[2], "ประชิม": "",
	} {
		if got := found(t, s, q); got != want {
			t.Errorf("%s found %q", q, got)
		}
	}
}

func TestSearchInsideUnspacedText(t *testing.T) {
	s, ctx := newStore(t), t.Context()
	for i, text := range unspacedTexts {
		add(t, s, &NewMessage{SentAt: int64(i + 1), Text: text})
	}
	searchesInside(t, s)
	intact(t, s)
	check(t, s.EditMessage(ctx, ann, 1, 100, "会議は中止", nil))
	check(t, s.RemoteDelete(ctx, ann, 2))
	if found(t, s, "東京") != "" || found(t, s, "北京") != "" || found(t, s, "中止") != "会議は中止" {
		t.Error("the index is behind the messages")
	}
	intact(t, s)
}

// version1 is how the search index was made in v0.1.0.
var version1 = []string{
	`DROP TRIGGER messages_fts_insert`, `DROP TRIGGER messages_fts_delete`, `DROP TRIGGER messages_fts_update`,
	`DROP TABLE messages_fts`, `DROP VIEW messages_search`,
	`CREATE VIRTUAL TABLE messages_fts USING fts5 (
		text, content='messages', content_rowid='rowid', tokenize='unicode61 remove_diacritics 2'
	)`,
	`INSERT INTO messages_fts (messages_fts, rank) VALUES ('secure-delete', 1)`,
	`CREATE TRIGGER messages_fts_insert AFTER INSERT ON messages BEGIN
		INSERT INTO messages_fts (rowid, text) VALUES (new.rowid, new.text);
	END`,
	`CREATE TRIGGER messages_fts_delete AFTER DELETE ON messages BEGIN
		INSERT INTO messages_fts (messages_fts, rowid, text) VALUES ('delete', old.rowid, old.text);
	END`,
	`CREATE TRIGGER messages_fts_update AFTER UPDATE OF text ON messages BEGIN
		INSERT INTO messages_fts (messages_fts, rowid, text) VALUES ('delete', old.rowid, old.text);
		INSERT INTO messages_fts (rowid, text) VALUES (new.rowid, new.text);
	END`,
	`PRAGMA user_version = 1`,
}

func TestAStoreOfVersion1(t *testing.T) {
	old, ctx := newStore(t), t.Context()
	for _, stmt := range version1 {
		exec(t, old, stmt)
	}
	for i, text := range append([]string{"Invoice for café tables"}, unspacedTexts...) {
		add(t, old, &NewMessage{SentAt: int64(i + 1), Text: text})
	}
	check(t, old.Close())

	// Before its first sync it is read, and sent from, as it is.
	r, err := OpenReader(ctx, old.dir)
	check(t, err)
	if found(t, r, "cafe") == "" || found(t, r, "明日") != unspacedTexts[0] || len(list(t, r, ListOptions{}).Messages) != 10 {
		t.Error("a store of version 1 is not read as before")
	}
	check(t, r.Close())
	o, err := OpenOutbox(ctx, old.dir)
	check(t, err)
	check(t, o.Close())

	for range 2 {
		s, err := Open(ctx, old.dir, time.Second)
		check(t, err)
		var version int
		check(t, s.db.QueryRow(ctx, "PRAGMA user_version").Scan(&version))
		if version != schemaVersion || found(t, s, "cafe") != "Invoice for café tables" {
			t.Errorf("version %d", version)
		}
		searchesInside(t, s)
		intact(t, s)
		check(t, s.Close())
	}
	s, err := Open(ctx, old.dir, time.Second)
	check(t, err)
	defer func() { _ = s.Close() }()
	check(t, s.RemoveChat(ctx, ann, 1000))
	if found(t, s, "会議")+found(t, s, "invoice") != "" {
		t.Error("removed messages are still found")
	}
	intact(t, s)

	exec(t, s, "PRAGMA user_version = 99")
	if _, err = OpenReader(ctx, old.dir); err != ErrStoreVersion {
		t.Errorf("a store from the future: %v", err)
	}
	if _, err = Open(ctx, filepath.Clean(old.dir), time.Second); err == nil {
		t.Error("opened a store from the future to write")
	}
}
