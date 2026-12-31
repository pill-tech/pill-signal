package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/pill-tech/pill-signal/internal/signal"
	"github.com/pill-tech/pill-signal/internal/signaltest"
	"github.com/pill-tech/pill-signal/internal/store"
)

// holding takes the place of a sync: the test holds the store and answers, or
// does not.
type holding struct {
	t  *testing.T
	b  *box
	st *store.Store
	db *sql.DB
}

func (b *box) holding(t *testing.T) *holding {
	t.Helper()
	lock, err := store.TryLock(b.dir)
	check(t, err)
	st, err := store.Open(t.Context(), b.dir, 30*time.Second)
	check(t, err)
	db, err := sql.Open("sqlite3", "file:"+filepath.Join(b.dir, "signal.db")+"?_busy_timeout=20000")
	check(t, err)
	t.Cleanup(func() {
		_ = db.Close()
		_ = st.Close()
		lock.Release()
	})
	return &holding{t: t, b: b, st: st, db: db}
}

// claim waits for the request and claims it.
func (h *holding) claim() (id int64) {
	h.t.Helper()
	eventually(h.t, "a request is claimed", func() bool {
		var err error
		id, _, err = h.st.Claim(h.t.Context())
		check(h.t, err)
		return id != 0
	})
	return id
}

// queued waits for the request and leaves it.
func (h *holding) queued() {
	h.t.Helper()
	eventually(h.t, "a request is queued", func() bool {
		var n int
		check(h.t, h.db.QueryRow("SELECT COUNT(*) FROM outbox WHERE state='queued'").Scan(&n))
		return n == 1
	})
}

// busy holds the database's write lock, as a history import does.
func (h *holding) busy() (release func()) {
	h.t.Helper()
	conn, err := h.db.Conn(h.t.Context())
	check(h.t, err)
	_, err = conn.ExecContext(h.t.Context(), "BEGIN IMMEDIATE")
	check(h.t, err)
	return func() {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		_ = conn.Close()
	}
}

func (h *holding) sent(id int64) {
	h.t.Helper()
	raw, err := json.Marshal(signal.Answer{Sent: &signal.Sent{ChatID: "c", Timestamp: 7}})
	check(h.t, err)
	check(h.t, h.st.Answer(h.t.Context(), id, string(raw)))
}

type outcome struct {
	out  string
	code int
}

func (b *box) sending() <-chan outcome {
	done := make(chan outcome, 1)
	go func() {
		out, errs, code := b.run("--json", "send", "text", "--to", uuid.NewString(), "--message", "x", "--timeout", "5s")
		done <- outcome{out + errs, code}
	}()
	return done
}

func (o outcome) is(t *testing.T, code int, word string) {
	t.Helper()
	if o.code != code || !strings.Contains(o.out, word) {
		t.Errorf("exit %d, not %d %s\n%s", o.code, code, word, o.out)
	}
}

// TestWhatASenderIsTold: a request handed over is "not sent" only when it is
// certain. Each case holds the store as a sync in some trouble would.
func TestWhatASenderIsTold(t *testing.T) {
	was := answerWait
	answerWait = 6 * time.Second
	t.Cleanup(func() { answerWait = was })
	srv := signaltest.New(t)
	for name, play := range map[string]func(t *testing.T, h *holding, sender <-chan outcome){
		"sent while the store is busy past the deadline": func(t *testing.T, h *holding, sender <-chan outcome) {
			id := h.claim()
			release := h.busy()
			time.Sleep(6 * time.Second)
			release()
			h.sent(id)
			(<-sender).is(t, 0, `"timestamp":7`)
		},
		"never claimed, and too busy to be taken back at first": func(t *testing.T, h *holding, sender <-chan outcome) {
			h.queued()
			release := h.busy()
			time.Sleep(7 * time.Second)
			release()
			(<-sender).is(t, 12, "TIMEOUT")
			if id, _, err := h.st.Claim(t.Context()); err != nil || id != 0 {
				t.Errorf("claimed %d after it was called not sent: %v", id, err)
			}
		},
		"too busy to the end": func(t *testing.T, h *holding, sender <-chan outcome) {
			h.queued()
			release := h.busy()
			defer release()
			(<-sender).is(t, 13, "OUTCOME_UNKNOWN")
		},
		"its row is gone": func(t *testing.T, h *holding, sender <-chan outcome) {
			check(t, h.st.Forget(t.Context(), h.claim()))
			(<-sender).is(t, 13, "OUTCOME_UNKNOWN")
		},
		"answered just before another sync starts": func(t *testing.T, h *holding, sender <-chan outcome) {
			h.sent(h.claim())
			check(t, h.st.ResetOutbox(t.Context(), signal.UnknownAnswer()))
			(<-sender).is(t, 0, `"timestamp":7`)
		},
		"its time ran out unclaimed": func(t *testing.T, _ *holding, sender <-chan outcome) {
			(<-sender).is(t, 12, "TIMEOUT")
		},
	} {
		b := newBox(t, srv)
		b.mustLink(signaltest.Offer{Account: srv.NewAccount("+15550100", "")})
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := b.holding(t)
			play(t, h, b.sending())
		})
	}
}

func TestHandingOverToARevokedStore(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	b.mustLink(signaltest.Offer{Account: srv.NewAccount("+15550100", "")})
	h := b.holding(t)
	check(t, h.st.ForgetKeys(t.Context()))
	b.fails("SESSION_REVOKED", 40, "send", "text", "--to", uuid.NewString(), "--message", "x")
}

// TestAStandaloneSendThatFindsTheDeviceDropped: signalmeow signs itself out
// when Signal refuses its keys, whoever is connected at the time.
func TestAStandaloneSendThatFindsTheDeviceDropped(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	alice := srv.NewAccount("+15550100", "")
	b.mustLink(signaltest.Offer{Account: alice})
	bob := srv.NewPeer(srv.NewAccount("", ""))
	srv.RefusePNIKeys()
	srv.Slow(3 * time.Second)
	if out, _, code := b.run("--json", "send", "text", "--to", bob.Account.ACI.String(), "--message", "x"); code != 13 && code != 40 {
		t.Errorf("exit %d %s", code, out)
	}
	if _, err := os.Stat(filepath.Join(b.dir, "SESSION_REVOKED")); err != nil {
		t.Error(err)
	}
	b.fails("SESSION_REVOKED", 40, "sync", "--follow")
}

func TestAStagedFileGoesOnceItIsSent(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	b.mustLink(signaltest.Offer{Account: srv.NewAccount("+15550100", "")})
	bob := srv.NewPeer(srv.NewAccount("", ""))
	stop, _ := b.follow()
	path := filepath.Join(t.TempDir(), "a.txt")
	check(t, os.WriteFile(path, []byte("body"), 0o600))
	b.ok(nil, "send", "file", "--to", bob.Account.ACI.String(), "--file", path, "--caption", "handed over")
	bob.Text("handed over")
	if left, err := os.ReadDir(filepath.Join(b.dir, "outbox")); err != nil || len(left) != 0 {
		t.Errorf("left %v %v", left, err)
	}
	stop()
}

func TestInStore(t *testing.T) {
	root := t.TempDir()
	a := &app{dir: filepath.Join(root, "store")}
	other := filepath.Join(root, "other")
	for _, dir := range []string{filepath.Join(a.dir, "media", "deep"), other} {
		check(t, os.MkdirAll(dir, 0o700))
	}
	key := filepath.Join(a.dir, "signal.db")
	check(t, os.WriteFile(key, []byte("keys"), 0o600))
	check(t, os.WriteFile(filepath.Join(other, "fine.txt"), nil, 0o600))
	check(t, os.Symlink(a.dir, filepath.Join(root, "alias")))
	check(t, os.Symlink(key, filepath.Join(other, "link")))
	check(t, os.Symlink(filepath.Join(a.dir, "media"), filepath.Join(other, "media")))
	check(t, os.Link(key, filepath.Join(other, "hard")))
	in := []string{
		key, a.dir, filepath.Join(a.dir, "new"), filepath.Join(a.dir, "media", "deep", "new"),
		filepath.Join(root, "alias", "signal.db"), filepath.Join(root, "alias", "new"),
		filepath.Join(other, "link"), filepath.Join(other, "hard"), filepath.Join(other, "media", "new"),
		// The system follows the link before it goes up; cleaning the path
		// would not.
		other + "/media/../signal.db", other + "/media/../new", other + "/../store/signal.db",
	}
	// The same folder in other letters, where the disk takes them for the same.
	if _, err := os.Stat(filepath.Join(root, "STORE")); err == nil {
		in = append(in, filepath.Join(root, "STORE", "Signal.DB"), filepath.Join(root, "STORE", "new"))
	}
	out := []string{filepath.Join(other, "fine.txt"), filepath.Join(other, "new"), filepath.Join(root, "storekeeper"), filepath.Join(root, "missing", "store", "x"), "/"}
	// The store itself may be named by a link.
	for _, a := range []*app{a, {dir: filepath.Join(root, "alias")}} {
		for _, path := range in {
			if !a.inStore(path) {
				t.Errorf("%s is in %s", path, a.dir)
			}
		}
		for _, path := range out {
			if a.inStore(path) {
				t.Errorf("%s is not in %s", path, a.dir)
			}
		}
	}
}

func TestANumberToSendToNamesItsCountry(t *testing.T) {
	srv := signaltest.New(t)
	b := newBox(t, srv)
	b.mustLink(signaltest.Offer{Account: srv.NewAccount("+15550100", "")})
	for _, to := range []string{"501234567", "15550100", "0015550100"} {
		b.fails("USAGE", 2, "send", "text", "--to", to, "--message", "x")
	}
	b.ok(nil, "send", "text", "--to", "+1 (555) 01-00", "--message", "x")
}
