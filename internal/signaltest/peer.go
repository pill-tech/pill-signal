package signaltest

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/util/dbutil"
	"google.golang.org/protobuf/proto"

	_ "github.com/mattn/go-sqlite3" // the peer's own store
)

// Peer is another person's device, or another of the member's own: a real
// signalmeow client with its own keys, talking through the same server.
type Peer struct {
	t       testing.TB
	Account *Account
	Client  *signalmeow.Client

	mu    sync.Mutex
	chats []*events.ChatEvent
	other []events.SignalEvent
}

// NewPeer links a device to an account and connects it.
func (s *Server) NewPeer(a *Account) *Peer {
	s.t.Helper()
	raw, err := sql.Open("sqlite3", "file:"+filepath.Join(s.t.TempDir(), "peer.db")+"?_foreign_keys=on&_txlock=immediate&_busy_timeout=5000&_journal_mode=WAL")
	if err != nil {
		s.t.Fatal(err)
	}
	ctx := context.Background()
	container := store.NewStore(must(dbutil.NewWithDB(raw, "sqlite3")), dbutil.NoopLogger)
	if err = container.Upgrade(ctx); err != nil {
		s.t.Fatal(err)
	}
	linkCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for step := range signalmeow.PerformProvisioning(linkCtx, container, "peer", false) {
		switch step.State {
		case signalmeow.StateProvisioningURLReceived:
			address := step.ProvisioningURL
			go func() {
				// The server lists a code once the answer to it is read.
				for range 100 {
					if s.Scan(address, Offer{Account: a}) == nil {
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
			}()
		case signalmeow.StateProvisioningProcessingResponse:
			step.AllowContinue()
		case signalmeow.StateProvisioningDataReceived:
		default:
			s.t.Fatalf("the peer could not link: %v", step.Err)
		}
	}
	device, err := container.DeviceByACI(ctx, a.ACI)
	if err != nil || device == nil {
		s.t.Fatalf("the peer has no device: %v", err)
	}
	device.RecipientStore = &unsealed{device.RecipientStore, a.ACI}
	p := &Peer{t: s.t, Account: a}
	p.Client = signalmeow.NewClient(device, zerolog.Nop(), p.handle)
	runCtx, stop := context.WithCancel(ctx)
	statuses, err := p.Client.StartReceiveLoops(runCtx)
	if err != nil {
		stop()
		s.t.Fatal(err)
	}
	up := make(chan struct{})
	go func() {
		once := sync.OnceFunc(func() { close(up) })
		for status := range statuses {
			if status.Event == signalmeow.SignalConnectionEventConnected {
				once()
			}
		}
	}()
	select {
	case <-up:
	case <-time.After(20 * time.Second):
		s.t.Error("the peer did not connect")
	}
	s.t.Cleanup(func() {
		// As Session.Stop does, and for the same reason.
		stop()
		_ = p.Client.AuthedWS.Close()
		_ = p.Client.UnauthedWS.Close()
		_ = raw.Close()
	})
	return p
}

// unsealed knows no one's profile key but the account's own. With another's,
// signalmeow seals who is sending, which takes a certificate only Signal's
// real servers can sign.
type unsealed struct {
	store.RecipientStore
	self uuid.UUID
}

func (u *unsealed) LoadProfileKey(ctx context.Context, aci uuid.UUID) (*libsignalgo.ProfileKey, error) {
	if aci != u.self {
		return nil, nil
	}
	return u.RecipientStore.LoadProfileKey(ctx, aci)
}

func (p *Peer) handle(raw events.SignalEvent) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := raw.(*events.ChatEvent); ok {
		p.chats = append(p.chats, e)
	} else {
		p.other = append(p.other, raw)
	}
	return true
}

// Send sends a message and returns its timestamp.
func (p *Peer) Send(to uuid.UUID, dm *signalpb.DataMessage) uint64 {
	p.t.Helper()
	if dm.Timestamp == nil {
		dm.Timestamp = proto.Uint64(uint64(time.Now().UnixMilli()))
	}
	// Its own key is kept back for the same reason.
	dm.ProfileKey = []byte{}
	p.send(to, signalmeow.WrapDataMessage(dm))
	return dm.GetTimestamp()
}

// Edit edits a message the peer sent.
func (p *Peer) Edit(to uuid.UUID, target uint64, dm *signalpb.DataMessage) uint64 {
	p.t.Helper()
	dm.Timestamp = proto.Uint64(uint64(time.Now().UnixMilli()))
	p.send(to, signalmeow.WrapEditMessage(&signalpb.EditMessage{TargetSentTimestamp: &target, DataMessage: dm}))
	return dm.GetTimestamp()
}

// SendSync tells the account's other devices something.
func (p *Peer) SendSync(m *signalpb.SyncMessage) {
	p.t.Helper()
	p.send(p.Account.ACI, signalmeow.WrapSyncMessage(m))
}

func (p *Peer) send(to uuid.UUID, content *signalpb.Content) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if res := p.Client.SendMessage(ctx, libsignalgo.NewACIServiceID(to), content); !res.WasSuccessful {
		p.t.Fatalf("the peer could not send: %v", res.Error)
	}
}

// Next waits for the first message received that ok says is the one.
func (p *Peer) Next(ok func(*events.ChatEvent) bool) *events.ChatEvent {
	p.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		for _, e := range p.chats {
			if ok(e) {
				p.mu.Unlock()
				return e
			}
		}
		p.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
	p.t.Fatal("the peer did not receive it")
	return nil
}

// Text waits for a message with these words.
func (p *Peer) Text(body string) *signalpb.DataMessage {
	p.t.Helper()
	return p.Next(func(e *events.ChatEvent) bool {
		dm, ok := e.Event.(*signalpb.DataMessage)
		return ok && dm.GetBody() == body
	}).Event.(*signalpb.DataMessage)
}

// Receipts lists the kinds of receipt the peer was sent.
func (p *Peer) Receipts() []signalpb.ReceiptMessage_Type {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []signalpb.ReceiptMessage_Type
	for _, raw := range p.other {
		if r, ok := raw.(*events.Receipt); ok {
			out = append(out, r.Content.GetType())
		}
	}
	return out
}

// Typing counts the typing notices the peer was sent.
func (p *Peer) Typing() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, e := range p.chats {
		if _, ok := e.Event.(*signalpb.TypingMessage); ok {
			n++
		}
	}
	return n
}
