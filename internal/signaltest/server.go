// Package signaltest is a small stand-in for Signal's servers, for tests: it
// links devices, relays encrypted messages between them, and serves files, a
// history archive and a contact list. It checks no signatures and keeps
// everything in memory. Nothing outside tests may import it.
package signaltest

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/wspb"
	"golang.org/x/crypto/hkdf"
	"google.golang.org/protobuf/proto"
)

// Account is a person's Signal account, as their phone holds it.
type Account struct {
	ACI, PNI uuid.UUID
	Number   string
	Username string
	// Contacts are in the account's encrypted contact list.
	Contacts []*signalpb.ContactRecord

	aciKeys, pniKeys *libsignalgo.IdentityKeyPair
	profileKey       []byte
	entropy          string
	mediaRoot        *libsignalgo.BackupKey
	devices          map[int]*device
	nextDevice       int
}

type device struct {
	password       string
	registrationID int
	signed, pqLast json.RawMessage
	pre, pq        []json.RawMessage
	queue          []*signalpb.Envelope
	conn           *conn
	revoked        bool
}

// Offer is a phone's answer to a scanned code.
type Offer struct {
	Account *Account
	// History frames are offered as a transfer; nil offers none.
	History []*backuppb.Frame
	// HistoryError is answered in place of an archive.
	HistoryError string
	// Refuse is the status to refuse the link with, 0 to take it.
	Refuse int
}

// Server is the stand-in.
type Server struct {
	t        testing.TB
	http     *httptest.Server
	mu       sync.Mutex
	accounts map[uuid.UUID]*Account
	blobs    map[string][]byte
	// codes are links shown and not scanned, by their id.
	codes   map[string]*provisioning
	pending *Offer
	archive map[uuid.UUID]map[string]any
	// paths counts requests by method and path without its query.
	paths map[string]int
	// slow is waited before a message is taken.
	slow time.Duration
	// archiveWait is waited before a device is told of its history.
	archiveWait time.Duration
	// refusePNIKeys answers keys for a phone number's identity with 422, as
	// Signal does to a device whose number moved on.
	refusePNIKeys bool
	// tampered names a file served with its last byte changed.
	tampered string
}

type provisioning struct {
	conn *websocket.Conn
	done chan struct{}
}

// New starts a server and points signalmeow at it for the whole process.
func New(t testing.TB) *Server {
	s := &Server{
		t: t, accounts: map[uuid.UUID]*Account{}, blobs: map[string][]byte{},
		codes: map[string]*provisioning{}, archive: map[uuid.UUID]map[string]any{}, paths: map[string]int{},
	}
	s.http = httptest.NewTLSServer(http.HandlerFunc(s.serve))
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, s.http.Listener.Addr().String())
		},
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // the test's own server
	}
	was, wasUp := web.SignalHTTPClient.Transport, web.SignalUploadHTTPClient.Transport
	web.SignalHTTPClient.Transport, web.SignalUploadHTTPClient.Transport = transport, transport
	t.Cleanup(func() {
		web.SignalHTTPClient.Transport, web.SignalUploadHTTPClient.Transport = was, wasUp
		s.http.CloseClientConnections()
	})
	return s
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

// NewAccount makes an account. Without a number it has none, as Signal
// allows: only an ACI and maybe a username.
func (s *Server) NewAccount(number, username string) *Account {
	a := &Account{
		ACI: uuid.New(), Number: number, Username: username, aciKeys: must(libsignalgo.GenerateIdentityKeyPair()),
		profileKey: randomBytes(32), entropy: strings.ToLower(fmt.Sprintf("%064x", randomBytes(32))),
		mediaRoot: libsignalgo.GenerateRandomBackupKey(), devices: map[int]*device{}, nextDevice: 2,
	}
	if number != "" {
		a.PNI, a.pniKeys = uuid.New(), must(libsignalgo.GenerateIdentityKeyPair())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts[a.ACI] = a
	return a
}

// Scan has a phone scan a code's address.
func (s *Server) Scan(address string, offer Offer) error {
	u, err := url.Parse(address)
	if err != nil {
		return err
	}
	s.mu.Lock()
	p := s.codes[u.Query().Get("uuid")]
	delete(s.codes, u.Query().Get("uuid"))
	s.pending = &offer
	s.mu.Unlock()
	if p == nil {
		return fmt.Errorf("no such code")
	}
	a := offer.Account
	msg := &signalpb.ProvisionMessage{
		AciIdentityKeyPublic:  must(a.aciKeys.GetPublicKey().Serialize()),
		AciIdentityKeyPrivate: must(a.aciKeys.GetPrivateKey().Serialize()),
		Aci:                   proto.String(a.ACI.String()), ProvisioningCode: proto.String("code"), ProfileKey: a.profileKey,
		AccountEntropyPool: &a.entropy, MediaRootBackupKey: a.mediaRoot.Slice(),
	}
	if a.Number != "" {
		msg.Number, msg.Pni = &a.Number, proto.String(a.PNI.String())
		msg.PniIdentityKeyPublic = must(a.pniKeys.GetPublicKey().Serialize())
		msg.PniIdentityKeyPrivate = must(a.pniKeys.GetPrivateKey().Serialize())
	}
	if offer.History != nil || offer.HistoryError != "" {
		key := libsignalgo.GenerateRandomBackupKey()
		msg.EphemeralBackupKey = key.Slice()
		answer := map[string]any{"cdn": 3, "key": "archive-" + a.ACI.String()}
		if offer.HistoryError != "" {
			answer = map[string]any{"error": offer.HistoryError}
		} else {
			s.PutBlob("archive-"+a.ACI.String(), archive(a, key, offer.History))
		}
		s.mu.Lock()
		s.archive[a.ACI] = answer
		s.mu.Unlock()
	}
	theirs := must(libsignalgo.DeserializePublicKey(must(base64.StdEncoding.DecodeString(u.Query().Get("pub_key")))))
	defer close(p.done)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body := must(proto.Marshal(seal(theirs, must(proto.Marshal(msg)))))
	if err = wspb.Write(ctx, p.conn, request(2, http.MethodPut, "/v1/message", body)); err != nil {
		return err
	}
	return wspb.Read(ctx, p.conn, &signalpb.WebSocketMessage{})
}

func request(id uint64, verb, path string, body []byte) *signalpb.WebSocketMessage {
	return &signalpb.WebSocketMessage{
		Type: signalpb.WebSocketMessage_REQUEST.Enum(), Request: &signalpb.WebSocketRequestMessage{Id: &id, Verb: &verb, Path: &path, Body: body},
	}
}

// seal is the phone's half of the provisioning cipher.
func seal(theirs *libsignalgo.PublicKey, plain []byte) *signalpb.ProvisionEnvelope {
	ours := must(libsignalgo.GenerateIdentityKeyPair())
	keys := make([]byte, 64)
	must(io.ReadFull(hkdf.New(sha256.New, must(ours.GetPrivateKey().Agree(theirs)), nil, []byte("TextSecure Provisioning Message")), keys))
	body := append([]byte{1}, encrypt(keys[:32], plain)...)
	return &signalpb.ProvisionEnvelope{PublicKey: must(ours.GetPublicKey().Serialize()), Body: mac(keys[32:], body)}
}

// encrypt is AES-CBC with PKCS #7 padding, its IV first.
func encrypt(key, plain []byte) []byte {
	pad := aes.BlockSize - len(plain)%aes.BlockSize
	plain = append(slices.Clone(plain), bytes.Repeat([]byte{byte(pad)}, pad)...)
	out := append(randomBytes(aes.BlockSize), make([]byte, len(plain))...)
	cipher.NewCBCEncrypter(must(aes.NewCipher(key)), out[:aes.BlockSize]).CryptBlocks(out[aes.BlockSize:], plain)
	return out
}

func mac(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(data)
}

func archive(a *Account, key *libsignalgo.BackupKey, frames []*backuppb.Frame) []byte {
	var plain bytes.Buffer
	z := gzip.NewWriter(&plain)
	put := func(m proto.Message) {
		b := must(proto.Marshal(m))
		must(z.Write(binary.AppendUvarint(nil, uint64(len(b)))))
		must(z.Write(b))
	}
	put(&backuppb.BackupInfo{Version: signalmeow.BackupVersion, BackupTimeMs: uint64(time.Now().UnixMilli()), MediaRootBackupKey: a.mediaRoot.Slice()})
	for _, f := range frames {
		put(f)
	}
	if err := z.Close(); err != nil {
		panic(err)
	}
	// Signal pads an archive with zeroes to hide its size.
	plain.Write(make([]byte, 100))
	mbk := must(libsignalgo.MessageBackupKeyFromBackupKeyAndID(key, must(key.DeriveBackupID(libsignalgo.NewACIServiceID(a.ACI)))))
	aesKey, macKey := must(mbk.GetAESKey()), must(mbk.GetHMACKey())
	return mac(macKey[:], encrypt(aesKey[:], plain.Bytes()))
}

// PutBlob puts a file on the server as it is.
func (s *Server) PutBlob(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blobs[key] = data
}

// DropBlob takes a file off the server.
func (s *Server) DropBlob(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.blobs, key)
}

// File is an encrypted file put on the server, and what it takes to read it.
type File struct {
	CDNKey                     string
	Key, Digest, PlaintextHash []byte
	Size                       uint32
}

// PutFile encrypts a file as a sender does and puts it on the server.
func (s *Server) PutFile(plain []byte) File {
	key := randomBytes(64)
	sealed := mac(key[32:], encrypt(key[:32], plain))
	digest, hash := sha256.Sum256(sealed), sha256.Sum256(plain)
	f := File{CDNKey: uuid.NewString(), Key: key, Digest: digest[:], PlaintextHash: hash[:], Size: uint32(len(plain))}
	s.PutBlob(f.CDNKey, sealed)
	return f
}

// Revoke takes every device off an account.
func (s *Server) Revoke(a *Account) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range a.devices {
		d.revoked = true
		if d.conn != nil {
			_ = d.conn.ws.CloseNow()
		}
	}
}

// Devices counts an account's linked devices.
func (s *Server) Devices(a *Account) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(a.devices)
}

// Requests counts the requests made whose method and path start so.
func (s *Server) Requests(prefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for path, count := range s.paths {
		if strings.HasPrefix(path, prefix) {
			n += count
		}
	}
	return n
}

// Slow makes the server wait before it takes each message.
func (s *Server) Slow(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.slow = d
}

// DelayHistory makes the server wait before it tells of a history.
func (s *Server) DelayHistory(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.archiveWait = d
}

// RefusePNIKeys makes the server refuse keys for phone number identities.
func (s *Server) RefusePNIKeys() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refusePNIKeys = true
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == web.WebsocketProvisioningPath:
		s.provision(w, r)
	case r.URL.Path == web.WebsocketPath:
		s.chat(w, r)
	case strings.HasPrefix(r.Host, "cdn"):
		s.cdn(w, r)
	case r.Host == web.StorageHostname:
		s.storage(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) provision(w http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = ws.CloseNow() }()
	id := uuid.NewString()
	p := &provisioning{conn: ws, done: make(chan struct{})}
	if wspb.Write(r.Context(), ws, request(1, http.MethodPut, "/v1/address", must(proto.Marshal(&signalpb.ProvisioningAddress{Address: &id})))) != nil {
		return
	}
	if wspb.Read(r.Context(), ws, &signalpb.WebSocketMessage{}) != nil {
		return
	}
	s.mu.Lock()
	s.codes[id] = p
	s.mu.Unlock()
	select {
	case <-p.done:
	case <-time.After(time.Minute):
	}
}

func (s *Server) cdn(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/attachments/")
	if r.Method == http.MethodPost {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.PutBlob(key, body)
		w.WriteHeader(http.StatusCreated)
		return
	}
	s.mu.Lock()
	blob, ok := s.blobs[key]
	if ok && key == s.tampered {
		blob = slices.Clone(blob)
		blob[len(blob)-1] ^= 1
	}
	s.paths["GET cdn"]++
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(blob)))
	_, _ = w.Write(blob)
}

// storage serves the contact list of the account named in the credentials.
func (s *Server) storage(w http.ResponseWriter, r *http.Request) {
	user, _, _ := r.BasicAuth()
	s.mu.Lock()
	a := s.accounts[uuid.MustParse(user)]
	s.mu.Unlock()
	h := hmac.New(sha256.New, must(libsignalgo.AccountEntropyPool(a.entropy).DeriveSVRKey()))
	h.Write([]byte("Storage Service Encryption"))
	storageKey := h.Sum(nil)
	box := func(name string, m proto.Message) []byte {
		h := hmac.New(sha256.New, storageKey)
		h.Write([]byte(name))
		nonce := randomBytes(signalmeow.NONCE_LENGTH)
		return append(nonce, must(signalmeow.AesgcmEncrypt(h.Sum(nil), nonce, must(proto.Marshal(m))))...)
	}
	records := []*signalpb.StorageRecord{{Record: &signalpb.StorageRecord_Account{Account: &signalpb.AccountRecord{Username: a.Username, ProfileKey: a.profileKey}}}}
	for _, c := range a.Contacts {
		records = append(records, &signalpb.StorageRecord{Record: &signalpb.StorageRecord_Contact{Contact: c}})
	}
	var out proto.Message
	if r.URL.Path == "/v1/storage/read" {
		items := &signalpb.StorageItems{}
		for i, record := range records {
			raw := bytes.Repeat([]byte{byte(i + 1)}, 16)
			items.Items = append(items.Items, &signalpb.StorageItem{Key: raw, Value: box("Item_"+base64.StdEncoding.EncodeToString(raw), record)})
		}
		out = items
	} else {
		manifest := &signalpb.ManifestRecord{Version: 1}
		for i := range records {
			kind := signalpb.ManifestRecord_Identifier_CONTACT
			if i == 0 {
				kind = signalpb.ManifestRecord_Identifier_ACCOUNT
			}
			manifest.Identifiers = append(manifest.Identifiers, &signalpb.ManifestRecord_Identifier{Raw: bytes.Repeat([]byte{byte(i + 1)}, 16), Type: kind})
		}
		out = &signalpb.StorageManifest{Version: 1, Value: box("Manifest_1", manifest)}
	}
	_, _ = w.Write(must(proto.Marshal(out)))
}

type conn struct {
	ws     *websocket.Conn
	write  sync.Mutex
	nextID uint64
	acks   map[uint64]chan struct{}
}

func (c *conn) send(ctx context.Context, m *signalpb.WebSocketMessage) error {
	c.write.Lock()
	defer c.write.Unlock()
	return wspb.Write(ctx, c.ws, m)
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	var acc *Account
	var dev *device
	id := 0
	if user, password, ok := r.BasicAuth(); ok {
		name, num, _ := strings.Cut(user, ".")
		aci, err := uuid.Parse(name)
		id, _ = strconv.Atoi(num)
		s.mu.Lock()
		if acc = s.accounts[aci]; acc != nil {
			dev = acc.devices[id]
		}
		bad := err != nil || dev == nil || dev.revoked || dev.password != password
		s.mu.Unlock()
		if bad {
			w.WriteHeader(http.StatusForbidden)
			return
		}
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	ws.SetReadLimit(16 << 20)
	defer func() { _ = ws.CloseNow() }()
	c := &conn{ws: ws, nextID: 1000, acks: map[uint64]chan struct{}{}}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if dev != nil {
		s.mu.Lock()
		if dev.conn != nil {
			// One connection a device, as Signal has it.
			_ = dev.conn.ws.Close(4409, "Connected elsewhere")
		}
		dev.conn = c
		waiting := slices.Clone(dev.queue)
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			if dev.conn == c {
				dev.conn = nil
			}
			s.mu.Unlock()
		}()
		go func() {
			for _, e := range waiting {
				s.push(ctx, dev, c, e)
			}
			_ = c.send(ctx, request(1, http.MethodPut, "/api/v1/queue/empty", nil))
		}()
	}
	for {
		m := &signalpb.WebSocketMessage{}
		if wspb.Read(ctx, ws, m) != nil {
			return
		}
		if m.GetType() == signalpb.WebSocketMessage_RESPONSE {
			s.mu.Lock()
			if ack := c.acks[m.GetResponse().GetId()]; ack != nil && m.GetResponse().GetStatus() == 200 {
				close(ack)
				delete(c.acks, m.GetResponse().GetId())
			}
			s.mu.Unlock()
			continue
		}
		go func() {
			status, body := s.answer(ctx, acc, dev, id, m.GetRequest())
			_ = c.send(ctx, &signalpb.WebSocketMessage{
				Type:     signalpb.WebSocketMessage_RESPONSE.Enum(),
				Response: &signalpb.WebSocketResponseMessage{Id: m.GetRequest().Id, Status: proto.Uint32(uint32(status)), Message: proto.String(http.StatusText(status)), Body: body},
			})
		}()
	}
}

// push hands a device one message, which stays queued until acknowledged.
func (s *Server) push(ctx context.Context, d *device, c *conn, e *signalpb.Envelope) {
	ack := make(chan struct{})
	s.mu.Lock()
	c.nextID++
	id := c.nextID
	c.acks[id] = ack
	s.mu.Unlock()
	if c.send(ctx, request(id, http.MethodPut, "/api/v1/message", must(proto.Marshal(e)))) != nil {
		return
	}
	select {
	case <-ack:
		s.mu.Lock()
		d.queue = slices.DeleteFunc(d.queue, func(q *signalpb.Envelope) bool { return q == e })
		s.mu.Unlock()
	case <-ctx.Done():
	}
}

func jsonOf(v any) []byte { return must(json.Marshal(v)) }

func (s *Server) answer(ctx context.Context, acc *Account, dev *device, id int, r *signalpb.WebSocketRequestMessage) (int, []byte) {
	path, _, _ := strings.Cut(r.GetPath(), "?")
	route := r.GetVerb() + " " + path
	s.mu.Lock()
	s.paths[route]++
	slow, archiveWait := s.slow, s.archiveWait
	s.mu.Unlock()
	if route == "PUT /v1/devices/link" {
		return s.link(r)
	}
	if dev == nil {
		return http.StatusUnauthorized, nil
	}
	if route == "GET /v1/devices/transfer_archive" {
		select {
		case <-time.After(archiveWait):
		case <-ctx.Done():
			return http.StatusInternalServerError, nil
		}
	}
	if strings.HasPrefix(route, "PUT /v1/messages/") {
		select {
		case <-time.After(slow):
		case <-ctx.Done():
			return http.StatusInternalServerError, nil
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case route == "PUT /v1/devices/capabilities":
		return http.StatusOK, nil
	case s.refusePNIKeys && strings.Contains(r.GetPath(), "identity=pni"):
		if r.GetVerb() == http.MethodGet {
			return http.StatusOK, jsonOf(map[string]int{"count": 0, "pqCount": 0})
		}
		return http.StatusUnprocessableEntity, nil
	case route == "GET /v2/keys":
		return http.StatusOK, jsonOf(map[string]int{"count": len(dev.pre), "pqCount": len(dev.pq)})
	case route == "PUT /v2/keys":
		if strings.Contains(r.GetPath(), "identity=pni") {
			return http.StatusOK, nil
		}
		var up struct{ PreKeys, PqPreKeys []json.RawMessage }
		if json.Unmarshal(r.GetBody(), &up) != nil {
			return http.StatusBadRequest, nil
		}
		dev.pre, dev.pq = append(dev.pre, up.PreKeys...), append(dev.pq, up.PqPreKeys...)
		return http.StatusOK, nil
	case strings.HasPrefix(route, "GET /v2/keys/"):
		return s.keys(strings.TrimPrefix(path, "/v2/keys/"))
	case strings.HasPrefix(route, "PUT /v1/messages/"):
		return s.relay(acc, id, strings.TrimPrefix(path, "/v1/messages/"), r.GetBody())
	case route == "GET /v1/devices/transfer_archive":
		if answer := s.archive[acc.ACI]; answer != nil {
			return http.StatusOK, jsonOf(answer)
		}
		return http.StatusNoContent, nil
	case strings.HasPrefix(route, "DELETE /v1/devices/"):
		delete(acc.devices, must(strconv.Atoi(strings.TrimPrefix(path, "/v1/devices/"))))
		return http.StatusOK, nil
	case route == "GET /v1/storage/auth":
		return http.StatusOK, jsonOf(map[string]string{"username": acc.ACI.String(), "password": "x"})
	case route == "GET /v4/attachments/form/upload":
		key := uuid.NewString()
		return http.StatusOK, jsonOf(map[string]any{
			"cdn": 3, "key": key, "headers": map[string]string{}, "signedUploadLocation": "https://" + web.CDN3Hostname + "/attachments/" + key,
		})
	}
	return http.StatusNotFound, nil
}

func (s *Server) link(r *signalpb.WebSocketRequestMessage) (int, []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	offer := s.pending
	if offer == nil {
		return http.StatusForbidden, nil
	} else if offer.Refuse != 0 {
		return offer.Refuse, nil
	}
	s.pending = nil
	var body struct {
		AccountAttributes struct{ RegistrationID int }
		AciSignedPreKey   json.RawMessage
		AciPqLastResort   json.RawMessage `json:"aciPqLastResortPreKey"`
	}
	if json.Unmarshal(r.GetBody(), &body) != nil {
		return http.StatusBadRequest, nil
	}
	password := ""
	for _, h := range r.GetHeaders() {
		if basic, ok := strings.CutPrefix(h, "authorization:Basic "); ok {
			_, password, _ = strings.Cut(string(must(base64.StdEncoding.DecodeString(basic))), ":")
		}
	}
	a := offer.Account
	id := a.nextDevice
	a.nextDevice++
	a.devices[id] = &device{password: password, registrationID: body.AccountAttributes.RegistrationID, signed: body.AciSignedPreKey, pqLast: body.AciPqLastResort}
	answer := map[string]any{"uuid": a.ACI, "deviceId": id}
	if a.Number != "" {
		answer["pni"] = a.PNI
	}
	return http.StatusOK, jsonOf(answer)
}

func (s *Server) keys(path string) (int, []byte) {
	who, which, _ := strings.Cut(path, "/")
	aci, err := uuid.Parse(who)
	if err != nil || s.accounts[aci] == nil {
		return http.StatusNotFound, nil
	}
	a := s.accounts[aci]
	devices := []map[string]any{}
	for id, d := range a.devices {
		if which != "*" && which != strconv.Itoa(id) {
			continue
		}
		out := map[string]any{"deviceId": id, "registrationId": d.registrationID, "signedPreKey": d.signed, "pqPreKey": d.pqLast}
		if len(d.pre) > 0 {
			out["preKey"], d.pre = d.pre[0], d.pre[1:]
		}
		if len(d.pq) > 0 {
			out["pqPreKey"], d.pq = d.pq[0], d.pq[1:]
		}
		devices = append(devices, out)
	}
	if len(devices) == 0 {
		return http.StatusNotFound, nil
	}
	return http.StatusOK, jsonOf(map[string]any{"identityKey": base64.StdEncoding.EncodeToString(must(a.aciKeys.GetPublicKey().Serialize())), "devices": devices})
}

func (s *Server) relay(from *Account, fromDevice int, to string, raw []byte) (int, []byte) {
	aci, err := uuid.Parse(to)
	if err != nil || s.accounts[aci] == nil {
		return http.StatusNotFound, nil
	}
	a := s.accounts[aci]
	var body signalmeow.MyMessages
	if json.Unmarshal(raw, &body) != nil {
		return http.StatusBadRequest, nil
	}
	named := map[int]bool{}
	for _, m := range body.Messages {
		named[m.DestinationDeviceID] = true
	}
	missing, extra := []int{}, []int{}
	for id := range a.devices {
		if !named[id] && (a != from || id != fromDevice) {
			missing = append(missing, id)
		}
	}
	for id := range named {
		if a.devices[id] == nil {
			extra = append(extra, id)
		}
	}
	if len(missing)+len(extra) > 0 {
		return http.StatusConflict, jsonOf(map[string]any{"missingDevices": missing, "extraDevices": extra})
	}
	for _, m := range body.Messages {
		d := a.devices[m.DestinationDeviceID]
		e := &signalpb.Envelope{
			Type: signalpb.Envelope_Type(m.Type).Enum(), SourceServiceId: proto.String(from.ACI.String()), SourceDeviceId: proto.Uint32(uint32(fromDevice)),
			DestinationServiceId: proto.String(aci.String()), ClientTimestamp: &body.Timestamp, ServerTimestamp: proto.Uint64(uint64(time.Now().UnixMilli())),
			Content: must(base64.StdEncoding.DecodeString(m.Content)), Urgent: &body.Urgent, ServerGuid: proto.String(uuid.NewString()),
		}
		d.queue = append(d.queue, e)
		if c := d.conn; c != nil {
			go s.push(context.Background(), d, c, e)
		}
	}
	return http.StatusOK, jsonOf(map[string]bool{"needsSync": false})
}

// Tamper spoils the file of this name whenever it is served, or put later.
func (s *Server) Tamper(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tampered = key
}

// Untamper serves it whole again.
func (s *Server) Untamper(string) { s.Tamper("") }
