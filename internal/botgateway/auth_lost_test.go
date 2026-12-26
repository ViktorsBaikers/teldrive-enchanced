package botgateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/crypto"
	"github.com/gotd/td/exchange"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/proto"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/transport"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const (
	lostBotID = 101
	filmSize  = 64 << 10
)

// storedSession keeps the session of the bot like its row in the database.
type storedSession struct {
	sqlcgen.DBTX
	mu      sync.Mutex
	session []byte
}

func (d *storedSession) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if session, ok := args[0].([]byte); ok {
		d.session = session
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (d *storedSession) bot(token []byte) *sqlcgen.Bot {
	d.mu.Lock()
	defer d.mu.Unlock()
	return &sqlcgen.Bot{UserID: 1001, BotID: lostBotID, TokenCiphertext: token, Session: d.session}
}

// loginServer is a small MTProto server that knows bots by their login key.
type loginServer struct {
	private exchange.PrivateKey
	cipher  crypto.Cipher
	ids     *proto.MessageIDGen

	mu       sync.Mutex
	keys     map[[8]byte]crypto.AuthKey
	dcs      map[[8]byte]int
	loggedIn map[[8]byte]bool
	logins   int
	// loginTime is how long a login takes.
	loginTime time.Duration
	// refuses, if set, tells whether the next connection is refused.
	refuses atomic.Pointer[func() bool]
	// lostOnMedia is the method whose requests the media-only address of DC 2 refuses,
	// as the key is lost. Without it there is no such address.
	lostOnMedia uint32
	// lost is the answer to a request of a logged-in key, if any.
	lost func(method uint32, key [8]byte) *tgerr.Error
	// rejects is the answer to a login, if any.
	rejects *tgerr.Error
	// films makes DC 2 serve channels, messages and files, the files at its media-only address.
	films bool
	// held are the methods that get no answer until their channel is closed.
	held map[uint32]chan struct{}
	// slow is how much later the answers to a method go out.
	slow map[uint32]time.Duration
	// silent are connections that stay open, but do not answer any more.
	silent  map[transport.Conn]bool
	newest  transport.Conn // to a regular address
	traffic map[loginTraffic]int
	open    map[transport.Conn]loginTraffic
}

// loginTraffic is a method that arrived at an address of a DC. Method 0 are the connections: gotd
// dials several addresses at a time, and uses the first.
type loginTraffic struct {
	dc     int
	media  bool
	method uint32
}

func (s *loginServer) serve(ctx context.Context, conn transport.Conn, dc int, media bool) error {
	defer conn.Close()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.open, conn)
	}()
	var sending sync.Mutex
	for created := false; ; {
		var b bin.Buffer
		if err := conn.Recv(ctx, &b); err != nil {
			return err
		}
		var id [8]byte
		if err := b.PeekN(id[:], len(id)); err != nil {
			return err
		}
		if id == [8]byte{} {
			result, err := exchange.NewExchanger(&replayConn{Conn: conn, first: b.Copy()}, dc).Server(s.private).Run(ctx)
			if err != nil {
				return err
			}
			s.mu.Lock()
			s.keys[result.Key.ID], s.dcs[result.Key.ID] = result.Key, dc
			s.mu.Unlock()
			continue
		}
		s.mu.Lock()
		key, silent := s.keys[id], s.silent[conn]
		s.mu.Unlock()
		if silent {
			continue
		}
		var encrypted crypto.EncryptedMessage
		if err := encrypted.DecodeWithoutCopy(&b); err != nil {
			return err
		}
		message, err := s.cipher.Decrypt(key, &encrypted)
		if err != nil {
			return err
		}
		time.Sleep(5 * time.Millisecond) // gotd closes a connection whose answer overtakes the return of the write
		reply := func(answer bin.Encoder) error {
			var plain, out bin.Buffer
			if err := answer.Encode(&plain); err != nil {
				return err
			}
			if err := s.cipher.Encrypt(key, crypto.EncryptedMessageData{
				SessionID: message.SessionID, MessageID: s.ids.New(proto.MessageServerResponse),
				MessageDataLen: int32(plain.Len()), MessageDataWithPadding: plain.Copy(),
			}, &out); err != nil {
				return err
			}
			sending.Lock()
			defer sending.Unlock()
			return conn.Send(ctx, &out)
		}
		if !created {
			created = true
			s.mu.Lock()
			s.traffic[loginTraffic{dc: dc, media: media}]++
			s.open[conn] = loginTraffic{dc: dc, media: media}
			if !media {
				s.newest = conn
			}
			s.mu.Unlock()
			if err := reply(&mt.NewSessionCreated{FirstMsgID: message.MessageID}); err != nil {
				return err
			}
		}
		if asked := method(message.Data()); asked != 0 {
			s.mu.Lock()
			s.traffic[loginTraffic{dc, media, asked}]++
			held, slow := s.held[asked], s.slow[asked]
			s.mu.Unlock()
			if held != nil || slow > 0 { // further requests on the connection get their answers
				if err := reply(&mt.MsgsAck{MsgIDs: []int64{message.MessageID}}); err != nil { // else gotd sends it again
					return err
				}
				go func() {
					if time.Sleep(slow); held != nil {
						<-held
					}
					_ = s.message(reply, key.ID, media, message.MessageID, message.Data())
				}()
				continue
			}
		}
		if err := s.message(reply, key.ID, media, message.MessageID, message.Data()); err != nil {
			return err
		}
	}
}

// replayConn gives back the first message of the key exchange.
type replayConn struct {
	transport.Conn
	first []byte
}

func (c *replayConn) Recv(ctx context.Context, b *bin.Buffer) error {
	if c.first == nil {
		return c.Conn.Recv(ctx, b)
	}
	b.ResetTo(c.first)
	c.first = nil
	return nil
}

func (s *loginServer) message(reply func(bin.Encoder) error, key [8]byte, media bool, messageID int64, body []byte) error {
	b := &bin.Buffer{Buf: body}
	id, err := b.PeekID()
	if err != nil {
		return err
	}
	switch id {
	case proto.MessageContainerTypeID:
		var container proto.MessageContainer
		if err := container.Decode(b); err != nil {
			return err
		}
		for _, message := range container.Messages {
			if err := s.message(reply, key, media, message.ID, message.Body); err != nil {
				return err
			}
		}
		return nil
	case proto.GZIPTypeID:
		var content proto.GZIP
		if err := content.Decode(b); err != nil {
			return err
		}
		return s.message(reply, key, media, messageID, content.Data)
	case mt.PingDelayDisconnectRequestTypeID:
		var ping mt.PingDelayDisconnectRequest
		if err := ping.Decode(b); err != nil {
			return err
		}
		return reply(&mt.Pong{MsgID: messageID, PingID: ping.PingID})
	case mt.MsgsAckTypeID:
		return nil
	case mt.RPCDropAnswerRequestTypeID:
		var result bin.Buffer
		if err := (&mt.RPCAnswerDroppedRunning{}).Encode(&result); err != nil {
			return err
		}
		return reply(&proto.Result{RequestMessageID: messageID, Result: result.Raw()})
	}
	var result bin.Buffer
	if err := s.answer(key, media, method(body)).Encode(&result); err != nil {
		return err
	}
	return reply(&proto.Result{RequestMessageID: messageID, Result: result.Raw()})
}

// method finds the request inside of its wrappers.
func method(body []byte) uint32 {
	for _, id := range []uint32{tg.AuthImportAuthorizationRequestTypeID, tg.HelpGetConfigRequestTypeID, tg.AuthImportBotAuthorizationRequestTypeID,
		tg.UsersGetUsersRequestTypeID, tg.UploadGetFileRequestTypeID, tg.AuthExportAuthorizationRequestTypeID,
		tg.ChannelsGetChannelsRequestTypeID, tg.ChannelsGetMessagesRequestTypeID, tg.UploadSaveFilePartRequestTypeID} {
		if bytes.Contains(body, binary.LittleEndian.AppendUint32(nil, id)) {
			return id
		}
	}
	return 0
}

func (s *loginServer) answer(key [8]byte, media bool, method uint32) bin.Encoder {
	if method == tg.AuthImportBotAuthorizationRequestTypeID {
		time.Sleep(s.loginTime)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lost != nil && s.loggedIn[key] {
		if failure := s.lost(method, key); failure != nil {
			return &mt.RPCError{ErrorCode: failure.Code, ErrorMessage: failure.Message}
		}
	}
	if media && method == s.lostOnMedia {
		return &mt.RPCError{ErrorCode: 406, ErrorMessage: "AUTH_KEY_DUPLICATED"}
	}
	bot := &tg.User{ID: lostBotID, Bot: true, Self: true}
	switch method {
	case tg.HelpGetConfigRequestTypeID:
		config := &tg.Config{ThisDC: s.dcs[key], DCOptions: []tg.DCOption{{ID: 2, IPAddress: "192.0.2.1", Port: 443}, {ID: 4, IPAddress: "192.0.2.4", Port: 443}}}
		if s.lostOnMedia != 0 || s.films {
			config.DCOptions = append(config.DCOptions, tg.DCOption{ID: 2, IPAddress: "192.0.2.2", Port: 443, MediaOnly: true})
		}
		return config
	case tg.AuthImportBotAuthorizationRequestTypeID:
		if s.rejects != nil {
			return &mt.RPCError{ErrorCode: s.rejects.Code, ErrorMessage: s.rejects.Message}
		}
		s.logins++
		s.loggedIn[key] = true
		return &tg.AuthAuthorization{User: bot}
	case tg.AuthExportAuthorizationRequestTypeID:
		return &tg.AuthExportedAuthorization{ID: 1, Bytes: []byte{1}}
	case tg.AuthImportAuthorizationRequestTypeID:
		return &tg.AuthAuthorization{User: bot}
	case tg.ChannelsGetChannelsRequestTypeID:
		channel := &tg.Channel{ID: 9001, Title: "films", Photo: &tg.ChatPhotoEmpty{}}
		channel.SetAccessHash(77)
		return &tg.MessagesChats{Chats: []tg.ChatClass{channel}}
	case tg.ChannelsGetMessagesRequestTypeID:
		var messages []tg.MessageClass
		for id := range 10 {
			media := &tg.MessageMediaDocument{}
			media.SetDocument(&tg.Document{ID: int64(id), AccessHash: 5, FileReference: []byte{1}, Size: filmSize, DCID: 2})
			message := &tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: 9001}}
			message.SetMedia(media)
			messages = append(messages, message)
		}
		return &tg.MessagesChannelMessages{Messages: messages}
	case tg.UploadSaveFilePartRequestTypeID:
		return &tg.BoolTrue{}
	case tg.UploadGetFileRequestTypeID: // DC 4 has it, but has dropped the key there
		if s.films {
			return &tg.UploadFile{Type: &tg.StorageFileUnknown{}, Bytes: make([]byte, filmSize)}
		}
		if s.loggedIn[key] {
			return &mt.RPCError{ErrorCode: 303, ErrorMessage: "FILE_MIGRATE_4"}
		}
		return &mt.RPCError{ErrorCode: 406, ErrorMessage: "AUTH_KEY_DUPLICATED"}
	case tg.UsersGetUsersRequestTypeID:
		if !s.loggedIn[key] {
			return &mt.RPCError{ErrorCode: 401, ErrorMessage: "AUTH_KEY_UNREGISTERED"}
		}
		return &tg.UserClassVector{Elems: []tg.UserClass{bot}}
	}
	return &mt.RPCError{ErrorCode: 400, ErrorMessage: "METHOD_INVALID"}
}

// loseKeys lets the server refuse every key that is logged in now.
func (s *loginServer) loseKeys(answer *tgerr.Error, methods ...uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	dead := maps.Clone(s.loggedIn)
	s.lost = func(method uint32, key [8]byte) *tgerr.Error {
		if dead[key] && slices.Contains(methods, method) {
			return answer
		}
		return nil
	}
}

// arrived returns how often the method arrived at an address, method 0 for its connections.
func (s *loginServer) arrived(dc int, media bool, method uint32) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.traffic[loginTraffic{dc, media, method}]
}

// hold lets the method wait for its answer until the returned function is called.
func (s *loginServer) hold(method uint32) (release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	held := make(chan struct{})
	s.held[method] = held
	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.held, method)
		close(held)
	})
}

// holdOnly ends hold for the requests that arrive from now on.
func (s *loginServer) holdOnly(method uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.held, method)
}

// silence lets the open connections to the regular addresses of DC 2, or only the newest,
// stay open without an answer.
func (s *loginServer) silence(newest bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for conn, traffic := range s.open {
		if traffic == (loginTraffic{dc: 2}) && (!newest || conn == s.newest) {
			s.silent[conn] = true
		}
	}
}

// loseOnce lets the server refuse the next request of the method as if its key was lost.
func (s *loginServer) loseOnce(answer *tgerr.Error, lostMethod uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lost = func(method uint32, _ [8]byte) *tgerr.Error {
		if method != lostMethod {
			return nil
		}
		s.lost = nil
		return answer
	}
}

// cut closes the connections to the regular addresses of DC 2.
func (s *loginServer) cut() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for conn, traffic := range s.open {
		if traffic == (loginTraffic{dc: 2}) {
			_ = conn.Close()
		}
	}
}

func (s *loginServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logins
}

// startLoginServer returns a runner whose clients reach only server: a local
// proxy leads every address to it.
func startLoginServer(t *testing.T) (*loginServer, *UploadAwareRunner, func() *sqlcgen.Bot) {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, crypto.RSAKeyBits)
	if err != nil {
		t.Fatal(err)
	}
	server := &loginServer{
		private: exchange.PrivateKey{RSA: private}, cipher: crypto.NewServerCipher(rand.Reader),
		ids: proto.NewMessageIDGen(time.Now), keys: make(map[[8]byte]crypto.AuthKey), dcs: make(map[[8]byte]int), loggedIn: make(map[[8]byte]bool),
		held: make(map[uint32]chan struct{}), slow: make(map[uint32]time.Duration), silent: make(map[transport.Conn]bool), traffic: make(map[loginTraffic]int), open: make(map[transport.Conn]loginTraffic),
	}
	ctx, cancel := context.WithCancel(context.Background())
	var served sync.WaitGroup
	listeners := make(map[string]net.Listener)
	for address, dc := range map[string]int{"192.0.2.1:443": 2, "192.0.2.2:443": 2, "192.0.2.4:443": 4} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[address] = listener
		served.Go(func() {
			for accept := transport.Listen(listener); ; {
				conn, err := accept.Accept()
				if errors.Is(err, net.ErrClosed) {
					return
				}
				if err == nil {
					served.Go(func() { _ = server.serve(ctx, conn, dc, address == "192.0.2.2:443") })
				}
			}
		})
	}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refuses := server.refuses.Load(); refuses != nil && (*refuses)() {
			http.Error(w, "no network", http.StatusBadGateway)
			return
		}
		listener := listeners[r.Host]
		if listener == nil {
			listener = listeners["192.0.2.1:443"] // the first addresses of gotd
		}
		remote, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer remote.Close()
		local, buffered, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer local.Close()
		_, _ = io.WriteString(local, "HTTP/1.1 200 OK\r\n\r\n")
		go func() { _, _ = io.Copy(remote, buffered); _ = remote.Close() }()
		_, _ = io.Copy(local, remote)
	}))
	t.Cleanup(func() {
		cancel()
		for _, listener := range listeners {
			_ = listener.Close()
		}
		proxy.CloseClientConnections()
		proxy.Close()
		served.Wait()
	})

	factory, err := telegramstore.NewFactory(telegramstore.FactoryConfig{
		AppID: 1, AppHash: "test", Proxy: proxy.URL, PublicKeys: []telegram.PublicKey{server.private.Public()}, DownloadMediaOnly: true,
		MaxRetries: 10, // the default of the server
	})
	if err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.NewWithKey(make([]byte, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	token, err := cipher.Seal("bot-token", []byte("101:test"))
	if err != nil {
		t.Fatal(err)
	}
	db := &storedSession{}
	return server, &UploadAwareRunner{queries: sqlcgen.New(db), cipher: cipher, factory: factory}, func() *sqlcgen.Bot { return db.bot(token) }
}

// Telegram answers AUTH_KEY_DUPLICATED (406) and drops the login key. Only a login
// with a new key helps.
func TestBotWithLostLoginKeyLogsInAgain(t *testing.T) {
	duplicated := tgerr.New(406, "AUTH_KEY_DUPLICATED")
	getSelf := func(ctx context.Context, api *tg.Client) error {
		_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
		return err
	}
	for _, test := range []struct {
		name     string
		failFast bool // downloads
		methods  []uint32
	}{
		{"upload, connection refused", false, []uint32{tg.HelpGetConfigRequestTypeID, tg.UsersGetUsersRequestTypeID}},
		{"upload, request refused", false, []uint32{tg.UsersGetUsersRequestTypeID}},
		{"download, connection refused", true, []uint32{tg.HelpGetConfigRequestTypeID, tg.UsersGetUsersRequestTypeID}},
		{"download, request refused", true, []uint32{tg.UsersGetUsersRequestTypeID}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			server, runner, bot := startLoginServer(t)
			for range 2 {
				if err := runner.runBot(ctx, 1001, bot(), 2, test.failFast, test.failFast, getSelf); err != nil {
					t.Fatal(err)
				}
			}
			if logins := server.count(); logins != 1 {
				t.Fatalf("%d logins, want the stored one used again", logins)
			}

			server.loseKeys(duplicated, test.methods...)
			for run := range 2 {
				if err := runner.runBot(ctx, 1001, bot(), 2, test.failFast, test.failFast, getSelf); err != nil {
					t.Fatalf("run %d with the lost key: %v", run, err)
				}
			}
			if logins := server.count(); logins != 2 {
				t.Fatalf("%d logins, want one more", logins)
			}
		})
	}
}

// A warm client that loses its key while it runs must end: nobody else ends it as
// long as it is used, and every request on it fails.
func TestBotClientEndsWhenItsLoginKeyIsLost(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	server, runner, bot := startLoginServer(t)
	err := runner.runBot(ctx, 1001, bot(), 2, true, true, func(ctx context.Context, api *tg.Client) error {
		server.loseKeys(tgerr.New(406, "AUTH_KEY_DUPLICATED"), tg.UsersGetUsersRequestTypeID)
		if _, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}}); !tgerr.Is(err, "AUTH_KEY_DUPLICATED") {
			t.Errorf("request: %v", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Error("the client goes on with a lost key")
		}
		return ctx.Err()
	})
	if !tgerr.Is(err, "AUTH_KEY_DUPLICATED") {
		t.Fatalf("err = %v, want the reason", err)
	}
}

// An upload has read its source, and may have sent its message: it must not run again.
func TestBotWorkRunsOnceWhenItsLoginKeyIsLost(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	server, runner, bot := startLoginServer(t)
	runs := 0
	err := runner.runBot(ctx, 1001, bot(), 2, false, false, func(ctx context.Context, api *tg.Client) error {
		runs++
		server.loseKeys(tgerr.New(406, "AUTH_KEY_DUPLICATED"), tg.UsersGetUsersRequestTypeID)
		_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
		return err
	})
	if !tgerr.Is(err, "AUTH_KEY_DUPLICATED") || runs != 1 {
		t.Fatalf("%d runs, err = %v; want one and the reason", runs, err)
	}
}

// Telegram can refuse a dropped key before the bot asks for anything. Its token still counts.
func TestBotWhoseKeyIsRefusedAtTheConnectionLogsInAgain(t *testing.T) {
	t.Parallel()
	nothing := func(context.Context, *tg.Client) error { return nil }
	for _, test := range []struct {
		lost   string
		logins int // more after two losses, one soon after the other
	}{{"AUTH_KEY_UNREGISTERED", 1}, {"AUTH_KEY_INVALID", 1}, {"SESSION_REVOKED", 1}, {"SESSION_EXPIRED", 1}, {"USER_DEACTIVATED", 0}} {
		for _, reads := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, reads %t", test.lost, reads), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				server, runner, bot := startLoginServer(t)
				run := func() error { return runner.runBot(ctx, 1001, bot(), 2, reads, reads, nothing) }
				if err := run(); err != nil {
					t.Fatal(err)
				}
				for loss := range 2 {
					server.loseKeys(tgerr.New(401, test.lost), tg.HelpGetConfigRequestTypeID, tg.UsersGetUsersRequestTypeID)
					for range 3 {
						err := run()
						if want := loss < test.logins; want != (err == nil) || !want && !tgerr.Is(err, test.lost) {
							t.Fatalf("loss %d: %v", loss+1, err)
						}
					}
				}
				if logins := server.count() - 1; logins != test.logins || runner.logins.waiting(userBot{1001, lostBotID}) != (logins > 0) {
					t.Fatalf("%d more logins, want %d and then a pause", logins, test.logins)
				}
			})
		}
	}
}

// Without this it would try to log in after each pause of 30 seconds.
func TestBotWhoseSignInFindsNoAccountIsSwitchedOff(t *testing.T) {
	t.Parallel()
	server, runner, bot := startLoginServer(t)
	run := func() error {
		err := runner.runBot(t.Context(), 1001, bot(), 2, true, true, func(context.Context, *tg.Client) error { return nil })
		if err != nil {
			err = runner.recordBotFailure(t.Context(), 1001, telegramstore.OperationDownload, lostBotID, false, false, err)
		}
		return err
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	deactivated := tgerr.New(401, "USER_DEACTIVATED")
	server.loseKeys(deactivated, tg.HelpGetConfigRequestTypeID)
	if err := run(); !tgerr.Is(err, "USER_DEACTIVATED") || errors.Is(err, telegramstore.ErrAccountRevoked) {
		t.Fatalf("answer to another request: %v, want the bot left on", err)
	}
	server.loseKeys(tgerr.New(401, "AUTH_KEY_UNREGISTERED"), tg.HelpGetConfigRequestTypeID)
	server.mu.Lock()
	server.rejects = deactivated
	server.mu.Unlock()
	if err := run(); !tgerr.Is(err, "USER_DEACTIVATED") || !errors.Is(err, telegramstore.ErrAccountRevoked) {
		t.Fatalf("answer to the sign-in: %v, want the bot switched off", err)
	}
}

// Only the next client can tell whether the login is lost: the refusal may be older than the login.
func TestLateRefusalDoesNotPauseTheBot(t *testing.T) {
	t.Parallel()
	server, runner, bot := startLoginServer(t)
	nothing := func(context.Context, *tg.Client) error { return nil }
	if err := runner.runBot(t.Context(), 1001, bot(), 2, true, true, nothing); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	clear(server.loggedIn)
	server.mu.Unlock()
	err := runner.runBot(t.Context(), 1001, bot(), 2, true, true, func(ctx context.Context, api *tg.Client) error {
		server.loseOnce(tgerr.New(401, "AUTH_KEY_UNREGISTERED"), tg.UsersGetUsersRequestTypeID)
		_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
		return err
	})
	if !tgerr.Is(err, "AUTH_KEY_UNREGISTERED") || runner.logins.waiting(userBot{1001, lostBotID}) {
		t.Fatalf("%v, want the refusal and no pause", err)
	}
	if err := runner.runBot(t.Context(), 1001, bot(), 2, true, true, nothing); err != nil || server.count() != 2 {
		t.Fatalf("%d logins, %v, want 2", server.count(), err)
	}
}

// Telegram may refuse the new key as well: one attempt per run, and the reason.
func TestBotWhoseNewLoginKeyIsLostToo(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	server, runner, bot := startLoginServer(t)
	nothing := func(context.Context, *tg.Client) error { return nil }
	if err := runner.runBot(ctx, 1001, bot(), 2, true, true, nothing); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	server.lost = func(uint32, [8]byte) *tgerr.Error { return tgerr.New(406, "AUTH_KEY_DUPLICATED") }
	server.mu.Unlock()
	err := runner.runBot(ctx, 1001, bot(), 2, true, true, func(ctx context.Context, api *tg.Client) error {
		_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
		return err
	})
	if !tgerr.Is(err, "AUTH_KEY_DUPLICATED") || errors.Is(err, errBotUnreachable) {
		t.Fatalf("err = %v, want the reason", err)
	}
	if logins := server.count(); logins != 2 {
		t.Fatalf("%d logins, want one more", logins)
	}
}

// Nobody but the user can repair the lost login of a user account, so its failures say it.
func TestUserWithLostLogin(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	server, bots, bot := startLoginServer(t)
	runner := telegramstore.ClientRunner{Factory: bots.factory, Provider: telegramstore.ClientProviderFunc(func(context.Context, int64, telegramstore.Operation) (*telegram.Client, error) {
		return bots.factory.NewForAccount(&botSessionStorage{queries: bots.queries, cipher: bots.cipher, userID: 1001, botID: lostBotID, stored: bot().Session}, 1001, nil, nil)
	})}
	run := func(want bool) {
		t.Helper()
		err := runner.Run(ctx, 1001, telegramstore.OperationDownload, func(context.Context, *tg.Client) error { return nil })
		lost, ok := errors.AsType[*telegramstore.LoginLostError](err)
		if ok != want || ok && lost.UserID != 1001 || !want && err != nil {
			t.Fatalf("err = %v, want a lost login: %t", err, want)
		}
	}
	run(true) // never logged in
	if err := bots.runBot(ctx, 1001, bot(), 1, false, false, func(context.Context, *tg.Client) error { return nil }); err != nil {
		t.Fatal(err)
	}
	run(false)
	server.loseKeys(tgerr.New(406, "AUTH_KEY_DUPLICATED"), tg.HelpGetConfigRequestTypeID, tg.UsersGetUsersRequestTypeID)
	run(true)
}

type userLeaser struct{ telegramstore.ClientRunner }

func (l userLeaser) LeaseAccount(context.Context, int64, telegramstore.Operation, int, ...int64) (telegramstore.AccountLease, error) {
	return userLease{l.ClientRunner}, nil
}

type userLease struct{ telegramstore.ClientRunner }

func (userLease) AccountID() int64 { return 1001 }
func (userLease) Release()         {}
func (l userLease) RunPooled(ctx context.Context, connections int, fn func(context.Context, *tg.Client) error) error {
	return l.ClientRunner.RunPooled(ctx, 1001, telegramstore.OperationDownload, connections, fn)
}

// The warm client of the old login must not outlive it, or each read after a new sign-in fails.
func TestReadsGoOnAfterTheUserSignsInAgain(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	server, bots, bot := startLoginServer(t)
	signIn := func() []byte {
		row := bot()
		row.Session = nil
		if err := bots.runBot(ctx, 1001, row, 1, false, false, func(context.Context, *tg.Client) error { return nil }); err != nil {
			t.Fatal(err)
		}
		return bot().Session
	}
	session := signIn()
	runner := telegramstore.ClientRunner{Factory: bots.factory, Provider: telegramstore.ClientProviderFunc(func(context.Context, int64, telegramstore.Operation) (*telegram.Client, error) {
		return bots.factory.NewForAccount(&botSessionStorage{queries: bots.queries, cipher: bots.cipher, userID: 1001, botID: lostBotID, stored: session}, 1001, nil, nil)
	})}
	pool, err := telegramstore.NewDownloadClientPool(userLeaser{runner}, telegramstore.DownloadClientPoolConfig{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close(context.Background())
	read := func(want func(error) bool) {
		t.Helper()
		warm, err := pool.OpenDownloadSession(ctx, 1001)
		if err == nil {
			defer warm.Close()
			_, err = warm.Metadata(ctx, telegramstore.MetadataRequest{UserID: 1001, ChannelID: 9001, MessageID: 5})
		}
		if !want(err) {
			t.Errorf("read: %v", err)
		}
	}
	served := func(err error) bool { return err == nil }
	read(served)

	server.loseKeys(tgerr.New(401, "AUTH_KEY_UNREGISTERED"), tg.ChannelsGetChannelsRequestTypeID, tg.ChannelsGetMessagesRequestTypeID, tg.UsersGetUsersRequestTypeID)
	logins := server.count()
	for range 2 {
		read(func(err error) bool { return errors.Is(err, telegramstore.ErrSignedOut) })
	}
	if server.count() != logins {
		t.Error("the user account signed in by itself")
	}
	session = signIn()
	for range 5 {
		read(served)
	}
}

// Without a pause a bot whose every new login is dropped would log in at each start.
func TestBotWaitsWhenItsNewLoginIsLostToo(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for _, lost := range []*tgerr.Error{tgerr.New(406, "AUTH_KEY_DUPLICATED"), tgerr.New(401, "AUTH_KEY_UNREGISTERED")} {
		out.Reset()
		server, runner, bot := startLoginServer(t)
		id := userBot{1001, lostBotID}
		start := func(want int) error {
			t.Helper()
			err := runner.runBot(ctx, 1001, bot(), 2, true, true, func(ctx context.Context, api *tg.Client) error {
				_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
				return err
			})
			if logins := server.count(); logins != want {
				t.Fatalf("%s: %d logins, want %d; err = %v", lost.Type, logins, want, err)
			}
			return err
		}
		drop := func() {
			if lost.Code == 406 {
				server.loseKeys(lost, tg.UsersGetUsersRequestTypeID)
				return
			}
			server.mu.Lock() // the bot is logged out, and may log in with the same key
			defer server.mu.Unlock()
			clear(server.loggedIn)
		}
		if err := start(1); err != nil {
			t.Fatal(err)
		}
		drop()
		if err := start(2); err != nil {
			t.Fatal(err)
		}
		for _, wait := range []time.Duration{time.Minute, 2 * time.Minute} {
			drop()
			before := strings.Count(out.String(), "telegram.bot_login_dropped_again")
			logins := server.count()
			for range 3 {
				if err := start(logins); !errors.Is(err, errLoginWait) || lost.Code == 406 && !tgerr.Is(err, lost.Type) {
					t.Fatalf("%s: err = %v, want the wait and its reason", lost.Type, err)
				}
			}
			if left := time.Until(runner.logins.bots[id].until); left > wait || left < wait/2 || !runner.logins.waiting(id) {
				t.Fatalf("%s: the bot logs in after %s, want %s", lost.Type, left, wait)
			}
			if lines := strings.Count(out.String(), "telegram.bot_login_dropped_again") - before; lines != 1 {
				t.Fatalf("%s: %d lines, want one:\n%s", lost.Type, lines, out.String())
			}
			// The Problems page takes only bot_id for a bot.
			if named := strings.Count(out.String(), fmt.Sprintf(" bot_id=%d ", lostBotID)); named != strings.Count(out.String(), "telegram.bot_login_") {
				t.Fatalf("%s: %d lines name the bot:\n%s", lost.Type, named, out.String())
			}
			runner.logins.bots[id].until = time.Now()
			if err := start(logins + 1); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestLoginWaitGrowsAndEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logins botLogins
		client := func() *loginUse { return &loginUse{bot: userBot{1, 2}, since: time.Now()} }
		lose := func(login *loginUse, want time.Duration, first bool) {
			t.Helper()
			if wait, _, isNew := logins.lost(login); wait != want || isNew != first {
				t.Fatalf("wait = %s, new: %t; want %s, %t", wait, isNew, want, first)
			}
		}
		lose(client(), 0, false)
		logins.loggedIn(client(), false, nil)
		lose(client(), 0, false) // the first loss: the bot logs in at once
		early := client()
		time.Sleep(time.Second)
		logins.loggedIn(client(), true, nil)
		lose(early, 0, false) // it had the old login
		for _, want := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60} {
			time.Sleep(time.Second)
			lose(client(), want*time.Minute, true)
			time.Sleep(time.Second)
			lose(client(), want*time.Minute-time.Second, false)
			lose(early, want*time.Minute-time.Second, false) // it does not end the wait
			if !logins.waiting(userBot{1, 2}) || logins.waiting(userBot{3, 2}) {
				t.Fatal("the wait is not that of the bot of one user")
			}
			time.Sleep(want * time.Minute)
			if logins.waiting(userBot{1, 2}) {
				t.Fatal("still waiting")
			}
			login := client()
			lose(login, 0, false)
			logins.loggedIn(login, true, nil)
		}
		time.Sleep(loginKept)
		login := client()
		lose(login, 0, false)
		logins.loggedIn(login, true, nil)
		lose(login, time.Minute, true) // also while the client that logged in still runs
	})
}

// The same when another client of the bot has logged in before this one notices the loss.
func TestBotWorkRunsOnceAfterAnotherLogin(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	server, runner, bot := startLoginServer(t)
	runs := 0
	err := runner.runBot(ctx, 1001, bot(), 2, false, false, func(ctx context.Context, api *tg.Client) error {
		if runs++; runs > 1 {
			return nil
		}
		server.loseKeys(tgerr.New(406, "AUTH_KEY_DUPLICATED"), tg.HelpGetConfigRequestTypeID, tg.UsersGetUsersRequestTypeID)
		if err := runner.runBot(ctx, 1001, bot(), 2, false, false, func(context.Context, *tg.Client) error { return nil }); err != nil {
			t.Errorf("the other client: %v", err)
		}
		_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
		return err
	})
	if !tgerr.Is(err, "AUTH_KEY_DUPLICATED") || runs != 1 || server.count() != 2 {
		t.Fatalf("%d runs, %d logins, err = %v; want one run, two logins and the reason", runs, server.count(), err)
	}
}

// Clients that lose one key together need one new login between them, and work side
// by side after it.
func TestBotClientsLogInOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	server, runner, bot := startLoginServer(t)
	server.loginTime = 300 * time.Millisecond
	round := func(want int) {
		t.Helper()
		row := bot() // all of them have read it before the login
		var clients, working sync.WaitGroup
		working.Add(8)
		together := make(chan struct{})
		go func() { working.Wait(); close(together) }()
		for range 8 {
			clients.Go(func() {
				if err := runner.runBot(ctx, 1001, row, 2, false, false, func(ctx context.Context, api *tg.Client) error {
					if _, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}}); err != nil {
						return err
					}
					working.Done()
					select {
					case <-together:
						return nil
					case <-ctx.Done():
						return errors.New("the other clients wait for the end of this one")
					}
				}); err != nil {
					t.Error(err)
				}
			})
		}
		clients.Wait()
		if logins := server.count(); logins != want {
			t.Fatalf("%d logins, want %d", logins, want)
		}
	}
	round(1) // the first ones
	server.loseKeys(tgerr.New(406, "AUTH_KEY_DUPLICATED"), tg.HelpGetConfigRequestTypeID, tg.UsersGetUsersRequestTypeID)
	round(2)
	round(2)
}

// A client has another key for each further DC, and makes a new one when it is lost.
// The login of the account is as good as before.
func TestKeyLostAtAnotherDCIsNoLostLogin(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	server, runner, bot := startLoginServer(t)
	read := func(ctx context.Context, api *tg.Client) error {
		_, err := api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Limit: 4096})
		return err
	}
	for range 3 {
		if err := runner.runBot(ctx, 1001, bot(), 2, true, true, read); !tgerr.Is(err, "AUTH_KEY_DUPLICATED") {
			t.Fatalf("err = %v, want the answer of DC 4", err)
		}
	}
	if logins := server.count(); logins != 1 || runner.logins.waiting(userBot{1001, lostBotID}) || strings.Contains(out.String(), "bot_login") {
		t.Fatalf("%d logins, want 1 and no rest; log:\n%s", logins, &out)
	}
	user := telegramstore.ClientRunner{Factory: runner.factory, Provider: telegramstore.ClientProviderFunc(func(context.Context, int64, telegramstore.Operation) (*telegram.Client, error) {
		return runner.factory.NewForAccount(&botSessionStorage{queries: runner.queries, cipher: runner.cipher, userID: 1001, botID: lostBotID, stored: bot().Session}, 1001, nil, nil)
	})}
	err := user.RunPooled(ctx, 1001, telegramstore.OperationDownload, 2, func(ctx context.Context, api *tg.Client) error {
		err := read(ctx, api)
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Error("the client goes on with a lost key")
		}
		return err
	})
	if _, lost := errors.AsType[*telegramstore.LoginLostError](err); lost || !tgerr.Is(err, "AUTH_KEY_DUPLICATED") {
		t.Fatalf("err = %v, want the answer of DC 4 and no lost login", err)
	}
}

// Two viewers share the client of the user, and DC 4 refuses the key of one for ever.
func TestAnotherDCThatKeepsRefusingDoesNotBreakTheOtherViewerEachTime(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	server, bots, bot := startLoginServer(t)
	if err := bots.runBot(ctx, 1001, bot(), 1, false, false, func(context.Context, *tg.Client) error { return nil }); err != nil {
		t.Fatal(err)
	}
	user := telegramstore.ClientRunner{Factory: bots.factory, Provider: telegramstore.ClientProviderFunc(func(context.Context, int64, telegramstore.Operation) (*telegram.Client, error) {
		return bots.factory.NewForAccount(&botSessionStorage{queries: bots.queries, cipher: bots.cipher, userID: 1001, botID: lostBotID, stored: bot().Session}, 1001, nil, nil)
	})}
	const reads = 6
	refused, served, breaks := 0, 0, 0
	for refused < reads && ctx.Err() == nil {
		_ = user.RunPooled(ctx, 1001, telegramstore.OperationDownload, 4, func(ctx context.Context, api *tg.Client) error {
			for refused < reads {
				refused++
				if _, err := api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Limit: 4096}); !tgerr.Is(err, "AUTH_KEY_DUPLICATED") || errors.Is(err, telegramstore.ErrSignedOut) {
					t.Errorf("viewer on DC 4: %v, want its plain answer", err)
				}
				if _, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}}); err != nil {
					breaks++
					return err
				}
				served++
			}
			return nil
		})
	}
	if refused != reads || served != reads-1 || breaks != 1 || server.count() != 1 {
		t.Fatalf("%d refusals broke the other viewer %d times and it was served %d times, %d logins; want one break", refused, breaks, served, server.count())
	}
}

// All connections to the home DC use the login key of the account, so a loss that only
// a further one of them reports is a lost login.
func TestKeyLostOnFurtherHomeConnection(t *testing.T) {
	for name, method := range map[string]uint32{"connection refused": tg.HelpGetConfigRequestTypeID, "request refused": tg.UploadGetFileRequestTypeID} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			server, runner, bot := startLoginServer(t)
			server.lostOnMedia = method
			err := runner.runBot(ctx, 1001, bot(), 2, true, true, func(ctx context.Context, api *tg.Client) error {
				_, err := api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Limit: 4096})
				select {
				case <-ctx.Done():
				case <-time.After(5 * time.Second):
					t.Error("the client goes on with a lost key")
				}
				return err
			})
			if !tgerr.Is(err, "AUTH_KEY_DUPLICATED") || !telegramstore.IsLoginLost(err) {
				t.Fatalf("err = %v, want a lost login", err)
			}
		})
	}
}
