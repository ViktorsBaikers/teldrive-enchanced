package botgateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// oneBot leases the bot of a loginServer for every read.
type oneBot struct {
	runner *UploadAwareRunner
	bot    func() *sqlcgen.Bot
}

func (l oneBot) LeaseAccount(context.Context, int64, telegramstore.Operation, int, ...int64) (telegramstore.AccountLease, error) {
	return l, nil
}
func (oneBot) AccountID() int64 { return lostBotID }
func (oneBot) Release()         {}
func (l oneBot) RunPooled(ctx context.Context, connections int, fn func(context.Context, *tg.Client) error) error {
	return l.runner.runOnBot(ctx, 1001, telegramstore.OperationDownload, l.bot(), connections, false, fn)
}

// startFilms returns a server with films and a function that reads the film of a message.
func startFilms(t *testing.T) (*loginServer, *telegramstore.DownloadClientPool, func(ctx context.Context, message int64) error) {
	t.Helper()
	server, runner, bot := startLoginServer(t)
	server.films = true
	if err := runner.runBot(t.Context(), 1001, bot(), 1, false, false, func(context.Context, *tg.Client) error { return nil }); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	clear(server.traffic) // of the login
	server.mu.Unlock()
	pool, err := telegramstore.NewDownloadClientPool(oneBot{runner, bot}, telegramstore.DownloadClientPoolConfig{ReadParallel: 4}, cache.NewMemoryCache(1<<20))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close(context.Background()) })
	return server, pool, func(ctx context.Context, message int64) error {
		session, err := pool.OpenDownloadSession(ctx, 1001)
		if err != nil {
			return err
		}
		defer session.Close()
		film, err := session.OpenRange(ctx, telegramstore.RangeRequest{UserID: 1001, ChannelID: 9001, MessageID: message, Length: -1})
		if err != nil {
			return err
		}
		defer film.Close()
		if n, err := io.Copy(io.Discard, film); err != nil || n != filmSize {
			return errors.Join(err, errors.New("the film is not complete"))
		}
		return nil
	}
}

// Telegram allows a login key one session at the regular addresses of its DC.
func TestReadsHaveOneSessionAtTheHomeDC(t *testing.T) {
	t.Parallel()
	server, _, read := startFilms(t)
	for message := range int64(3) {
		if err := read(t.Context(), message+1); err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range []struct {
		name   string
		method uint32
		media  bool
		want   int
	}{
		{"connections", 0, false, 1},
		{"help.getConfig", tg.HelpGetConfigRequestTypeID, false, 1},
		{"channels.getChannels", tg.ChannelsGetChannelsRequestTypeID, false, 1},
		{"channels.getMessages", tg.ChannelsGetMessagesRequestTypeID, false, 3},
		{"upload.getFile", tg.UploadGetFileRequestTypeID, false, 0},
		{"media-only upload.getFile", tg.UploadGetFileRequestTypeID, true, 3},
	} {
		if got := server.arrived(2, test.media, test.method); got != test.want {
			t.Errorf("%d %s, want %d", got, test.name, test.want)
		}
	}
}

// The media-only connections open while the login is checked, and ask for nothing but the configuration.
func TestMediaConnectionsOpenWithTheClient(t *testing.T) {
	t.Parallel()
	server, _, read := startFilms(t)
	release := server.hold(tg.UsersGetUsersRequestTypeID)
	defer release()
	done := make(chan error, 1)
	go func() { done <- read(t.Context(), 1) }()
	for deadline := time.Now().Add(5 * time.Second); server.arrived(2, true, 0) < 4; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d media-only connections during the login check, want 4", server.arrived(2, true, 0))
		}
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := server.arrived(2, true, tg.HelpGetConfigRequestTypeID); got != 4 || server.arrived(2, false, 0) != 1 {
		t.Errorf("%d help.getConfig over 4 media-only connections and %d other connections, want 4 and 1", got, server.arrived(2, false, 0))
	}
}

// A large pool is for many streams: its other connections open on demand.
func TestLargePoolOpensFewMediaConnectionsAhead(t *testing.T) {
	t.Parallel()
	server, runner, bot := startLoginServer(t)
	server.films = true
	nothing := func(context.Context, *tg.Client) error { return nil }
	if err := runner.runBot(t.Context(), 1001, bot(), 1, false, false, nothing); err != nil {
		t.Fatal(err)
	}
	err := runner.runBot(t.Context(), 1001, bot(), 16, true, true, func(context.Context, *tg.Client) error {
		for deadline := time.Now().Add(5 * time.Second); server.arrived(2, true, 0) < 4 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		}
		time.Sleep(300 * time.Millisecond)
		return nil
	})
	if got := server.arrived(2, true, 0); err != nil || got != 4 {
		t.Fatalf("%d media-only connections, %v, want 4", got, err)
	}
}

// The connections opened ahead are refused as long as the bot is signed out. It logs in all the same,
// although a late refusal can still end that first client.
func TestSignedOutBotLogsInBesideItsMediaConnections(t *testing.T) {
	t.Parallel()
	server, _, read := startFilms(t)
	server.mu.Lock()
	logins, configs := server.logins, 0
	server.slow[tg.UsersGetUsersRequestTypeID] = 300 * time.Millisecond
	server.lost = func(method uint32, _ [8]byte) *tgerr.Error {
		if method == tg.HelpGetConfigRequestTypeID {
			configs++
		}
		if server.logins > logins || method == tg.AuthImportBotAuthorizationRequestTypeID || method == tg.HelpGetConfigRequestTypeID && configs == 1 {
			return nil
		}
		return tgerr.New(401, "AUTH_KEY_UNREGISTERED")
	}
	server.mu.Unlock()
	_ = read(t.Context(), 1)
	if err := read(t.Context(), 2); err != nil || server.count() != logins+1 {
		t.Fatalf("%d logins, %v, want 1", server.count()-logins, err)
	}
}

func TestLookupOverTheMainConnection(t *testing.T) {
	const lookup = tg.ChannelsGetMessagesRequestTypeID
	arrives := func(t *testing.T, server *loginServer, media bool, method uint32, want int) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); server.arrived(2, media, method) < want; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%d requests, want %d", server.arrived(2, media, method), want)
			}
		}
	}
	for name, test := range map[string]func(context.Context, *testing.T, *loginServer, *telegramstore.DownloadClientPool, func(context.Context, int64) error){
		"connection dies while the client is idle": func(ctx context.Context, t *testing.T, server *loginServer, _ *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			// gotd connects again after 250 ms or more. The best of three allows for a busy machine.
			took := time.Hour
			for message := range int64(3) {
				server.cut()
				time.Sleep(20 * time.Millisecond)
				started := time.Now()
				if err := read(ctx, message+2); err != nil {
					t.Error(err)
				}
				took = min(took, time.Since(started))
				time.Sleep(time.Second)
			}
			if took >= 250*time.Millisecond {
				t.Errorf("the film took %s, so it waited for the main connection", took)
			}
		},
		"connection dies in the middle": func(ctx context.Context, t *testing.T, server *loginServer, _ *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			took := time.Hour // the best of three, as above
			for message := range int64(3) {
				before := server.arrived(2, false, lookup)
				release := server.hold(lookup)
				defer release()
				done := make(chan error, 1)
				go func() { done <- read(ctx, message+2) }()
				arrives(t, server, false, lookup, before+1)
				server.holdOnly(lookup)
				started := time.Now()
				server.cut()
				if err := <-done; err != nil {
					t.Error(err)
				}
				took = min(took, time.Since(started))
				time.Sleep(time.Second)
			}
			if took >= 250*time.Millisecond {
				t.Errorf("the film came %s after the cut, so it waited for the main connection", took)
			}
		},
		"connection is silent": func(ctx context.Context, t *testing.T, server *loginServer, _ *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			server.silence(false)
			for message, limit := range []time.Duration{mainLookupLimit + time.Second, time.Second} {
				started := time.Now()
				if err := read(ctx, int64(message)+2); err != nil || time.Since(started) > limit {
					t.Errorf("film %d: %v after %s", message, err, time.Since(started))
				}
			}
		},
		// The first request over the slow link tells the client how long it may last.
		"answers are slow": func(ctx context.Context, t *testing.T, server *loginServer, _ *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			server.mu.Lock()
			server.slow[lookup] = mainLookupLimit - 500*time.Millisecond
			server.mu.Unlock()
			before := server.arrived(2, false, lookup)
			if err := read(ctx, 2); err != nil {
				t.Error(err)
			}
			server.mu.Lock()
			server.slow[lookup] = mainLookupLimit + time.Second
			server.mu.Unlock()
			if err := read(ctx, 3); err != nil {
				t.Error(err)
			}
			if got := server.arrived(2, false, lookup) - before; got != 2 || server.arrived(2, false, 0) != 1 {
				t.Errorf("%d lookups over %d connections, want 2 over 1", got, server.arrived(2, false, 0))
			}
		},
		"slow answer brings the main connection back": func(ctx context.Context, t *testing.T, server *loginServer, _ *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			release := server.hold(lookup)
			defer release()
			done := make(chan error, 1)
			go func() { done <- read(ctx, 2) }()
			arrives(t, server, false, lookup, 2)
			server.holdOnly(lookup)
			if err := <-done; err != nil { // over the pool
				t.Error(err)
			}
			release()
			time.Sleep(100 * time.Millisecond)
			server.silence(true)
			started := time.Now()
			if err := read(ctx, 3); err != nil || time.Since(started) > time.Second {
				t.Errorf("%v after %s", err, time.Since(started))
			}
		},
		"login is lost in a lookup that nobody waits for": func(ctx context.Context, t *testing.T, server *loginServer, _ *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			release := server.hold(lookup)
			defer release()
			done := make(chan error, 1)
			go func() { done <- read(ctx, 2) }()
			arrives(t, server, false, lookup, 2)
			server.holdOnly(lookup)
			if err := <-done; err != nil {
				t.Error(err)
			}
			server.loseOnce(tgerr.New(401, "AUTH_KEY_UNREGISTERED"), lookup)
			before := server.arrived(2, false, 0)
			release()
			for message := int64(3); server.arrived(2, false, 0) == before; message++ { // until a new client reads
				if message == 10 {
					t.Fatal("the client goes on without its login")
				}
				time.Sleep(300 * time.Millisecond)
				_ = read(ctx, message)
			}
		},
		"cancelled": func(ctx context.Context, t *testing.T, server *loginServer, pool *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			release := server.hold(lookup)
			defer release()
			opened, err := pool.OpenDownloadSession(ctx, 1001)
			if err != nil {
				t.Fatal(err)
			}
			defer opened.Close()
			session := opened.(telegramstore.BatchMetadataSession)
			canceled, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() {
				_, err := session.BatchMetadata(canceled, 9001, []int64{2})
				done <- err
			}()
			arrives(t, server, false, lookup, 2)
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("error %v, want that of the caller", err)
			}
			release()
			if err := read(ctx, 3); err != nil {
				t.Error(err)
			}
			if got := server.arrived(2, false, 0); got != 1 {
				t.Errorf("%d connections, want the first to go on", got)
			}
		},
		"flood wait": func(ctx context.Context, t *testing.T, server *loginServer, _ *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			flooded := false
			server.mu.Lock()
			server.lost = func(method uint32, _ [8]byte) *tgerr.Error {
				if method != lookup || flooded {
					return nil
				}
				flooded = true
				return tgerr.New(420, "FLOOD_WAIT_4")
			}
			server.mu.Unlock()
			started := time.Now()
			if err := read(ctx, 2); err != nil || time.Since(started) < 4*time.Second {
				t.Errorf("%v after %s, want a film after the wait", err, time.Since(started))
			}
			if got := server.arrived(2, false, lookup); got != 3 || server.arrived(2, false, 0) != 1 { // the wait is longer than mainLookupLimit
				t.Errorf("%d lookups over %d connections, want 3 over 1", got, server.arrived(2, false, 0))
			}
		},
		"client ends in the middle": func(ctx context.Context, t *testing.T, server *loginServer, pool *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			release := server.hold(lookup)
			defer release()
			done := make(chan error, 1)
			go func() { done <- read(ctx, 2) }()
			arrives(t, server, false, lookup, 2)
			started := time.Now()
			if err := pool.Close(ctx); err != nil {
				t.Error(err)
			}
			if err := <-done; err == nil || ctx.Err() != nil || time.Since(started) > 5*time.Second {
				t.Errorf("error %v after %s", err, time.Since(started))
			}
		},
		"beside four reads": func(ctx context.Context, t *testing.T, server *loginServer, pool *telegramstore.DownloadClientPool, read func(context.Context, int64) error) {
			release := server.hold(tg.UploadGetFileRequestTypeID)
			defer release()
			done := make(chan error, 4)
			for message := range int64(4) {
				go func() { done <- read(ctx, message+2) }()
			}
			arrives(t, server, true, tg.UploadGetFileRequestTypeID, 5)
			opened, err := pool.OpenDownloadSession(ctx, 1001)
			if err != nil {
				t.Fatal(err)
			}
			defer opened.Close()
			session := opened.(telegramstore.BatchMetadataSession)
			if _, err := session.BatchMetadata(ctx, 9001, []int64{8}); err != nil {
				t.Error(err)
			}
			if len(done) > 0 {
				t.Error("the lookup waited for the reads")
			}
			release()
			for range 4 {
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			server, pool, read := startFilms(t)
			if err := read(ctx, 1); err != nil {
				t.Fatal(err)
			}
			test(ctx, t, server, pool, read)
		})
	}
}

// An upload publishes over the connection of its pool, and its lookup opens that one.
func TestUploadKeepsItsOwnConnection(t *testing.T) {
	t.Parallel()
	server, runner, bot := startLoginServer(t)
	server.films = true
	if err := runner.runOnBot(t.Context(), 1001, telegramstore.OperationUpload, bot(), 2, true, func(ctx context.Context, api *tg.Client) error {
		if _, err := api.ChannelsGetChannels(ctx, []tg.InputChannelClass{&tg.InputChannel{ChannelID: 9001}}); err != nil {
			return err
		}
		if got := server.arrived(2, false, 0); got != 2 {
			t.Errorf("%d connections after the lookup, want that of the client and that of the pool", got)
		}
		_, err := api.UploadSaveFilePart(ctx, &tg.UploadSaveFilePartRequest{FileID: 1, Bytes: []byte{1}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := server.arrived(2, false, 0); got != 2 {
		t.Errorf("%d connections, want that of the client and that of the pool", got)
	}
}

// Not parallel, so that the stacks are of this client alone.
func TestLookupEndsWithItsClient(t *testing.T) {
	server, pool, read := startFilms(t)
	waits := func() bool {
		all := make([]byte, 1<<22)
		return bytes.Contains(all[:runtime.Stack(all, true)], []byte("(*mainConnection).try"))
	}
	if err := read(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	server.silence(false)
	if err := read(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	if !waits() {
		t.Fatal("no lookup is left on the silent connection")
	}
	if err := pool.Close(t.Context()); err != nil {
		t.Error(err)
	}
	for deadline := time.Now().Add(5 * time.Second); waits(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the lookup outlives its client")
		}
	}
}
