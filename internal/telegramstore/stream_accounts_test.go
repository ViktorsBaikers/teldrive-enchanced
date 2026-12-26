package telegramstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

const (
	simChannel  = 77
	simMessage  = 5
	simLatency  = 100 * time.Millisecond
	simBurst    = 10 * telegramReadChunk
	simRate     = 4 * telegramReadChunk
	widenMetric = "teldrive_telegram_download_streams_widened_total"
)

// simTelegram serves one document to several bots. Each bot has its own token
// bucket, flood gate, access hashes and file reference.
type simTelegram struct {
	source        []byte
	rejectPrecise bool
	bots          []*simBot
	owner         *simBot
	started       time.Time

	mu         sync.Mutex
	load       map[int64]int
	leases     int // open leases
	leased     []int64
	sequence   []string
	violations []string
}

type simBot struct {
	sim  *simTelegram
	id   int64
	gate *floodGate

	burst, tokens   float64
	refilled        time.Time
	floodWait       int       // seconds; zero alternates between 1 and 2
	answered, until time.Time // the running flood wait
	floods          int
	sent            int
	served          int
	maxRetries      int
	fileErrDelay    time.Duration
	locateDelay     time.Duration
	connectDelay    time.Duration
	hang            string // the step that never answers: connect, locate or file
	generation      int    // of the file reference
	expireAt        int    // the file reference expires at this getFile
	locates         int
	size            int64 // zero: the real one
	replaced        int   // the message has another document of the same size from this generation on; zero: never

	connectErr, channelErr, messageErr, fileErr error
	coolingDown                                 bool
	fileErrAt                                   int                                           // getFile fails from this one on
	retries                                     int                                           // of retryMiddleware, zero for none
	fault                                       func(ctx context.Context, offset int64) error // of getFile, or nil
}

func newSim(size int, bots int) *simTelegram {
	sim := &simTelegram{source: make([]byte, size), load: map[int64]int{}, started: time.Now()}
	rand.NewChaCha8([32]byte{13}).Read(sim.source)
	for i := range bots {
		sim.bots = append(sim.bots, &simBot{
			sim: sim, id: int64(101 + i), maxRetries: 5, burst: simBurst, tokens: simBurst, refilled: time.Now(),
			gate: newFloodGate(int64(101+i), floodClock{jitter: func(limit time.Duration) time.Duration { return limit }}, 5*time.Minute),
		})
	}
	return sim
}

func (s *simTelegram) violate(format string, args ...any) {
	s.violations = append(s.violations, fmt.Sprintf(format, args...))
}

func (s *simTelegram) LeaseAccount(_ context.Context, _ int64, operation Operation, connections int, used ...int64) (AccountLease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	best, bots := s.owner, s.bots
	if operation != OperationManage {
		best = nil
	} else {
		bots = nil
	}
	for _, bot := range bots {
		if len(used) > 0 {
			if left, _ := bot.gate.remaining(tg.UploadGetFileRequestTypeID); left > 0 || bot.coolingDown || slices.Contains(used, bot.id) {
				continue
			}
		}
		if best == nil || s.load[bot.id] < s.load[best.id] {
			best = bot
		}
	}
	if best == nil {
		return nil, ErrNoFurtherAccount
	}
	s.load[best.id] += connections
	s.leases++
	s.leased = append(s.leased, best.id)
	return &simLease{bot: best, connections: connections}, nil
}

type simLease struct {
	bot         *simBot
	connections int
	once        sync.Once
}

func (l *simLease) AccountID() int64 { return l.bot.id }

func (l *simLease) RunPooled(ctx context.Context, _ int, fn func(context.Context, *tg.Client) error) error {
	if l.bot.hang == "connect" {
		<-ctx.Done()
		return ctx.Err()
	}
	if err := sleepContext(ctx, simLatency+l.bot.connectDelay); err != nil {
		return err
	}
	if l.bot.connectErr != nil {
		l.bot.sim.mu.Lock()
		defer l.bot.sim.mu.Unlock()
		l.bot.coolingDown = true // as the bot runner does
		return l.bot.connectErr
	}
	send := l.bot.gate.again(countRegularRoute(limitAnswers.Handle(l.bot)))
	if l.bot.retries > 0 {
		send = retryMiddleware{max: l.bot.retries}.Handle(send)
	}
	return fn(WithClientID(ctx, l.bot.id), tg.NewClient(l.bot.gate.Middleware(5*time.Minute, l.bot.maxRetries, slog.Default()).Handle(send)))
}

func (l *simLease) Release() {
	l.once.Do(func() {
		l.bot.sim.mu.Lock()
		defer l.bot.sim.mu.Unlock()
		l.bot.sim.load[l.bot.id] -= l.connections
		l.bot.sim.leases--
	})
}

func (b *simBot) documentID() int64 {
	if b.replaced > 0 && b.generation >= b.replaced {
		return 10
	}
	return 9
}

func (b *simBot) reference() []byte { return fmt.Appendf(nil, "%d/%d", b.id, b.generation) }

func (b *simBot) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	s := b.sim
	s.mu.Lock()
	now := time.Now()
	failing := false
	hang := b.hang
	request, isFile := input.(*tg.UploadGetFileRequest)
	if isFile {
		s.sequence = append(s.sequence, fmt.Sprintf("%d:%d+%d", now.Sub(s.started).Milliseconds(), request.Offset/1024, request.Limit/1024))
		b.sent++
		failing = b.fileErr != nil && b.sent >= b.fileErrAt
		if now.After(b.answered) && now.Before(b.until) {
			s.violate("bot %d got a request %s before its wait ends", b.id, b.until.Sub(now))
		}
	}
	s.mu.Unlock()
	if hang == "file" && isFile || hang == "locate" && !isFile {
		<-ctx.Done()
		return ctx.Err()
	}
	delay := simLatency
	if !isFile {
		delay += b.locateDelay
	} else if failing {
		delay += b.fileErrDelay
	}
	if err := sleepContext(ctx, delay); err != nil {
		return err
	}
	if isFile && b.fault != nil {
		if err := b.fault(ctx, request.Offset); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch in := input.(type) {
	case *tg.ChannelsGetChannelsRequest:
		if b.channelErr != nil {
			return b.channelErr
		}
		channel := &tg.Channel{ID: simChannel}
		channel.SetAccessHash(b.id)
		output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{channel}}
		return nil
	case *tg.ChannelsGetMessagesRequest:
		b.locates++
		if b.messageErr != nil {
			return b.messageErr
		}
		if in.Channel.(*tg.InputChannel).AccessHash != b.id {
			s.violate("bot %d used the channel hash of another account", b.id)
		}
		size := int64(len(s.source))
		if b.size != 0 {
			size = b.size
		}
		output.(*tg.MessagesMessagesBox).Messages = &tg.MessagesChannelMessages{Messages: []tg.MessageClass{&tg.Message{
			ID: simMessage, Media: &tg.MessageMediaDocument{Document: &tg.Document{
				ID: b.documentID(), AccessHash: b.id, FileReference: b.reference(), Size: size, DCID: 4,
			}},
		}}}
		return nil
	case *tg.UploadGetFileRequest:
		location := in.Location.(*tg.InputDocumentFileLocation)
		if location.AccessHash != b.id || !strings.HasPrefix(string(location.FileReference), fmt.Sprintf("%d/", b.id)) {
			s.violate("bot %d used the document location of another account", b.id)
		}
		if failing {
			return b.fileErr
		}
		if s.rejectPrecise && !isPowerOfTwoLimit(in.Limit) {
			return tgerr.New(400, "LIMIT_INVALID")
		}
		if b.expireAt > 0 && b.sent >= b.expireAt {
			b.expireAt, b.generation = 0, b.generation+1
		}
		if !bytes.Equal(location.FileReference, b.reference()) {
			return tgerr.New(400, "FILE_REFERENCE_EXPIRED")
		}
		now := time.Now()
		b.tokens = min(b.burst, b.tokens+simRate*now.Sub(b.refilled).Seconds())
		b.refilled = now
		if b.tokens < float64(in.Limit) {
			wait := b.floodWait
			if wait == 0 {
				wait = 1 + b.floods%2
			}
			b.floods++
			if until := now.Add(time.Duration(wait) * time.Second); until.After(b.until) {
				b.answered, b.until = now, until
			}
			return tgerr.New(420, fmt.Sprintf("FLOOD_WAIT_%d", wait))
		}
		b.tokens -= float64(in.Limit)
		b.served++
		end := min(in.Offset+int64(in.Limit), int64(len(s.source)))
		chunk := slices.Clone(s.source[in.Offset:end])
		if location.ID != 9 {
			clear(chunk)
		}
		output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: chunk}
		return nil
	}
	return fmt.Errorf("unexpected request %T", input)
}

// inSim runs fn in a synctest bubble, which fails when a goroutine outlives
// the closed pool, and then checks the flood waits, locations and leases.
func inSim(t *testing.T, size, bots int, config DownloadClientPoolConfig, fn func(*testing.T, *simTelegram, *DownloadClientPool)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		sim := newSim(size, bots)
		pool, err := NewDownloadClientPool(sim, config, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			synctest.Wait()
			sim.mu.Lock()
			leases, violations := sim.leases, sim.violations
			sim.mu.Unlock()
			if leases != 0 {
				t.Errorf("open leases after close = %d, load %v", leases, sim.load)
			}
			if len(violations) > 0 {
				t.Errorf("%d violations, first: %s", len(violations), violations[0])
			}
			closeDownloadClientPool(t, pool)
		}()
		fn(t, sim, pool)
	})
}

func openSimRange(t *testing.T, session DownloadSession, offset int64) io.ReadCloser {
	t.Helper()
	reader, err := session.OpenRange(t.Context(), RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: simMessage, Offset: offset, Length: -1})
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

// readSim reads the document from offset in one session and checks every byte.
func readSim(t *testing.T, sim *simTelegram, pool *DownloadClientPool, offset int64) (time.Duration, error) {
	start := time.Now()
	session, err := pool.OpenDownloadSession(t.Context(), 7)
	if err != nil {
		return 0, err
	}
	defer session.Close()
	reader, err := session.OpenRange(t.Context(), RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: simMessage, Offset: offset, Length: -1})
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	got, err := io.ReadAll(reader)
	if err != nil {
		return 0, err
	}
	if sha256.Sum256(got) != sha256.Sum256(sim.source[offset:]) {
		return 0, fmt.Errorf("SHA-256 of %d bytes differs from the source", len(got))
	}
	return time.Since(start), nil
}

func TestStreamBotsThroughput(t *testing.T) {
	// Requests of the same moment take their tokens in any order, so the number of flood waits
	// differs between runs. In a stream of half this length, one wait more could break the limits below.
	const size = 128*telegramReadChunk + 12345
	speed := map[int]float64{}
	for _, bots := range []int{1, 2, 4} {
		inSim(t, size, 8, DownloadClientPoolConfig{StreamBots: bots}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			elapsed, err := readSim(t, sim, pool, 0)
			if err != nil {
				t.Fatal(err)
			}
			speed[bots] = size / elapsed.Seconds() / 1e6
			used := map[int64]bool{}
			for _, id := range sim.leased {
				used[id] = true
			}
			if len(used) != bots {
				t.Errorf("accounts used = %d, want %d", len(used), bots)
			}
			t.Logf("%d bots: %.1f MB/s", bots, speed[bots])
		})
	}
	if speed[2] < 1.7*speed[1] || speed[4] < 3*speed[1] {
		t.Fatalf("throughput = %v MB/s, want it to grow with the bots", speed)
	}
}

// The sequence is the one of the code before the option existed, with a small first request.
func TestStreamBotsOneKeepsTheRequestSequence(t *testing.T) {
	inSim(t, 14*telegramReadChunk, 4, DownloadClientPoolConfig{StreamBots: 1, ReadParallel: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		session, err := pool.OpenDownloadSession(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		if session.(*gotdDownloadSession).accounts != nil {
			t.Error("limit 1 does not use the code for one account")
		}
		_ = session.Close()
		sim.started = time.Now().Add(-simLatency) // the client is warm now
		sim.bots[0].floodWait = 2
		sim.bots[0].burst, sim.bots[0].tokens = 9.5*telegramReadChunk, 9.5*telegramReadChunk // both last requests are too much
		if _, err := readSim(t, sim, pool, 0); err != nil {
			t.Fatal(err)
		}
		slices.Sort(sim.sequence)
		if got := strings.Join(sim.sequence, " "); got != goldenSequence {
			t.Fatalf("requests = %s\nwant %s", got, goldenSequence)
		}
	})
}

const goldenSequence = "300:0+128 300:128+896 3200:11264+1024 3200:12288+1024 3300:13312+1024 400:1024+1024 400:2048+1024 500:3072+1024 500:4096+1024 600:5120+1024 600:6144+1024 700:7168+1024 700:8192+1024 800:10240+1024 800:9216+1024 900:11264+1024 900:12288+1024"

func TestStreamBotsNeedNoRequestWithoutFloodWait(t *testing.T) {
	var sequences []string
	for _, bots := range []int{1, 4} {
		inSim(t, 9*telegramReadChunk, 4, DownloadClientPoolConfig{StreamBots: bots}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			elapsed, err := readSim(t, sim, pool, 4096+17)
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(sim.sequence)
			sequences = append(sequences, fmt.Sprint(elapsed, sim.leased, sim.bots[0].locates, sim.sequence))
		})
	}
	if sequences[0] != sequences[1] {
		t.Fatalf("requests with 1 and 4 bots differ:\n%s\n%s", sequences[0], sequences[1])
	}
}

func TestStreamBotsCancel(t *testing.T) {
	for _, tt := range []struct {
		name string
		read int64
	}{
		{"while a further account opens", 10 * telegramReadChunk},
		{"after widening", 40 * telegramReadChunk},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inSim(t, 100*telegramReadChunk, 8, DownloadClientPoolConfig{StreamBots: 4, ReadBuffers: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				session, err := pool.OpenDownloadSession(ctx, 7)
				if err != nil {
					t.Fatal(err)
				}
				reader, err := session.OpenRange(ctx, RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: simMessage, Length: -1})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := io.CopyN(io.Discard, reader, tt.read); err != nil {
					t.Fatal(err)
				}
				for range 1000 {
					synctest.Wait()
					if len(sim.leased) > 1 {
						break
					}
					time.Sleep(time.Millisecond)
				}
				if len(sim.leased) < 2 {
					t.Fatal("the stream did not widen before the cancel")
				}
				cancel()
				_ = reader.Close()
				_ = session.Close()
				synctest.Wait()
				sent := len(sim.sequence)
				time.Sleep(time.Minute)
				synctest.Wait()
				if got := len(sim.sequence); got != sent {
					t.Fatalf("requests after the cancel = %d", got-sent)
				}
			})
		})
	}
}

func TestStreamBotsDropFailingAccount(t *testing.T) {
	refused := tgerr.New(400, "CHANNEL_INVALID")
	for _, tt := range []struct {
		name string
		fail func(*simTelegram)
	}{
		{"second account is not in the channel", func(s *simTelegram) { s.bots[1].channelErr = refused }},
		{"second account cannot connect", func(s *simTelegram) { s.bots[1].connectErr = errors.New("no route") }},
		{"second account is refused the file", func(s *simTelegram) { s.bots[1].fileErr = tgerr.New(401, "AUTH_KEY_UNREGISTERED") }},
		{"second account sees another document", func(s *simTelegram) { s.bots[1].size = 1000 }},
		{"second account sees another document of the same size", func(s *simTelegram) { s.bots[1].generation, s.bots[1].replaced = 1, 1 }},
		{"first account fails after widening", func(s *simTelegram) {
			s.bots[0].fileErr, s.bots[0].fileErrAt = tgerr.New(401, "AUTH_KEY_UNREGISTERED"), 15
		}},
		{"first account fails while a further one opens", func(s *simTelegram) {
			s.bots[0].fileErr, s.bots[0].fileErrAt = tgerr.New(401, "AUTH_KEY_UNREGISTERED"), 15
			s.bots[1].connectDelay = 3 * time.Second // longer than the flood wait before that request
		}},
		{"only account is revoked", func(s *simTelegram) {
			s.bots[0].fileErr, s.bots[0].fileErrAt = tgerr.New(401, "AUTH_KEY_UNREGISTERED"), 3
		}},
		{"only account loses its connection", func(s *simTelegram) { s.bots[0].fileErr, s.bots[0].fileErrAt = errors.New("engine was closed"), 3 }},
		{"only account loses the channel", func(s *simTelegram) { s.bots[0].fileErr, s.bots[0].fileErrAt = tgerr.New(400, "CHANNEL_PRIVATE"), 3 }},
		{"only account was never in the channel", func(s *simTelegram) { s.bots[0].channelErr = refused }},
		{"only account does not answer", func(s *simTelegram) {
			s.bots[0].fileErr, s.bots[0].fileErrAt, s.bots[0].fileErrDelay = errors.New("late"), 3, time.Hour
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			log := captureLog(t)
			defer func() {
				cannotJoin := tt.name == "second account cannot connect"
				if got := strings.Count(log.String(), "telegram.download_stream_account_dropped"); got != 1 && !cannotJoin {
					t.Errorf("dropped accounts in the log = %d, want 1", got)
				}
				bot := "bot_id=102"
				if strings.HasPrefix(tt.name, "first") || strings.HasPrefix(tt.name, "only") {
					bot = "bot_id=101"
				}
				if !strings.Contains(log.String(), bot) && !cannotJoin {
					t.Errorf("log = %s, want %s", log, bot)
				}
			}()
			inSim(t, 40*telegramReadChunk, 3, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				tt.fail(sim)
				if _, err := readSim(t, sim, pool, 0); err != nil {
					t.Fatal(err)
				}
				if ids := slices.Sorted(slices.Values(sim.leased)); len(slices.Compact(ids)) != len(sim.leased) {
					t.Fatalf("leased accounts = %v, want none twice", sim.leased)
				}
				if sim.bots[1].size != 0 && sim.bots[1].sent != 0 {
					t.Fatal("the account with another document served the stream")
				}
				if sim.bots[1].served+sim.bots[2].served == 0 {
					t.Fatal("no further account served the stream")
				}
			})
		})
	}
}

// Without a further account the failure of the first one is that of the stream, after one search at most.
func TestStreamBotsFailWhenTheSearchFindsNone(t *testing.T) {
	inSim(t, 40*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].fileErr, sim.bots[0].fileErrAt = tgerr.New(401, "AUTH_KEY_UNREGISTERED"), 15
		sim.bots[1].connectErr, sim.bots[1].connectDelay = errors.New("no route"), 3*time.Second
		start := time.Now()
		if _, err := readSim(t, sim, pool, 0); !tgerr.Is(err, "AUTH_KEY_UNREGISTERED") || time.Since(start) > 5*time.Second || sim.bots[1].sent != 0 {
			t.Fatalf("read = %v after %s", err, time.Since(start))
		}
	})
}

// A failing document must not go through all the accounts, and failing accounts not through more than allowed.
func TestStreamBotsLimitTheAccountsAfterFailures(t *testing.T) {
	for _, tt := range []struct {
		err    error
		leased int
	}{{ErrMessageNotFound, 1}, {tgerr.New(400, "CHANNEL_INVALID"), 3}} {
		inSim(t, 4*telegramReadChunk, 8, DownloadClientPoolConfig{StreamBots: 3}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			for _, bot := range sim.bots {
				bot.messageErr = tt.err
			}
			if _, err := readSim(t, sim, pool, 0); !errors.Is(err, tt.err) || len(sim.leased) != tt.leased {
				t.Errorf("read = %v, accounts asked = %v, want %d", err, sim.leased, tt.leased)
			}
		})
	}
}

// The user's own account is in the channel, also when none of the bots is.
func TestStreamGoesOnWithTheOwnerWhenNoBotIsInTheChannel(t *testing.T) {
	refused := tgerr.New(400, "CHANNEL_INVALID")
	for _, tt := range []struct {
		name   string
		bots   int
		fail   error
		leased []int64
		reads  bool
	}{
		{"only bot", 1, refused, []int64{101, 7}, true},
		{"each bot that a stream may ask", 8, refused, []int64{101, 102, 103, 104, 7}, true},
		{"another fault", 1, tgerr.New(401, "AUTH_KEY_UNREGISTERED"), []int64{101}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inSim(t, 4*telegramReadChunk, tt.bots, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				for _, bot := range sim.bots {
					bot.channelErr = tt.fail
				}
				sim.owner = newSim(0, 1).bots[0]
				sim.owner.sim, sim.owner.id = sim, 7
				if _, err := readSim(t, sim, pool, 0); (err == nil) != tt.reads || !slices.Equal(sim.leased, tt.leased) {
					t.Fatalf("read = %v on the accounts %v, want %v", err, sim.leased, tt.leased)
				}
			})
		})
	}
}

// In a fault of Telegram itself every account fails. The option may allow many more accounts than a stream then tries.
func TestStreamBotsStopEarlyWhenAllAccountsFail(t *testing.T) {
	for _, tt := range []struct {
		name     string
		fail     func(*simBot)
		accounts int
		sent     int // at most
		within   time.Duration
	}{
		{"no answer", func(b *simBot) { b.hang = "file" }, 2, 20, 81 * time.Second},
		{"answer 500", func(b *simBot) { b.fileErr = tgerr.New(500, "RPC_CALL_FAIL") }, 2, 20, 2 * time.Second},
		{"answer 503", func(b *simBot) { b.fileErr = tgerr.New(-503, "Timeout") }, 2, 20, 2 * time.Second},
		{"revoked", func(b *simBot) { b.fileErr = tgerr.New(401, "AUTH_KEY_UNREGISTERED") }, 4, 40, 4 * time.Second},
		{"no channel", func(b *simBot) { b.channelErr = tgerr.New(400, "CHANNEL_PRIVATE") }, 4, 0, 4 * time.Second},
		{"dead connection", func(b *simBot) { b.fileErr = errors.New("engine was closed") }, 4, 40, 4 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inSim(t, 40*telegramReadChunk, 48, DownloadClientPoolConfig{StreamBots: 32}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				for _, bot := range sim.bots {
					tt.fail(bot)
				}
				start := time.Now()
				_, err := readSim(t, sim, pool, 0)
				took := time.Since(start)
				t.Logf("%d accounts, %d requests, %s, %v", len(sim.leased), len(sim.sequence), took, err)
				if err == nil || len(sim.leased) != tt.accounts || len(sim.sequence) > tt.sent || took > tt.within {
					t.Errorf("read = %v on %d accounts with %d requests in %s, want %d, at most %d in %s", err, len(sim.leased), len(sim.sequence), took, tt.accounts, tt.sent, tt.within)
				}
			})
		})
	}
}

// When the network is gone, no bot can connect: each one that tries is out of use for a while, also for uploads.
func TestStreamBotsKeepTheOthersWhenNoneCanConnect(t *testing.T) {
	inSim(t, 40*telegramReadChunk, 48, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].fileErr = errors.New("engine was closed")
		for _, bot := range sim.bots[1:] {
			bot.connectErr = ErrAccountUnreachable
		}
		read := func() error {
			_, err := readSim(t, sim, pool, 0)
			return err
		}
		for range 40 {
			if read() == nil {
				t.Fatal("read without a bot")
			}
		}
		cooling := func() (n int) {
			for _, bot := range sim.bots {
				if bot.coolingDown {
					n++
				}
			}
			return n
		}
		if got := cooling(); got != unreachableLimit {
			t.Errorf("bots out of use = %d, want %d", got, unreachableLimit)
		}
		time.Sleep(unreachablePause)
		if pool.networkGone() || !pool.networkGone() {
			t.Error("after the pause not exactly one search may start")
		}
		for _, bot := range sim.bots[1:] {
			bot.connectErr = nil
		}
		time.Sleep(unreachablePause)
		if err := read(); err != nil {
			t.Errorf("read after the network is back: %v", err)
		}
	})
}

// Some bots that cannot connect are not the network: a stream finds a healthy bot as soon as Telegram has answered.
func TestStreamBotsFindABotBesideUnreachableOnes(t *testing.T) {
	for _, tt := range []struct {
		name  string
		err   error
		reads int // healthy ones before
	}{
		{"the failure is an answer of Telegram", tgerr.New(401, "AUTH_KEY_UNREGISTERED"), 0},
		{"another stream got a chunk", errors.New("engine was closed"), 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inSim(t, 4*telegramReadChunk, 5, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				for _, used := range [][]int64{nil, {101}} { // both healthy ones are warm
					session, err := pool.leaseSession(t.Context(), 7, used...)
					if err != nil {
						t.Fatal(err)
					}
					_ = session.Close()
				}
				for _, bot := range sim.bots[2:] {
					bot.connectErr = ErrAccountUnreachable
					if _, err := pool.openDownloadSession(t.Context(), 7, OperationDownload, 101, 102); err == nil {
						t.Fatal("leased a bot that cannot connect")
					}
				}
				for range tt.reads {
					if _, err := readSim(t, sim, pool, 0); err != nil {
						t.Fatal(err)
					}
				}
				sim.bots[0].fileErr = tt.err
				if _, err := readSim(t, sim, pool, 0); err != nil || sim.bots[0].sent == 0 {
					t.Errorf("read = %v after %d requests to the failing bot", err, sim.bots[0].sent)
				}
			})
		})
	}
}

// A bot whose client does not start must not end a read while others are free.
func TestOpenDownloadSessionGoesOnToTheNextBot(t *testing.T) {
	noToken := errors.New("decrypt token")
	for _, tt := range []struct {
		name   string
		err    error
		broken int
		delay  time.Duration
		leased int
		works  bool
	}{
		{"all healthy", nil, 0, 0, 1, true},
		{"one unreachable", ErrAccountUnreachable, 1, 0, 2, true},
		{"three without a login", noToken, 3, 0, 4, true},
		{"four without a login", noToken, 4, 0, 4, false},
		{"none reachable", ErrAccountUnreachable, 8, 0, unreachableLimit, false},
		{"none reachable in time", ErrAccountUnreachable, 8, searchTimeout, 2, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inSim(t, 4*telegramReadChunk, 8, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				for _, bot := range sim.bots[:tt.broken] {
					bot.connectErr, bot.connectDelay = tt.err, tt.delay
				}
				_, err := readSim(t, sim, pool, 0)
				if tt.works && err != nil || !tt.works && !errors.Is(err, tt.err) || len(sim.leased) != tt.leased {
					t.Errorf("read = %v on bots %v, want %d", err, sim.leased, tt.leased)
				}
			})
		})
	}
	t.Run("the client has gone", func(t *testing.T) {
		inSim(t, 4*telegramReadChunk, 8, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			sim.bots[0].connectErr, sim.bots[0].connectDelay = noToken, time.Second
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := pool.OpenDownloadSession(ctx, 7)
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second || len(sim.leased) != 1 {
				t.Errorf("session = %v after %s on bots %v", err, time.Since(start), sim.leased)
			}
			time.Sleep(time.Second)
		})
	})
}

// ReadParallel is 1, as time in a synctest bubble stands still while a chunk waits for the mutex of a refresh.
func TestStreamBotsDropAnotherDocumentAfterARefresh(t *testing.T) {
	inSim(t, 40*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2, ReadParallel: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[1].expireAt, sim.bots[1].replaced = 3, 1
		if _, err := readSim(t, sim, pool, 0); err != nil || sim.bots[1].locates != 2 {
			t.Fatalf("read error = %v after %d locations of the second account", err, sim.bots[1].locates)
		}
	})
}

// A stream with one account must end when the message has another document after a refresh.
func TestStreamKeepsItsDocumentAfterARefresh(t *testing.T) {
	inSim(t, 20*telegramReadChunk, 1, DownloadClientPoolConfig{StreamBots: 1, ReadParallel: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].expireAt, sim.bots[0].replaced = 5, 1
		if _, err := readSim(t, sim, pool, 0); !errors.Is(err, errDocumentReplaced) {
			t.Fatalf("read error = %v", err)
		}
	})
}

// A wait for another method of the further account must not hold up the stream.
func TestStreamBotsDoNotWaitToLocateTheDocument(t *testing.T) {
	inSim(t, 15*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[1].messageErr = tgerr.New(420, "FLOOD_WAIT_60")
		if elapsed, err := readSim(t, sim, pool, 0); err != nil || elapsed > 10*time.Second {
			t.Fatalf("read took %s, error %v", elapsed, err)
		}
	})
}

// A session closed under a running range must not spin: its accounts go on waiting.
func TestStreamBotsCloseBeforeTheRange(t *testing.T) {
	inSim(t, 15*telegramReadChunk, 1, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		session, err := pool.OpenDownloadSession(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		reader := openSimRange(t, session, 0)
		defer reader.Close()
		time.Sleep(3 * simLatency)
		_ = session.Close()
		if _, err := io.Copy(io.Discard, reader); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStreamBotsNextRangeAfterFirstAccountFailed(t *testing.T) {
	inSim(t, 30*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		session, err := pool.OpenDownloadSession(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		read := func() {
			t.Helper()
			reader := openSimRange(t, session, 0)
			defer reader.Close()
			if got, err := io.ReadAll(reader); err != nil || !bytes.Equal(got, sim.source) {
				t.Fatalf("read %d bytes: %v", len(got), err)
			}
		}
		read()
		sim.bots[0].channelErr = tgerr.New(400, "CHANNEL_INVALID")
		read()
		pool.mu.Lock()
		pool.entries[downloadClientKey{userID: 7, accountID: 101}].cancel()
		pool.mu.Unlock()
		synctest.Wait()
		read()
	})
}

func TestStreamBotsFailWhenAllAccountsFail(t *testing.T) {
	inSim(t, 40*telegramReadChunk, 3, DownloadClientPoolConfig{StreamBots: 3}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		failure := tgerr.New(401, "AUTH_KEY_UNREGISTERED")
		for _, bot := range sim.bots {
			bot.fileErr, bot.fileErrAt = failure, 14
		}
		if _, err := readSim(t, sim, pool, 0); !errors.Is(err, failure) {
			t.Fatalf("read error = %v, want %v", err, failure)
		}
	})
}

func TestStreamBotsRefreshStaysWithItsAccount(t *testing.T) {
	inSim(t, 40*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2, ReadParallel: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[1].expireAt = 3
		if _, err := readSim(t, sim, pool, 0); err != nil {
			t.Fatal(err)
		}
		if first, second := sim.bots[0].locates, sim.bots[1].locates; first != 1 || second != 2 {
			t.Fatalf("location requests = %d and %d, want 1 and 2", first, second)
		}
	})
}

func TestStreamBotsConcurrentStreamsSpread(t *testing.T) {
	inSim(t, 48*telegramReadChunk, 8, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		var streams sync.WaitGroup
		for range 4 {
			streams.Go(func() {
				if _, err := readSim(t, sim, pool, 0); err != nil {
					t.Error(err)
				}
			})
		}
		streams.Wait()
		for _, bot := range sim.bots {
			if bot.served < 12 {
				t.Errorf("bot %d served %d chunks; leased %v", bot.id, bot.served, sim.leased)
			}
		}
		if slices.Sort(sim.leased); !slices.Equal(sim.leased, []int64{101, 102, 103, 104, 105, 106, 107, 108}) {
			t.Errorf("leased accounts = %v, want each once", sim.leased)
		}
	})
}

func TestStreamBotsWaitWhenNoAccountIsFree(t *testing.T) {
	var elapsed [2]time.Duration
	var sent [2]int
	for i, bots := range []int{1, 4} {
		inSim(t, 30*telegramReadChunk, 1, DownloadClientPoolConfig{StreamBots: bots, ReadParallel: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			sim.bots[0].floodWait = 2
			var err error
			if elapsed[i], err = readSim(t, sim, pool, 0); err != nil {
				t.Fatal(err)
			}
			sent[i] = sim.bots[0].sent
		})
	}
	if elapsed[1] > elapsed[0] || sent[0] != sent[1] {
		t.Fatalf("read with limit 1 and 4 took %v and %v requests, want no loss", elapsed, sent)
	}
}

func TestStreamBotsStartOnAFloodedAccount(t *testing.T) {
	inSim(t, 5*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].gate.Note(tg.UploadGetFileRequestTypeID, time.Minute)
		if elapsed, err := readSim(t, sim, pool, 0); err != nil || elapsed > 2*time.Second || sim.bots[0].sent != 0 {
			t.Fatalf("read took %s, error %v, %d requests during the wait", elapsed, err, sim.bots[0].sent)
		}
	})
}

// Only upload.getFile moves to another account; other methods wait as before.
func TestStreamBotsOtherMethodsWait(t *testing.T) {
	inSim(t, telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2, ReadParallel: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].expireAt = 1
		time.AfterFunc(4*simLatency-simLatency/2, func() { sim.bots[0].gate.Note(tg.ChannelsGetMessagesRequestTypeID, 5*time.Second) })
		if elapsed, err := readSim(t, sim, pool, 0); err != nil || elapsed < 5*time.Second {
			t.Fatalf("read took %s, error %v, want it to wait for the refresh", elapsed, err)
		}
	})
}

func TestStreamBotsRejectedLimitKeepsAccounts(t *testing.T) {
	t.Cleanup(func() { preciseRejected.Store(false) })
	inSim(t, 20*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		session, err := pool.OpenDownloadSession(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		for _, offset := range []int64{0, 4096} {
			reader := openSimRange(t, session, offset)
			if got, err := io.ReadAll(reader); err != nil || !bytes.Equal(got, sim.source[offset:]) {
				t.Fatalf("read %d bytes from %d: %v", len(got), offset, err)
			}
			_ = reader.Close()
			sim.rejectPrecise = true
		}
		if accounts := len(session.(*gotdDownloadSession).accounts.live); accounts != 2 || !preciseRejected.Load() {
			t.Fatalf("accounts after a rejected limit = %d, want 2", accounts)
		}
	})
}

func TestStreamBotsMoveOnAfterOneTimeout(t *testing.T) {
	inSim(t, 40*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		// The first four requests are only 3 MiB. With 1 MiB less in the bucket, parallel requests are flooded together.
		sim.bots[0].burst, sim.bots[0].tokens = 9*telegramReadChunk, 9*telegramReadChunk
		time.AfterFunc(1800*time.Millisecond, func() {
			sim.mu.Lock()
			sim.bots[0].hang = "file"
			sim.mu.Unlock()
		})
		if gap, err := longestGap(t, sim, pool); err != nil || gap < 19*time.Second || gap > 25*time.Second {
			t.Fatalf("longest gap %s, error %v, want one attempt on the first account", gap, err)
		}
	})
}

// A bot that never answers a lookup must leave the film to another one soon. A bot that waits out
// a flood keeps it when there is no other.
func TestStreamLeavesABotThatDoesNotLocateTheDocument(t *testing.T) {
	for _, tt := range []struct {
		name       string
		bots       int
		hang       string
		flood      time.Duration
		from, till time.Duration
	}{
		{"silent", 2, "locate", 0, furtherTimeout, furtherTimeout + 5*time.Second},
		{"flood", 2, "", 25 * time.Second, 0, 5 * time.Second},
		{"flood on the only bot", 1, "", 25 * time.Second, 25 * time.Second, 35 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inSim(t, 15*telegramReadChunk, tt.bots, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				pool.documents.cache = &mapCache{values: map[string]any{}}
				sim.bots[0].hang = tt.hang
				if tt.flood > 0 {
					sim.bots[0].gate.Note(tg.ChannelsGetMessagesRequestTypeID, tt.flood)
				}
				if took, err := readSim(t, sim, pool, 0); err != nil || took < tt.from || took > tt.till {
					t.Errorf("film after %s, %v, want %s to %s", took, err, tt.from, tt.till)
				}
				time.Sleep(defaultTelegramReadTimeout) // the request of the silent bot ends
			})
		})
	}
}

// The chunk starts on the only account; the further one joins during its first attempt.
func TestStreamBotsMoveOnToAnAccountThatJoinedMeanwhile(t *testing.T) {
	inSim(t, 40*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].fileErr, sim.bots[0].fileErrAt, sim.bots[0].fileErrDelay = errors.New("late"), 15, time.Hour
		sim.bots[1].connectDelay = 3 * time.Second // the flood wait before that request is shorter
		if gap, err := longestGap(t, sim, pool); err != nil || gap < 19*time.Second || gap > 25*time.Second {
			t.Fatalf("longest gap %s, error %v, want one attempt on the first account", gap, err)
		}
	})
}

func TestStreamAccountsLateChunkPrefersATrustedAccount(t *testing.T) {
	for _, tt := range []struct {
		wait    time.Duration
		maximum time.Duration // flood-wait-max-wait
		late    bool
		trusted bool
	}{{3 * time.Second, time.Hour, true, true}, {3 * time.Second, time.Hour, false, false}, {time.Minute, time.Hour, true, false}, {3 * time.Second, 2 * time.Second, true, false}} {
		synctest.Test(t, func(t *testing.T) {
			first := &gotdDownloadSession{}
			accounts := newStreamAccounts(t.Context(), first, 3, func(context.Context, []int64) (*gotdDownloadSession, error) {
				t.Error("searched for an account while one is free")
				return nil, ErrNoFurtherAccount
			})
			first.accounts = accounts
			defer accounts.close()
			accounts.join(&gotdDownloadSession{closeFn: func() error { return nil }})
			gate := newFloodGate(1, floodClock{}, tt.maximum)
			gate.Note(tg.UploadGetFileRequestTypeID, tt.wait)
			accounts.live[0].slot.gate.Store(gate)
			start := time.Now()
			got, _, err := accounts.acquire(t.Context(), nil, nil, tt.late, new(atomic.Bool))
			if err != nil {
				t.Fatalf("wait %s, late %t: %v", tt.wait, tt.late, err)
			}
			if got.trusted != tt.trusted || tt.trusted != (time.Since(start) >= tt.wait) {
				t.Errorf("wait %s, late %t: trusted account = %t after %s, error %v", tt.wait, tt.late, got.trusted, time.Since(start), err)
			}
		})
	}
}

// A search that ended in time must not leave an account that comes later.
func TestStreamAccountsReleaseAnAccountAfterTheSearchTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var released int
		var used [][]int64
		first := &gotdDownloadSession{accountID: 1}
		first.accounts = newStreamAccounts(t.Context(), first, 2, func(_ context.Context, ids []int64) (*gotdDownloadSession, error) {
			used = append(used, ids)
			time.Sleep(searchTimeout + time.Second)
			return &gotdDownloadSession{accountID: 2, closeFn: func() error { released++; return nil }}, nil
		})
		defer first.accounts.close()
		for range 2 {
			first.accounts.mu.Lock()
			first.accounts.widen(true, false)
			first.accounts.mu.Unlock()
			time.Sleep(searchTimeout + 3*time.Second)
		}
		synctest.Wait()
		if released != 2 || len(first.accounts.live) != 1 || len(used) != 2 || !slices.Equal(used[1], []int64{1, 2}) {
			t.Fatalf("released = %d, accounts = %d, used = %v", released, len(first.accounts.live), used)
		}
	})
}

func TestStreamAccountsPickTheLeastBusy(t *testing.T) {
	first, second := &gotdDownloadSession{}, &gotdDownloadSession{closeFn: func() error { return nil }}
	accounts := newStreamAccounts(t.Context(), first, 2, nil)
	first.accounts = accounts
	defer accounts.close()
	accounts.join(second)
	for i, want := range []*gotdDownloadSession{first, second, first, second} {
		if got, _, err := accounts.acquire(t.Context(), nil, nil, false, new(atomic.Bool)); err != nil || got.session != want {
			t.Fatalf("request %d did not go to the least busy account: %v", i, err)
		}
	}
}

// An account can become ready in the moment the session closes.
func TestStreamAccountsReleaseALateAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var released, cancelled bool
		first := &gotdDownloadSession{}
		first.accounts = newStreamAccounts(t.Context(), first, 2, func(ctx context.Context, _ []int64) (*gotdDownloadSession, error) {
			time.Sleep(time.Second)
			cancelled = ctx.Err() != nil
			return &gotdDownloadSession{closeFn: func() error { released = true; return nil }}, nil
		})
		first.accounts.mu.Lock()
		first.accounts.widen(true, false)
		first.accounts.mu.Unlock()
		first.accounts.close()
		time.Sleep(time.Second)
		synctest.Wait()
		if !cancelled || !released || len(first.accounts.live) != 1 {
			t.Fatalf("late account cancelled = %t, released = %t, accounts = %d", cancelled, released, len(first.accounts.live))
		}
	})
}

// A bot that becomes free while the stream waits joins it within about a second.
func TestStreamBotsPickUpAFreedAccount(t *testing.T) {
	inSim(t, 20*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].floodWait = 60
		sim.bots[1].gate.Note(tg.UploadGetFileRequestTypeID, 5*time.Second)
		elapsed, err := readSim(t, sim, pool, 0)
		if err != nil {
			t.Fatal(err)
		}
		if elapsed > 12*time.Second {
			t.Fatalf("read took %s, want it to use the account freed after 5s", elapsed)
		}
	})
}

func TestStreamBotsFloodWaitAboveMaximum(t *testing.T) {
	for _, tt := range []struct {
		bots int
		fail bool
	}{{1, true}, {2, false}} {
		inSim(t, 15*telegramReadChunk, tt.bots, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			sim.bots[0].floodWait = 600
			elapsed, err := readSim(t, sim, pool, 0)
			if _, flooded := tgerr.AsFloodWait(err); flooded != tt.fail || !flooded && err != nil {
				t.Fatalf("%d bots: read error = %v", tt.bots, err)
			}
			if elapsed > 10*time.Second {
				t.Fatalf("%d bots: read took %s", tt.bots, elapsed)
			}
		})
	}
}

// For one chunk every account gets one request and its five retries, as one account does today.
func TestStreamBotsKeepTheFloodRetryLimit(t *testing.T) {
	for _, bots := range []int{1, 2} {
		inSim(t, telegramFirstRead, bots, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			for _, bot := range sim.bots {
				bot.burst, bot.tokens = 0, 0
			}
			_, err := readSim(t, sim, pool, 0)
			if _, flooded := tgerr.AsFloodWait(err); !flooded {
				t.Fatalf("read error = %v, want a flood wait", err)
			}
			for _, bot := range sim.bots {
				if bot.sent != 6 {
					t.Errorf("%d bots: requests of bot %d = %d, want 6", bots, bot.id, bot.sent)
				}
			}
		})
	}
}

func TestStreamBotsZeroRetryLimitIsUnlimited(t *testing.T) {
	inSim(t, telegramReadChunk, 1, DownloadClientPoolConfig{StreamBots: 2, ReadParallel: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		bot := sim.bots[0]
		bot.maxRetries, bot.burst, bot.tokens = 0, 0, 0
		time.AfterFunc(30*time.Second, func() {
			sim.mu.Lock()
			bot.burst = simBurst
			sim.mu.Unlock()
		})
		if _, err := readSim(t, sim, pool, 0); err != nil || bot.sent < 10 {
			t.Fatalf("read error = %v after %d requests, want success after many", err, bot.sent)
		}
	})
}

// longestGap reads the document and returns the longest time without a byte.
func longestGap(t *testing.T, sim *simTelegram, pool *DownloadClientPool) (time.Duration, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	session, err := pool.OpenDownloadSession(ctx, 7)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	reader, err := session.OpenRange(ctx, RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: simMessage, Length: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var longest time.Duration
	hash, buf := sha256.New(), make([]byte, telegramReadChunk)
	for last := time.Now(); ; last = time.Now() {
		n, err := reader.Read(buf)
		longest = max(longest, time.Since(last))
		hash.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			return longest, err
		}
	}
	if [32]byte(hash.Sum(nil)) != sha256.Sum256(sim.source) {
		t.Fatal("SHA-256 differs from the source")
	}
	return longest, nil
}

func TestStreamBotsSickAccountsDoNotStallTheStream(t *testing.T) {
	gaps := map[string]time.Duration{}
	for _, wait := range []int{0, 1, 4} {
		for _, tt := range []struct {
			hang string
			sick int
		}{{"none", 0}, {"connect", 1}, {"locate", 1}, {"file", 1}, {"connect", 3}, {"locate", 3}, {"file", 3}} {
			name := fmt.Sprintf("wait %d, %d hang at %s", wait, tt.sick, tt.hang)
			t.Run(name, func(t *testing.T) {
				inSim(t, 60*telegramReadChunk, 1+tt.sick, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
					sim.bots[0].floodWait = wait
					for _, bot := range sim.bots[1:] {
						bot.hang = tt.hang
					}
					gap, err := longestGap(t, sim, pool)
					if err != nil {
						t.Fatal(err)
					}
					gaps[name] = gap
					t.Logf("%s: longest gap %s", name, gap)
					if limit := gaps[fmt.Sprintf("wait %d, 0 hang at none", wait)] + 5200*time.Millisecond; gap > limit {
						t.Errorf("%s: longest gap %s, want at most %s", name, gap, limit)
					}
				})
			})
		}
	}
}

// The first account is free 8 s after its flood wait began. A chunk that lost 5 s
// on a sick account waits for that instead of losing 5 s on the next one.
func TestStreamBotsLateChunkSkipsAnUntestedAccount(t *testing.T) {
	inSim(t, 30*telegramReadChunk, 3, DownloadClientPoolConfig{StreamBots: 3, ReadParallel: 1}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].floodWait, sim.bots[1].hang, sim.bots[2].hang = 8, "file", "file"
		if gap, err := longestGap(t, sim, pool); err != nil || gap > 9500*time.Millisecond {
			t.Fatalf("longest gap %s, error %v", gap, err)

		}
	})
}

func TestStreamBotsEndAStuckSearch(t *testing.T) {
	inSim(t, 15*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].floodWait, sim.bots[1].hang = 600, "connect"
		start := time.Now()
		_, err := longestGap(t, sim, pool)
		if _, flooded := tgerr.AsFloodWait(err); !flooded || time.Since(start) > 15*time.Second {
			t.Fatalf("read ended after %s with %v, want the flood wait", time.Since(start), err)
		}
	})
	// The next search takes another account and the stuck one gives its load back.
	inSim(t, 25*telegramReadChunk, 3, DownloadClientPoolConfig{StreamBots: 3}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].floodWait, sim.bots[1].hang = 60, "connect"
		elapsed, err := readSim(t, sim, pool, 0)
		if err != nil || elapsed > 20*time.Second || !slices.Equal(sim.leased, []int64{101, 102, 103}) {
			t.Fatalf("read took %s, error %v, leased %v", elapsed, err, sim.leased)
		}
	})
}

// A slow document lookup on the only account left has no short limit.
func TestStreamBotsLastAccountMayBeSlow(t *testing.T) {
	inSim(t, 15*telegramReadChunk, 2, DownloadClientPoolConfig{StreamBots: 2, ReadParallel: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		// The first one fails while the second is still looking up the document.
		bot := sim.bots[0]
		bot.tokens, bot.fileErr, bot.fileErrAt, bot.fileErrDelay = 1.5*telegramReadChunk, tgerr.New(401, "AUTH_KEY_UNREGISTERED"), 6, 3*time.Second
		sim.bots[1].locateDelay = 8 * time.Second
		if _, err := readSim(t, sim, pool, 0); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStreamBotsBoundReadAhead(t *testing.T) {
	inSim(t, 60*telegramReadChunk, 4, DownloadClientPoolConfig{StreamBots: 4, ReadBuffers: 16, ReadParallel: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		session, err := pool.OpenDownloadSession(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		reader := openSimRange(t, session, 0)
		time.Sleep(time.Minute)
		synctest.Wait()
		served := 0
		for _, bot := range sim.bots {
			served += bot.served
		}
		if served > 16+4+1 || len(sim.leased) < 2 {
			t.Errorf("chunks read ahead = %d on %d accounts, want at most 21 on several", served, len(sim.leased))
		}
		_ = reader.Close()
		_ = session.Close()
	})
}

func TestStreamBotsReportWideningOnce(t *testing.T) {
	log := captureLog(t)
	slog.SetDefault(slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	before := metricSamples(t, widenMetric)[widenMetric]
	inSim(t, 60*telegramReadChunk, 4, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		if _, err := readSim(t, sim, pool, 0); err != nil {
			t.Fatal(err)
		}
	})
	if got := metricSamples(t, widenMetric)[widenMetric] - before; got != 1 {
		t.Errorf("widened streams = %v, want 1", got)
	}
	var lines []string
	for line := range strings.Lines(log.String()) {
		if strings.Contains(line, "telegram.download_stream_widened") {
			lines = append(lines, line)
		}
	}
	if len(lines) != 1 || strings.Contains(lines[0], "10") && strings.Contains(lines[0], "account") {
		t.Errorf("log lines = %q, want one without an account", lines)
	}
}

// gotd waits without end for the answer to a request that Telegram has acknowledged.
func TestReadEndsWhenNoBotAnswersALookup(t *testing.T) {
	for _, bots := range []int{1, 2, 6} {
		inSim(t, 4*telegramReadChunk, bots, DownloadClientPoolConfig{StreamBots: 8}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			pool.documents.cache = &mapCache{values: map[string]any{}}
			for _, bot := range sim.bots {
				bot.hang = "locate"
			}
			start := time.Now()
			if _, err := readSim(t, sim, pool, 0); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Minute {
				t.Errorf("%d bots: read = %v after %s", bots, err, time.Since(start))
			}
		})
	}
}

func TestReadLeavesAFirstBotThatDoesNotConnect(t *testing.T) {
	for _, tt := range []struct {
		name  string
		bots  int
		hang  string
		delay time.Duration
		limit time.Duration
		works bool
	}{
		{"others are free", 4, "connect", 0, startTimeout + 5*time.Second, true},
		{"the only one needs longer", 1, "", 2 * startTimeout, 2*startTimeout + 5*time.Second, true},
		{"the other one fails", 2, "", 2 * startTimeout, 2*startTimeout + 5*time.Second, true},
		{"the other one fails and the first has to wait", 2, "", 2 * startTimeout, 2*startTimeout + 5*time.Second, true},
		{"the only one never does", 1, "connect", 0, startTimeout + slowStartTimeout + time.Second, false},
	} {
		inSim(t, 4*telegramReadChunk, tt.bots, DownloadClientPoolConfig{StreamBots: 8}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			sim.bots[0].hang, sim.bots[0].connectDelay = tt.hang, tt.delay
			if tt.bots == 2 {
				sim.bots[1].connectErr = ErrAccountUnreachable
				sim.bots[0].coolingDown = strings.HasSuffix(tt.name, "has to wait")
			}
			start := time.Now()
			if _, err := readSim(t, sim, pool, 0); (err == nil) != tt.works || time.Since(start) > tt.limit {
				t.Errorf("%s: read = %v after %s", tt.name, err, time.Since(start))
			}
		})
	}
}

func TestShortReadsKeepTheRateOfOneBot(t *testing.T) {
	for _, streamBots := range []int{1, 4} {
		inSim(t, 4*telegramReadChunk, 1, DownloadClientPoolConfig{StreamBots: streamBots}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			sim.bots[0].gate.rate = 4
			for range 10 {
				var reads sync.WaitGroup
				for range 6 {
					reads.Go(func() {
						if _, err := readSim(t, sim, pool, 0); err != nil {
							t.Error(err)
						}
					})
				}
				reads.Wait()
			}
			if floods := sim.bots[0].floods; floods > 0 {
				t.Errorf("download-stream-bots %d: %d flood waits", streamBots, floods)
			}
		})
	}
}
