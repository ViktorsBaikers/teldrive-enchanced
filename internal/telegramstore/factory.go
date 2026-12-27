package telegramstore

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/cenkalti/backoff/v4"
	"github.com/google/uuid"
	contribclock "github.com/gotd/contrib/clock"
	"github.com/gotd/contrib/middleware/ratelimit"
	"github.com/gotd/log"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/clock"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/transport"
	"github.com/iyear/connectproxy"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/net/proxy"
	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telethonsession"
)

var ErrTelegramConfiguration = error(logging.Reason("Telegram client factory is not configured"))

type FactoryConfig struct {
	AppID               int
	AppHash             string
	Device              telegram.DeviceConfig
	DialTimeout         time.Duration
	ReconnectTimeout    time.Duration
	MaxRetries          int
	FloodWaitMaxWait    time.Duration
	FloodWaitMaxRetries int
	RateLimit           bool
	RateInterval        time.Duration
	RateBurst           int
	Proxy               string
	MTProxyAddress      string
	MTProxySecret       string
	Logger              log.Logger
	NTP                 bool
	NTPServer           string
	// DownloadMediaOnly sends upload.getFile, and UploadMediaOnly the parts of uploads,
	// of PooledAPI over the media-only addresses of a DC, and over the regular ones
	// while those do not work.
	DownloadMediaOnly bool
	UploadMediaOnly   bool
	// DownloadRate is how many upload.getFile a second an account sends before a read goes on
	// through another account, or waits when there is none. Zero means any number.
	DownloadRate int
	// PublicKeys are those of a test server. Empty means those of Telegram.
	PublicKeys []telegram.PublicKey
}

// Factory creates unstarted gotd clients. Each caller must execute the client
// with Client.Run for exactly one request-scoped operation. Rate limiting is
// applied per Telegram account, so adding bots adds request budget.
type Factory struct {
	config     FactoryConfig
	resolver   dcs.Resolver
	clock      clock.Clock
	middleware []telegram.Middleware

	limitersMu sync.Mutex // guards limiters and gates
	limiters   map[int64]*ratelimit.RateLimiter
	gates      map[int64]*floodGate
	floodClock floodClock

	transfersMu sync.Mutex
	transfers   map[int64]*semaphore.Weighted

	mediaFailures     mediaFailures
	mediaSaveFailures mediaFailures // of uploads: a busy uplink says nothing about reads

	sessionLimits sync.Map // tmp_sessions already logged

	pacers sync.Map // weak.Pointer[telegram.Client] to *redialPacer

	otherDCEnds sync.Map // account ID to the last time that mayEndForOtherDC allowed it
}

// otherDCEndPause is the least time between two clients that end as another DC refuses its key.
const otherDCEndPause = time.Minute

// mayEndForOtherDC reports whether a client of the account may end for a new key of another DC.
// That breaks its other streams, so a DC that goes on refusing must not do it at each read.
func (f *Factory) mayEndForOtherDC(accountID int64) bool {
	now := time.Now()
	last, ended := f.otherDCEnds.LoadOrStore(accountID, now)
	return !ended || now.Sub(last.(time.Time)) >= otherDCEndPause && f.otherDCEnds.CompareAndSwap(accountID, last, now)
}

func NewFactory(config FactoryConfig) (*Factory, error) {
	return newFactory(config, contribclock.NewNTP)
}

func newFactory(config FactoryConfig, newNTP func(...string) (clock.Clock, error)) (*Factory, error) {
	if config.AppID <= 0 || strings.TrimSpace(config.AppHash) == "" {
		return nil, ErrTelegramConfiguration
	}
	if config.DialTimeout <= 0 {
		config.DialTimeout = 15 * time.Second
	}
	if config.ReconnectTimeout <= 0 {
		config.ReconnectTimeout = 5 * time.Minute
	}
	if config.MaxRetries < 0 {
		return nil, fmt.Errorf("%w: max retries cannot be negative", ErrTelegramConfiguration)
	}
	if config.FloodWaitMaxWait < 0 || config.FloodWaitMaxRetries < 0 {
		return nil, fmt.Errorf("%w: flood-wait limits cannot be negative", ErrTelegramConfiguration)
	}
	if config.Device.SystemVersion == "" {
		config.Device.SystemVersion = "TelDrive Backend v2"
	}
	if config.Device.AppVersion == "" {
		config.Device.AppVersion = "2"
	}
	if config.Device.DeviceModel == "" {
		config.Device.DeviceModel = "Server"
	}
	resolver, err := resolverFromConfig(config)
	if err != nil {
		return nil, err
	}
	retry, err := newRetryMiddleware(config.MaxRetries)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTelegramConfiguration, err)
	}
	if config.RateLimit && (config.RateInterval <= 0 || config.RateBurst < 1) {
		return nil, fmt.Errorf("%w: rate interval and burst must be positive", ErrTelegramConfiguration)
	}
	var clientClock clock.Clock = clock.System
	if config.NTP {
		config.NTPServer = strings.TrimSpace(config.NTPServer)
		if config.NTPServer == "" {
			config.NTPServer = "pool.ntp.org"
		}
		clientClock, err = newNTP(config.NTPServer)
		if err != nil {
			return nil, fmt.Errorf("create Telegram NTP clock: %w", err)
		}
	}
	return &Factory{
		config: config, resolver: resolver,
		clock:      clientClock,
		middleware: []telegram.Middleware{receiptRetryBypass{retry}},
		limiters:   make(map[int64]*ratelimit.RateLimiter),
		gates:      make(map[int64]*floodGate),
		transfers:  make(map[int64]*semaphore.Weighted),
	}, nil
}

func resolverFromConfig(config FactoryConfig) (dcs.Resolver, error) {
	proxyURL := strings.TrimSpace(config.Proxy)
	mtAddress := strings.TrimSpace(config.MTProxyAddress)
	mtSecret := strings.TrimSpace(config.MTProxySecret)
	if (mtAddress == "") != (mtSecret == "") {
		return nil, fmt.Errorf("%w: MTProxy address and secret must be configured together", ErrTelegramConfiguration)
	}
	if proxyURL != "" && mtAddress != "" {
		return nil, fmt.Errorf("%w: proxy and MTProxy cannot be used together", ErrTelegramConfiguration)
	}
	if mtAddress != "" {
		secret, err := hex.DecodeString(mtSecret)
		if err != nil {
			return nil, fmt.Errorf("%w: decode MTProxy secret: %v", ErrTelegramConfiguration, err)
		}
		resolver, err := dcs.MTProxy(mtAddress, secret, dcs.MTProxyOptions{Dial: tellSentBytes(new(net.Dialer).DialContext)})
		if err != nil {
			return nil, fmt.Errorf("%w: create MTProxy resolver: %v", ErrTelegramConfiguration, err)
		}
		return resolver, nil
	}

	var dialer proxy.ContextDialer = proxy.Direct
	if proxyURL != "" {
		parsed, err := url.Parse(proxyURL)
		if err != nil {
			return nil, fmt.Errorf("%w: proxy URL is invalid", ErrTelegramConfiguration) // the cause quotes the URL with its password
		}
		if parsed.Scheme == "http" || parsed.Scheme == "https" {
			dialer = connectDialer{proxy: parsed, timeout: config.DialTimeout}
		} else {
			created, err := proxy.FromURL(parsed, proxy.Direct)
			if err != nil {
				return nil, fmt.Errorf("%w: create proxy dialer: %v", ErrTelegramConfiguration, err)
			}
			contextDialer, ok := created.(proxy.ContextDialer)
			if !ok {
				return nil, fmt.Errorf("%w: proxy dialer does not support context cancellation", ErrTelegramConfiguration)
			}
			dialer = contextDialer
		}
	}
	return ipv4Resolver{resolver: dcs.Plain(dcs.PlainOptions{Dial: tellSentBytes(dialer.DialContext)})}, nil
}

// tellSentBytes makes the connections of dial call the function of bytesSentKey, if any,
// for each piece of a file part. The codecs and proxies of gotd write a message at once.
func tellSentBytes(dial dcs.DialFunc) dcs.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if sent, ok := ctx.Value(bytesSentKey{}).(func()); ok && err == nil {
			conn = &tellingConn{Conn: conn, sent: sent}
		}
		return conn, err
	}
}

// tellingWrite is the smallest write that counts as part of a file. The pings of gotd
// go on while Telegram stores nothing.
const tellingWrite = 4 << 10

type tellingConn struct {
	net.Conn
	sent func()
}

// Write hands over a file part in pieces: one call would return only after all of it.
func (c *tellingConn) Write(b []byte) (written int, err error) {
	for piece := range slices.Chunk(b, 32<<10) {
		n, err := c.Conn.Write(piece)
		written += n
		if err != nil {
			return written, err
		}
		if len(b) >= tellingWrite {
			c.sent()
		}
	}
	return written, nil
}

// connectDialer dials through an HTTP proxy. Unlike connectproxy alone it ends with
// its context, and after timeout, also while the proxy does not answer.
type connectDialer struct {
	proxy   *url.URL
	timeout time.Duration
}

type dialFunc func(ctx context.Context, network, address string) (net.Conn, error)

func (f dialFunc) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return f(ctx, network, address)
}

func (d connectDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	stop := func() bool { return true }
	dialer, err := connectproxy.NewWithConfig(d.proxy, dialFunc(func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := proxy.Direct.DialContext(ctx, network, address)
		if err == nil {
			stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
		}
		return conn, err
	}), nil)
	if err != nil {
		return nil, err
	}
	conn, err := dialer.DialContext(ctx, network, address)
	if stop() && err == nil {
		return conn, nil
	}
	if err == nil {
		_ = conn.Close()
	}
	return nil, cmp.Or(ctx.Err(), err)
}

// ipv4Resolver excludes IPv6 DCs before gotd races candidates. Disabling IPv6
// on the local host cannot prevent HTTP/SOCKS proxies from dialing IPv6 targets.
type ipv4Resolver struct {
	resolver dcs.Resolver
}

func (r ipv4Resolver) Primary(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.resolver.Primary(ctx, dc, ipv4DCList(list))
}

func (r ipv4Resolver) MediaOnly(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.resolver.MediaOnly(ctx, dc, ipv4DCList(list))
}

func (r ipv4Resolver) CDN(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.resolver.CDN(ctx, dc, ipv4DCList(list))
}

func ipv4DCList(list dcs.List) dcs.List {
	isIPv6 := func(option tg.DCOption) bool { return option.Ipv6 }
	if slices.ContainsFunc(list.Options, isIPv6) {
		// DC lists are shared across clients; never filter the original in place.
		list.Options = slices.DeleteFunc(slices.Clone(list.Options), isIPv6)
	}
	return list
}

// New creates a client that is not bound to a known Telegram account, such as
// a login or token verification client. It gets its own rate-limit budget.
func (f *Factory) New(storage telegram.SessionStorage) (*telegram.Client, error) {
	return f.newClient(storage, 0, nil, nil, nil)
}

// NewForAccount creates a client for an existing Telegram user or bot account.
// All clients and connection pools for the same account share one rate-limit
// budget, because Telegram enforces flood limits per account. A non-nil
// onConnectionState observes the primary connection, a non-nil onConnDead the end of
// every connection; they must not block.
func (f *Factory) NewForAccount(storage telegram.SessionStorage, accountID int64, onConnectionState func(telegram.ConnectionState), onConnDead func(telegram.ConnDeadEvent)) (*telegram.Client, error) {
	if accountID <= 0 {
		return nil, ErrTelegramConfiguration
	}
	return f.newClient(storage, accountID, nil, onConnectionState, onConnDead)
}

func (f *Factory) NewWithUpdates(storage telegram.SessionStorage, handler telegram.UpdateHandler) (*telegram.Client, error) {
	if handler == nil {
		return nil, ErrTelegramConfiguration
	}
	return f.newClient(storage, 0, handler, nil, nil)
}

type dcPoolClient interface {
	Pool(max int64) (telegram.CloseInvoker, error)
	DC(ctx context.Context, dc int, max int64) (telegram.CloseInvoker, error)
	MediaOnly(ctx context.Context, dc int, max int64) (telegram.CloseInvoker, error)
	Config() tg.Config
}

// PooledAPI opens up to size connections per DC and charges their requests to
// the rate-limit budget of accountID. File/stats redirects follow gotd's
// invokeDirect/invokeSub flow with size connections instead of one. With
// DownloadMediaOnly file reads, and with UploadMediaOnly the parts of uploads,
// use further pools of size connections.
func (f *Factory) PooledAPI(client *telegram.Client, accountID int64, size int) (*tg.Client, func() error, error) {
	if f == nil || client == nil || accountID <= 0 || size < 1 {
		return nil, nil, ErrTelegramConfiguration
	}
	value, ok := f.pacers.Load(weak.Make(client))
	if !ok {
		return nil, nil, fmt.Errorf("%w: the client is from another factory", ErrTelegramConfiguration)
	}
	pacer := value.(*redialPacer)
	pacer.started()
	return f.pooledAPI(client, accountID, size, pacer)
}

func (f *Factory) pooledAPI(client dcPoolClient, accountID int64, size int, pacer *redialPacer) (*tg.Client, func() error, error) {
	invoker, err := client.Pool(int64(size))
	if err != nil {
		return nil, nil, fmt.Errorf("create Telegram connection pool: %w", err)
	}
	f.logSessionLimit(client.Config())
	// DC and MediaOnly use gotd's own connection setup and authorization
	// transfer, the same path as invokeSub, but preserve our multi-connection
	// pool size. The transfer needs the primary connection and the first one to dc.
	open := func(ctx context.Context, dc int, dial func(context.Context, int, int64) (telegram.CloseInvoker, error)) (*cancelSafePool, error) {
		pacer.wait(true)
		defer pacer.wait(false)
		otherDC := dc != client.Config().ThisDC
		pool, err := dial(ctx, dc, int64(size))
		if err != nil {
			if otherDC {
				err = lostAtOtherDC(err)
			}
			return nil, err
		}
		safe := newCancelSafePool(pool, size, pacer)
		safe.otherDC = otherDC
		return safe, nil
	}
	wrap := func(invoker tg.Invoker) tg.Invoker { return f.wrapInvoker(accountID, invoker) }
	router := newMigratingPool(newCancelSafePool(invoker, size, pacer), func(ctx context.Context, dc int) (telegram.CloseInvoker, error) {
		pool, err := open(ctx, dc, client.DC)
		if err != nil {
			return nil, err // not a typed nil in the interface
		}
		return pool, nil
	}, func(invoker tg.Invoker) tg.Invoker { return wrap(countRegularRoute(invoker)) })
	router.homeDC = client.Config().ThisDC
	routes := func(method string, count func(string), failures *mediaFailures, flooded func(int64) bool) *mediaRoutes {
		media := &mediaRoutes{
			method: method, count: count, account: accountID,
			home: router.homeDC, limit: min(f.config.DialTimeout, mediaOpenLimit),
			pacer: pacer, failures: failures, regular: router.regular, wrap: wrap,
			open: func(ctx context.Context, dc int) (*cancelSafePool, error) {
				return open(ctx, dc, client.MediaOnly)
			},
			routes:  make(map[int]*mediaRoute),
			flooded: func() bool { return flooded(accountID) },
			spend:   func() {},
			noteFlood: func(ctx context.Context, input bin.Encoder, err error) error {
				return f.floodGate(accountID).noteAnswer(ctx, input, err, slog.Default())
			},
		}
		media.ctx, media.cancel = context.WithCancel(context.Background())
		return media
	}
	if f.config.DownloadMediaOnly {
		router.media = routes("upload.getFile", metrics.AddTelegramDownloadRequest, &f.mediaFailures, f.DownloadFlooded)
		router.media.floodLeft = func() time.Duration {
			left, _ := f.floodGate(accountID).remaining(tg.UploadGetFileRequestTypeID)
			return left
		}
		router.media.spend = func() { f.floodGate(accountID).spend(tg.UploadGetFileRequestTypeID) }
	}
	if f.config.UploadMediaOnly {
		router.saves = routes("upload.saveBigFilePart", metrics.AddTelegramUploadRequest, &f.mediaSaveFailures, f.UploadFlooded)
	}
	return tg.NewClient(router), router.Close, nil
}

// logSessionLimit shows how many sessions of one login key Telegram allows at a time
// on the regular addresses of the home DC, each value once. Not sent, it is one.
func (f *Factory) logSessionLimit(config tg.Config) {
	limit, sent := config.GetTmpSessions()
	if _, logged := f.sessionLimits.LoadOrStore(limit, true); !logged {
		slog.Debug("telegram.session_limit", "tmp_sessions", limit, "sent", sent, "dc", config.ThisDC)
	}
}

// accountMiddleware returns a fresh invoke middleware chain for one Telegram
// account. A positive accountID shares its flood gate and limiter with every
// other client of that account; zero gets its own. observeAttempts and
// limitAnswers stay innermost, so they see only what passes the gate, retries, and limiter.
func (f *Factory) accountMiddleware(accountID int64) []telegram.Middleware {
	gate := f.floodGate(accountID)
	middleware := append([]telegram.Middleware{
		gate.Middleware(f.config.FloodWaitMaxWait, f.config.FloodWaitMaxRetries, slog.Default()),
	}, f.middleware...)
	middleware = append(middleware, telegram.MiddlewareFunc(gate.again))
	if !f.config.RateLimit {
		return append(middleware, observeAttempts, limitAnswers, tellSends)
	}
	if accountID <= 0 {
		return append(middleware, f.newLimiter(), observeAttempts, limitAnswers, tellSends)
	}
	f.limitersMu.Lock()
	limiter, ok := f.limiters[accountID]
	if !ok {
		limiter = f.newLimiter()
		f.limiters[accountID] = limiter
	}
	f.limitersMu.Unlock()
	return append(middleware, limiter, observeAttempts, limitAnswers, tellSends)
}

// observeRPCs records one metrics sample per request. It must be the outermost
// middleware of a client; migratingPool records for pooled requests itself,
// because its chain runs once per DC.
var observeRPCs = telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		start := time.Now()
		err := next.Invoke(ctx, input, output)
		observeRPC(input, start, false, err)
		return err
	}
})

// observeAttempts records every attempt handed to the connection.
var observeAttempts = telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		err := next.Invoke(ctx, input, output)
		metrics.ObserveTelegramRPCAttempt(rpcType(input), rpcOutcome(err))
		return err
	}
})

type sendObserverKey struct{}

// WithSendObserver returns a context whose requests call sent each time they go to
// Telegram, and what it returns with the result: waits for a flood, for the limiter
// and before a retry are outside of both. Sent may cancel the request.
func WithSendObserver(ctx context.Context, sent func() (done func(error))) context.Context {
	return context.WithValue(ctx, sendObserverKey{}, sent)
}

var tellSends = telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		sent, ok := ctx.Value(sendObserverKey{}).(func() func(error))
		if !ok {
			return next.Invoke(ctx, input, output)
		}
		done := sent()
		err := ctx.Err()
		if err == nil {
			err = next.Invoke(ctx, input, output)
		}
		done(err)
		return err
	}
})

// ObserveInvoker counts requests and attempts of an invoker that has no
// account middleware, such as the filesystem emulator.
func ObserveInvoker(next tg.Invoker) tg.Invoker {
	return observeRPCs.Handle(observeAttempts.Handle(next))
}

func rpcOutcome(err error) string {
	if err == nil {
		return "ok"
	}
	if _, flood := tgerr.AsFloodWait(err); flood {
		return "flood_wait"
	}
	// A lost result also matches context.Canceled, but nobody cancelled it.
	if errors.Is(err, context.Canceled) && !errors.Is(err, rpc.ErrResultLost) {
		return "canceled"
	}
	if tgerr.Is(err, "FILE_MIGRATE", "STATS_MIGRATE") {
		return "migrate"
	}
	return "error"
}

// observeRPC records how a request ended. migrated marks one that was
// redirected to another DC; a failure there keeps its own outcome.
func observeRPC(input bin.Encoder, start time.Time, migrated bool, err error) {
	outcome := rpcOutcome(err)
	if err == nil && migrated {
		outcome = "migrate"
	}
	metrics.ObserveTelegramRPC(rpcType(input), outcome, time.Since(start))
}

func (f *Factory) floodGate(accountID int64) *floodGate {
	if accountID <= 0 {
		return newFloodGate(accountID, f.floodClock, f.config.FloodWaitMaxWait)
	}
	f.limitersMu.Lock()
	defer f.limitersMu.Unlock()
	if f.gates == nil {
		f.gates = make(map[int64]*floodGate)
	}
	gate, ok := f.gates[accountID]
	if !ok {
		gate = newFloodGate(accountID, f.floodClock, f.config.FloodWaitMaxWait)
		gate.rate = f.config.DownloadRate
		f.gates[accountID] = gate
	}
	return gate
}

// FloodWaits returns the accounts that Telegram makes wait, and until when.
func (f *Factory) FloodWaits() map[int64]time.Time {
	f.limitersMu.Lock()
	defer f.limitersMu.Unlock()
	waits := make(map[int64]time.Time)
	for accountID, gate := range f.gates {
		if end := gate.end(); !end.IsZero() {
			waits[accountID] = end
		}
	}
	return waits
}

// PacesDownloads reports whether bots have a rate of upload.getFile that DownloadBusy tells of.
func (f *Factory) PacesDownloads() bool { return f.config.DownloadRate > 0 }

// DownloadFlooded reports whether the account must wait before upload.getFile.
func (f *Factory) DownloadFlooded(accountID int64) bool {
	return f.flooded(accountID, tg.UploadGetFileRequestTypeID)
}

// DownloadBusy reports whether the account must, or to stay within its rate should, wait before
// upload.getFile.
func (f *Factory) DownloadBusy(accountID int64) bool {
	f.limitersMu.Lock()
	gate := f.gates[accountID]
	f.limitersMu.Unlock()
	return gate != nil && gate.pause() > 0 || f.DownloadFlooded(accountID)
}

// LookupFlooded reports whether the account must wait before it may look up a message.
func (f *Factory) LookupFlooded(accountID int64) bool {
	return f.flooded(accountID, tg.ChannelsGetMessagesRequestTypeID)
}

// UploadFlooded reports whether the account must wait before it may store or publish a file.
func (f *Factory) UploadFlooded(accountID int64) bool {
	return f.flooded(accountID, tg.UploadSaveFilePartRequestTypeID, tg.UploadSaveBigFilePartRequestTypeID, tg.MessagesSendMediaRequestTypeID)
}

func (f *Factory) flooded(accountID int64, methods ...uint32) bool {
	f.limitersMu.Lock()
	gate := f.gates[accountID]
	f.limitersMu.Unlock()
	return gate != nil && slices.ContainsFunc(methods, func(method uint32) bool {
		left, _ := gate.remaining(method)
		return left > 0
	})
}

func (f *Factory) newLimiter() *ratelimit.RateLimiter {
	return ratelimit.New(rate.Every(f.config.RateInterval), f.config.RateBurst)
}

func (f *Factory) wrapInvoker(accountID int64, invoker tg.Invoker) tg.Invoker {
	middleware := f.accountMiddleware(accountID)
	for i := len(middleware) - 1; i >= 0; i-- {
		invoker = middleware[i].Handle(invoker)
	}
	return invoker
}

// authTransferHandler serializes the entire export/import pair across clients
// for an account. Concurrent exports can invalidate bytes that another client
// is about to import, resulting in AUTH_BYTES_INVALID. A pool-local lock is not
// enough: downloads may use separate clients for the same user or bot.
func (f *Factory) authTransferHandler(accountID int64) telegram.AuthTransferHandler {
	return func(ctx context.Context, client *telegram.Client, transfer func(context.Context) error) error {
		id := accountID
		if id <= 0 {
			// Login/token-verification clients do not have a known account yet.
			self, err := client.Self(ctx)
			if err != nil {
				return fmt.Errorf("identify Telegram account for authorization transfer: %w", err)
			}
			id = self.ID
		}
		f.transfersMu.Lock()
		lock, ok := f.transfers[id]
		if !ok {
			lock = semaphore.NewWeighted(1)
			f.transfers[id] = lock
		}
		f.transfersMu.Unlock()
		if err := lock.Acquire(ctx, 1); err != nil {
			return err
		}
		defer lock.Release(1)
		return transfer(ctx)
	}
}

func (f *Factory) AppCredentials() (int, string, bool) {
	if f == nil || f.config.AppID <= 0 || strings.TrimSpace(f.config.AppHash) == "" {
		return 0, "", false
	}
	return f.config.AppID, f.config.AppHash, true
}
func (f *Factory) newClient(storage telegram.SessionStorage, accountID int64, handler telegram.UpdateHandler, onConnectionState func(telegram.ConnectionState), onConnDead func(telegram.ConnDeadEvent)) (*telegram.Client, error) {
	if f == nil || f.config.AppID <= 0 || f.config.AppHash == "" || storage == nil {
		return nil, ErrTelegramConfiguration
	}
	pacer := newRedialPacer(f.resolver)
	pacer.account = accountID
	pacer.start()
	var client *telegram.Client
	connDead := func(event telegram.ConnDeadEvent) {
		if onConnDead == nil {
			return
		}
		if event.Kind != telegram.ConnKindPrimary && event.DC != client.Config().ThisDC {
			event.Err = lostAtOtherDC(event.Err)
		}
		onConnDead(event)
	}
	options := telegram.Options{
		SessionStorage: storage,
		UpdateHandler:  handler,
		NoUpdates:      handler == nil,
		PublicKeys:     f.config.PublicKeys,
		DialTimeout:    f.config.DialTimeout,
		MaxRetries:     f.config.MaxRetries,
		Device:         f.config.Device,
		Resolver:       pacer,
		Middlewares:    append(append([]telegram.Middleware{observeRPCs}, f.accountMiddleware(accountID)...), telegram.MiddlewareFunc(pacer.observe)),
		Logger:         f.config.Logger,
		Clock:          f.clock,
		RetryInterval:  2 * time.Second,
		ReconnectionBackoff: func() backoff.BackOff {
			value := backoff.NewExponentialBackOff()
			value.Multiplier = 1.1
			value.MaxElapsedTime = f.config.ReconnectTimeout
			value.MaxInterval = 10 * time.Second
			return value
		},
		OnConnectionState: onConnectionState,
		OnConnDead:        connDead,
		OnTransfer:        f.authTransferHandler(accountID),
	}
	client = telegram.NewClient(f.config.AppID, f.config.AppHash, options)
	key := weak.Make(client)
	f.pacers.Store(key, pacer)
	runtime.AddCleanup(client, func(key weak.Pointer[telegram.Client]) { f.pacers.Delete(key) }, key)
	return client, nil
}

// DatabaseClientProvider loads one encrypted Telegram session for the user,
// constructs a fresh gotd client, and returns it unstarted. ClientRunner owns
// Client.Run and closes all network state when the request ends.
type DatabaseClientProvider struct {
	queries  *sqlcgen.Queries
	cipher   *secureblob.Cipher
	factory  *Factory
	readOnly bool
}

// WithReadOnly prevents a diagnostic client from persisting rotated Telegram
// session state back to PostgreSQL.
func (p *DatabaseClientProvider) WithReadOnly() *DatabaseClientProvider {
	if p != nil {
		p.readOnly = true
	}
	return p
}

func NewDatabaseClientProvider(pool *pgxpool.Pool, cipher *secureblob.Cipher, factory *Factory) (*DatabaseClientProvider, error) {
	if pool == nil || cipher == nil || factory == nil {
		return nil, ErrTelegramConfiguration
	}
	return &DatabaseClientProvider{queries: sqlcgen.New(pool), cipher: cipher, factory: factory}, nil
}

func (p *DatabaseClientProvider) Client(ctx context.Context, userID int64, _ Operation) (*telegram.Client, error) {
	if p == nil || p.queries == nil || p.cipher == nil || p.factory == nil || userID <= 0 {
		return nil, ErrTelegramConfiguration
	}
	var stored *sqlcgen.Session
	var err error
	identity, hasIdentity := principal.FromContext(ctx)
	if hasIdentity && identity.UserID == userID && identity.SessionID != uuid.Nil {
		stored, err = p.queries.GetActiveSession(ctx, sqlcgen.GetActiveSessionParams{
			SessionID: dbtypes.UUID(identity.SessionID), UserID: userID,
		})
	} else {
		stored, err = p.queries.GetLatestActiveSessionForUser(ctx, userID)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		err = &LoginLostError{UserID: userID, Err: ErrSignedOut}
	}
	if err != nil {
		return nil, fmt.Errorf("load active Telegram session: %w", err)
	}
	storage := &databaseSessionStorage{
		queries: p.queries, cipher: p.cipher, sessionID: stored.ID, userID: userID,
		readOnly: p.readOnly,
	}
	return p.factory.NewForAccount(storage, userID, nil, nil)
}

type databaseSessionStorage struct {
	queries   *sqlcgen.Queries
	cipher    *secureblob.Cipher
	sessionID pgtype.UUID
	userID    int64
	readOnly  bool
}

func (s *databaseSessionStorage) LoadSession(ctx context.Context) ([]byte, error) {
	if s == nil || s.queries == nil || s.cipher == nil || s.userID <= 0 || !s.sessionID.Valid {
		return nil, ErrTelegramConfiguration
	}
	row, err := s.queries.GetActiveSession(ctx, sqlcgen.GetActiveSessionParams{
		SessionID: s.sessionID, UserID: s.userID,
	})
	if err != nil {
		return nil, fmt.Errorf("load encrypted Telegram session: %w", err)
	}
	plain, err := s.cipher.Open("telegram-session", row.TelegramSession)
	if err != nil {
		return nil, fmt.Errorf("decrypt Telegram session: %w", err)
	}
	raw, err := telethonsession.DecodeToGotd(ctx, string(plain))
	if err != nil {
		return nil, fmt.Errorf("load Telethon Telegram session: %w", err)
	}
	return raw, nil
}

func (s *databaseSessionStorage) StoreSession(ctx context.Context, data []byte) error {
	if s == nil {
		return ErrTelegramConfiguration
	}
	if s.readOnly {
		return nil
	}
	if s.queries == nil || s.cipher == nil || len(data) == 0 || !s.sessionID.Valid {
		return ErrTelegramConfiguration
	}
	encoded, err := telethonsession.EncodeGotd(ctx, data)
	if err != nil {
		return fmt.Errorf("encode Telegram session update as Telethon: %w", err)
	}
	ciphertext, err := s.cipher.Seal("telegram-session", []byte(encoded))
	if err != nil {
		return fmt.Errorf("encrypt Telegram session update: %w", err)
	}
	count, err := s.queries.UpdateSessionTelegramSession(ctx, sqlcgen.UpdateSessionTelegramSessionParams{
		TelegramSession: ciphertext, SessionID: s.sessionID,
	})
	if err != nil {
		return fmt.Errorf("store Telegram session update: %w", err)
	}
	if count == 0 {
		return ErrClientUnavailable
	}
	return nil
}

var (
	_ ClientProvider          = (*DatabaseClientProvider)(nil)
	_ telegram.SessionStorage = (*databaseSessionStorage)(nil)
)
