package botgateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

var ErrUploadRunnerConfiguration = errors.New("upload-aware Telegram runner is not configured")

// revokedBotTokenErrors are the RPC errors with which Telegram rejects a bot
// token that was revoked or deleted in BotFather. No retry can succeed until
// the bot is re-added with a new token, so the bot is disabled. Stale-session
// errors such as AUTH_KEY_UNREGISTERED are not listed: runBot treats them as an
// unauthorized session and re-imports the token. USER_DEACTIVATED is about the bot
// only as the answer to its sign-in (see signInError).
var revokedBotTokenErrors = []string{"ACCESS_TOKEN_EXPIRED", "ACCESS_TOKEN_INVALID"}

// signInError is the failure of a sign-in by the token of the bot.
type signInError struct{ error }

func (e *signInError) Unwrap() error { return e.error }

// errBotUnreachable reports that the first connection attempt of a bot failed
// before the bot was ready.
var errBotUnreachable = fmt.Errorf("bot is unreachable: %w", telegramstore.ErrAccountUnreachable)

// errMaybeNetwork is errBotUnreachable while nothing shows that the bot is at fault (see botRefusals).
var errMaybeNetwork = fmt.Errorf("%w, and maybe no other bot can", errBotUnreachable)

// UploadAwareRunner executes uploads and optionally downloads through an enabled
// bot. Each call goes to the eligible bot with the fewest Telegram connections
// in flight in this process; ties rotate through the selector so idle bots are
// used in turn. Authenticated bot sessions are reused from encrypted Telethon
// StringSession values stored in the bots table.
type UploadAwareRunner struct {
	queries       *sqlcgen.Queries
	selector      botSelector
	load          botLoad
	logins        botLogins
	refusals      botRefusals
	cipher        *secureblob.Cipher
	factory       *telegramstore.Factory
	fallback      telegramstore.Runner
	downloadBots  int
	flooded       func(botID int64) bool // must or should wait before upload.getFile
	paced         bool                   // flooded also tells which bots have enough to do
	uploadFlooded func(botID int64) bool
	lookupFlooded func(botID int64) bool // must wait before channels.getMessages
	runBotFunc    func(context.Context, int64, *sqlcgen.Bot, int, func(context.Context, *tg.Client) error) error
}

func NewUploadAwareRunner(pool *pgxpool.Pool, cipher *secureblob.Cipher, factory *telegramstore.Factory, fallback telegramstore.Runner, downloadBots int, rotation ...string) (*UploadAwareRunner, error) {
	if pool == nil || cipher == nil || factory == nil || fallback == nil || downloadBots < 0 {
		return nil, ErrUploadRunnerConfiguration
	}
	queries := sqlcgen.New(pool)
	mode := RotationMemory
	if len(rotation) > 0 && rotation[0] != "" {
		mode = rotation[0]
	}
	var selector botSelector
	switch mode {
	case RotationMemory:
		selector = &memoryBotSelector{}
	case RotationDatabase:
		selector = databaseBotSelector{queries: queries}
	default:
		return nil, fmt.Errorf("%w: unsupported bot rotation backend %q", ErrUploadRunnerConfiguration, mode)
	}
	return &UploadAwareRunner{
		queries: queries, selector: selector, cipher: cipher, factory: factory, fallback: fallback,
		downloadBots: downloadBots, flooded: factory.DownloadBusy, paced: factory.PacesDownloads(), uploadFlooded: factory.UploadFlooded, lookupFlooded: factory.LookupFlooded,
	}, nil
}

func (r *UploadAwareRunner) Run(ctx context.Context, userID int64, operation telegramstore.Operation, fn func(context.Context, *tg.Client) error) error {
	return r.run(ctx, userID, operation, 1, fn)
}

func (r *UploadAwareRunner) RunPooled(ctx context.Context, userID int64, operation telegramstore.Operation, connections int, fn func(context.Context, *tg.Client) error) error {
	return r.run(ctx, userID, operation, connections, fn)
}

func (r *UploadAwareRunner) run(ctx context.Context, userID int64, operation telegramstore.Operation, connections int, fn func(context.Context, *tg.Client) error) error {
	if fn == nil {
		return ErrUploadRunnerConfiguration
	}
	since := time.Now()
	var failed []int64
	var failure error
	for {
		bot, others, err := r.acquireBot(ctx, userID, operation, connections, failed...)
		if err == nil && bot == nil && operation == telegramstore.OperationUpload && errors.Is(failure, errBotUnreachable) {
			// The other bots are gone meanwhile: wait for the network on one of those that failed.
			bot, _, err = r.acquireBot(ctx, userID, operation, connections)
		}
		if err != nil {
			return err
		}
		if bot == nil && failure != nil {
			return failure
		}
		if bot == nil {
			return r.runFallback(ctx, userID, operation, connections, fn)
		}
		more := others && telegramstore.MayTryAnotherAccount(len(failed)+1, since)
		started, err := r.runAcquired(ctx, userID, operation, bot, connections, more, fn)
		// Going on to the next bot is safe only while fn has not run.
		if started {
			return err
		}
		if errors.Is(err, telegramstore.ErrAccountRevoked) { // it is disabled now
			continue
		}
		if !more || ctx.Err() != nil {
			return err
		}
		failed, failure = append(failed, bot.BotID), err
	}
}

func (r *UploadAwareRunner) runAcquired(ctx context.Context, userID int64, operation telegramstore.Operation, bot *sqlcgen.Bot, connections int, failFast bool, fn func(context.Context, *tg.Client) error) (bool, error) {
	defer r.load.release(bot.BotID, connections)
	started, err := r.runOnBotRecorded(ctx, userID, operation, bot, connections, failFast, fn)
	if err != nil {
		return started, err
	}
	if operation == telegramstore.OperationUpload {
		_, _ = r.queries.MarkBotUploadSuccess(ctx, sqlcgen.MarkBotUploadSuccessParams{UserID: userID, BotID: bot.BotID})
	}
	return true, nil
}

// runOnBotRecorded runs fn on bot, records any failure against the bot, and
// reports whether fn started. With failFast another bot is free, so a failure that
// may be the network's is not recorded: it would back off one healthy bot after the other.
func (r *UploadAwareRunner) runOnBotRecorded(ctx context.Context, userID int64, operation telegramstore.Operation, bot *sqlcgen.Bot, connections int, failFast bool, fn func(context.Context, *tg.Client) error) (bool, error) {
	started := false
	var fnErr error
	err := r.runOnBot(ctx, userID, operation, bot, connections, failFast, func(runCtx context.Context, api *tg.Client) error {
		started = true
		fnErr = fn(runCtx, api)
		return fnErr
	})
	if err != nil {
		// err may also carry the cancellation of ctx, so the bot's own error decides who failed.
		canceled := canceledByCaller(ctx, err)
		if fnErr != nil {
			canceled = canceledByCaller(ctx, fnErr)
		}
		if !failFast || !errors.Is(err, errMaybeNetwork) {
			err = r.recordBotFailure(ctx, userID, operation, bot.BotID, started, canceled, err)
		}
		err = fmt.Errorf("%s with bot %d: %w", operation, bot.BotID, err)
	}
	return started, err
}

// canceledByCaller reports that err only says that the caller cancelled ctx.
func canceledByCaller(ctx context.Context, err error) bool {
	return errors.Is(ctx.Err(), context.Canceled) && (errors.Is(err, context.Canceled) || errors.Is(err, context.Cause(ctx)))
}

// recordBotFailure disables a bot whose sign-in Telegram rejected for good and returns err
// wrapped with telegramstore.ErrAccountRevoked. Other failures that point at
// the bot back it off briefly, since they may succeed on a later attempt:
// every upload failure except a cancellation by the caller or a content that could not be read, and download
// failures where the bot could not connect or authenticate. Downloads that fail once fn runs usually fail on any bot
// (expired file reference, deleted message), and a done ctx means the caller
// gave up, so neither says anything about the bot unless a connection attempt
// had already failed.
func (r *UploadAwareRunner) recordBotFailure(ctx context.Context, userID int64, operation telegramstore.Operation, botID int64, started, canceled bool, err error) error {
	_, signIn := errors.AsType[*signInError](err)
	if tgerr.Is(err, revokedBotTokenErrors...) || signIn && bots.TokenRejected(err) {
		disabled, disableErr := r.queries.MarkBotTokenRevoked(ctx, sqlcgen.MarkBotTokenRevokedParams{
			UserID: userID, BotID: botID, LastError: bots.RejectedError(err),
		})
		if disableErr != nil {
			return errors.Join(err, fmt.Errorf("disable revoked bot: %w", disableErr))
		}
		if disabled > 0 {
			bots.LogDisabled(ctx, userID, botID, err)
		}
		return fmt.Errorf("%w: %w", telegramstore.ErrAccountRevoked, err)
	}
	if operation == telegramstore.OperationUpload && !canceled && !errors.Is(err, telegramstore.ErrUploadSource) ||
		operation == telegramstore.OperationDownload && !started && (ctx.Err() == nil || errors.Is(err, errBotUnreachable)) {
		_, _ = r.queries.MarkBotFailure(context.WithoutCancel(ctx), sqlcgen.MarkBotFailureParams{
			UserID: userID, BotID: botID, LastError: err.Error(),
		})
	}
	return err
}

// LeaseAccount reserves connections of active load on the bot that should serve
// the next unit of work, chosen like Run. Without an eligible bot the lease
// targets the fallback runner (the user's own account) and reserves nothing.
// With used accounts it leases only a further bot that may send upload.getFile
// now, or returns telegramstore.ErrNoFurtherAccount.
func (r *UploadAwareRunner) LeaseAccount(ctx context.Context, userID int64, operation telegramstore.Operation, connections int, used ...int64) (telegramstore.AccountLease, error) {
	bot, _, err := r.acquireBot(ctx, userID, operation, connections, used...)
	if err != nil {
		return nil, err
	}
	if bot == nil && len(used) > 0 {
		return nil, telegramstore.ErrNoFurtherAccount
	}
	if bot == nil {
		return &fallbackLease{runner: r, userID: userID, operation: operation}, nil
	}
	return &botLease{runner: r, userID: userID, operation: operation, bot: bot, connections: connections}, nil
}

// acquireBot reserves connections on the least-loaded eligible bot. It returns
// nil when the operation must use the fallback runner. It prefers bots
// that need not wait before the requests of the operation. Used accounts are not
// eligible, and for a download then neither are the waiting bots. others reports
// that further bots were eligible.
func (r *UploadAwareRunner) acquireBot(ctx context.Context, userID int64, operation telegramstore.Operation, connections int, used ...int64) (bot *sqlcgen.Bot, others bool, err error) {
	if r == nil || r.queries == nil || r.selector == nil || r.cipher == nil || r.factory == nil || r.fallback == nil || userID <= 0 || connections < 1 {
		return nil, false, ErrUploadRunnerConfiguration
	}
	var bots []*sqlcgen.Bot
	switch operation {
	case telegramstore.OperationUpload:
		bots, err = r.listUploadBots(ctx, userID)
	case telegramstore.OperationDownload:
		if telegramstore.IsAttachmentDownload(ctx) {
			bots, err = r.listUploadBots(ctx, userID)
		} else if r.downloadBots == 0 {
			return nil, false, nil
		} else {
			bots, err = r.listDownloadBots(ctx, userID)
		}
	default:
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("list %s bots: %w", operation, err)
	}
	bots = slices.DeleteFunc(bots, func(bot *sqlcgen.Bot) bool {
		return slices.Contains(used, bot.BotID) || r.logins.waiting(userBot{userID, bot.BotID})
	})
	flooded := r.flooded
	if operation == telegramstore.OperationUpload {
		flooded = r.uploadFlooded
	}
	ready := slices.DeleteFunc(slices.Clone(bots), func(bot *sqlcgen.Bot) bool { return flooded(bot.BotID) })
	if knows := telegramstore.KnowsDocument(ctx); knows != nil && operation == telegramstore.OperationDownload {
		bots = r.withoutLookup(bots, ready, used, knows)
	} else if len(ready) > 0 || len(used) > 0 && operation == telegramstore.OperationDownload {
		bots = ready
	}
	if len(bots) == 0 {
		return nil, false, nil
	}
	selection, err := r.selector.Next(ctx, userID, operation)
	if err != nil {
		return nil, false, fmt.Errorf("select %s bot: %w", operation, err)
	}
	return r.load.acquire(bots, selection, connections, operation == telegramstore.OperationUpload), len(bots) > 1, nil
}

// withoutLookup narrows the bots for a download to those that know the document. A further bot
// joins them while all of them are busy, but not while Telegram limits lookups: that limit
// holds for all bots together and can last half a minute, a wait before upload.getFile a second or two.
func (r *UploadAwareRunner) withoutLookup(bots, ready []*sqlcgen.Bot, used []int64, knows func(int64) bool) []*sqlcgen.Bot {
	some := func(bots []*sqlcgen.Bot, wanted func(int64) bool) []*sqlcgen.Bot {
		return slices.DeleteFunc(slices.Clone(bots), func(bot *sqlcgen.Bot) bool { return !wanted(bot.BotID) })
	}
	waiting := len(some(bots, r.lookupFlooded))
	for _, botID := range used {
		if r.lookupFlooded(botID) {
			waiting++
		}
	}
	limited := waiting > 1 // a single bot can have a wait of its own
	known := some(ready, knows)
	if len(known) > 0 && (limited || r.paced || r.load.anyUnused(known)) {
		return known
	}
	if limited {
		if known := some(bots, knows); len(known) > 0 {
			return known
		}
		if slices.ContainsFunc(used, func(botID int64) bool { return knows(botID) && r.flooded(botID) }) {
			return nil
		}
	}
	if further := some(ready, func(botID int64) bool { return !knows(botID) && !r.lookupFlooded(botID) }); len(further) > 0 {
		return further
	}
	if len(known) > 0 || len(used) > 0 {
		return known
	}
	if len(ready) > 0 {
		return ready
	}
	return bots
}

// The listed bots have only what a sign-in needs: their IDs, token and session.
func (r *UploadAwareRunner) listUploadBots(ctx context.Context, userID int64) ([]*sqlcgen.Bot, error) {
	rows, err := r.queries.ListUploadEligibleBots(ctx, userID)
	bots := make([]*sqlcgen.Bot, len(rows))
	for i, row := range rows {
		bots[i] = &sqlcgen.Bot{BotID: row.BotID, UserID: row.UserID, TokenCiphertext: row.TokenCiphertext, Session: row.Session}
	}
	return bots, err
}

func (r *UploadAwareRunner) listDownloadBots(ctx context.Context, userID int64) ([]*sqlcgen.Bot, error) {
	rows, err := r.queries.ListDownloadEligibleBots(ctx, sqlcgen.ListDownloadEligibleBotsParams{UserID: userID, DownloadBots: int32(r.downloadBots)})
	bots := make([]*sqlcgen.Bot, len(rows))
	for i, row := range rows {
		bots[i] = &sqlcgen.Bot{BotID: row.BotID, UserID: row.UserID, TokenCiphertext: row.TokenCiphertext, Session: row.Session}
	}
	return bots, err
}

// runOnBot ends at the first failed connection attempt of a download, and with failFast also of an upload.
func (r *UploadAwareRunner) runOnBot(ctx context.Context, userID int64, operation telegramstore.Operation, bot *sqlcgen.Bot, connections int, failFast bool, fn func(context.Context, *tg.Client) error) error {
	if client := r.load.takeIdle(bot.BotID, userID, connections); client != nil || operation == telegramstore.OperationUpload && r.runBotFunc == nil {
		return r.runWarm(ctx, client, userID, operation, bot, connections, failFast, fn)
	}
	defer r.load.running(bot.BotID)()
	if r.runBotFunc != nil {
		return r.runBotFunc(ctx, userID, bot, connections, fn)
	}
	reads := operation == telegramstore.OperationDownload
	return r.runBot(ctx, userID, bot, connections, reads || failFast, reads, fn)
}

// runBot runs fn on a client logged in as bot. With failFast, the first failed
// connection attempt before the client is ready ends the call with
// errBotUnreachable. Otherwise gotd keeps reconnecting until ctx is done or the
// reconnect timeout (five minutes by default) passes, so callers that give up
// sooner would never learn that the bot is unreachable. With reads, lookups do
// not open a second connection.
//
// Telegram drops the login key of a bot after AUTH_KEY_DUPLICATED, and may refuse a
// dropped key as soon as a client connects: every client with the stored session
// would fail from then on, so the bot logs in once more by its token, with a new
// key, unless it has to wait before (see botLogins) or another client has done it.
func (r *UploadAwareRunner) runBot(ctx context.Context, userID int64, bot *sqlcgen.Bot, connections int, failFast, reads bool, fn func(context.Context, *tg.Client) error) error {
	storage := &botSessionStorage{
		queries: r.queries, cipher: r.cipher, userID: userID, botID: bot.BotID,
		stored: append([]byte(nil), bot.Session...),
	}
	login := &loginUse{bot: userBot{userID, bot.BotID}, since: time.Now()}
	started := false
	run := func() error {
		return r.runBotClient(ctx, bot, storage, login, connections, failFast, reads, func(runCtx context.Context, api *tg.Client) error {
			started = true
			return fn(runCtx, api)
		})
	}
	for loggedOut := false; ; loggedOut = true {
		err := run()
		if session := r.logins.newer(login, storage); session != nil && !started && (telegramstore.IsLoginLost(err) || errors.Is(err, errOtherLogin)) {
			storage.setSession(session)
			login.since = time.Now()
			continue
		}
		// A client at work can get the other refusals from a connection older than its login: the next client tells.
		lost := tgerr.Is(err, "AUTH_KEY_DUPLICATED") || !started && tgerr.Is(err, "AUTH_KEY_UNREGISTERED", "AUTH_KEY_INVALID", "SESSION_REVOKED", "SESSION_EXPIRED")
		if loggedOut || !lost || !telegramstore.IsLoginLost(err) {
			return err
		}
		if waitErr := r.mayLogIn(ctx, login, err); waitErr != nil {
			return waitErr
		}
		slog.LogAttrs(ctx, slog.LevelWarn, "telegram.bot_login_lost", append([]slog.Attr{
			slog.Int64("bot_id", bot.BotID), slog.Bool("in_use", started),
			slog.String("consequence", "the bot logs in again by its token"),
		}, logging.ErrorAttrs(err)...)...)
		if started {
			return err // the next run logs in: fn may have changed something already
		}
		storage.setSession(nil)
	}
}

// runBotClient runs one client of runBot. The client ends when Telegram answers on
// any of its connections that the login is lost: a warm client would otherwise go
// on, and fail every request.
func (r *UploadAwareRunner) runBotClient(ctx context.Context, bot *sqlcgen.Bot, storage *botSessionStorage, login *loginUse, connections int, failFast, reads bool, fn func(context.Context, *tg.Client) error) error {
	clientCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	endIfLost := func(err error) {
		if telegram.IsAuthLost(err) {
			cancel(err)
		}
	}
	var connected atomic.Bool
	main := newMainConnection(clientCtx, endIfLost)
	began := time.Now()
	suspect := r.refusals.suspect(bot.BotID)
	onConnectionState := func(state telegram.ConnectionState) {
		main.state(state)
		if state != telegram.ConnectionStateDisconnected || connected.Load() {
			return
		}
		cause := errMaybeNetwork
		if r.refusals.refused(bot.BotID); suspect {
			cause = errBotUnreachable
		}
		if failFast {
			cancel(cause)
		}
	}
	var signedIn atomic.Bool
	client, err := r.factory.NewForAccount(storage, bot.BotID, onConnectionState, func(event telegram.ConnDeadEvent) {
		// A connection opened ahead can be refused before a signed-out bot has logged in. The login check tells.
		if event.Kind == telegram.ConnKindPrimary || signedIn.Load() {
			endIfLost(event.Err)
		}
	})
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	err = telegramstore.RunClientOperation(clientCtx, client.Run, func(runCtx context.Context) error {
		connected.Store(true)
		r.refusals.connected(bot.BotID, began)
		api := client.API()
		if connections > 1 {
			pooled, closePool, err := r.factory.PooledAPI(client, bot.BotID, connections)
			if err != nil {
				return fmt.Errorf("create pooled API: %w", err)
			}
			defer closePool()
			api = pooled
			if reads && storage.HasSession() {
				telegramstore.OpenMediaConnections(api, connections) // while the login is checked
			}
		}
		status, err := client.Auth().Status(main.learn(runCtx))
		if err != nil {
			return fmt.Errorf("check authorization: %w", err)
		}
		if !status.Authorized {
			if err := r.logIn(runCtx, client, bot, storage, login); err != nil {
				return err
			}
		}
		signedIn.Store(true)
		return fn(telegramstore.WithClientID(runCtx, bot.BotID), tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			invoke := api.Invoker().Invoke
			switch input.(type) {
			case *tg.ChannelsGetChannelsRequest, *tg.ChannelsGetMessagesRequest:
				if reads {
					invoke = func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
						return main.lookup(ctx, client, api.Invoker(), input, output)
					}
				}
			}
			err := invoke(ctx, input, output)
			endIfLost(err)
			return err
		})))
	})
	// gotd returns nil when its context is cancelled, so check the cause.
	cause := context.Cause(clientCtx)
	if errors.Is(cause, errBotUnreachable) || err != nil && telegram.IsAuthLost(cause) {
		return cause
	}
	return err
}

// logIn logs the client in by the token of its bot, unless another client has done it.
// The next client may log in when it returns.
func (r *UploadAwareRunner) logIn(ctx context.Context, client *telegram.Client, bot *sqlcgen.Bot, storage *botSessionStorage, login *loginUse) error {
	release, err := r.logins.turn(ctx, login.bot)
	if err != nil {
		return err
	}
	defer release()
	if r.logins.newer(login, storage) != nil {
		return errOtherLogin
	}
	if err := r.mayLogIn(ctx, login, nil); err != nil {
		return err
	}
	token, err := r.cipher.Open("bot-token", bot.TokenCiphertext)
	if err != nil {
		return fmt.Errorf("decrypt token: %w", err)
	}
	if _, err := client.Auth().Bot(ctx, string(token)); err != nil {
		return fmt.Errorf("authenticate: %w", &signInError{err})
	}
	r.logins.loggedIn(login, len(bot.Session) > 0, storage)
	return nil
}

// mayLogIn returns an error while the bot must wait before its next login. cause is
// the answer of Telegram with which the login key was lost, if known.
func (r *UploadAwareRunner) mayLogIn(ctx context.Context, login *loginUse, cause error) error {
	wait, lasted, first := r.logins.lost(login)
	if wait <= 0 {
		return nil
	}
	err := fmt.Errorf("%w, the next one is in %s", errLoginWait, wait.Round(time.Second))
	if cause != nil {
		err = fmt.Errorf("%w: %w", err, cause)
	}
	if first {
		slog.LogAttrs(ctx, slog.LevelWarn, "telegram.bot_login_dropped_again", append([]slog.Attr{
			slog.Int64("bot_id", login.bot.botID), slog.Duration("login_lasted", lasted), slog.Duration("retry_in", wait),
			slog.String("consequence", "the bot is not used until then; the wait doubles each time, up to an hour"),
		}, logging.ErrorAttrs(err)...)...)
	}
	return err
}

func (r *UploadAwareRunner) runFallback(ctx context.Context, userID int64, operation telegramstore.Operation, connections int, fn func(context.Context, *tg.Client) error) error {
	if pooled, ok := r.fallback.(telegramstore.PooledRunner); ok && connections > 1 {
		return pooled.RunPooled(ctx, userID, operation, connections, fn)
	}
	return r.fallback.Run(ctx, userID, operation, fn)
}

// botLoad counts the Telegram connections of active work on each bot in this
// process: running calls and leased download sessions. Idle warm clients are
// not counted there, only in clients. Counts are keyed by bot ID, so a bot
// registered by several users is one load.
type botLoad struct {
	mu          sync.Mutex
	connections map[int64]int
	clients     map[int64]int
	idle        map[int64]*warmClient
}

// running counts a client of the bot until the returned function is called.
func (l *botLoad) running(botID int64) (ended func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.clients == nil {
		l.clients = make(map[int64]int)
	}
	l.clients[botID]++
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.clients[botID]--; l.clients[botID] == 0 {
			delete(l.clients, botID)
		}
	}
}

// acquire reserves connections on the least-loaded bot. The scan starts at the
// rotation offset, so equally loaded bots are chosen in round-robin order. With
// preferUnused, bots with a rested idle client come first, then those without a
// client: two clients of a bot open more sessions of one login key at a time.
func (l *botLoad) acquire(bots []*sqlcgen.Bot, rotation uint64, connections int, preferUnused bool) *sqlcgen.Bot {
	l.mu.Lock()
	defer l.mu.Unlock()
	if preferUnused {
		for _, preferred := range []func(botID int64) bool{
			func(botID int64) bool { return l.idle[botID] != nil && time.Since(l.idle[botID].idleSince) >= warmRest },
			func(botID int64) bool { return l.clients[botID] == 0 },
			func(botID int64) bool { return l.idle[botID] != nil },
		} {
			some := slices.DeleteFunc(slices.Clone(bots), func(bot *sqlcgen.Bot) bool {
				return l.connections[bot.BotID] > 0 || !preferred(bot.BotID)
			})
			if len(some) > 0 {
				bots = some
				break
			}
		}
	}
	if l.connections == nil {
		l.connections = make(map[int64]int)
	}
	start := int(rotation % uint64(len(bots)))
	best := bots[start]
	for offset := 1; offset < len(bots); offset++ {
		if bot := bots[(start+offset)%len(bots)]; l.connections[bot.BotID] < l.connections[best.BotID] {
			best = bot
		}
	}
	l.connections[best.BotID] += connections
	return best
}

func (l *botLoad) anyUnused(bots []*sqlcgen.Bot) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(bots, func(bot *sqlcgen.Bot) bool { return l.connections[bot.BotID] == 0 })
}

func (l *botLoad) release(botID int64, connections int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if remaining := l.connections[botID] - connections; remaining > 0 {
		l.connections[botID] = remaining
	} else {
		delete(l.connections, botID)
	}
}

type botLease struct {
	runner      *UploadAwareRunner
	userID      int64
	operation   telegramstore.Operation
	bot         *sqlcgen.Bot
	connections int
	release     sync.Once
}

func (l *botLease) AccountID() int64 { return l.bot.BotID }

func (l *botLease) RunPooled(ctx context.Context, connections int, fn func(context.Context, *tg.Client) error) error {
	_, err := l.runner.runOnBotRecorded(ctx, l.userID, l.operation, l.bot, connections, false, fn)
	return err
}

func (l *botLease) Release() {
	l.release.Do(func() { l.runner.load.release(l.bot.BotID, l.connections) })
}

type fallbackLease struct {
	runner    *UploadAwareRunner
	userID    int64
	operation telegramstore.Operation
}

func (l *fallbackLease) AccountID() int64 { return l.userID }

func (l *fallbackLease) RunPooled(ctx context.Context, connections int, fn func(context.Context, *tg.Client) error) error {
	return l.runner.runFallback(ctx, l.userID, l.operation, connections, fn)
}

func (l *fallbackLease) Release() {}

var _ telegramstore.Runner = (*UploadAwareRunner)(nil)
var _ telegramstore.PooledRunner = (*UploadAwareRunner)(nil)
var _ telegramstore.AccountLeaser = (*UploadAwareRunner)(nil)
