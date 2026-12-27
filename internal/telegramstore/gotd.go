package telegramstore

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/pool"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/message"
	"github.com/gotd/td/telegram/uploader"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/sync/singleflight"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
)

const (
	defaultUploadThreads = 4
	telegramUploadPart   = 512 * 1024
	telegramReadChunk    = 1024 * 1024
	telegramReadAlign    = 4 * 1024
	// telegramFirstRead holds the 64 KiB the HTTP handler waits for at an unaligned offset, and one
	// whole encrypted block. A power of two is valid with and without precise limits.
	telegramFirstRead           = 128 * 1024
	defaultTelegramReadBuffers  = 32
	defaultTelegramReadParallel = 4
	// Keep the worst-case retry budget below rclone's default 1m response-header timeout.
	defaultTelegramReadTimeout  = 20 * time.Second
	defaultTelegramReadAttempts = 2
	deleteBatchSize             = 100
	// Telegram gives each bot about 300 different messages in 30 seconds and then none until they are
	// over. A start of a film needs places at its begin and end and where the viewer was.
	messageBatchSize = 10
)

// Runner owns Telegram authentication, client lifetime, bot selection, retry,
// rate-limit, and flood-wait middleware. The callback is invoked only while the
// underlying gotd client is running.
type Runner interface {
	Run(ctx context.Context, userID int64, operation Operation, fn func(context.Context, *tg.Client) error) error
}

// BotProvider resolves the upload bots that must be members of newly created
// storage channels. Returning an empty list is valid for user-only deployments.
type BotProvider interface {
	ChannelBots(ctx context.Context, userID int64) ([]ChannelBot, error)
}

type ChannelBot struct {
	ID       int64
	Username string
}

const (
	errBotWithoutUsername = logging.Reason("bot_without_username")
	errBotUsernameTaken   = logging.Reason("username_of_another_account")
)

// refusedBotErrors are about the one bot that should become an admin. Every other answer to
// the owner's request can meet all bots, so it ends the attempt.
var refusedBotErrors = []string{
	"ADMINS_TOO_MUCH", "BOTS_TOO_MUCH", "BOT_GROUPS_BLOCKED", "INPUT_USER_DEACTIVATED",
	"USER_CHANNELS_TOO_MUCH", "USER_ID_INVALID", "USER_KICKED",
	"USERNAME_INVALID", "USERNAME_NOT_OCCUPIED",
}

type GotdStorage struct {
	runner               Runner
	botProvider          BotProvider
	downloadPool         *DownloadClientPool
	downloadReadBuffers  int
	downloadReadParallel int
	globalCache          cache.Cacher
	documents            *documentLookup
}

type GotdStorageOption func(*GotdStorage)

func WithBotProvider(provider BotProvider) GotdStorageOption {
	return func(storage *GotdStorage) { storage.botProvider = provider }
}

func WithDownloadClientPool(pool *DownloadClientPool) GotdStorageOption {
	return func(storage *GotdStorage) { storage.downloadPool = pool }
}

func WithDownloadReadBuffers(buffers int) GotdStorageOption {
	return func(storage *GotdStorage) {
		if buffers > 0 {
			storage.downloadReadBuffers = buffers
		}
	}
}

func WithDownloadReadParallel(parallel int) GotdStorageOption {
	return func(storage *GotdStorage) {
		if parallel > 0 {
			storage.downloadReadParallel = parallel
		}
	}
}

func NewGotdStorage(runner Runner, c cache.Cacher, options ...GotdStorageOption) *GotdStorage {
	storage := &GotdStorage{runner: runner, globalCache: c, documents: &documentLookup{cache: c}, downloadReadBuffers: defaultTelegramReadBuffers, downloadReadParallel: defaultTelegramReadParallel}
	for _, option := range options {
		if option != nil {
			option(storage)
		}
	}
	return storage
}

// uploadParts hides a flood wait that the middleware gave up on from the gotd
// uploader, which would sleep it and repeat without end.
type uploadParts struct{ api *tg.Client }

type uploadFloodError struct{ err error }

func (e *uploadFloodError) Error() string { return "Telegram flood wait" }

func hideUploadFlood(saved bool, err error) (bool, error) {
	if _, flood := tgerr.AsFloodWait(err); flood {
		return false, &uploadFloodError{err: err}
	}
	return saved, err
}

func (u uploadParts) UploadSaveFilePart(ctx context.Context, request *tg.UploadSaveFilePartRequest) (bool, error) {
	return hideUploadFlood(u.api.UploadSaveFilePart(ctx, request))
}

func (u uploadParts) UploadSaveBigFilePart(ctx context.Context, request *tg.UploadSaveBigFilePartRequest) (bool, error) {
	return hideUploadFlood(u.api.UploadSaveBigFilePart(ctx, request))
}

type uploadSource struct{ io.Reader }

func (s uploadSource) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p)
	if err != nil && err != io.EOF {
		err = fmt.Errorf("%w: %w", ErrUploadSource, err)
	}
	return n, err
}

// maxOutsideBots is how many bots that are not in the channel one upload passes over. The account of the user is next.
const maxOutsideBots = 4

func (s *GotdStorage) Upload(ctx context.Context, request UploadRequest) (StoredPart, error) {
	if s.runner == nil || request.UserID <= 0 || request.ChannelID == 0 || request.Reader == nil || request.Size < 0 || strings.TrimSpace(request.Name) == "" {
		return StoredPart{}, ErrInvalidRequest
	}
	threads := request.Threads
	if threads <= 0 {
		threads = defaultUploadThreads
	}

	var stored StoredPart
	outside := false // the bot is not in the channel; nothing was read or sent
	removed := false // the bot was in the channel at an earlier upload; the body is read
	upload := func(runCtx context.Context, api *tg.Client) error {
		clientID, known := ClientID(runCtx)
		bot := known && clientID != request.UserID
		channel, err := inputChannelCached(runCtx, api, request.ChannelID, s.globalCache)
		if err != nil {
			outside = bot && channelMissing(err)
			if !bot && channelMissing(err) {
				return &ChannelUnavailableError{UserID: request.UserID, ChannelID: request.ChannelID, Err: err}
			}
			return err
		}
		uploaded, err := uploader.NewUploader(uploadParts{api}).
			WithThreads(threads).
			WithPartSize(telegramUploadPart).
			Upload(runCtx, uploader.NewUpload(request.Name, uploadSource{request.Reader}, request.Size))
		if flood, ok := errors.AsType[*uploadFloodError](err); ok {
			err = flood.err
		}
		if err != nil {
			return fmt.Errorf("upload Telegram document bytes: %w", err)
		}

		document := message.UploadedDocument(uploaded).Filename(request.Name).ForceFile(true)
		response, err := message.NewSender(api).
			To(&tg.InputPeerChannel{ChannelID: channel.ChannelID, AccessHash: channel.AccessHash}).
			Media(runCtx, document)
		if err != nil {
			err = fmt.Errorf("publish Telegram document message: %w", err)
			missing := channelMissing(err)
			if missing && known && s.globalCache != nil {
				_ = s.globalCache.Delete(runCtx, channelKey(clientID, request.ChannelID))
			}
			removed = bot && missing
			if !bot && (missing || tgerr.Is(err, "CHAT_WRITE_FORBIDDEN", "CHAT_ADMIN_REQUIRED")) {
				return &ChannelUnavailableError{UserID: request.UserID, ChannelID: request.ChannelID, Err: err}
			}
			return err
		}
		messageID, documentSize, err := uploadedDestinationMessage(response, request.ChannelID)
		if err != nil {
			return err
		}
		stored = StoredPart{ChannelID: request.ChannelID, MessageID: messageID, Size: documentSize}
		if documentSize != request.Size {
			return fmt.Errorf("%w: got %d, want %d", ErrSizeMismatch, documentSize, request.Size)
		}
		return nil
	}
	err := s.runUpload(ctx, request.UserID, threads, upload)
	// The runner backs that bot off, so another one or the account of the user is next.
	for tried := 1; outside && tried <= maxOutsideBots && ctx.Err() == nil; tried++ {
		outside = false
		operation := OperationUpload
		if tried == maxOutsideBots {
			operation = OperationManage // always the account of the user
		}
		err = runWithConnections(ctx, s.runner, request.UserID, operation, threads, upload)
	}
	if removed && s.missingForAccount(ctx, request.UserID, request.ChannelID) {
		err = &ChannelUnavailableError{UserID: request.UserID, ChannelID: request.ChannelID, Err: err}
	}
	if err != nil {
		return stored, err
	}
	if stored.MessageID == 0 {
		if cause := context.Cause(ctx); cause != nil {
			return StoredPart{}, cause
		}
		return StoredPart{}, fmt.Errorf("Telegram upload ended without a stored document: %w", ErrClientUnavailable)
	}
	return stored, nil
}

// missingForAccount tells a channel that is gone from one that only a bot was removed from.
func (s *GotdStorage) missingForAccount(ctx context.Context, userID, channelID int64) bool {
	// The part has failed already, and the client sends it again only after the answer.
	ctx, cancel := context.WithTimeout(ctx, defaultTelegramReadTimeout)
	defer cancel()
	return channelMissing(s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		_, err := fullChannel(runCtx, api, channelID)
		return err
	}))
}

func (s *GotdStorage) runUpload(ctx context.Context, userID int64, threads int, fn func(context.Context, *tg.Client) error) error {
	return runWithConnections(ctx, s.runner, userID, OperationUpload, threads, fn)
}

func (s *GotdStorage) Metadata(ctx context.Context, request MetadataRequest) (StoredPart, error) {
	if s.runner == nil || request.UserID <= 0 || request.ChannelID == 0 || request.MessageID < 0 {
		return StoredPart{}, ErrInvalidRequest
	}
	var stored StoredPart
	err := s.runner.Run(ctx, request.UserID, OperationDownload, func(runCtx context.Context, api *tg.Client) error {
		document, err := s.documents.locate(runCtx, api, request.ChannelID, request.MessageID, nil)
		if err != nil {
			return err
		}
		stored = StoredPart{ChannelID: request.ChannelID, MessageID: request.MessageID, Size: document.Size}
		return nil
	})
	if err != nil {
		return StoredPart{}, err
	}
	return stored, nil
}

func (s *GotdStorage) BatchMetadata(ctx context.Context, userID, channelID int64, messageIDs []int64) (map[int64]int64, error) {
	if s.runner == nil || userID <= 0 || channelID == 0 || len(messageIDs) == 0 {
		return map[int64]int64{}, nil
	}
	var sizes map[int64]int64
	err := s.runner.Run(ctx, userID, OperationDownload, func(runCtx context.Context, api *tg.Client) error {
		var err error
		sizes, err = batchDocumentSizes(runCtx, api, channelID, messageIDs)
		return err
	})
	if err != nil {
		return nil, err
	}
	return sizes, nil
}

func (s *GotdStorage) OpenRange(ctx context.Context, request RangeRequest) (io.ReadCloser, error) {
	if s.runner == nil || request.UserID <= 0 || request.ChannelID == 0 || request.MessageID <= 0 || request.Offset < 0 || request.Length < -1 {
		return nil, ErrInvalidRequest
	}
	streamCtx, cancel := context.WithCancel(ctx)
	reader := newTelegramRangeReader(streamCtx, cancel, s.downloadReadBuffers, s.downloadReadParallel)
	go func() {
		err := runWithConnections(streamCtx, s.runner, request.UserID, OperationDownload, s.downloadReadParallel, func(runCtx context.Context, api *tg.Client) error {
			document, err := s.documents.locate(runCtx, api, request.ChannelID, request.MessageID, request.Siblings)
			if err != nil {
				return err
			}
			refresh := func(refreshCtx context.Context) (*tg.InputDocumentFileLocation, error) {
				refreshed, refreshErr := s.documents.refresh(refreshCtx, api, request, document.Location.ID)
				return refreshed.Location, refreshErr
			}
			source := newRangeSource(api, document, refresh)
			account, _ := ClientID(runCtx)
			source.slot.owner = account == request.UserID
			return fillRangeWithLocation(runCtx, request, reader, document, reader.fetchFrom(source))
		})
		reader.finish(err)
	}()
	return reader, nil
}

func fillRangeWithLocation(ctx context.Context, request RangeRequest, reader *telegramRangeReader, document cachedDocumentLocation, fetch rangeFetch) error {
	if request.Offset > document.Size {
		return io.EOF
	}
	remaining := request.Length
	if remaining < 0 || request.Offset+remaining > document.Size {
		remaining = document.Size - request.Offset
	}
	reader.dc, reader.message = document.DC, request.MessageID
	return reader.fillFrom(ctx, fetch, request.Offset, remaining)
}

type gotdDownloadSession struct {
	ctx                  context.Context
	cancel               context.CancelFunc
	ready                chan struct{}
	done                 chan struct{}
	api                  *tg.Client
	err                  error
	clientFn             func() (*tg.Client, error)
	closeFn              func() error
	close                sync.Once
	mu                   sync.Mutex
	downloadReadBuffers  int
	downloadReadParallel int
	clientID             int64
	accountID            int64           // of a pooled session
	userID               int64           // of a pooled session
	slot                 *floodGateSlot  // of a pooled session, shared by all sessions of the account
	accounts             *streamAccounts // nil when the session may use only its own account
	documents            *documentLookup
}

type cachedDocumentLocation struct {
	Location *tg.InputDocumentFileLocation `msgpack:"location"`
	Size     int64                         `msgpack:"size"`
	DC       int                           `msgpack:"dc"`
}

// locatedDocument is the answer for one message.
type locatedDocument struct {
	document cachedDocumentLocation
	err      error // ErrMessageNotFound or ErrDocumentNotFound
}

// documentLookup knows where the documents of messages are. Each account gets its own answer
// from Telegram, so answers are kept for each client.
type documentLookup struct {
	cache  cache.Cacher
	asking singleflight.Group
}

func documentKey(clientID, channelID, messageID int64) string {
	return cache.Key("telegram", "document", clientID, channelID, messageID)
}

// known reports whether the account can read the document without a lookup.
func (l *documentLookup) known(ctx context.Context, clientID, channelID, messageID int64) bool {
	var document cachedDocumentLocation
	return l.cache != nil && l.cache.Get(ctx, documentKey(clientID, channelID, messageID), &document) == nil
}

func (l *documentLookup) forget(ctx context.Context, clientID int64, request RangeRequest) {
	if l != nil && l.cache != nil {
		_ = l.cache.Delete(ctx, documentKey(clientID, request.ChannelID, request.MessageID))
	}
}

// locate also learns the places of the siblings, which the client most likely needs next.
func (l *documentLookup) locate(ctx context.Context, api *tg.Client, channelID, messageID int64, siblings []int64) (cachedDocumentLocation, error) {
	clientID, ok := ClientID(ctx)
	if l == nil || l.cache == nil || !ok {
		return documentLocation(ctx, api, channelID, messageID)
	}
	var document cachedDocumentLocation
	if err := l.cache.Get(ctx, documentKey(clientID, channelID, messageID), &document); err == nil || !errors.Is(err, cache.ErrNotFound) {
		return document, err
	}
	ids := messageBatch(messageID, siblings)
	var answer singleflight.Result
	select {
	case answer = <-l.asking.DoChan(cache.Key(clientID, channelID, ids, ctx.Value(impatientLookupKey{}) != nil), func() (any, error) {
		// Others may wait for the answer when the caller has gone.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultTelegramReadTimeout)
		defer cancel()
		return l.ask(ctx, api, clientID, channelID, ids)
	}):
	case <-ctx.Done():
		return cachedDocumentLocation{}, ctx.Err()
	}
	if answer.Err == nil {
		documents := answer.Val.(map[int64]locatedDocument)
		if _, ok := documents[messageID]; ok || len(ids) == 1 {
			return documentOf(documents, messageID)
		}
	} else if _, refused := tgerr.As(answer.Err); refused && !telegram.IsAuthLost(answer.Err) && (len(ids) == 1 || !tgerr.Is(answer.Err, "MSG_ID_INVALID")) {
		return cachedDocumentLocation{}, answer.Err
	}
	// The shared request had no answer in time or none for this message, or its client has lost the login.
	documents, err := l.ask(ctx, api, clientID, channelID, []int64{messageID})
	if err != nil {
		return cachedDocumentLocation{}, err
	}
	return documentOf(documents, messageID)
}

func (l *documentLookup) ask(ctx context.Context, api *tg.Client, clientID, channelID int64, ids []int64) (map[int64]locatedDocument, error) {
	documents := make(map[int64]locatedDocument, len(ids))
	for _, id := range ids {
		var document cachedDocumentLocation
		if l.cache.Get(ctx, documentKey(clientID, channelID, id), &document) != nil {
			break
		}
		documents[id] = locatedDocument{document: document}
	}
	if len(documents) == len(ids) {
		return documents, nil // another call got them after the caller looked
	}
	documents, err := documentLocations(ctx, api, channelID, ids, l.cache)
	if err != nil {
		return nil, err
	}
	for id, located := range documents {
		if located.err == nil {
			_ = l.cache.Set(ctx, documentKey(clientID, channelID, id), &located.document, 4*time.Hour)
		}
	}
	return documents, nil
}

// refresh refuses another document than documentID: its bytes do not belong to the stream
// that asks.
func (l *documentLookup) refresh(ctx context.Context, api *tg.Client, request RangeRequest, documentID int64) (cachedDocumentLocation, error) {
	clientID, ok := ClientID(ctx)
	if l != nil && l.cache != nil && ok {
		_ = l.cache.Delete(ctx, documentKey(clientID, request.ChannelID, request.MessageID))
	}
	refreshed, err := l.locate(ctx, api, request.ChannelID, request.MessageID, request.Siblings)
	if err == nil && refreshed.Location.ID != documentID {
		return cachedDocumentLocation{}, errDocumentReplaced
	}
	return refreshed, err
}

// messageBatch returns the messages to ask for in one request: messageID and the siblings
// around it. The groups are fixed, so that streams from different places ask for the same one.
func messageBatch(messageID int64, siblings []int64) []int64 {
	for batch := range slices.Chunk(siblings, messageBatchSize) {
		if slices.Contains(batch, messageID) {
			return batch
		}
	}
	return []int64{messageID}
}

func (s *GotdStorage) OpenDownloadSession(ctx context.Context, userID int64) (DownloadSession, error) {
	if s == nil || s.runner == nil || userID <= 0 {
		return nil, ErrInvalidRequest
	}
	if s.downloadPool != nil {
		return s.downloadPool.OpenDownloadSession(ctx, userID)
	}
	sessionCtx, cancel := context.WithCancel(ctx)
	session := &gotdDownloadSession{
		ctx: sessionCtx, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}),
		downloadReadBuffers:  s.downloadReadBuffers,
		downloadReadParallel: s.downloadReadParallel,
		documents:            s.documents,
	}
	go func() {
		err := runWithConnections(sessionCtx, s.runner, userID, OperationDownload, s.downloadReadParallel, func(runCtx context.Context, api *tg.Client) error {
			session.mu.Lock()
			session.api = api
			session.clientID, _ = ClientID(runCtx)
			session.mu.Unlock()
			close(session.ready)
			<-runCtx.Done()
			return runCtx.Err()
		})
		session.mu.Lock()
		session.err = err
		session.mu.Unlock()
		close(session.done)
	}()
	select {
	case <-session.ready:
		return session, nil
	case <-session.done:
		session.mu.Lock()
		err := session.err
		session.mu.Unlock()
		cancel()
		if err == nil {
			err = ErrClientUnavailable
		}
		return nil, err
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	}
}

func (s *gotdDownloadSession) Metadata(ctx context.Context, request MetadataRequest) (StoredPart, error) {
	api, err := s.client()
	if err != nil {
		return StoredPart{}, err
	}
	document, err := s.documentLocation(ctx, api, request.ChannelID, request.MessageID, nil)
	if err != nil {
		return StoredPart{}, err
	}
	return StoredPart{ChannelID: request.ChannelID, MessageID: request.MessageID, Size: document.Size}, nil
}

func (s *gotdDownloadSession) BatchMetadata(ctx context.Context, channelID int64, messageIDs []int64) (map[int64]int64, error) {
	if len(messageIDs) == 0 {
		return map[int64]int64{}, nil
	}
	api, err := s.client()
	if err != nil {
		return nil, err
	}
	ctx = WithClientID(ctx, s.clientID)
	sizes, err := batchDocumentSizes(ctx, api, channelID, messageIDs)
	if err != nil {
		return nil, err
	}
	return sizes, nil
}

func (s *gotdDownloadSession) OpenRange(ctx context.Context, request RangeRequest) (io.ReadCloser, error) {
	api, err := s.client()
	// Further accounts can go on without the first one.
	if err != nil && (s.accounts == nil || s.accounts.startsWith(s)) {
		return nil, err
	}
	streamCtx, cancel := context.WithCancel(ctx)
	reader := newTelegramRangeReader(streamCtx, cancel, s.downloadReadBuffers, s.downloadReadParallel)
	go func() {
		if s.accounts != nil {
			reader.finish(s.accounts.fillRange(streamCtx, request, reader))
			return
		}
		document, locationErr := s.documentLocation(streamCtx, api, request.ChannelID, request.MessageID, request.Siblings)
		if locationErr != nil {
			reader.finish(locationErr)
			return
		}
		reader.finish(fillRangeWithLocation(streamCtx, request, reader, document, reader.fetchFrom(s.rangeSource(api, request, document))))
	}()
	return reader, nil
}

func (s *gotdDownloadSession) rangeSource(api *tg.Client, request RangeRequest, document cachedDocumentLocation) *rangeSource {
	source := newRangeSource(api, document, func(ctx context.Context) (*tg.InputDocumentFileLocation, error) {
		refreshed, err := s.documents.refresh(WithClientID(ctx, s.clientID), api, request, document.Location.ID)
		return refreshed.Location, err
	})
	source.slot.owner = s.byOwner()
	if s.slot != nil {
		source.slot.session = s.slot
		source.slot.gate.Store(s.slot.gate.Load())
	}
	return source
}

func (s *gotdDownloadSession) Accounts() []int64 {
	if s.accounts != nil {
		s.accounts.mu.Lock()
		defer s.accounts.mu.Unlock()
		return slices.Clone(s.accounts.used)
	}
	if s.accountID == 0 {
		return nil
	}
	return []int64{s.accountID}
}

func (s *gotdDownloadSession) byOwner() bool { return s.accountID != 0 && s.accountID == s.userID }

func (s *gotdDownloadSession) documentLocation(ctx context.Context, api *tg.Client, channelID, messageID int64, siblings []int64) (cachedDocumentLocation, error) {
	return s.documents.locate(WithClientID(ctx, s.clientID), api, channelID, messageID, siblings)
}

func (s *gotdDownloadSession) client() (*tg.Client, error) {
	if s.clientFn != nil {
		return s.clientFn()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.api == nil {
		if s.err != nil {
			return nil, s.err
		}
		return nil, ErrClientUnavailable
	}
	return s.api, nil
}

func (s *gotdDownloadSession) Close() error {
	var err error
	s.close.Do(func() {
		if s.accounts != nil {
			s.accounts.close()
		}
		if s.closeFn != nil {
			err = s.closeFn()
			return
		}
		s.cancel()
		<-s.done
	})
	return err
}

// preciseRejected is process-wide: Telegram applies the upload.getFile limits to every account alike.
var preciseRejected atomic.Bool

type telegramRangeReader struct {
	ctx        context.Context
	cancel     context.CancelFunc
	buffers    chan *telegramRangeBuffer
	done       chan struct{}
	cur        *telegramRangeBuffer
	readErr    error
	finishOnce sync.Once
	closeOnce  sync.Once
	mu         sync.Mutex
	parallel   int
	timeout    time.Duration
	attempts   int
	dc         int
	message    int64
	slowLogged atomic.Bool // one chunk of the range stands for the others
}

type telegramRangeBuffer struct {
	buf []byte
	off int
}

type telegramReadPlan struct {
	offset int64
	limit  int
	skip   int
	length int
}

func newTelegramRangeReader(ctx context.Context, cancel context.CancelFunc, buffers, parallel int) *telegramRangeReader {
	if buffers <= 0 {
		buffers = defaultTelegramReadBuffers
	}
	if parallel <= 0 {
		parallel = defaultTelegramReadParallel
	}
	return &telegramRangeReader{
		ctx: ctx, cancel: cancel, parallel: parallel,
		timeout: defaultTelegramReadTimeout, attempts: defaultTelegramReadAttempts,
		buffers: make(chan *telegramRangeBuffer, buffers), done: make(chan struct{}),
	}
}

func (r *telegramRangeReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.cur == nil || r.cur.empty() {
		var buf *telegramRangeBuffer
		var ok bool
		// Buffered bytes win over a done context.
		select {
		case buf, ok = <-r.buffers:
		default:
			select {
			case buf, ok = <-r.buffers:
			case <-r.ctx.Done():
				return 0, r.ctx.Err()
			}
		}
		if !ok {
			return 0, r.endErr()
		}
		r.cur = buf
	}
	n := copy(p, r.cur.remaining())
	r.cur.off += n
	return n, nil
}

// endErr is EOF only for a complete fill. Once this reader's context is done it is that context's
// error; a cancel from the Telegram session while the reader is alive is a truncated range.
func (r *telegramRangeReader) endErr() error {
	r.mu.Lock()
	err := r.readErr
	r.mu.Unlock()
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	switch {
	case err == nil:
		return io.EOF
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("telegram session closed: %w", io.ErrUnexpectedEOF)
	default:
		return err
	}
}

func (r *telegramRangeReader) Close() error {
	r.closeOnce.Do(func() { r.cancel() })
	select {
	case <-r.done:
	case <-r.ctx.Done():
	}
	return nil
}

func (r *telegramRangeReader) finish(err error) {
	r.finishOnce.Do(func() {
		r.mu.Lock()
		r.readErr = err
		r.mu.Unlock()
		close(r.buffers)
		close(r.done)
	})
}

// rangeFetch returns the wanted bytes of one planned request.
type rangeFetch func(context.Context, telegramReadPlan) ([]byte, error)

func (r *telegramRangeReader) fill(ctx context.Context, api *tg.Client, location *tg.InputDocumentFileLocation, offset, remaining int64, refresh func(context.Context) (*tg.InputDocumentFileLocation, error)) error {
	return r.fillFrom(ctx, r.fetchFrom(newRangeSource(api, cachedDocumentLocation{Location: location}, refresh)), offset, remaining)
}

func (r *telegramRangeReader) fetchFrom(source *rangeSource) rangeFetch {
	return func(ctx context.Context, plan telegramReadPlan) ([]byte, error) {
		return source.fetch(ctx, r, plan, nil)
	}
}

func (r *telegramRangeReader) fillFrom(ctx context.Context, fetch rangeFetch, offset, remaining int64) error {
	type readResult struct {
		seq     int64
		payload []byte
		err     error
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	completed := make(chan readResult, r.parallel)

	// fetchChunk repeats a chunk rejected for its precise limit with power-of-two limits.
	fetchChunk := func(ctx context.Context, plan telegramReadPlan) ([]byte, error) {
		payload, err := fetch(ctx, plan)
		if !tgerr.Is(err, "LIMIT_INVALID", "OFFSET_INVALID") {
			return payload, err
		}
		start, remaining := plan.offset+int64(plan.skip), int64(plan.length)
		part := planTelegramRead(start, remaining, false)
		if part == plan {
			return nil, err
		}
		payload = make([]byte, 0, plan.length)
		for {
			bytes, err := fetch(ctx, part)
			if err != nil {
				return nil, err
			}
			// Only now is it known that the limit was the reason for the rejection.
			if preciseRejected.CompareAndSwap(false, true) {
				metrics.AddTelegramPreciseLimitRejected()
				slog.WarnContext(ctx, "telegram.precise_limit_rejected", "dc", r.dc, "limit", plan.limit)
			}
			payload = append(payload, bytes...)
			start += int64(len(bytes))
			remaining -= int64(len(bytes))
			if remaining == 0 {
				return payload, nil
			}
			part = planTelegramRead(start, remaining, false)
		}
	}

	plans := planTelegramStart(offset, remaining, !preciseRejected.Load())
	nextOffset, nextRemaining := offset, remaining
	var nextSeq int64
	var emitSeq int64
	active := 0
	awaited := make(map[int64]chan struct{}, r.parallel) // of the chunks behind the next one
	launchNext := func() bool {
		if nextRemaining <= 0 || nextSeq-emitSeq >= int64(r.parallel) {
			return false
		}
		if len(plans) == 0 {
			plans = planTelegramReads(nextOffset, nextRemaining, 1)
		}
		plan := plans[0]
		plans = plans[1:]
		seq := nextSeq
		nextSeq++
		nextOffset += int64(plan.length)
		nextRemaining -= int64(plan.length)
		active++
		next := make(chan struct{})
		if seq == emitSeq {
			close(next)
		} else {
			awaited[seq] = next
		}
		go func() {
			ctx, tries := noteTries(fetchCtx, next)
			payload, err := fetchChunk(ctx, plan)
			if tries.waited() >= slowChunk && r.slowLogged.CompareAndSwap(false, true) {
				tries.log(ctx, r.message, plan, err)
			}
			result := readResult{seq: seq, payload: payload, err: err}
			select {
			case completed <- result:
			case <-fetchCtx.Done():
			}
		}()
		return true
	}

	for active < r.parallel && launchNext() {
	}

	ready := make(map[int64][]byte, r.parallel)
	for active > 0 {
		var result readResult
		select {
		case result = <-completed:
			active--
		case <-ctx.Done():
			return ctx.Err()
		}
		if result.err != nil {
			return result.err
		}
		ready[result.seq] = result.payload

		for {
			payload, ok := ready[emitSeq]
			if !ok {
				break
			}
			select {
			case r.buffers <- &telegramRangeBuffer{buf: payload}:
				delete(ready, emitSeq)
				emitSeq++
				if next, ok := awaited[emitSeq]; ok {
					close(next)
					delete(awaited, emitSeq)
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		for active < r.parallel && launchNext() {
		}
	}
	return nil
}

// planTelegramStart plans the first request of a stream small, so its first bytes do not wait for
// a large answer, and a second one for the rest of what planTelegramRead would ask for.
// A stream from a later block is one of the parallel ranges of a client that reads on, and nobody
// waits for its first bytes.
func planTelegramStart(offset, remaining int64, precise bool) []telegramReadPlan {
	full := planTelegramRead(offset, remaining, precise)
	if full.limit <= telegramFirstRead || offset > 0 && offset%telegramReadChunk == 0 {
		return []telegramReadPlan{full}
	}
	first := telegramReadPlan{offset: full.offset, limit: telegramFirstRead, skip: full.skip, length: telegramFirstRead - full.skip}
	rest := full
	if precise {
		rest.offset += telegramFirstRead
		rest.limit -= telegramFirstRead
		rest.skip = 0
	} else {
		// The rest of a power of two needs several requests; asking for the first bytes again needs one.
		rest.skip = telegramFirstRead
	}
	rest.length -= first.length
	return []telegramReadPlan{first, rest}
}

func planTelegramReads(offset, remaining int64, count int) []telegramReadPlan {
	precise := !preciseRejected.Load()
	plans := make([]telegramReadPlan, 0, count)
	for remaining > 0 && len(plans) < count {
		plan := planTelegramRead(offset, remaining, precise)
		plans = append(plans, plan)
		offset += int64(plan.length)
		remaining -= int64(plan.length)
	}
	return plans
}

// planTelegramRead keeps a request within one 1 MiB block, as upload.getFile requires. A precise
// limit is any multiple of 4 KiB; otherwise it is a power of two, which Telegram accepts either way.
func planTelegramRead(offset, remaining int64, precise bool) telegramReadPlan {
	requestOffset := offset / telegramReadAlign * telegramReadAlign
	skip := int(offset - requestOffset)
	boundaryRemaining := telegramReadChunk - int(requestOffset%telegramReadChunk)
	pages := (int64(skip) + remaining + telegramReadAlign - 1) / telegramReadAlign
	limit := int(min(int64(boundaryRemaining), pages*telegramReadAlign))
	if !precise {
		power := telegramReadAlign
		for power < limit && power*2 <= boundaryRemaining {
			power *= 2
		}
		limit = power
	}
	return telegramReadPlan{
		offset: requestOffset, limit: limit, skip: skip, length: int(min(remaining, int64(limit-skip))),
	}
}

func (b *telegramRangeBuffer) empty() bool {
	return b == nil || len(b.buf)-b.off <= 0
}

func (b *telegramRangeBuffer) remaining() []byte {
	return b.buf[b.off:]
}

func (s *GotdStorage) CopyPart(ctx context.Context, userID, sourceChannelID, sourceMessageID, destinationChannelID int64) (StoredPart, error) {
	if s.runner == nil || userID <= 0 || sourceChannelID == 0 || sourceMessageID <= 0 || destinationChannelID == 0 {
		return StoredPart{}, ErrInvalidRequest
	}
	var copied StoredPart
	err := s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		source, err := documentLocationCached(runCtx, api, sourceChannelID, sourceMessageID, s.globalCache)
		if err != nil {
			return err
		}
		destination, err := inputChannelCached(runCtx, api, destinationChannelID, s.globalCache)
		if err != nil {
			return err
		}
		var randomBytes [8]byte
		if _, err := cryptorand.Read(randomBytes[:]); err != nil {
			return fmt.Errorf("generate Telegram copy random id: %w", err)
		}
		response, err := api.MessagesSendMedia(runCtx, &tg.MessagesSendMediaRequest{
			Silent:   true,
			Peer:     &tg.InputPeerChannel{ChannelID: destination.ChannelID, AccessHash: destination.AccessHash},
			Media:    &tg.InputMediaDocument{ID: &tg.InputDocument{ID: source.Location.ID, AccessHash: source.Location.AccessHash, FileReference: source.Location.FileReference}},
			RandomID: int64(binary.BigEndian.Uint64(randomBytes[:])),
		})
		if err != nil {
			return fmt.Errorf("copy Telegram document: %w", err)
		}
		messageID, copiedSize, err := uploadedDestinationMessage(response, destinationChannelID)
		if err != nil {
			return err
		}
		if destinationChannelID == sourceChannelID && messageID == sourceMessageID {
			return ErrInvalidRequest
		}
		copied = StoredPart{ChannelID: destinationChannelID, MessageID: messageID, Size: copiedSize}
		if copiedSize != source.Size {
			return fmt.Errorf("%w: copied %d, source %d", ErrSizeMismatch, copiedSize, source.Size)
		}
		return nil
	})
	if err != nil {
		return copied, err
	}
	return copied, nil
}

func (s *GotdStorage) DeleteMessages(ctx context.Context, userID, channelID int64, messageIDs []int64) error {
	if s.runner == nil || userID <= 0 || channelID == 0 {
		return ErrInvalidRequest
	}
	if len(messageIDs) == 0 {
		return nil
	}
	unique := make([]int64, 0, len(messageIDs))
	seen := make(map[int64]struct{}, len(messageIDs))
	for _, id := range messageIDs {
		if id <= 0 || id > math.MaxInt32 {
			return ErrInvalidRequest
		}
		if _, exists := seen[id]; !exists {
			seen[id] = struct{}{}
			unique = append(unique, id)
		}
	}
	remaining := unique
	var deleted, refused []int64
	var refusal error
	err := s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		channel, err := inputChannelCached(runCtx, api, channelID, s.globalCache)
		if err != nil {
			return err
		}
		for len(remaining) > 0 {
			if err := runCtx.Err(); err != nil {
				return err
			}
			block := remaining[:min(deleteBatchSize, len(remaining))]
			ids := make([]int, len(block))
			for i, id := range block {
				ids[i] = int(id)
			}
			_, err := api.ChannelsDeleteMessages(runCtx, &tg.ChannelsDeleteMessagesRequest{Channel: channel, ID: ids})
			if err == nil {
				deleted = append(deleted, block...)
				remaining = remaining[len(block):]
				continue
			}
			err = fmt.Errorf("delete Telegram messages: %w", err)
			if deletionUndecided(runCtx, err) {
				return err
			}
			refused = append(refused, block...)
			remaining = remaining[len(block):]
			if _, answered := tgerr.As(err); !answered {
				return err
			}
			// Telegram refused this block, which says nothing about the next one.
			if refusal == nil {
				refusal = err
			}
		}
		return nil
	})
	if err != nil && len(remaining) == len(unique) && !deletionUndecided(ctx, err) && ChannelRefused(err) {
		refused = remaining
	}
	if err = errors.Join(refusal, err); err != nil {
		return &lifecycle.DeleteError{Deleted: deleted, Refused: refused, Err: err}
	}
	return nil
}

// ChannelRefused tells an answer of Telegram about the channel from a failure that kept the
// deletion from being sent: no session, no connection or a fault at Telegram.
func ChannelRefused(err error) bool {
	answer, answered := tgerr.As(err)
	return errors.Is(err, ErrInvalidChannel) || answered && answer.Code >= 400 && answer.Code < 500
}

// deletionUndecided reports a delete that ended without an answer about the messages:
// a flood wait, a timeout here or at Telegram, a client that is being closed, or a session
// that is not authorized (401) or was dropped, for which Telegram runs no request. Other
// 406 answers are about the channel.
func deletionUndecided(ctx context.Context, err error) bool {
	_, flood := tgerr.AsFloodWait(err)
	return flood || ctx.Err() != nil || tgerr.IsCode(err, -503, 401) || tgerr.Is(err, "AUTH_KEY_DUPLICATED") ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, rpc.ErrEngineClosed) || errors.Is(err, pool.ErrConnDead)
}

// emptyHistoryProbes is how many pages below an empty one are asked for before a channel counts as ended.
const emptyHistoryProbes = 5

func (s *GotdStorage) ListDocumentMessages(ctx context.Context, request ListDocumentMessagesRequest) (DocumentMessagePage, error) {
	if s.runner == nil || request.UserID <= 0 || request.ChannelID == 0 || request.BeforeID < 0 || request.Limit <= 0 || request.Limit > 100 {
		return DocumentMessagePage{}, ErrInvalidRequest
	}
	var page DocumentMessagePage
	err := s.runner.Run(ctx, request.UserID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		channel, err := inputChannelCached(runCtx, api, request.ChannelID, s.globalCache)
		if err != nil {
			return err
		}
		var messages []tg.MessageClass
		// Telegram may leave out a whole page of messages. Below it there can be others, if the ID is not
		// used up. At the newest page no ID is known, so there the messages are counted.
		for skipped := 0; ; {
			history := &tg.MessagesGetHistoryRequest{
				Peer:     &tg.InputPeerChannel{ChannelID: channel.ChannelID, AccessHash: channel.AccessHash},
				OffsetID: int(request.BeforeID) - skipped, Limit: request.Limit,
			}
			if request.BeforeID == 0 {
				history.OffsetID, history.AddOffset = 0, skipped
			}
			result, err := api.MessagesGetHistory(runCtx, history)
			if err != nil {
				return fmt.Errorf("list Telegram channel history: %w", err)
			}
			modified, ok := result.AsModified()
			if !ok {
				return errors.New("list Telegram channel history: unexpected unmodified response")
			}
			messages = modified.GetMessages()
			left := int(request.BeforeID) - 1
			if counted, ok := modified.(interface{ GetCount() int }); ok && request.BeforeID == 0 {
				left = counted.GetCount()
			}
			skipped += request.Limit
			if len(messages) > 0 || skipped >= left || skipped > emptyHistoryProbes*request.Limit {
				break
			}
		}
		for _, item := range messages {
			if id := int64(item.GetID()); page.BeforeID == 0 || id < page.BeforeID {
				page.BeforeID = id
			}
			message, ok := item.(*tg.Message)
			if ok {
				_, ok = message.Media.(*tg.MessageMediaDocument)
			}
			if !ok {
				_, empty := item.(*tg.MessageEmpty)
				page.Other = page.Other || !empty
				continue
			}
			_, exists := messageDocument(message)
			page.Messages = append(page.Messages, DocumentMessage{ID: int64(message.ID), CreatedAt: time.Unix(int64(message.Date), 0).UTC(), Empty: !exists})
		}
		// A page may be short in the middle: Telegram leaves out messages it does not show. No ID is below 1.
		page.Exhausted = len(messages) == 0 || page.BeforeID == 1
		if len(messages) > 0 && page.BeforeID == 0 {
			return errors.New("list Telegram channel history: page has no usable message ID")
		}
		return nil
	})
	if err != nil {
		return DocumentMessagePage{}, err
	}
	return page, nil
}

func (s *GotdStorage) DocumentsExist(ctx context.Context, userID, channelID int64, messageIDs []int64) (map[int64]bool, error) {
	if s.runner == nil || userID <= 0 || channelID == 0 {
		return nil, ErrInvalidRequest
	}
	exist := make(map[int64]bool, len(messageIDs))
	err := s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		channel, err := inputChannelCached(runCtx, api, channelID, s.globalCache)
		if err != nil {
			return err
		}
		for block := range slices.Chunk(messageIDs, 100) {
			ids := make([]tg.InputMessageClass, 0, len(block))
			for _, id := range block {
				if id <= 0 || id > math.MaxInt32 {
					exist[id] = false // Telegram has no such ID; the cast below would name another message
					continue
				}
				ids = append(ids, &tg.InputMessageID{ID: int(id)})
			}
			if len(ids) == 0 {
				continue
			}
			response, err := api.ChannelsGetMessages(runCtx, &tg.ChannelsGetMessagesRequest{Channel: channel, ID: ids})
			if err != nil {
				return fmt.Errorf("get Telegram messages: %w", err)
			}
			modified, ok := response.AsModified()
			if !ok {
				return errors.New("get Telegram messages: unexpected unmodified response")
			}
			for _, item := range modified.GetMessages() {
				id := int64(item.GetID())
				if !slices.Contains(block, id) {
					continue
				}
				message, ok := item.(*tg.Message)
				if ok {
					if peer, ok := message.PeerID.(*tg.PeerChannel); ok && peer.ChannelID != channelID {
						continue
					}
					_, ok = messageDocument(message)
				}
				exist[id] = ok
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return exist, nil
}

func (s *GotdStorage) CreateChannel(ctx context.Context, userID int64, name string) (Channel, error) {
	if s.runner == nil || userID <= 0 || strings.TrimSpace(name) == "" {
		return Channel{}, ErrInvalidRequest
	}
	var created Channel
	err := s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		response, err := api.ChannelsCreateChannel(runCtx, &tg.ChannelsCreateChannelRequest{
			Title:     strings.TrimSpace(name),
			Broadcast: true,
		})
		if err != nil {
			return fmt.Errorf("create Telegram channel: %w", err)
		}
		updates, ok := response.(*tg.Updates)
		if !ok {
			return fmt.Errorf("unexpected Telegram channel response %T", response)
		}
		for _, chat := range updates.Chats {
			channel, ok := chat.(*tg.Channel)
			if !ok || channel.ID == 0 || !isBroadcastChannel(channel) {
				continue
			}
			created = Channel{ID: channel.ID, Name: channel.Title}
			return s.addChannelBots(runCtx, userID, api, channel, nil, &created)
		}
		return ErrInvalidChannel
	})
	return channelResult(userID, created, err)
}

// FinishChannel adds the upload bots to a channel that CreateChannel left without some of them.
func (s *GotdStorage) FinishChannel(ctx context.Context, userID, channelID int64) (Channel, error) {
	if s.runner == nil || userID <= 0 || channelID == 0 {
		return Channel{}, ErrInvalidRequest
	}
	found := Channel{ID: channelID}
	creator := true // until the lookup says otherwise
	err := s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		channel, err := fullChannel(runCtx, api, channelID)
		if err == nil && !isBroadcastChannel(channel) {
			err = ErrInvalidChannel
		}
		if err != nil {
			// Only this answer says that the channel is gone. From a later request it must not cost one more channel.
			if channelMissing(err) {
				found = Channel{}
			}
			return err
		}
		found.Name, creator = channel.Title, channel.Creator
		var admins []int64
		if s.botProvider != nil {
			if admins, err = s.channelAdmins(runCtx, userID, api, channel.AsInput()); err != nil {
				return err
			}
		}
		return s.addChannelBots(runCtx, userID, api, channel, admins, &found)
	})
	// Whoever made the channel gets CHAT_ADMIN_REQUIRED for a new one too, so that one is kept.
	if !creator && tgerr.Is(err, "CHAT_ADMIN_REQUIRED") {
		found = Channel{}
	}
	return channelResult(userID, found, err)
}

func channelResult(userID int64, channel Channel, err error) (Channel, error) {
	if err != nil {
		if channel.ID != 0 {
			return channel, &ChannelCreationError{UserID: userID, ChannelID: channel.ID, Err: err}
		}
		return channel, err
	}
	if channel.ID == 0 {
		return Channel{}, ErrInvalidChannel
	}
	return channel, nil
}

// addChannelBots adds the bots that are not among admins already.
func (s *GotdStorage) addChannelBots(ctx context.Context, userID int64, api *tg.Client, channel *tg.Channel, admins []int64, result *Channel) error {
	if s.botProvider == nil {
		return nil
	}
	bots, err := s.botProvider.ChannelBots(ctx, userID)
	if err != nil {
		return fmt.Errorf("list Telegram upload bots: %w", err)
	}
	refused := make(map[int64]error)
	members := make([]int64, 0, len(bots))
	for _, bot := range bots {
		if slices.Contains(admins, bot.ID) {
			members = append(members, bot.ID)
			continue
		}
		err := s.addChannelBot(ctx, userID, api, channel.AsInput(), bot)
		if err == nil {
			members = append(members, bot.ID)
			continue
		}
		err = &ChannelBotError{BotID: bot.ID, Err: err}
		if !tgerr.Is(err, refusedBotErrors...) && !errors.Is(err, errBotWithoutUsername) && !errors.Is(err, errBotUsernameTaken) {
			return err
		}
		refused[bot.ID] = err
		if TooManyRefused(len(refused), len(bots)) {
			break // the attempt fails, so spare the other requests
		}
	}
	if TooManyRefused(len(refused), len(bots)) || len(members) == 0 && len(refused) > 0 {
		return NewBotsRefusedError(refused, len(bots))
	}
	result.Bots = &ChannelBots{Members: members, Refused: refused}
	return nil
}

// aboutBot is an answer about the bot itself: it is the same for every channel.
type aboutBot struct{ error }

func (e *aboutBot) Unwrap() error { return e.error }

// addChannelBot makes the bot an administrator. Telegram limits the lookups of names strictly, so
// the bot is looked up only if the account has not met it.
func (s *GotdStorage) addChannelBot(ctx context.Context, userID int64, api *tg.Client, channel tg.InputChannelClass, bot ChannelBot) error {
	if user := s.knownBot(ctx, userID, bot.ID); user != nil {
		if err := setBotAdmin(ctx, api, channel, user); !tgerr.Is(err, "USER_ID_INVALID", "PEER_ID_INVALID") {
			return err
		}
	}
	username := strings.TrimPrefix(strings.TrimSpace(bot.Username), "@")
	if username == "" {
		return &aboutBot{errBotWithoutUsername}
	}
	resolved, err := api.ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{Username: username})
	if err != nil {
		return &aboutBot{err}
	}
	s.rememberBots(ctx, userID, resolved.Users)
	for _, item := range resolved.Users {
		if user, ok := item.(*tg.User); ok && user.ID == bot.ID && user.Bot {
			err := setBotAdmin(ctx, api, channel, user.AsInput())
			if tgerr.Is(err, "USER_ID_INVALID", "PEER_ID_INVALID") {
				err = &aboutBot{err}
			}
			return err
		}
	}
	return &aboutBot{errBotUsernameTaken}
}

func knownBotKey(userID, botID int64) string { return cache.Key("telegram", "bot", userID, botID) }

// knownBot returns the bot as the account of the user may name it in a request, or nil.
func (s *GotdStorage) knownBot(ctx context.Context, userID, botID int64) tg.InputUserClass {
	var accessHash int64
	if s.globalCache == nil || s.globalCache.Get(ctx, knownBotKey(userID, botID), &accessHash) != nil {
		return nil
	}
	return &tg.InputUser{UserID: botID, AccessHash: accessHash}
}

func (s *GotdStorage) rememberBots(ctx context.Context, userID int64, users []tg.UserClass) {
	for _, item := range users {
		user, ok := item.(*tg.User)
		if !ok || !user.Bot || user.Min || s.globalCache == nil {
			continue
		}
		if accessHash, ok := user.GetAccessHash(); ok {
			_ = s.globalCache.Set(ctx, knownBotKey(userID, user.ID), accessHash, 0)
		}
	}
}

// channelAdmins lists who may post in the channel. A channel has far fewer administrators than
// the limit of the request.
func (s *GotdStorage) channelAdmins(ctx context.Context, userID int64, api *tg.Client, channel tg.InputChannelClass) ([]int64, error) {
	response, err := api.ChannelsGetParticipants(ctx, &tg.ChannelsGetParticipantsRequest{
		Channel: channel, Filter: &tg.ChannelParticipantsAdmins{}, Limit: 200,
	})
	if err != nil {
		return nil, fmt.Errorf("list Telegram channel administrators: %w", err)
	}
	list, ok := response.(*tg.ChannelsChannelParticipants)
	if !ok {
		return nil, fmt.Errorf("unexpected Telegram administrator list %T", response)
	}
	s.rememberBots(ctx, userID, list.Users)
	var admins []int64
	for _, participant := range list.Participants {
		if admin, ok := participant.(*tg.ChannelParticipantAdmin); ok && admin.AdminRights.PostMessages {
			admins = append(admins, admin.UserID)
		}
	}
	return admins, nil
}

func (s *GotdStorage) DeleteChannel(ctx context.Context, userID, channelID int64) error {
	if s.runner == nil || userID <= 0 || channelID == 0 {
		return ErrInvalidRequest
	}
	return s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		channel, err := fullChannel(runCtx, api, channelID)
		if tgerr.Is(err, "CHANNEL_INVALID", "CHANNEL_PRIVATE") {
			return fmt.Errorf("%w: %w", ErrInvalidChannel, err)
		}
		if err != nil {
			return err
		}
		if _, err := api.ChannelsDeleteChannel(runCtx, channel.AsInput()); err != nil {
			return fmt.Errorf("delete Telegram channel: %w", err)
		}
		return nil
	})
}

func (s *GotdStorage) InviteBot(ctx context.Context, userID int64, bot ChannelBot, channelIDs []int64) (map[int64]error, error) {
	if s.runner == nil || userID <= 0 || bot.ID <= 0 || slices.Contains(channelIDs, 0) {
		return nil, ErrInvalidRequest
	}
	answers := make(map[int64]error, len(channelIDs))
	err := s.runner.Run(ctx, userID, OperationManage, func(runCtx context.Context, api *tg.Client) error {
		for i, channelID := range channelIDs {
			err := s.inviteBot(runCtx, userID, api, channelID, bot)
			if err != nil && runCtx.Err() != nil {
				return err
			}
			if err != nil && !errors.Is(err, ErrNotBroadcast) {
				err = fmt.Errorf("add Telegram bot %s as admin in channel %d: %w", bot.Username, channelID, err)
			}
			answers[channelID] = err
			_, flood := tgerr.AsFloodWait(err)
			if _, same := errors.AsType[*aboutBot](err); same || flood {
				for _, other := range channelIDs[i+1:] {
					answers[other] = err
				}
				return nil
			}
		}
		return nil
	})
	return answers, err
}

func (s *GotdStorage) inviteBot(ctx context.Context, userID int64, api *tg.Client, channelID int64, bot ChannelBot) error {
	channel, err := s.inviteChannel(ctx, userID, api, channelID)
	if err != nil {
		return err
	}
	if s.globalCache != nil && s.knownBot(ctx, userID, bot.ID) == nil {
		// One request names all bots that are in the channel already.
		if _, err = cache.Fetch(ctx, s.globalCache, cache.Key("telegram", "admins-listed", userID, channelID), inviteChannelKept, func() (bool, error) {
			_, err := s.channelAdmins(ctx, userID, api, channel)
			return err == nil, err
		}); err != nil {
			return missingChannel(err)
		}
	}
	if err := s.addChannelBot(ctx, userID, api, channel, bot); err != nil {
		return missingChannel(err)
	}
	slog.InfoContext(ctx, "Telegram bot promoted to channel admin",
		"user_id", userID,
		"channel_id", channelID,
		"bot_id", bot.ID,
		"bot_username", bot.Username,
	)
	return nil
}

// inviteChannelKept lets the bots of a run share what is known about a channel. It is shorter than
// the pauses in which a run looks whether a missing channel has come back.
const inviteChannelKept = 15 * time.Second

type cachedInviteChannel struct {
	AccessHash int64  `msgpack:"access_hash"`
	Broadcast  bool   `msgpack:"broadcast"`
	Missing    bool   `msgpack:"missing"`
	Code       int    `msgpack:"code"` // of the answer that says so, if any
	Message    string `msgpack:"message"`
}

func (s *GotdStorage) inviteChannel(ctx context.Context, userID int64, api *tg.Client, channelID int64) (tg.InputChannelClass, error) {
	lookup := func() (cachedInviteChannel, error) {
		channel, err := fullChannel(ctx, api, channelID)
		if channelMissing(err) {
			missing := cachedInviteChannel{Missing: true}
			if answer, ok := tgerr.As(err); ok {
				missing.Code, missing.Message = answer.Code, answer.Message
			}
			return missing, nil
		}
		if err != nil {
			return cachedInviteChannel{}, err
		}
		return cachedInviteChannel{AccessHash: channel.AccessHash, Broadcast: isBroadcastChannel(channel)}, nil
	}
	var channel cachedInviteChannel
	var err error
	if s.globalCache == nil {
		channel, err = lookup()
	} else {
		channel, err = cache.Fetch(ctx, s.globalCache, cache.Key("telegram", "invite-channel", userID, channelID), inviteChannelKept, lookup)
	}
	switch {
	case err != nil:
		return nil, err
	case channel.Missing && channel.Code != 0:
		return nil, missingChannel(tgerr.New(channel.Code, channel.Message))
	case channel.Missing:
		return nil, ErrInvalidChannel
	case !channel.Broadcast:
		return nil, ErrNotBroadcast
	}
	return &tg.InputChannel{ChannelID: channelID, AccessHash: channel.AccessHash}, nil
}

func missingChannel(err error) error {
	if channelMissing(err) && !errors.Is(err, ErrInvalidChannel) {
		return fmt.Errorf("%w: %w", ErrInvalidChannel, err)
	}
	return err
}

func setBotAdmin(ctx context.Context, api *tg.Client, channel tg.InputChannelClass, bot tg.InputUserClass) error {
	if api == nil || channel == nil || bot == nil {
		return ErrInvalidRequest
	}

	required := tg.ChatAdminRights{
		ChangeInfo:     true,
		PostMessages:   true,
		EditMessages:   true,
		DeleteMessages: true,
		BanUsers:       true,
		InviteUsers:    true,
		PinMessages:    true,
		ManageCall:     true,
		Other:          true,
		ManageTopics:   true,
	}

	_, err := api.ChannelsEditAdmin(ctx, &tg.ChannelsEditAdminRequest{
		Channel:     channel,
		UserID:      bot,
		AdminRights: required,
		Rank:        "bot",
	})
	return err
}

type cachedInputChannel struct {
	ChannelID  int64 `msgpack:"channel_id"`
	AccessHash int64 `msgpack:"access_hash"`
}

// channelMissing reports that Telegram has no such channel for the account: it is gone, or the account is not in it.
func channelMissing(err error) bool {
	return errors.Is(err, ErrInvalidChannel) || tgerr.Is(err, "CHANNEL_INVALID", "CHANNEL_PRIVATE")
}

func channelKey(clientID, channelID int64) string {
	return cache.Key("telegram", "channel", clientID, channelID)
}

func inputChannelCached(ctx context.Context, api *tg.Client, channelID int64, c cache.Cacher) (*tg.InputChannel, error) {
	if c == nil {
		return inputChannel(ctx, api, channelID)
	}
	clientID, ok := ClientID(ctx)
	if !ok {
		return inputChannel(ctx, api, channelID)
	}
	result, err := cache.Fetch(ctx, c, channelKey(clientID, channelID), 4*time.Hour, func() (cachedInputChannel, error) {
		channel, err := fullChannel(ctx, api, channelID)
		if err != nil {
			return cachedInputChannel{}, err
		}
		return cachedInputChannel{ChannelID: channel.ID, AccessHash: channel.AccessHash}, nil
	})
	if err != nil {
		return nil, err
	}
	return &tg.InputChannel{ChannelID: result.ChannelID, AccessHash: result.AccessHash}, nil
}

func inputChannel(ctx context.Context, api *tg.Client, channelID int64) (*tg.InputChannel, error) {
	channel, err := fullChannel(ctx, api, channelID)
	if err != nil {
		return nil, err
	}
	return channel.AsInput(), nil
}

func fullChannel(ctx context.Context, api *tg.Client, channelID int64) (*tg.Channel, error) {
	response, err := api.ChannelsGetChannels(ctx, []tg.InputChannelClass{&tg.InputChannel{ChannelID: channelID}})
	if err != nil {
		return nil, fmt.Errorf("resolve Telegram channel: %w", err)
	}
	chats := response.GetChats()
	if len(chats) == 0 {
		return nil, ErrInvalidChannel
	}
	for _, chat := range chats {
		if channel, ok := chat.(*tg.Channel); ok && channel.ID == channelID && channel.ID != 0 {
			return channel, nil
		}
	}
	return nil, ErrInvalidChannel
}

func uploadedDestinationMessage(response tg.UpdatesClass, destination int64) (int64, int64, error) {
	updates, ok := response.(*tg.Updates)
	if !ok {
		return 0, 0, fmt.Errorf("unexpected Telegram upload response %T", response)
	}
	for _, update := range updates.Updates {
		channelMessage, ok := update.(*tg.UpdateNewChannelMessage)
		if !ok {
			continue
		}
		msg, ok := channelMessage.Message.(*tg.Message)
		if !ok {
			continue
		}
		peer, ok := msg.PeerID.(*tg.PeerChannel)
		if !ok || peer.ChannelID != destination || destination == 0 || msg.ID <= 0 {
			continue
		}
		document, ok := messageDocument(msg)
		if !ok {
			return 0, 0, ErrDocumentNotFound
		}
		return int64(msg.ID), document.Size, nil
	}
	return 0, 0, ErrMessageNotFound
}

func documentLocation(ctx context.Context, api *tg.Client, channelID, messageID int64) (cachedDocumentLocation, error) {
	return documentLocationCached(ctx, api, channelID, messageID, nil)
}

func documentLocationCached(ctx context.Context, api *tg.Client, channelID, messageID int64, c cache.Cacher) (cachedDocumentLocation, error) {
	documents, err := documentLocations(ctx, api, channelID, []int64{messageID}, c)
	if err != nil {
		return cachedDocumentLocation{}, err
	}
	return documentOf(documents, messageID)
}

func documentOf(documents map[int64]locatedDocument, messageID int64) (cachedDocumentLocation, error) {
	if located, ok := documents[messageID]; ok {
		return located.document, located.err
	}
	return cachedDocumentLocation{}, ErrMessageNotFound
}

// documentLocations leaves out the messages that are not in the answer of Telegram.
func documentLocations(ctx context.Context, api *tg.Client, channelID int64, messageIDs []int64, c cache.Cacher) (map[int64]locatedDocument, error) {
	documents := make(map[int64]locatedDocument, len(messageIDs))
	ids := make([]tg.InputMessageClass, 0, len(messageIDs))
	for _, id := range messageIDs {
		if id <= 0 || id > math.MaxInt32 { // Telegram has no such ID; the cast would name another message
			documents[id] = locatedDocument{err: ErrMessageNotFound}
			continue
		}
		ids = append(ids, &tg.InputMessageID{ID: int(id)})
	}
	if len(ids) == 0 {
		return documents, nil
	}
	channel, err := inputChannelCached(ctx, api, channelID, c)
	if err != nil {
		return nil, err
	}
	response, err := api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{Channel: channel, ID: ids})
	if err != nil {
		return nil, fmt.Errorf("get Telegram document messages: %w", err)
	}
	modified, ok := response.AsModified()
	if !ok {
		return nil, ErrMessageNotFound
	}
	for _, item := range modified.GetMessages() {
		id := int64(item.GetID())
		if !slices.Contains(messageIDs, id) {
			continue
		}
		msg, ok := item.(*tg.Message)
		if !ok {
			documents[id] = locatedDocument{err: ErrMessageNotFound}
			continue
		}
		if peer, ok := msg.PeerID.(*tg.PeerChannel); ok && peer.ChannelID != channelID {
			continue
		}
		document, ok := messageDocument(msg)
		if !ok {
			documents[id] = locatedDocument{err: ErrDocumentNotFound}
			continue
		}
		documents[id] = locatedDocument{document: cachedDocumentLocation{Location: document.AsInputDocumentFileLocation(""), Size: document.Size, DC: document.DCID}}
	}
	return documents, nil
}

func batchDocumentSizes(ctx context.Context, api *tg.Client, channelID int64, messageIDs []int64) (map[int64]int64, error) {
	documents, err := documentLocations(ctx, api, channelID, messageIDs, nil)
	if err != nil {
		return nil, err
	}
	sizes := make(map[int64]int64, len(documents))
	for id, located := range documents {
		if located.err == nil {
			sizes[id] = located.document.Size
		}
	}
	return sizes, nil
}

func messageDocument(msg *tg.Message) (*tg.Document, bool) {
	media, ok := msg.Media.(*tg.MessageMediaDocument)
	if !ok {
		return nil, false
	}
	document, ok := media.Document.(*tg.Document)
	return document, ok
}

type cancelReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (r *cancelReadCloser) Close() error {
	r.cancel()
	return r.ReadCloser.Close()
}
