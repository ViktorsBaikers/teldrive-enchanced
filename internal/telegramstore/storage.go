package telegramstore

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

var (
	ErrInvalidRequest = error(logging.Reason("invalid Telegram storage request"))
	ErrInvalidChannel = error(logging.Reason("invalid Telegram channel"))
	// ErrNotBroadcast means that the chat is a group: TelDrive adds no bots there.
	ErrNotBroadcast     = error(logging.Reason("not a broadcast channel"))
	ErrMessageNotFound  = error(logging.Reason("Telegram message not found"))
	ErrDocumentNotFound = error(logging.Reason("Telegram document not found"))
	// ErrSignedOut means that the account of the user has no Telegram session that is still valid.
	ErrSignedOut = error(logging.Reason("the Telegram sign-in is no longer valid; sign in to Teldrive again"))
	// ErrUploadSource means that the content of an upload could not be read. No account is at fault.
	ErrUploadSource = error(logging.Reason("read the content to upload"))
	ErrSizeMismatch = error(logging.Reason("Telegram stored size mismatch"))
)

type Operation string

const (
	OperationUpload   Operation = "upload"
	OperationDownload Operation = "download"
	OperationManage   Operation = "manage"
)

type UploadRequest struct {
	UserID    int64
	ChannelID int64
	Name      string
	Reader    io.Reader
	Size      int64
	Threads   int
}

// StoredPart is a validated destination receipt, even when Upload or CopyPart
// also returns an error. Callers must inspect both values before compensation.
type StoredPart struct {
	ChannelID int64
	MessageID int64
	Size      int64
}

type DocumentMessage struct {
	ID        int64
	CreatedAt time.Time
	Empty     bool // the message is there, its document is gone
}

type ListDocumentMessagesRequest struct {
	UserID    int64
	ChannelID int64
	BeforeID  int64
	Limit     int
}

type DocumentMessagePage struct {
	Messages  []DocumentMessage
	Other     bool // has messages without a document, too; an empty one does not count
	BeforeID  int64
	Exhausted bool
}

// DocumentMessageLister is an optional maintenance capability implemented by
// production storage without expanding the core upload/download boundary.
type DocumentMessageLister interface {
	ListDocumentMessages(context.Context, ListDocumentMessagesRequest) (DocumentMessagePage, error)
	// DocumentsExist asks for exactly these messages. A message without an answer is left out.
	DocumentsExist(ctx context.Context, userID, channelID int64, messageIDs []int64) (map[int64]bool, error)
}

type MetadataRequest struct {
	UserID    int64
	ChannelID int64
	MessageID int64
}

// MetadataReader resolves Telegram document metadata without opening its body.
// Production storage implements it; legacy-size resolution uses it lazily.
type MetadataReader interface {
	Metadata(ctx context.Context, request MetadataRequest) (StoredPart, error)
}

type RangeRequest struct {
	UserID    int64
	ChannelID int64
	MessageID int64
	Offset    int64
	Length    int64 // -1 reads through the end of the document.
	// Siblings are the messages of the whole file in the channel, in its order. They are looked
	// up together with MessageID. It may be empty.
	Siblings []int64
}

// DownloadSession reuses one authenticated Telegram client for all metadata and
// range operations belonging to a single caller request.
type DownloadSession interface {
	Metadata(context.Context, MetadataRequest) (StoredPart, error)
	OpenRange(context.Context, RangeRequest) (io.ReadCloser, error)
	Close() error
}

// BatchMetadataSession is optionally implemented by download sessions that can resolve
// multiple message document sizes in a single Telegram RPC.
type BatchMetadataSession interface {
	BatchMetadata(ctx context.Context, channelID int64, messageIDs []int64) (map[int64]int64, error)
}

// BatchMetadataStorage is optionally implemented by storage engines that can resolve
// multiple message document sizes in a single Telegram RPC.
type BatchMetadataStorage interface {
	BatchMetadata(ctx context.Context, userID, channelID int64, messageIDs []int64) (map[int64]int64, error)
}

// DownloadSessionOpener is implemented by production storage. Storage fakes and
// local implementations can continue using the base methods through an adapter.
// AccountSession is a DownloadSession that knows the Telegram accounts it has read with.
type AccountSession interface {
	Accounts() []int64
}

type DownloadSessionOpener interface {
	OpenDownloadSession(context.Context, int64) (DownloadSession, error)
}

type Channel struct {
	ID   int64
	Name string
	Bots *ChannelBots // nil where the storage adds none
}

// ChannelBots are the upload bots that Telegram accepted as admins of a new channel, and those
// that it refused, with the reason.
type ChannelBots struct {
	Members []int64
	Refused map[int64]error
}

// ChannelCreationError retains a positively known allocation when provisioning
// or the outer runner fails. UserID is positive, ChannelID nonzero and Err required.
// It grants no automatic whole-channel deletion authority.
type ChannelCreationError struct {
	UserID    int64
	ChannelID int64
	Err       error
}

func (e *ChannelCreationError) Error() string { return e.Err.Error() }
func (e *ChannelCreationError) Unwrap() error { return e.Err }

// ChannelBotError names the bot that could not be added to a storage channel.
type ChannelBotError struct {
	BotID int64
	Err   error
}

func (e *ChannelBotError) Error() string {
	return fmt.Sprintf("add Telegram bot %d as channel admin: %v", e.BotID, e.Err)
}
func (e *ChannelBotError) Unwrap() error { return e.Err }

// TooManyRefused tells whether a new channel must not be used without the refused bots. A bot
// that is left out goes off for every channel, so that is right for single bots only.
func TooManyRefused(refused, total int) bool { return refused > max(1, total/4) }

// ChannelUnavailableError ends an upload to a channel that Telegram refuses to the account of the user
// too: it is deleted, or closed to that account. No repetition helps. A refused bot alone never gives it.
type ChannelUnavailableError struct {
	UserID    int64 // whose channel it is; the client can be somebody who shares a folder
	ChannelID int64
	Err       error
}

func (e *ChannelUnavailableError) Error() string {
	return fmt.Sprintf("storage channel is not available to the account: %v", e.Err)
}
func (e *ChannelUnavailableError) Unwrap() error { return e.Err }

// BotsRefusedError ends the creation of a channel without leaving a bot out.
type BotsRefusedError struct {
	Refused, Total int
	Err            error // the most frequent reason
}

// NewBotsRefusedError takes the reason of each refused bot.
func NewBotsRefusedError(refused map[int64]error, total int) *BotsRefusedError {
	counts := make(map[string]int)
	name := func(botID int64) string { return fmt.Sprint(logging.ErrorAttrs(refused[botID])) }
	for botID := range refused {
		counts[name(botID)]++
	}
	var reason error
	most := 0
	for _, botID := range slices.Sorted(maps.Keys(refused)) {
		if count := counts[name(botID)]; count > most {
			most, reason = count, refused[botID]
		}
	}
	return &BotsRefusedError{Refused: len(refused), Total: total, Err: reason}
}

func (e *BotsRefusedError) Error() string {
	text := fmt.Sprintf("%d of %d bots were refused in the new channel, for example: %v", e.Refused, e.Total, e.Err)
	if e.AdminLimit() {
		text += "; the channel takes no more administrators: remove bots"
	}
	return text
}
func (e *BotsRefusedError) Unwrap() error { return e.Err }

// AdminLimit says that only the owner can help, by using fewer bots.
func (e *BotsRefusedError) AdminLimit() bool {
	return tgerr.Is(e.Err, "ADMINS_TOO_MUCH", "BOTS_TOO_MUCH")
}

// Storage is the Telegram object boundary used by upload, download, cleanup,
// and rollover services. Tests use deterministic in-memory implementations;
// production uses GotdStorage.
type Storage interface {
	Upload(ctx context.Context, request UploadRequest) (StoredPart, error)
	OpenRange(ctx context.Context, request RangeRequest) (io.ReadCloser, error)
	DeleteMessages(ctx context.Context, userID, channelID int64, messageIDs []int64) error
	CopyPart(ctx context.Context, userID, sourceChannelID, sourceMessageID, destinationChannelID int64) (StoredPart, error)
	CreateChannel(ctx context.Context, userID int64, name string) (Channel, error)
	DeleteChannel(ctx context.Context, userID, channelID int64) error
}

// ChannelFinisher is an optional capability: it adds the upload bots to a channel that
// CreateChannel left without some of them. No channel ID in the answer means that the
// channel is gone.
type ChannelFinisher interface {
	FinishChannel(ctx context.Context, userID, channelID int64) (Channel, error)
}

// BotInviter is an optional Telegram administration capability. Production
// GotdStorage implements it; deterministic content-storage fakes do not need to.
type BotInviter interface {
	// InviteBot returns the answer for each channel: nil for a bot that is an administrator now,
	// ErrNotBroadcast for a group. Its error stands for the channels without an answer.
	InviteBot(ctx context.Context, userID int64, bot ChannelBot, channelIDs []int64) (map[int64]error, error)
}
