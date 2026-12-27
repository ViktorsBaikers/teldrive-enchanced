package api

import (
	"time"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/backup"
	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/events"
	"github.com/tgdrive/teldrive/v2/internal/fileops"
	"github.com/tgdrive/teldrive/v2/internal/health"
	"github.com/tgdrive/teldrive/v2/internal/images"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/shares"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

var ErrOperationUnavailable = error(logging.Reason("operation is not implemented"))

type Handler struct {
	Catalog                    *catalog.Service
	Uploads                    *uploads.Service
	UploadPipeline             *transfer.Pipeline
	Downloader                 *transfer.Downloader
	Images                     *images.Service
	Events                     *events.Service
	Health                     *health.Service
	Jobs                       *jobs.Runtime
	Auth                       *authn.Service
	Bots                       *bots.Service
	Channels                   *channels.Service
	FileOps                    *fileops.Service
	Shares                     *shares.Service
	TelegramAccount            telegramstore.Account
	ActiveEncryptionKeyVersion int32
	UploadEncryptionRequired   bool
	Journal                    *logging.Journal
	Copies                     *backup.Service
	// FloodWaits tells until when Telegram makes each account wait. It may be nil.
	FloodWaits func() map[int64]time.Time
	// StreamReadIdle and StreamWriteIdle bound one read or write on streaming routes.
	StreamReadIdle  time.Duration
	StreamWriteIdle time.Duration

	streams contentStreams
	clients clientReports
}

func NewHandler(catalogService *catalog.Service, uploadService *uploads.Service, uploadPipeline *transfer.Pipeline, downloader *transfer.Downloader, healthService *health.Service, activeEncryptionKeyVersion int32, eventService *events.Service) *Handler {
	return &Handler{
		Catalog: catalogService, Uploads: uploadService, UploadPipeline: uploadPipeline,
		Downloader: downloader, Events: eventService, Health: healthService,
		ActiveEncryptionKeyVersion: activeEncryptionKeyVersion,
	}
}

func (h *Handler) ConfigureDomains(authService *authn.Service, botService *bots.Service, channelService *channels.Service, fileService *fileops.Service, shareService *shares.Service, account telegramstore.Account) *Handler {
	if h != nil {
		h.Auth, h.Bots, h.Channels, h.FileOps, h.Shares = authService, botService, channelService, fileService, shareService
		h.TelegramAccount = account
	}
	return h
}

func (h *Handler) ConfigureJobs(runtime *jobs.Runtime) *Handler {
	if h != nil {
		h.Jobs = runtime
	}
	return h
}

var _ gen.Handler = (*Handler)(nil)
