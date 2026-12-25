package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const BotProvisionKind = "teldrive_provision_bots"

// goneAttempts is how often a channel must be missing before it counts as gone. Until then the bot
// stays off: its uploads to a channel that is back would fail. The attempts take about 100 seconds.
const goneAttempts = 4

var ErrBotProvisionNotConfigured = errors.New("bot provisioning worker is not configured")

type BotProvisionArgs struct {
	UserID int64   `json:"user_id" river:"unique"`
	BotIDs []int64 `json:"bot_ids" river:"unique"`
	Force  bool    `json:"force,omitempty" river:"unique"`
	// Known are the channels that the bots were in use for when a new channel refused them.
	Known []int64 `json:"known,omitempty"`
}

func (BotProvisionArgs) Kind() string { return BotProvisionKind }

func (BotProvisionArgs) InsertOpts() river.InsertOpts {
	// Ten attempts are spread over about four hours.
	return river.InsertOpts{Queue: CleanupQueue, MaxAttempts: 10, Priority: 2, UniqueOpts: sweepUniqueOpts()}
}

type BotProvisionWorker struct {
	river.WorkerDefaults[BotProvisionArgs]
	queries *sqlcgen.Queries
	bots    *bots.Service
	inviter telegramstore.BotInviter
}

func NewBotProvisionWorker(pool *pgxpool.Pool, botService *bots.Service, inviter telegramstore.BotInviter) *BotProvisionWorker {
	return &BotProvisionWorker{queries: sqlcgen.New(pool), bots: botService, inviter: inviter}
}

func (w *BotProvisionWorker) Timeout(*river.Job[BotProvisionArgs]) time.Duration {
	return 30 * time.Minute
}

func (w *BotProvisionWorker) Work(ctx context.Context, job *river.Job[BotProvisionArgs]) error {
	if w == nil || w.queries == nil || w.bots == nil || w.inviter == nil || job.Args.UserID <= 0 {
		return ErrBotProvisionNotConfigured
	}
	botIDs := normalizedBotIDs(job.Args.BotIDs)
	if len(botIDs) == 0 {
		return nil
	}
	slog.InfoContext(ctx, "Starting bot provisioning job", "job_id", job.ID, "user_id", job.Args.UserID, "bot_count", len(botIDs))
	channels, err := w.queries.ListChannels(ctx, sqlcgen.ListChannelsParams{UserID: job.Args.UserID, PageSize: bots.ProvisionChannels})
	if err != nil {
		return fmt.Errorf("list channels for bot provisioning: %w", err)
	}
	var failures []error
	var gone error
	waiting := false
	for _, botID := range botIDs {
		verify := w.bots.VerifyForProvision
		if job.Args.Force {
			verify = w.bots.VerifyForReprovision
		}
		row, verifyErr := verify(ctx, job.Args.UserID, botID)
		if errors.Is(verifyErr, bots.ErrNotFound) {
			gone = verifyErr // the owner deleted it since then
			continue
		}
		if verifyErr != nil {
			w.record(ctx, job, botID, verifyErr, nil)
			failures = append(failures, fmt.Errorf("verify pending bot %d: %w", botID, verifyErr), w.bots.MarkProvisionFailure(ctx, job.Args.UserID, botID, verifyErr, bots.TokenRejected(verifyErr)))
			continue
		}
		if row.Enabled && !job.Args.Force {
			continue
		}
		username := strings.TrimSpace(row.Username.String)
		var wg sync.WaitGroup
		var inviteErr, missingErr error
		answers := make(map[int64]error, len(channels))
		accepted := false
		freshAdminRestriction := false
		var inviteMu sync.Mutex
		sem := make(chan struct{}, 3)
		known := job.Args.Known
		if row.CreatedAt.Time.After(job.CreatedAt) {
			known = nil // the owner deleted it and added it again
		}
		for _, channel := range channels {
			if slices.Contains(known, channel.ChannelID) {
				continue
			}
			wg.Go(func() {
				sem <- struct{}{}
				defer func() { <-sem }()

				err := w.inviter.InviteBot(ctx, job.Args.UserID, channel.ChannelID, username)
				inviteMu.Lock()
				defer inviteMu.Unlock()
				if errors.Is(err, telegramstore.ErrNotBroadcast) {
					answers[channel.ChannelID] = nil
					return
				}
				answers[channel.ChannelID] = err
				switch {
				case err == nil:
					accepted = true
				case errors.Is(err, telegramstore.ErrInvalidChannel):
					missingErr = errors.Join(missingErr, err)
				default:
					freshAdminRestriction = freshAdminRestriction || tgerr.Is(err, "FRESH_CHANGE_ADMINS_FORBIDDEN")
					inviteErr = errors.Join(inviteErr, err)
				}
			})
		}
		wg.Wait()
		accepted = accepted || len(answers) < len(channels) // the known ones
		// No bot can enter a channel that is gone, so it keeps none off that another channel accepted.
		if !accepted || inviteErr != nil || job.Attempt < goneAttempts {
			inviteErr = errors.Join(inviteErr, missingErr)
		}
		w.record(ctx, job, botID, nil, answers)
		if inviteErr != nil {
			inviteErr = fmt.Errorf("%w: %w", bots.ErrInvite, inviteErr)
			if freshAdminRestriction && time.Since(job.CreatedAt) < 48*time.Hour {
				waiting = true
				continue
			}
			if freshAdminRestriction {
				inviteErr = fmt.Errorf("Telegram admin restriction persisted for 48 hours; add the bot as a channel admin manually: %w", inviteErr)
			}
			failures = append(failures, fmt.Errorf("provision bot %d: %w", botID, inviteErr), w.bots.MarkProvisionFailure(ctx, job.Args.UserID, botID, inviteErr, false))
			continue
		}
		if err := w.bots.ActivateMember(ctx, job.Args.UserID, botID, username, channels); err != nil {
			failures = append(failures, err, w.bots.MarkProvisionFailure(ctx, job.Args.UserID, botID, err, false))
			continue
		}
		slog.InfoContext(ctx, "Telegram bot provisioned", "job_id", job.ID, "user_id", job.Args.UserID, "bot_id", botID, "bot_username", username, "channel_count", len(channels))
	}
	if waiting {
		return river.JobSnooze(min(time.Hour, max(time.Until(job.CreatedAt.Add(48*time.Hour)), time.Second)))
	}
	if err := errors.Join(failures...); err != nil {
		return provisionFailure{err}
	}
	if gone != nil {
		return river.JobCancel(gone)
	}
	return nil
}

// record keeps the answers of Telegram for the page of the bots. They cost requests, so a failure
// here does not end the run.
func (w *BotProvisionWorker) record(ctx context.Context, job *river.Job[BotProvisionArgs], botID int64, signIn error, answers map[int64]error) {
	userID, report := job.Args.UserID, bots.NewProvisionReport(time.Now(), signIn, answers)
	report.JobID = job.ID
	if err := bots.RecordProvision(ctx, w.queries, userID, map[int64]bots.ProvisionReport{botID: report}); err != nil {
		slog.LogAttrs(ctx, slog.LevelWarn, "bots.provision_not_recorded", append([]slog.Attr{
			slog.Int64("user_id", userID), slog.Int64("bot_id", botID),
		}, logging.ErrorAttrs(err)...)...)
	}
}

const provisionFailedText = "bot provisioning failed: "

// provisionFailure keeps bots, channels and usernames out of the text, which the Tasks page shows.
type provisionFailure struct{ cause error }

func (f provisionFailure) Error() string {
	text := f.cause.Error()
	reason, code := bots.ClassifyFailure(text), bots.StoredTelegramError(text)
	if reason == bots.FailureOther && code == "" {
		code = logging.ErrorKind(f.cause) + " " + logging.ErrorTypes(f.cause) // all that is known
	}
	return strings.TrimSuffix(provisionFailedText+string(reason)+": "+code, ": ")
}

func (f provisionFailure) Unwrap() error { return f.cause }

func normalizedBotIDs(values []int64) []int64 {
	seen := make(map[int64]struct{}, len(values))
	result := make([]int64, 0, len(values))
	for _, value := range values {
		if value <= 0 {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}
