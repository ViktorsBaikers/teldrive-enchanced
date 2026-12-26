package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const (
	NewFilesCheckKind = "teldrive_check_new_files"

	// newFilesMaxGap is how far back a check starts at most, also when no earlier one is recorded.
	newFilesMaxGap = 8 * 24 * time.Hour
	newFilesBlock  = 1000
)

var errChannelShowsNothing = errors.New("Telegram shows no message of this channel")

type NewFilesCheckArgs struct{}

func (NewFilesCheckArgs) Kind() string { return NewFilesCheckKind }

func (NewFilesCheckArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: CleanupQueue, MaxAttempts: 3, Priority: 3, UniqueOpts: sweepUniqueOpts()}
}

// NewFilesCheckOutput also tells the next check where to start: at Until, and for a channel that
// could not be read at its own time in Behind.
type NewFilesCheckOutput struct {
	Until    time.Time           `json:"until"`
	Channels int                 `json:"channels"`
	Checked  int                 `json:"checked"`
	Lost     int                 `json:"lost"`
	Behind   map[int64]time.Time `json:"behind"`
}

// NewFilesCheckWorker asks Telegram whether the messages of new files are still there: about one hour,
// one day and seven days after a file was completed. It reads no content.
type NewFilesCheckWorker struct {
	river.WorkerDefaults[NewFilesCheckArgs]
	queries *sqlcgen.Queries
	lister  telegramstore.DocumentMessageLister
	last    func(context.Context) (NewFilesCheckOutput, error)
}

func NewNewFilesCheckWorker(pool *pgxpool.Pool, lister telegramstore.DocumentMessageLister) *NewFilesCheckWorker {
	return &NewFilesCheckWorker{queries: sqlcgen.New(pool), lister: lister, last: lastNewFilesCheck}
}

func (*NewFilesCheckWorker) Timeout(*river.Job[NewFilesCheckArgs]) time.Duration {
	return time.Hour
}

// lastNewFilesCheck returns nothing if River has deleted the job already, a day after its end.
func lastNewFilesCheck(ctx context.Context) (NewFilesCheckOutput, error) {
	var last NewFilesCheckOutput
	client, err := river.ClientFromContextSafely[pgx.Tx](ctx)
	if err != nil {
		return last, fmt.Errorf("get River client: %w", err)
	}
	found, err := client.JobList(ctx, river.NewJobListParams().Kinds(NewFilesCheckKind).
		States(rivertype.JobStateCompleted).OrderBy(river.JobListOrderByFinalizedAt, river.SortOrderDesc).First(1))
	if err != nil {
		return last, fmt.Errorf("find the last check of new files: %w", err)
	}
	if len(found.Jobs) > 0 && len(found.Jobs[0].Output()) > 0 {
		if err := json.Unmarshal(found.Jobs[0].Output(), &last); err != nil {
			return NewFilesCheckOutput{}, fmt.Errorf("read the last check of new files: %w", err)
		}
	}
	return last, nil
}

func (w *NewFilesCheckWorker) Work(ctx context.Context, job *river.Job[NewFilesCheckArgs]) error {
	last, err := w.last(ctx)
	if err != nil {
		return err
	}
	output, err := w.check(ctx, last)
	if err != nil {
		return err
	}
	return recordCleanupOutput(ctx, job != nil && job.JobRow != nil, output)
}

func (w *NewFilesCheckWorker) check(ctx context.Context, last NewFilesCheckOutput) (NewFilesCheckOutput, error) {
	channels, err := w.queries.ListChannelsForOrphanCleanup(ctx)
	if err != nil {
		return NewFilesCheckOutput{}, fmt.Errorf("list channels for the check of new files: %w", err)
	}
	output := NewFilesCheckOutput{Until: time.Now().UTC(), Channels: len(channels), Behind: map[int64]time.Time{}}
	for _, channel := range channels {
		since, wasBehind := last.Behind[channel.ChannelID]
		if !wasBehind {
			since = last.Until
		}
		if earliest := output.Until.Add(-newFilesMaxGap); since.Before(earliest) {
			since = earliest
		}
		if channel.Health == sqlcgen.ChannelHealthDegraded || channel.Health == sqlcgen.ChannelHealthUnavailable {
			output.Behind[channel.ChannelID] = since // the Problems page tells it already
			continue
		}
		checked, lost, err := w.checkChannel(ctx, channel, since, output.Until)
		if ctx.Err() != nil {
			return NewFilesCheckOutput{}, ctx.Err()
		}
		output.Checked, output.Lost = output.Checked+checked, output.Lost+lost
		if err == nil {
			continue
		}
		output.Behind[channel.ChannelID] = since
		if !wasBehind && !signedOut(ctx, NewFilesCheckKind, channel.UserID, err) {
			slog.LogAttrs(ctx, slog.LevelWarn, "new_files.channel_not_read", append(logging.ErrorAttrs(err),
				slog.Int64("user_id", channel.UserID), slog.Int64("channel_id", channel.ChannelID),
				slog.String("consequence", "nothing is marked; each next check starts at the same place"))...)
		}
	}
	return output, nil
}

func (w *NewFilesCheckWorker) checkChannel(ctx context.Context, channel *sqlcgen.Channel, since, until time.Time) (checked, lost int, err error) {
	window := sqlcgen.ListNewFilePartsParams{
		UserID: channel.UserID, ChannelID: channel.ChannelID,
		Since: pgtype.Timestamptz{Time: since, Valid: true}, Until: pgtype.Timestamptz{Time: until, Valid: true},
	}
	parts, err := w.queries.ListNewFileParts(ctx, window)
	if err != nil {
		return 0, 0, fmt.Errorf("list the parts of new files: %w", err)
	}
	seen := make(map[int64]struct{})
	rows := make([]*sqlcgen.ListChannelReferencedPartsRow, 0, len(parts))
	for block := range slices.Chunk(parts, newFilesBlock) {
		ids := make([]int64, 0, len(block))
		for _, part := range block {
			ids = append(ids, part.MessageID)
			rows = append(rows, &sqlcgen.ListChannelReferencedPartsRow{MessageID: part.MessageID, FileID: part.FileID})
		}
		exist, err := askInTime(ctx, func(ctx context.Context) (map[int64]bool, error) {
			return w.lister.DocumentsExist(ctx, channel.UserID, channel.ChannelID, ids)
		})
		if err != nil {
			return 0, 0, fmt.Errorf("ask for the messages of new files: %w", err)
		}
		for id, exists := range exist {
			if exists {
				seen[id] = struct{}{}
			}
		}
	}
	absent := absentParts(seen, rows)
	if len(absent) == 0 {
		return len(rows), 0, nil
	}
	if tooManyAbsent(len(absent), len(rows)) {
		return 0, 0, errChannelShowsNothing
	}
	if len(absent) == len(rows) {
		page, err := askInTime(ctx, func(ctx context.Context) (telegramstore.DocumentMessagePage, error) {
			return w.lister.ListDocumentMessages(ctx, telegramstore.ListDocumentMessagesRequest{UserID: channel.UserID, ChannelID: channel.ChannelID, Limit: 100})
		})
		if err != nil {
			return 0, 0, fmt.Errorf("look whether the channel can be read: %w", err)
		}
		for _, message := range page.Messages {
			if !message.Empty {
				seen[message.ID] = struct{}{}
			}
		}
		if len(seen) == 0 {
			return 0, 0, errChannelShowsNothing
		}
		absent = absentParts(seen, rows)
	}
	rows, err = askInTime(ctx, func(ctx context.Context) ([]*sqlcgen.ListChannelReferencedPartsRow, error) {
		return confirmLost(ctx, w.lister, channel, seen, rows, absent)
	})
	if err != nil {
		return 0, 0, fmt.Errorf("confirm missing messages: %w", err)
	}
	missing := make(map[int64]bool)
	for _, id := range absentParts(seen, rows) {
		missing[id] = true
	}
	// A file that was deleted or replaced meanwhile has lost nothing.
	parts, err = w.queries.ListNewFileParts(ctx, window)
	if err != nil {
		return 0, 0, fmt.Errorf("list the parts of new files: %w", err)
	}
	parts = slices.DeleteFunc(parts, func(part *sqlcgen.ListNewFilePartsRow) bool { return !missing[part.MessageID] })
	ids := make([]int64, 0, len(parts))
	files := make(map[pgtype.UUID][]*sqlcgen.ListNewFilePartsRow)
	for _, part := range parts {
		ids = append(ids, part.MessageID)
		files[part.FileID] = append(files[part.FileID], part)
	}
	if err := markParts(ctx, w.queries, channel.ChannelID, ids, nil); err != nil {
		return 0, 0, err
	}
	for id, parts := range files {
		slog.WarnContext(ctx, "new_files.part_missing", "user_id", channel.UserID, "channel_id", channel.ChannelID,
			"file_id", id.String(), "missing_parts", len(parts),
			"age", until.Sub(parts[0].CreatedAt.Time).Round(time.Minute).String(),
			"consequence", "Teldrive asks again before it lists the file as broken")
	}
	return len(rows), len(ids), nil
}

// askInTime bounds one request like recheckLostParts does.
func askInTime[T any](ctx context.Context, ask func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, lostPartsWait)
	defer cancel()
	return ask(ctx)
}
