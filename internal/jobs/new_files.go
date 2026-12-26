package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const (
	NewFilesCheckKind = "teldrive_check_new_files"

	// newFilesMaxGap is how far back a check starts at most, also when no earlier one is recorded.
	newFilesMaxGap = 8 * 24 * time.Hour
	// newFilesRound ends a check before the next one is due, and gives its place to other maintenance.
	newFilesRound    = 20 * time.Minute
	newFilesMaxDelay = 24 * time.Hour
)

var (
	errChannelShowsNothing = errors.New("Telegram shows no message of this channel")
	errNewFilesDelayed     = errors.New("the check of new files has not caught up for a day")
)

type NewFilesCheckArgs struct{}

func (NewFilesCheckArgs) Kind() string { return NewFilesCheckKind }

func (NewFilesCheckArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: CleanupQueue, MaxAttempts: 3, Priority: 3, UniqueOpts: sweepUniqueOpts()}
}

// NewFilesCheckOutput also tells the next check where to start: at Until, and for a channel that is
// not finished at its own time in Behind, from the place in Progress.
type NewFilesCheckOutput struct {
	Until    time.Time                  `json:"until"`
	Channels int                        `json:"channels"`
	Checked  int                        `json:"checked"`
	Lost     int                        `json:"lost"`
	Behind   map[int64]time.Time        `json:"behind"`
	Progress map[int64]newFilesProgress `json:"progress,omitempty"`
}

// newFilesProgress is what is known since the time in Behind. The parts are asked for in the order of
// ListNewFileParts, so everything up to At and After has an answer.
type newFilesProgress struct {
	At      time.Time `json:"at,omitzero"`
	After   int64     `json:"after,omitempty"`
	Checked int       `json:"checked,omitempty"`
	// Absent is judged against all parts, and nothing of it is marked before that.
	Absent []int64 `json:"absent,omitempty"`
	// Delayed is since when the channel is not finished. It is zero after a line in the log about that.
	Delayed time.Time `json:"delayed,omitzero"`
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

// lastNewFilesCheck returns the latest output, also of a check that was cut off. It returns nothing if
// River has deleted the job already, a day after its end.
func lastNewFilesCheck(ctx context.Context) (NewFilesCheckOutput, error) {
	var last NewFilesCheckOutput
	client, err := river.ClientFromContextSafely[pgx.Tx](ctx)
	if err != nil {
		return last, fmt.Errorf("get River client: %w", err)
	}
	found, err := client.JobList(ctx, river.NewJobListParams().Kinds(NewFilesCheckKind).
		OrderBy(river.JobListOrderByID, river.SortOrderDesc).First(20))
	if err != nil {
		return last, fmt.Errorf("find the last check of new files: %w", err)
	}
	for _, job := range found.Jobs {
		if len(job.Output()) == 0 {
			continue
		}
		var output NewFilesCheckOutput
		if err := json.Unmarshal(job.Output(), &output); err != nil {
			return NewFilesCheckOutput{}, fmt.Errorf("read the last check of new files: %w", err)
		}
		if output.Until.After(last.Until) {
			last = output
		}
	}
	return last, nil
}

func (w *NewFilesCheckWorker) Work(ctx context.Context, job *river.Job[NewFilesCheckArgs]) error {
	last, err := w.last(ctx)
	if err != nil {
		return err
	}
	recorded := job != nil && job.JobRow != nil
	save := func(NewFilesCheckOutput) {}
	if client, err := river.ClientFromContextSafely[pgx.Tx](ctx); err == nil && recorded {
		save = func(output NewFilesCheckOutput) {
			if _, err := client.JobUpdate(ctx, job.ID, &river.JobUpdateParams{Output: output}); err != nil {
				slog.DebugContext(ctx, "progress of the check of new files not recorded", "error", err)
			}
		}
	}
	output, err := w.check(ctx, last, save)
	if output.Until.IsZero() {
		return err
	}
	return errors.Join(err, recordCleanupOutput(ctx, recorded, output))
}

// check asks about each channel from the place where last ended. save gets the output after each
// answer, for the case that the process ends.
func (w *NewFilesCheckWorker) check(ctx context.Context, last NewFilesCheckOutput, save func(NewFilesCheckOutput)) (NewFilesCheckOutput, error) {
	channels, err := w.queries.ListChannelsForOrphanCleanup(ctx)
	if err != nil {
		return NewFilesCheckOutput{}, fmt.Errorf("list channels for the check of new files: %w", err)
	}
	output := NewFilesCheckOutput{
		Until: time.Now().UTC(), Channels: len(channels), Behind: map[int64]time.Time{}, Progress: map[int64]newFilesProgress{},
	}
	for _, channel := range channels {
		since, wasBehind := last.Behind[channel.ChannelID]
		progress := last.Progress[channel.ChannelID]
		if !wasBehind {
			since, progress = last.Until, newFilesProgress{Delayed: output.Until}
		}
		if earliest := output.Until.Add(-newFilesMaxGap); since.Before(earliest) {
			since = earliest
		}
		if !canBeRead(channel) {
			progress.Delayed = output.Until // the Problems page tells it already
		}
		output.Behind[channel.ChannelID], output.Progress[channel.ChannelID] = since, progress
	}
	pace := &lookupPace{end: output.Until.Add(newFilesRound)}
	for _, channel := range channels {
		if !canBeRead(channel) {
			continue
		}
		err := w.checkChannel(ctx, channel, &output, pace, save)
		if err == nil {
			delete(output.Behind, channel.ChannelID)
			delete(output.Progress, channel.ChannelID)
			continue
		}
		if _, flood := tgerr.AsFloodWait(err); flood || errors.Is(err, errRoundOver) || ctx.Err() != nil {
			slog.InfoContext(ctx, "check of new files goes on in the next round", "checked", output.Checked, "reason", err)
			break
		}
		progress := output.Progress[channel.ChannelID]
		told := progress.Delayed.IsZero()
		if errors.Is(err, errChannelShowsNothing) {
			progress = newFilesProgress{} // its answers are worth nothing
		}
		progress.Delayed = time.Time{}
		output.Progress[channel.ChannelID] = progress
		if !told && !signedOut(ctx, NewFilesCheckKind, channel.UserID, err) {
			channelNotRead(ctx, channel, err)
		}
	}
	for _, channel := range channels {
		progress, unfinished := output.Progress[channel.ChannelID]
		if unfinished && !progress.Delayed.IsZero() && output.Until.Sub(progress.Delayed) >= newFilesMaxDelay {
			progress.Delayed = time.Time{}
			output.Progress[channel.ChannelID] = progress
			channelNotRead(ctx, channel, errNewFilesDelayed)
		}
	}
	return output, ctx.Err()
}

func canBeRead(channel *sqlcgen.Channel) bool {
	return channel.Health != sqlcgen.ChannelHealthDegraded && channel.Health != sqlcgen.ChannelHealthUnavailable
}

func channelNotRead(ctx context.Context, channel *sqlcgen.Channel, err error) {
	slog.LogAttrs(ctx, slog.LevelWarn, "new_files.channel_not_read", append(logging.ErrorAttrs(err),
		slog.Int64("user_id", channel.UserID), slog.Int64("channel_id", channel.ChannelID),
		slog.String("consequence", "nothing is marked without an answer; each next check goes on with this channel"))...)
}

func (w *NewFilesCheckWorker) checkChannel(ctx context.Context, channel *sqlcgen.Channel, output *NewFilesCheckOutput, pace *lookupPace, save func(NewFilesCheckOutput)) error {
	progress := output.Progress[channel.ChannelID]
	keep := func() {
		output.Progress[channel.ChannelID] = progress
		save(*output)
	}
	since := output.Behind[channel.ChannelID]
	window := sqlcgen.ListNewFilePartsParams{
		UserID: channel.UserID, ChannelID: channel.ChannelID, AfterID: math.MaxInt64,
		Since: pgtype.Timestamptz{Time: since, Valid: true}, Until: pgtype.Timestamptz{Time: output.Until, Valid: true},
	}
	rest := window
	if !progress.At.Before(since) {
		rest.Since.Time, rest.AfterID = progress.At, progress.After
	}
	parts, err := w.queries.ListNewFileParts(ctx, rest)
	if err != nil {
		return fmt.Errorf("list the parts of new files: %w", err)
	}
	total, looked := progress.Checked+len(parts), false
	for block := range slices.Chunk(parts, lookupMessages) {
		ids := make([]int64, 0, len(block))
		for _, part := range block {
			ids = append(ids, part.MessageID)
		}
		exist, err := askInTime(ctx, pace, func(ctx context.Context) (map[int64]bool, error) {
			return w.lister.DocumentsExist(ctx, channel.UserID, channel.ChannelID, ids)
		})
		if err != nil {
			return fmt.Errorf("ask for the messages of new files: %w", err)
		}
		absent := slices.Concat(progress.Absent, slices.DeleteFunc(ids, func(id int64) bool { return exist[id] }))
		checked := progress.Checked + len(block)
		if tooManyAbsent(len(absent), total) {
			return errChannelShowsNothing
		}
		if len(absent) == checked && !looked {
			listed, err := w.listed(ctx, channel, pace)
			if err != nil {
				return err
			}
			absent = slices.DeleteFunc(absent, func(id int64) bool { return listed[id] })
			looked = true
		}
		end := block[len(block)-1]
		progress.At, progress.After, progress.Checked, progress.Absent = end.DueAt.Time, end.MessageID, checked, absent
		output.Checked += len(block)
		keep()
	}
	for len(progress.Absent) > 0 {
		ids := progress.Absent[:min(len(progress.Absent), lookupMessages)]
		exist, err := askInTime(ctx, pace, func(ctx context.Context) (map[int64]bool, error) {
			return w.lister.DocumentsExist(ctx, channel.UserID, channel.ChannelID, ids)
		})
		if err != nil {
			return fmt.Errorf("confirm missing messages: %w", err)
		}
		lost, err := w.markMissing(ctx, channel, window, exist)
		if err != nil {
			return err
		}
		output.Lost += lost
		progress.Absent = progress.Absent[len(ids):]
		keep()
	}
	return nil
}

// listed returns messages that the channel shows in its listing, which has some that Telegram denies.
func (w *NewFilesCheckWorker) listed(ctx context.Context, channel *sqlcgen.Channel, pace *lookupPace) (map[int64]bool, error) {
	page, err := askInTime(ctx, pace, func(ctx context.Context) (telegramstore.DocumentMessagePage, error) {
		return w.lister.ListDocumentMessages(ctx, telegramstore.ListDocumentMessagesRequest{UserID: channel.UserID, ChannelID: channel.ChannelID, Limit: 100})
	})
	if err != nil {
		return nil, fmt.Errorf("look whether the channel can be read: %w", err)
	}
	listed := make(map[int64]bool)
	for _, message := range page.Messages {
		if !message.Empty {
			listed[message.ID] = true
		}
	}
	if len(listed) == 0 {
		return nil, errChannelShowsNothing
	}
	return listed, nil
}

// markMissing marks the parts of the window for which Telegram answered that they are not there.
func (w *NewFilesCheckWorker) markMissing(ctx context.Context, channel *sqlcgen.Channel, window sqlcgen.ListNewFilePartsParams, exist map[int64]bool) (int, error) {
	// A file that was deleted or replaced meanwhile has lost nothing.
	parts, err := w.queries.ListNewFileParts(ctx, window)
	if err != nil {
		return 0, fmt.Errorf("list the parts of new files: %w", err)
	}
	var ids []int64
	files := make(map[pgtype.UUID][]*sqlcgen.ListNewFilePartsRow)
	for _, part := range parts {
		if exists, answered := exist[part.MessageID]; answered && !exists {
			ids = append(ids, part.MessageID)
			files[part.FileID] = append(files[part.FileID], part)
		}
	}
	if err := markParts(ctx, w.queries, channel.ChannelID, ids, nil); err != nil {
		return 0, err
	}
	for id, parts := range files {
		slog.WarnContext(ctx, "new_files.part_missing", "user_id", channel.UserID, "channel_id", channel.ChannelID,
			"file_id", id.String(), "missing_parts", len(parts),
			"age", window.Until.Time.Sub(parts[0].CreatedAt.Time).Round(time.Minute).String(),
			"consequence", "Teldrive asks again before it lists the file as broken")
	}
	return len(ids), nil
}

const (
	// lookupMessages is what one request of DocumentsExist takes. Readers of films need the same request,
	// and Telegram counts it: ten within a second were refused for half a minute.
	lookupMessages = 100
	lookupInterval = 10 * time.Second
)

var errRoundOver = errors.New("the time of this round is over")

// lookupPace keeps lookupInterval between the starts of requests, and starts none after end.
type lookupPace struct {
	next, end time.Time
}

func (p *lookupPace) wait(ctx context.Context) error {
	if !p.end.IsZero() && (p.next.After(p.end) || time.Now().After(p.end)) {
		return errRoundOver
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(p.next)):
	}
	p.next = time.Now().Add(lookupInterval)
	return ctx.Err()
}

// askInTime sends one request in its turn. It returns a flood wait at once.
func askInTime[T any](ctx context.Context, pace *lookupPace, ask func(context.Context) (T, error)) (T, error) {
	if err := pace.wait(ctx); err != nil {
		var none T
		return none, err
	}
	ctx, cancel := context.WithTimeout(telegramstore.WithoutFloodWait(ctx), lostPartsWait)
	defer cancel()
	return ask(ctx)
}
