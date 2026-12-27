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
	"github.com/riverqueue/river/rivertype"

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
	errTooManyMissing      = errors.New("more than 1,000 messages and more than a tenth of the new files are missing")
	errNewFilesDelayed     = errors.New("the check of new files has not caught up for a day")
)

type NewFilesCheckArgs struct{}

func (NewFilesCheckArgs) Kind() string { return NewFilesCheckKind }

func (NewFilesCheckArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: CleanupQueue, MaxAttempts: 3, Priority: 3, UniqueOpts: sweepUniqueOpts()}
}

// NewFilesCheckOutput also tells the next check where to start: at Until, and for a channel that is
// not finished at its own place in Unfinished.
type NewFilesCheckOutput struct {
	Until    time.Time `json:"until"`
	Channels int       `json:"channels"`
	Checked  int       `json:"checked"`
	Lost     int       `json:"lost"`
	// Unfinished has the keys of newFilesKey.
	Unfinished map[string]newFilesProgress `json:"unfinished,omitempty"`
	// Behind is only read: 1.0.4 wrote the start of an unfinished channel here, for all its users.
	Behind map[int64]time.Time `json:"behind,omitempty"`
}

// newFilesProgress is what is known since Since. The parts are asked for in the order of
// ListNewFileParts, so everything up to At and After has an answer.
type newFilesProgress struct {
	Since   time.Time `json:"since"`
	At      time.Time `json:"at,omitzero"`
	After   int64     `json:"after,omitempty"`
	Checked int       `json:"checked,omitempty"`
	// Absent is judged against all parts, and nothing of it is marked before that.
	Absent []int64 `json:"absent,omitempty"`
	// Delayed is since when the channel is not finished. It is zero after a line in the log about that.
	Delayed time.Time `json:"delayed,omitzero"`
}

// newFilesKey names the user too: several can have the same channel.
func newFilesKey(channel *sqlcgen.Channel) string {
	return fmt.Sprintf("%d/%d", channel.UserID, channel.ChannelID)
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
	client, err := river.ClientFromContextSafely[pgx.Tx](ctx)
	if err != nil {
		return NewFilesCheckOutput{}, fmt.Errorf("get River client: %w", err)
	}
	found, err := client.JobList(ctx, river.NewJobListParams().Kinds(NewFilesCheckKind).
		OrderBy(river.JobListOrderByID, river.SortOrderDesc).First(20))
	if err != nil {
		return NewFilesCheckOutput{}, fmt.Errorf("find the last check of new files: %w", err)
	}
	return latestNewFilesOutput(ctx, found.Jobs), nil
}

// latestNewFilesOutput leaves out what cannot be read, and what was written while the clock was ahead.
func latestNewFilesOutput(ctx context.Context, found []*rivertype.JobRow) (last NewFilesCheckOutput) {
	now := time.Now()
	for _, job := range found {
		if len(job.Output()) == 0 {
			continue
		}
		var output NewFilesCheckOutput
		if err := json.Unmarshal(job.Output(), &output); err != nil {
			slog.InfoContext(ctx, "output of an earlier check of new files ignored", "job_id", job.ID, "error", err)
			continue
		}
		if output.Until.After(last.Until) && !output.Until.After(now) {
			last = output
		}
	}
	return last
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
		Until: time.Now().UTC(), Channels: len(channels), Unfinished: map[string]newFilesProgress{},
	}
	for _, channel := range channels {
		progress, unfinished := last.Unfinished[newFilesKey(channel)]
		if !unfinished {
			progress = newFilesProgress{Since: last.Until, Delayed: output.Until}
			if since, behind := last.Behind[channel.ChannelID]; behind {
				progress = newFilesProgress{Since: since}
			}
		}
		if earliest := output.Until.Add(-newFilesMaxGap); progress.Since.Before(earliest) {
			progress.Since = earliest
		}
		if !canBeRead(channel) {
			progress.Delayed = output.Until // the Problems page tells it already
		}
		output.Unfinished[newFilesKey(channel)] = progress
	}
	pace := &lookupPace{end: output.Until.Add(newFilesRound)}
	refused := make(map[int64]bool) // users whose account has to wait
	for _, channel := range channels {
		if !canBeRead(channel) || refused[channel.UserID] {
			continue
		}
		key := newFilesKey(channel)
		err := w.checkChannel(ctx, channel, &output, pace, save)
		if err == nil {
			delete(output.Unfinished, key)
			continue
		}
		if errors.Is(err, errTooManyMissing) {
			delete(output.Unfinished, key) // the same requests would end here again
			channelNotRead(ctx, channel, err, "none of them is marked; the library check looks through the whole channel")
			continue
		}
		_, flood := tgerr.AsFloodWait(err)
		over := errors.Is(err, errRoundOver) || ctx.Err() != nil
		if flood || over {
			slog.InfoContext(ctx, "check of new files goes on in the next round", "user_id", channel.UserID, "checked", output.Checked, "reason", err)
			if over {
				break
			}
			refused[channel.UserID] = true
			continue
		}
		progress := output.Unfinished[key]
		told := progress.Delayed.IsZero()
		progress.Delayed = time.Time{}
		output.Unfinished[key] = progress
		if !told && !signedOut(ctx, NewFilesCheckKind, channel.UserID, err) {
			channelNotRead(ctx, channel, err, newFilesGoOn)
		}
	}
	for _, channel := range channels {
		progress := output.Unfinished[newFilesKey(channel)]
		if !progress.Delayed.IsZero() && output.Until.Sub(progress.Delayed) >= newFilesMaxDelay {
			progress.Delayed = time.Time{}
			output.Unfinished[newFilesKey(channel)] = progress
			channelNotRead(ctx, channel, errNewFilesDelayed, newFilesGoOn)
		}
	}
	return output, ctx.Err()
}

const newFilesGoOn = "nothing is marked without an answer; each next check goes on with this channel"

func canBeRead(channel *sqlcgen.Channel) bool {
	return channel.Health != sqlcgen.ChannelHealthDegraded && channel.Health != sqlcgen.ChannelHealthUnavailable
}

func channelNotRead(ctx context.Context, channel *sqlcgen.Channel, err error, consequence string) {
	slog.LogAttrs(ctx, slog.LevelWarn, "new_files.channel_not_read", append(logging.ErrorAttrs(err),
		slog.Int64("user_id", channel.UserID), slog.Int64("channel_id", channel.ChannelID),
		slog.String("consequence", consequence))...)
}

func (w *NewFilesCheckWorker) checkChannel(ctx context.Context, channel *sqlcgen.Channel, output *NewFilesCheckOutput, pace *lookupPace, save func(NewFilesCheckOutput)) error {
	progress := output.Unfinished[newFilesKey(channel)]
	keep := func() {
		output.Unfinished[newFilesKey(channel)] = progress
		save(*output)
	}
	window := sqlcgen.ListNewFilePartsParams{
		UserID: channel.UserID, ChannelID: channel.ChannelID, AfterID: math.MaxInt64,
		Since: pgtype.Timestamptz{Time: progress.Since, Valid: true}, Until: pgtype.Timestamptz{Time: output.Until, Valid: true},
	}
	rest := window
	if !progress.At.Before(progress.Since) {
		rest.Since.Time, rest.AfterID = progress.At, progress.After
	}
	parts, err := w.queries.ListNewFileParts(ctx, rest)
	if err != nil {
		return fmt.Errorf("list the parts of new files: %w", err)
	}
	lister := pacedLister{w.lister, pace}
	total := progress.Checked + len(parts)
	for block := range slices.Chunk(parts, lookupMessages) {
		ids := make([]int64, 0, len(block))
		for _, part := range block {
			ids = append(ids, part.MessageID)
		}
		exist, err := askForMessages(ctx, lister, channel, ids)
		if err != nil {
			return err
		}
		absent := slices.Concat(progress.Absent, slices.DeleteFunc(ids, func(id int64) bool { return exist[id] }))
		if tooManyAbsent(len(absent), total) {
			return errTooManyMissing
		}
		end := block[len(block)-1]
		progress.At, progress.After, progress.Absent = end.DueAt.Time, end.MessageID, absent
		progress.Checked += len(block)
		output.Checked += len(block)
		keep()
	}
	for len(progress.Absent) > 0 {
		ids := progress.Absent[:min(len(progress.Absent), lookupMessages)]
		exist, err := askForMessages(ctx, lister, channel, ids)
		if err != nil {
			return err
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

// askForMessages is DocumentsExist, but an answer in which nothing exists counts only while the channel
// shows a message: it can go dark at any time. The listing has some documents that Telegram denies.
func askForMessages(ctx context.Context, lister telegramstore.DocumentMessageLister, channel *sqlcgen.Channel, ids []int64) (map[int64]bool, error) {
	exist, err := lister.DocumentsExist(ctx, channel.UserID, channel.ChannelID, ids)
	if err != nil {
		return nil, fmt.Errorf("ask for messages: %w", err)
	}
	if slices.ContainsFunc(ids, func(id int64) bool { return exist[id] }) {
		return exist, nil
	}
	page, err := lister.ListDocumentMessages(ctx, telegramstore.ListDocumentMessagesRequest{UserID: channel.UserID, ChannelID: channel.ChannelID, Limit: 100})
	if err != nil {
		return nil, fmt.Errorf("look whether the channel can be read: %w", err)
	}
	if len(page.Messages) == 0 && !page.Other {
		return nil, errChannelShowsNothing
	}
	for _, message := range page.Messages {
		if !message.Empty && slices.Contains(ids, message.ID) {
			exist[message.ID] = true
		}
	}
	return exist, nil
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

// pacedLister sends each request with askInTime.
type pacedLister struct {
	telegramstore.DocumentMessageLister
	pace *lookupPace
}

func (l pacedLister) ListDocumentMessages(ctx context.Context, request telegramstore.ListDocumentMessagesRequest) (telegramstore.DocumentMessagePage, error) {
	return askInTime(ctx, l.pace, func(ctx context.Context) (telegramstore.DocumentMessagePage, error) {
		return l.DocumentMessageLister.ListDocumentMessages(ctx, request)
	})
}

func (l pacedLister) DocumentsExist(ctx context.Context, userID, channelID int64, messageIDs []int64) (map[int64]bool, error) {
	return askInTime(ctx, l.pace, func(ctx context.Context) (map[int64]bool, error) {
		return l.DocumentMessageLister.DocumentsExist(ctx, userID, channelID, messageIDs)
	})
}
