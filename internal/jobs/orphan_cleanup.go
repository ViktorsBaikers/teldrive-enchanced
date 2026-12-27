package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const OrphanCleanupKind = "teldrive_cleanup_orphaned_telegram_parts"

// maxOrphanOutputBytes bounds the recorded job output well below River's
// 32MB limit, so a badly damaged channel degrades to counters instead of
// failing the sweep.
const maxOrphanOutputBytes = 16 << 20

var ErrContentDiagnosticNotConfigured = errors.New("content diagnostic is not configured")

type OrphanCleanupArgs struct{}

func (OrphanCleanupArgs) Kind() string { return OrphanCleanupKind }
func (OrphanCleanupArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: SweepQueue, MaxAttempts: 3, Priority: 3, UniqueOpts: sweepUniqueOpts()}
}

// OrphanCleanupOutput is recorded as the River job output when the sweep
// completes, so operators can inspect per-run counters without log access.
type OrphanCleanupOutput struct {
	Channels       int                            `json:"channels"`
	Ownership      lifecycle.CleanupMessageResult `json:"ownership"`
	Pages          int                            `json:"pages"`
	Recent         int                            `json:"recent"`
	Invalid        int                            `json:"invalid"`
	FailedChannels int                            `json:"failedChannels"`
	Incomplete     bool                           `json:"incomplete"`
	Scanned        int                            `json:"scanned"`
	Deleted        int                            `json:"deleted"`
	Cutoff         time.Time                      `json:"cutoff"`
	CompletedAt    time.Time                      `json:"completedAt"`
	// BrokenFiles lists active files with DB-referenced messages missing from
	// Telegram, so owners know what to re-upload. The list is uncapped;
	// limitBrokenFilesSize degrades to counters when it would exceed the
	// job-output size budget.
	BrokenFiles     []BrokenFile `json:"brokenFiles"`
	BrokenTotal     int          `json:"brokenTotal"`
	BrokenTruncated bool         `json:"brokenTruncated"`
}

// BrokenFile is one active file with at least one referenced part message
// absent from its Telegram channel.
type BrokenFile struct {
	FileID            string  `json:"fileId"`
	Name              string  `json:"name"`
	Size              int64   `json:"size"`
	ChannelID         int64   `json:"channelId"`
	MissingMessageIDs []int64 `json:"missingMessageIds"`
}

// findBrokenFiles returns files with referenced messages absent from the
// Telegram listing, grouped by file and sorted by name.
func findBrokenFiles(seen map[int64]struct{}, rows []*sqlcgen.ListChannelReferencedPartsRow, channelID int64) []BrokenFile {
	type pending struct {
		name string
		size int64
		ids  []int64
	}
	byFile := make(map[string]*pending)
	order := make([]string, 0)
	for _, row := range rows {
		if _, ok := seen[row.MessageID]; ok {
			continue
		}
		fileID, ok := dbtypes.GoogleUUID(row.FileID)
		if !ok {
			continue
		}
		key := fileID.String()
		entry, ok := byFile[key]
		if !ok {
			entry = &pending{name: row.FileName, size: row.FileSize.Int64}
			byFile[key] = entry
			order = append(order, key)
		}
		entry.ids = append(entry.ids, row.MessageID)
	}
	files := make([]BrokenFile, 0, len(order))
	for _, key := range order {
		entry := byFile[key]
		slices.Sort(entry.ids)
		files = append(files, BrokenFile{FileID: key, Name: entry.name, Size: entry.size, ChannelID: channelID, MissingMessageIDs: entry.ids})
	}
	slices.SortFunc(files, func(a, b BrokenFile) int {
		if result := strings.Compare(a.Name, b.Name); result != 0 {
			return result
		}
		return strings.Compare(a.FileID, b.FileID)
	})
	return files
}

type referencedPart struct {
	file    pgtype.UUID
	message int64
}

// referencedParts tells for each part whether it is marked as lost.
func referencedParts(rows []*sqlcgen.ListChannelReferencedPartsRow) map[referencedPart]bool {
	parts := make(map[referencedPart]bool, len(rows))
	for _, row := range rows {
		parts[referencedPart{row.FileID, row.MessageID}] = row.Lost
	}
	return parts
}

// referencedThroughout returns the rows of after that were there before the listing as well. A file
// completed in between has messages that the listing had already passed.
func referencedThroughout(before map[referencedPart]bool, after []*sqlcgen.ListChannelReferencedPartsRow) []*sqlcgen.ListChannelReferencedPartsRow {
	return slices.DeleteFunc(after, func(row *sqlcgen.ListChannelReferencedPartsRow) bool {
		_, ok := before[referencedPart{row.FileID, row.MessageID}]
		return !ok
	})
}

func absentParts(seen map[int64]struct{}, rows []*sqlcgen.ListChannelReferencedPartsRow) []int64 {
	var absent []int64
	for _, row := range rows {
		if _, ok := seen[row.MessageID]; !ok {
			absent = append(absent, row.MessageID)
		}
	}
	return absent
}

// tooManyAbsent tells a channel that cannot be read from one that lost some films. It also bounds
// the requests of confirmLost and the rows that one sweep rewrites.
func tooManyAbsent(absent, parts int) bool {
	return absent > 1000 && absent > parts/10
}

// confirmLost asks Telegram for exactly the absent messages, because it leaves some out of a
// listing. It adds those that are there to seen, and drops the rows of those without an answer. A
// request that lister has to repeat is one of lookupMessages, not all of them. The error is
// errChannelShowsNothing if the channel has gone dark.
func confirmLost(ctx context.Context, lister telegramstore.DocumentMessageLister, channel *sqlcgen.Channel, seen map[int64]struct{}, rows []*sqlcgen.ListChannelReferencedPartsRow, absent []int64) ([]*sqlcgen.ListChannelReferencedPartsRow, error) {
	if len(absent) == 0 {
		return rows, nil
	}
	unanswered := make(map[int64]struct{})
	pace := &lookupPace{}
	for ids := range slices.Chunk(absent, lookupMessages) {
		if err := pace.wait(ctx); err != nil {
			return nil, err
		}
		exist, err := askForMessages(ctx, lister, channel, ids)
		if err != nil {
			return nil, err
		}
		pace.next = time.Now().Add(lookupInterval) // lister may have repeated it
		for _, id := range ids {
			if exists, answered := exist[id]; exists {
				seen[id] = struct{}{}
			} else if !answered {
				unanswered[id] = struct{}{}
			}
		}
	}
	return slices.DeleteFunc(rows, func(row *sqlcgen.ListChannelReferencedPartsRow) bool {
		_, ok := unanswered[row.MessageID]
		return ok
	}), nil
}

// changedParts returns the messages that are lost, and those marked before the listing that it
// has. A mark that a failed read set during the listing stays: the message went after it was listed.
func changedParts(seen map[int64]struct{}, before map[referencedPart]bool, rows []*sqlcgen.ListChannelReferencedPartsRow) (lost, found []int64) {
	for _, row := range rows {
		if _, ok := seen[row.MessageID]; !ok {
			lost = append(lost, row.MessageID)
		} else if ok && before[referencedPart{row.FileID, row.MessageID}] {
			found = append(found, row.MessageID)
		}
	}
	return lost, found
}

const (
	// lostPartsWait is for one request, which otherwise waits minutes for a connection to Telegram.
	lostPartsWait = time.Minute
	// lostPartsPatience is how long one check waits in all while Telegram refuses its requests.
	lostPartsPatience = 10 * time.Minute
)

// askPatiently repeats a request that Telegram refuses for a while, until patience is used up.
func askPatiently[T any](pace *lookupPace, patience *time.Duration, ask func() (T, error)) (T, error) {
	for {
		answer, err := ask()
		wait, flood := tgerr.AsFloodWait(err)
		wait = max(wait, lookupInterval)
		if !flood || wait > *patience {
			return answer, err
		}
		*patience -= wait
		pace.next = time.Now().Add(wait)
	}
}

// BlockChecker reads one encrypted block of a stored part and reports whether it decrypts.
type BlockChecker interface {
	BlockReads(ctx context.Context, userID int64, fileID uuid.UUID, partNo int32, offset int64) (bool, error)
}

// recheckDamagedParts reads just the damaged block of each part again, at the pace of the requests for
// messages, and takes the mark back only from a block that decrypts.
func recheckDamagedParts(ctx context.Context, queries *sqlcgen.Queries, blocks BlockChecker) error {
	parts, err := queries.ListDamagedParts(ctx)
	if err != nil {
		return fmt.Errorf("list damaged parts: %w", err)
	}
	var failures []error
	pace, patience := &lookupPace{next: time.Now().Add(lookupInterval)}, lostPartsPatience
	for _, part := range parts {
		reads, err := askPatiently(pace, &patience, func() (bool, error) {
			return askInTime(ctx, pace, func(ctx context.Context) (bool, error) {
				return blocks.BlockReads(ctx, part.UserID, part.FileID.Bytes, part.PartNo, part.DamagedOffset)
			})
		})
		if ctx.Err() != nil {
			return errors.Join(append(failures, ctx.Err())...)
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("read a damaged block: %w", err))
			if _, refused := tgerr.AsFloodWait(err); refused {
				break
			}
		} else if reads {
			if err := queries.ClearPartDamaged(ctx, sqlcgen.ClearPartDamagedParams{FileID: part.FileID, PartNo: part.PartNo, DamagedOffset: part.DamagedOffset}); err != nil {
				failures = append(failures, fmt.Errorf("take back the mark of a damaged part: %w", err))
			}
		}
	}
	return errors.Join(failures...)
}

// recheckLostParts asks once more for the messages that were missing, 100 in a request, and marks after
// each: a second loss confirms the first, and a message that is there again takes the mark back. A
// channel that shows nothing leaves all marks as they are.
func recheckLostParts(ctx context.Context, queries *sqlcgen.Queries, lister telegramstore.DocumentMessageLister) error {
	channels, err := queries.ListLostParts(ctx)
	if err != nil {
		return fmt.Errorf("list lost parts: %w", err)
	}
	var failures []error
	pace, patience := &lookupPace{}, lostPartsPatience
	for _, channel := range channels {
		for ids := range slices.Chunk(channel.MessageIds, lookupMessages) {
			exist, err := askPatiently(pace, &patience, func() (map[int64]bool, error) {
				return askForMessages(ctx, pacedLister{lister, pace}, &sqlcgen.Channel{UserID: channel.UserID, ChannelID: channel.ChannelID}, ids)
			})
			if err != nil {
				failures = append(failures, fmt.Errorf("ask for lost messages: %w", err))
				break
			}
			var lost, found []int64
			for id, exists := range exist {
				if exists {
					found = append(found, id)
				} else {
					lost = append(lost, id)
				}
			}
			failures = append(failures, markParts(ctx, queries, channel.ChannelID, lost, found))
		}
	}
	return errors.Join(failures...)
}

func markParts(ctx context.Context, queries *sqlcgen.Queries, channelID int64, lost, found []int64) error {
	for _, change := range []sqlcgen.SetPartsLostParams{{Lost: true, MessageIds: lost}, {MessageIds: found}} {
		if len(change.MessageIds) == 0 {
			continue
		}
		change.ChannelID = channelID
		if err := queries.SetPartsLost(ctx, change); err != nil {
			return fmt.Errorf("mark lost parts: %w", err)
		}
	}
	return nil
}

// limitBrokenFilesSize drops the broken-file list, keeping counters, when
// the marshaled output would exceed maxBytes. The sweep still completes
// with full totals instead of failing on oversized job output.
func limitBrokenFilesSize(output OrphanCleanupOutput, maxBytes int) OrphanCleanupOutput {
	if len(output.BrokenFiles) == 0 {
		return output
	}
	raw, err := json.Marshal(output)
	if err != nil || len(raw) <= maxBytes {
		return output
	}
	output.BrokenFiles = []BrokenFile{}
	output.BrokenTruncated = true
	return output
}

// listingPauses are the waits before a failed request of a listing is sent again. One for a large
// channel takes thousands of requests, and starting over because of one is worse than to wait.
var listingPauses = []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}

// repeatingLister asks again, from the same place, unless Telegram refused the channel or the account.
type repeatingLister struct {
	telegramstore.DocumentMessageLister
	task      string // named in the log
	signedOut int64  // the user without a valid sign-in; the channels come sorted by user
	exhausted bool   // the last request failed after all waits, so the next channel gets none
}

func (l *repeatingLister) ListDocumentMessages(ctx context.Context, request telegramstore.ListDocumentMessagesRequest) (telegramstore.DocumentMessagePage, error) {
	return repeatRequest(ctx, l, request.UserID, func() (telegramstore.DocumentMessagePage, error) {
		return l.DocumentMessageLister.ListDocumentMessages(ctx, request)
	})
}

func (l *repeatingLister) DocumentsExist(ctx context.Context, userID, channelID int64, messageIDs []int64) (map[int64]bool, error) {
	return repeatRequest(ctx, l, userID, func() (map[int64]bool, error) {
		return l.DocumentMessageLister.DocumentsExist(ctx, userID, channelID, messageIDs)
	})
}

func signedOut(ctx context.Context, task string, userID int64, err error) bool {
	if !errors.Is(err, telegramstore.ErrSignedOut) && !tgerr.IsCode(err, 401) {
		return false
	}
	slog.WarnContext(ctx, "orphan_cleanup.signed_out", "task", task, "user_id", userID,
		"reason", "the Telegram sign-in of this user is no longer valid",
		"consequence", "the channels of this user are not looked through; the user has to sign in to Teldrive again")
	return true
}

func repeatRequest[T any](ctx context.Context, l *repeatingLister, userID int64, request func() (T, error)) (T, error) {
	for attempt := 0; ; attempt++ {
		result, err := request()
		if err == nil {
			l.exhausted = false
			return result, nil
		}
		if signedOut(ctx, l.task, userID, err) {
			l.signedOut = userID
			return result, errors.Join(telegramstore.ErrSignedOut, err)
		}
		wait, flood := tgerr.AsFloodWait(err)
		if ctx.Err() != nil || errors.Is(err, telegramstore.ErrInvalidRequest) || !flood && telegramstore.ChannelRefused(err) {
			return result, err
		}
		if l.exhausted || attempt == len(listingPauses) {
			l.exhausted = true
			return result, err
		}
		pause := max(listingPauses[attempt], wait)
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= pause {
			return result, err
		}
		slog.LogAttrs(ctx, slog.LevelWarn, "orphan_cleanup.listing_interrupted",
			append(logging.ErrorAttrs(err), slog.String("task", l.task), slog.String("next_try_in", pause.String()))...)
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-time.After(pause):
		}
	}
}

// DiagnoseBrokenContent lists active files whose referenced Telegram part
// messages are absent from channel history. It is read-only and never deletes
// messages or changes database state.
func DiagnoseBrokenContent(ctx context.Context, pool *pgxpool.Pool, lister telegramstore.DocumentMessageLister) ([]BrokenFile, error) {
	if pool == nil || lister == nil {
		return nil, ErrContentDiagnosticNotConfigured
	}
	repeating := &repeatingLister{DocumentMessageLister: lister, task: "diagnose_content"}
	queries := sqlcgen.New(pool)
	channels, err := queries.ListChannelsForOrphanCleanup(ctx)
	if err != nil {
		return nil, fmt.Errorf("list channels for content diagnostic: %w", err)
	}
	brokenFiles := make([]BrokenFile, 0)
	var failures []error
	for _, channel := range channels {
		if err := ctx.Err(); err != nil {
			return brokenFiles, errors.Join(append(failures, err)...)
		}
		if repeating.signedOut == channel.UserID {
			continue // reported with the first channel
		}
		parts := sqlcgen.ListChannelReferencedPartsParams{TargetChannelID: channel.ChannelID, TargetUserID: channel.UserID}
		rows, queryErr := queries.ListChannelReferencedParts(ctx, parts)
		if queryErr != nil {
			failures = append(failures, fmt.Errorf("list channel %d referenced parts: %w", channel.ChannelID, queryErr))
			continue
		}
		before := referencedParts(rows) // the names are not kept during a long listing
		seen := make(map[int64]struct{})
		beforeID := int64(0)
		complete := false
		for {
			page, listErr := repeating.ListDocumentMessages(ctx, telegramstore.ListDocumentMessagesRequest{
				UserID: channel.UserID, ChannelID: channel.ChannelID, BeforeID: beforeID, Limit: 100,
			})
			if listErr != nil {
				failures = append(failures, fmt.Errorf("list channel %d documents: %w", channel.ChannelID, listErr))
				break
			}
			if len(page.Messages) > 100 {
				failures = append(failures, fmt.Errorf("channel %d document page exceeded limit", channel.ChannelID))
				break
			}
			for _, message := range page.Messages {
				if message.ID > 0 && !message.Empty {
					seen[message.ID] = struct{}{}
				}
			}
			if page.Exhausted {
				complete = true
				break
			}
			if page.BeforeID <= 0 || (beforeID > 0 && page.BeforeID >= beforeID) {
				failures = append(failures, fmt.Errorf("channel %d document pagination did not advance", channel.ChannelID))
				break
			}
			beforeID = page.BeforeID
		}
		if !complete {
			continue
		}
		after, queryErr := queries.ListChannelReferencedParts(ctx, parts)
		if queryErr != nil {
			failures = append(failures, fmt.Errorf("list channel %d referenced parts: %w", channel.ChannelID, queryErr))
			continue
		}
		after = referencedThroughout(before, after)
		after, err := confirmLost(ctx, repeating, channel, seen, after, absentParts(seen, after))
		if err != nil {
			failures = append(failures, fmt.Errorf("confirm missing messages of channel %d: %w", channel.ChannelID, err))
			continue
		}
		brokenFiles = append(brokenFiles, findBrokenFiles(seen, after, channel.ChannelID)...)
	}
	slices.SortFunc(brokenFiles, func(a, b BrokenFile) int {
		if result := strings.Compare(a.Name, b.Name); result != 0 {
			return result
		}
		return strings.Compare(a.FileID, b.FileID)
	})
	return brokenFiles, errors.Join(failures...)
}

type OrphanedTelegramPartsCleanupWorker struct {
	river.WorkerDefaults[OrphanCleanupArgs]
	queries    *sqlcgen.Queries
	lister     telegramstore.DocumentMessageLister
	policy     *lifecycle.Service
	minimumAge time.Duration
}

func NewOrphanedTelegramPartsCleanupWorker(pool *pgxpool.Pool, policy *lifecycle.Service, lister telegramstore.DocumentMessageLister, minimumAge time.Duration) *OrphanedTelegramPartsCleanupWorker {
	return &OrphanedTelegramPartsCleanupWorker{queries: sqlcgen.New(pool), policy: policy, lister: lister, minimumAge: minimumAge}
}

func (w *OrphanedTelegramPartsCleanupWorker) Timeout(*river.Job[OrphanCleanupArgs]) time.Duration {
	return 4 * time.Hour
}

func (w *OrphanedTelegramPartsCleanupWorker) Work(ctx context.Context, job *river.Job[OrphanCleanupArgs]) (workErr error) {
	output := OrphanCleanupOutput{Cutoff: time.Now().UTC().Add(-w.minimumAge), BrokenFiles: make([]BrokenFile, 0)}
	defer func() {
		output.CompletedAt = time.Now().UTC()
		output.Incomplete = workErr != nil
		// Global maintenance output has no owner scope. Each owner finds the files on the storage page.
		global := output
		global.BrokenFiles = []BrokenFile{}
		global.BrokenTruncated = global.BrokenTotal > 0
		global = limitBrokenFilesSize(global, maxOrphanOutputBytes)
		workErr = errors.Join(workErr, recordCleanupOutput(ctx, job != nil && job.JobRow != nil, global))
	}()
	if w.policy == nil || w.lister == nil {
		return ErrUploadCleanupNotConfigured
	}
	channels, err := w.queries.ListChannelsForOrphanCleanup(ctx)
	if err != nil {
		return fmt.Errorf("list channels for orphan cleanup: %w", err)
	}
	sweep := channelSweep{
		OrphanCleanupOutput: &output, queries: w.queries,
		lister: &repeatingLister{DocumentMessageLister: w.lister, task: OrphanCleanupKind},
		clean:  w.policy.CleanupMessagesWithinBudget,
	}
	err = sweep.run(ctx, channels)
	if sweep.done == len(channels) {
		slog.InfoContext(ctx, "orphan cleanup completed", "channels", output.Channels, "scanned", output.Scanned, "deleted", output.Deleted, "broken", output.BrokenTotal, "failed_channels", output.FailedChannels)
	}
	return err
}

// channelSweep compares channels with the catalog and marks the parts that are lost or there again.
type channelSweep struct {
	*OrphanCleanupOutput
	done, lost, found int

	queries *sqlcgen.Queries
	lister  *repeatingLister
	// clean may delete the listed messages that are older than the cutoff. A check has none.
	clean    func(ctx context.Context, userID, channelID int64, messageIDs []int64) (lifecycle.CleanupMessageResult, error)
	progress func() // called after each page and channel
	// refusalEnds ends the job for good if Telegram refused every channel that failed.
	refusalEnds bool
}

// refusedForGood reports an answer about the channel that another attempt would get again.
func refusedForGood(err error) bool {
	return telegramstore.ChannelRefused(err) && !tgerr.IsCode(err, 420) && !tgerr.Is(err, "AUTH_KEY_DUPLICATED")
}

func (w *channelSweep) run(ctx context.Context, channels []*sqlcgen.Channel) error {
	output, lister := w.OrphanCleanupOutput, w.lister
	output.Channels = len(channels)
	var failures []error
	for i, channel := range channels {
		w.done = i
		if err := ctx.Err(); err != nil {
			return errors.Join(errors.Join(failures...), err)
		}
		if lister.signedOut == channel.UserID {
			output.FailedChannels++ // reported with the first channel
			continue
		}
		parts := sqlcgen.ListChannelReferencedPartsParams{TargetChannelID: channel.ChannelID, TargetUserID: channel.UserID}
		rows, e := w.queries.ListChannelReferencedParts(ctx, parts)
		if e != nil {
			output.FailedChannels++
			return errors.Join(errors.Join(failures...), fmt.Errorf("list cleanup referenced parts: %w", e))
		}
		before := referencedParts(rows)
		seen := make(map[int64]struct{})
		beforeID := int64(0)
		complete := false
		channelFailed := false
		for {
			if err := ctx.Err(); err != nil {
				return errors.Join(errors.Join(failures...), err)
			}
			page, e := lister.ListDocumentMessages(ctx, telegramstore.ListDocumentMessagesRequest{
				UserID: channel.UserID, ChannelID: channel.ChannelID, BeforeID: beforeID, Limit: 100,
			})
			output.Pages++
			if w.progress != nil {
				w.progress()
			}
			if e != nil {
				failures = append(failures, fmt.Errorf("list cleanup documents: %w", e))
				channelFailed = true
				break
			}
			if len(page.Messages) > 100 {
				failures = append(failures, errors.New("cleanup document page exceeded limit"))
				channelFailed = true
				break
			}
			candidates := make([]int64, 0, len(page.Messages))
			for _, message := range page.Messages {
				if message.ID <= 0 {
					output.Invalid++
					continue
				}
				if _, duplicate := seen[message.ID]; duplicate {
					continue
				}
				if !message.Empty { // it cannot be read, but the clean-up may delete it
					seen[message.ID] = struct{}{}
				}
				output.Scanned++
				if message.CreatedAt.Before(output.Cutoff) {
					candidates = append(candidates, message.ID)
				} else {
					output.Recent++
				}
			}
			// A listing is a discovery hint, never proof of ownership.
			if len(candidates) > 0 && w.clean != nil {
				budget, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				result, e := w.clean(budget, channel.UserID, channel.ChannelID, candidates)
				cancel()
				addCleanupCounts(&output.Ownership, result)
				output.Deleted += result.Deleted
				if e != nil {
					failures = append(failures, fmt.Errorf("clean exact orphan receipts: %w", e))
					channelFailed = true
				}
			}
			if page.Exhausted {
				complete = true
				break
			}
			if page.BeforeID <= 0 || (beforeID > 0 && page.BeforeID >= beforeID) {
				failures = append(failures, errors.New("cleanup document pagination did not advance"))
				channelFailed = true
				break
			}
			beforeID = page.BeforeID
		}
		if channelFailed {
			output.FailedChannels++
		}
		if !complete {
			continue
		}
		after, e := w.queries.ListChannelReferencedParts(ctx, parts)
		if e != nil {
			output.FailedChannels++
			return errors.Join(errors.Join(failures...), fmt.Errorf("list cleanup referenced parts: %w", e))
		}
		after = referencedThroughout(before, after)
		absent := absentParts(seen, after)
		health, stored := sqlcgen.ChannelHealthHealthy, len(after)
		unreadable := tooManyAbsent(len(absent), stored)
		if !unreadable {
			after, e = confirmLost(ctx, lister, channel, seen, after, absent)
			unreadable = errors.Is(e, errChannelShowsNothing)
		}
		if unreadable {
			health = sqlcgen.ChannelHealthDegraded
			reason := "Telegram does not show a large share of this channel"
			if e != nil {
				reason = e.Error()
			}
			slog.WarnContext(ctx, "orphan_cleanup.channel_not_readable",
				"missing_parts", len(absent), "parts", stored,
				"reason", reason,
				"consequence", "its files are not added to the list of broken files; the Storage page shows which channel it is")
		}
		if channel.Health != health && (unreadable || channel.Health == sqlcgen.ChannelHealthDegraded) {
			if _, e := w.queries.UpdateChannelHealth(ctx, sqlcgen.UpdateChannelHealthParams{Health: health, UserID: channel.UserID, ChannelID: channel.ChannelID}); e != nil {
				failures = append(failures, fmt.Errorf("update channel health: %w", e))
			}
		}
		if unreadable {
			if !channelFailed {
				output.FailedChannels++
			}
			continue
		}
		if e != nil {
			failures = append(failures, fmt.Errorf("confirm missing messages: %w", e))
			if !channelFailed {
				output.FailedChannels++
			}
			continue
		}
		lost, found := changedParts(seen, before, after)
		if e := markParts(ctx, w.queries, channel.ChannelID, lost, found); e != nil {
			failures = append(failures, e)
			if !channelFailed {
				output.FailedChannels++
			}
		}
		w.lost, w.found = w.lost+len(lost), w.found+len(found)
		broken := findBrokenFiles(seen, after, channel.ChannelID)
		output.BrokenTotal += len(broken)
		// Preserve exact owner-scoped diagnostics until the output size limit.
		if !output.BrokenTruncated {
			output.BrokenFiles = append(output.BrokenFiles, broken...)
			*output = limitBrokenFilesSize(*output, maxOrphanOutputBytes)
		}
		slog.DebugContext(ctx, "orphan cleanup channel scanned", "scanned", len(seen), "broken", len(broken))
	}
	w.done = len(channels)
	if len(failures) > 0 && !slices.ContainsFunc(failures, func(err error) bool {
		return !errors.Is(err, telegramstore.ErrSignedOut) && !(w.refusalEnds && refusedForGood(err))
	}) {
		return river.JobCancel(errors.Join(failures...)) // another attempt would list all other channels again for the same end
	}
	return errors.Join(failures...)
}
