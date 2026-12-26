package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
)

const (
	problemBots = 500
	// A bot that failed once is back after 30 seconds.
	problemBotFailures = 3
	loginEndNotice     = 7 * 24 * time.Hour
)

// ListProblems reads what the database keeps, and the journal for what only the log tells.
func (h *Handler) ListProblems(ctx context.Context, params gen.ListProblemsParams) (gen.ListProblemsRes, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	if h.Catalog == nil || h.Uploads == nil || h.Auth == nil || h.Bots == nil || h.Channels == nil || h.Jobs == nil || h.Journal == nil {
		return nil, mapServiceError(ErrOperationUnavailable)
	}
	now := time.Now()
	var items []gen.Problem
	for _, read := range []func(context.Context, int64, time.Time) ([]gen.Problem, error){
		h.taskProblems, h.fileProblems, h.uploadProblems, h.botProblems, h.channelProblems, h.loginProblems, h.copyProblems, h.clientProblems, h.serverProblems,
	} {
		found, err := read(ctx, userID, now)
		if err != nil {
			return nil, mapServiceError(err)
		}
		items = append(items, found...)
	}
	if err := h.nameProblems(ctx, userID, items); err != nil {
		return nil, mapServiceError(err)
	}
	for i := range items {
		items[i].ID = problemID(items[i])
	}
	slices.SortStableFunc(items, func(a, b gen.Problem) int {
		return cmp.Or(b.LastAt.Compare(a.LastAt), strings.Compare(a.ID, b.ID))
	})
	response := gen.ProblemList{Total: int32(len(items)), CheckedAt: now, LogSince: h.Journal.Since()}
	response.Items = append([]gen.Problem{}, items[:min(len(items), int(params.Limit.Or(200)))]...)
	return &response, nil
}

func problemID(p gen.Problem) string {
	hash := fnv.New64a()
	channel := p.ChannelId.Value
	if p.Source == gen.ProblemSourceServer {
		channel = 0 // only that of the last line
	}
	fmt.Fprintf(hash, "%s\n%s\n%s\n%s\n%s\n%s\n%s\n%s\n%d\n%d\n%s", p.Source, p.Event, p.Reason.Value, p.Code.Value, p.TelegramError.Value, p.Operation.Value, p.Kind.Value, p.Advice.Value, channel, p.Status.Value, p.SqlState.Value)
	return strconv.FormatUint(hash.Sum64(), 16)
}

func (h *Handler) taskProblems(ctx context.Context, userID int64, _ time.Time) ([]gen.Problem, error) {
	scope, err := jobScopeUserID(ctx)
	if err != nil {
		return nil, err
	}
	failures, err := h.Jobs.Failures(ctx, scope, userID)
	if errors.Is(err, jobs.ErrRuntimeNotConfigured) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	items := make([]gen.Problem, 0, len(failures))
	for _, failure := range failures {
		item := gen.Problem{
			Source: gen.ProblemSourceTask, Severity: gen.ProblemSeverityError, Event: "task_failed",
			Count: failure.Tasks, FirstAt: failure.First, LastAt: failure.Last,
			Kind: gen.NewOptString(failure.Kind), JobId: gen.NewOptString(strconv.FormatInt(failure.LastID, 10)),
		}
		if !failure.Final {
			item.Severity, item.Event = gen.ProblemSeverityWarning, "task_retrying"
			item.Until = gen.NewOptDateTime(failure.NextTry)
		}
		if failure.SourceReason != "" {
			item.Event, item.Subject = strings.Replace(item.Event, "task_", "import_", 1), optionalName(failure.Sources)
		}
		reason, telegramError := failure.Cause()
		item.Reason, item.TelegramError = optionalName(reason), optionalName(telegramError)
		items = append(items, item)
	}
	return items, nil
}

func (h *Handler) fileProblems(ctx context.Context, userID int64, _ time.Time) ([]gen.Problem, error) {
	lost, err := h.Catalog.LostFiles(ctx, userID)
	if err != nil || lost.Files == 0 {
		return nil, err
	}
	return []gen.Problem{{
		Source: gen.ProblemSourceFile, Severity: gen.ProblemSeverityError, Event: "files_lost",
		Count: lost.Files, FirstAt: lost.FirstAt.Time, LastAt: lost.LastAt.Time,
		Subject: optionalName(lost.LastName), FileId: optionalUUID(lost.LastID),
	}}, nil
}

func (h *Handler) uploadProblems(ctx context.Context, userID int64, now time.Time) ([]gen.Problem, error) {
	stuck, err := h.Uploads.Stuck(ctx, userID, now)
	if err != nil {
		return nil, err
	}
	items := make([]gen.Problem, 0, len(stuck))
	for _, row := range stuck {
		item := gen.Problem{
			Source: gen.ProblemSourceUpload, Severity: gen.ProblemSeverityWarning, Event: "upload_" + row.Reason,
			Count: row.Uploads, FirstAt: row.FirstAt.Time, LastAt: row.LastAt.Time,
			Subject: optionalName(row.LastName), UploadId: optionalUUID(row.LastID),
		}
		if row.Reason != "expired" && row.Reason != "idle" {
			item.Severity, item.Event, item.Reason = gen.ProblemSeverityError, "upload_failed", gen.NewOptString(row.Reason)
		}
		items = append(items, item)
	}
	return items, nil
}

func (h *Handler) botProblems(ctx context.Context, userID int64, now time.Time) ([]gen.Problem, error) {
	rows, err := h.Bots.List(ctx, bots.ListInput{UserID: userID, Limit: problemBots})
	if err != nil {
		return nil, err
	}
	registered, err := h.Bots.Channels(ctx, userID)
	if err != nil {
		return nil, err
	}
	open, err := h.Jobs.OpenBotRuns(ctx, userID)
	if err != nil && !errors.Is(err, jobs.ErrRuntimeNotConfigured) {
		return nil, err
	}
	found := make(map[string]*gen.Problem)
	var items []*gen.Problem
	for _, row := range rows {
		report := bots.Report(row, registered)
		last := bots.LastFailure(row, report, now)
		if row.Enabled && report.Failed() == 0 && last.JobID == 0 && row.ConsecutiveFailures < problemBotFailures || !row.Enabled && !bots.WasOn(row) && last.Reason == "" {
			continue // healthy, or still being set up
		}
		at := last.At
		item := gen.Problem{
			Source: gen.ProblemSourceBot, Severity: gen.ProblemSeverityWarning, Event: "bot_failing", Count: 1, FirstAt: at, LastAt: at,
			Subject: gen.NewOptString(cmp.Or(row.Username.String, fmt.Sprintf("bot-%d", row.BotID))), BotId: gen.NewOptInt64(row.BotID),
		}
		if !row.Enabled {
			item.Severity, item.Event = gen.ProblemSeverityError, "bot_off"
		}
		item.Reason, item.TelegramError, item.JobId = optionalName(string(last.Reason)), optionalName(last.Error), optionalID(last.JobID)
		item.OpenJobId, item.NextTryAt = openRun(open, row.BotID)
		if last.Advice != "" {
			item.Advice = gen.NewOptBotAdvice(gen.BotAdvice(last.Advice))
		}
		if !last.Until.IsZero() {
			item.Until = gen.NewOptDateTime(last.Until)
		}
		key := problemID(item)
		same := found[key]
		if same == nil {
			found[key] = &item
			items = append(items, &item)
			continue
		}
		item.Count += same.Count
		item.FirstAt = earlier(same.FirstAt, item.FirstAt)
		if same.LastAt.After(item.LastAt) {
			same.Count, same.FirstAt = item.Count, item.FirstAt
			continue
		}
		*same = item
	}
	problems := make([]gen.Problem, 0, len(items))
	for _, item := range items {
		problems = append(problems, *item)
	}
	return problems, nil
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (h *Handler) channelProblems(ctx context.Context, userID int64, _ time.Time) ([]gen.Problem, error) {
	var items []gen.Problem
	selected, blocked, err := h.Channels.UploadsBlocked(ctx, userID)
	if err != nil {
		return nil, err
	}
	if blocked != nil {
		item := gen.Problem{
			Source: gen.ProblemSourceChannel, Severity: gen.ProblemSeverityError, Event: "channel_not_selected",
			Count: 1, FirstAt: h.Journal.Since(), LastAt: h.Journal.Since(),
		}
		if errors.Is(blocked, channels.ErrAutoCreateOff) {
			item.Event, item.FirstAt, item.LastAt = "channel_full", selected.UpdatedAt.Time, selected.UpdatedAt.Time
			item.Subject, item.ChannelId = optionalName(selected.Name), gen.NewOptInt64(selected.ChannelID)
		}
		items = append(items, item)
	} else if full, err := h.Channels.NearlyFull(ctx, userID); err != nil {
		return nil, err
	} else if full != nil {
		item := gen.Problem{
			Source: gen.ProblemSourceChannel, Severity: gen.ProblemSeverityWarning, Event: "channel_nearly_full",
			Count: 1, FirstAt: full.Since, LastAt: full.Since,
			Subject: optionalName(full.Channel.Name), ChannelId: gen.NewOptInt64(full.Channel.ChannelID),
		}
		if full.AutoCreate {
			item.Event = "channel_nearly_full_auto"
		}
		items = append(items, item)
	}
	unreadable, err := h.Channels.Unreadable(ctx, userID)
	if err != nil {
		return nil, err
	}
	for _, channel := range unreadable {
		items = append(items, gen.Problem{
			Source: gen.ProblemSourceChannel, Severity: gen.ProblemSeverityError, Event: "channel_unreadable",
			Count: 1, FirstAt: channel.CheckedAt.Time, LastAt: channel.CheckedAt.Time,
			Subject: optionalName(channel.Name), ChannelId: gen.NewOptInt64(channel.ChannelID),
		})
	}
	return items, nil
}

func (h *Handler) loginProblems(ctx context.Context, userID int64, now time.Time) ([]gen.Problem, error) {
	ends, ended, err := h.Auth.LoginEnd(ctx, userID)
	if err != nil {
		return nil, err
	}
	notice := min(loginEndNotice, h.Auth.RefreshTokenTTL()/4)
	item := gen.Problem{Source: gen.ProblemSourceLogin, Severity: gen.ProblemSeverityWarning, Event: "login_ending", Count: 1}
	switch {
	case ends.After(now.Add(notice)) || ends.IsZero() && ended.IsZero():
		return nil, nil
	case ends.After(now):
		item.FirstAt, item.LastAt, item.Until = ends.Add(-notice), ends.Add(-notice), gen.NewOptDateTime(ends)
	default:
		item.Severity, item.Event, item.FirstAt, item.LastAt = gen.ProblemSeverityError, "login_ended", ended, ended
	}
	return []gen.Problem{item}, nil
}

// clientProblems is one line for all disks: the ID of a line does not tell two computers apart.
func (h *Handler) clientProblems(_ context.Context, userID int64, now time.Time) ([]gen.Problem, error) {
	item := gen.Problem{Source: gen.ProblemSourceClient, Severity: gen.ProblemSeverityWarning, Event: "cache_disk_low"}
	for _, client := range h.clients.of(userID, now) {
		if client.diskLowAt.IsZero() || client.silent(now) {
			continue
		}
		if item.Count == 0 {
			item.FirstAt = client.diskLowAt
		}
		item.Count++
		item.FirstAt = earlier(item.FirstAt, client.diskLowAt)
		if !client.diskLowAt.Before(item.LastAt) {
			item.LastAt, item.Subject = client.diskLowAt, optionalName(client.status.Host)
		}
	}
	if item.Count == 0 {
		return nil, nil
	}
	return []gen.Problem{item}, nil
}

// serverProblems leaves out the lines of other users, and those of no user, unless an administrator asks.
func (h *Handler) serverProblems(ctx context.Context, userID int64, _ time.Time) ([]gen.Problem, error) {
	var visible func(user, account int64) bool
	if !HasAdminRole(ctx) {
		own, err := h.Bots.ListIDs(ctx, userID)
		if err != nil {
			return nil, err
		}
		own = append(own, userID)
		visible = func(user, account int64) bool {
			return user == userID || user == 0 && slices.Contains(own, account)
		}
	}
	faults := h.Journal.List(visible)
	items := make([]gen.Problem, 0, len(faults))
	for _, fault := range faults {
		item := gen.Problem{
			Source: gen.ProblemSourceServer, Severity: gen.ProblemSeverityWarning, Event: fault.Event,
			Count: fault.Count, FirstAt: fault.First, LastAt: fault.Last,
			Reason: optionalName(fault.Reason), Code: optionalName(fault.Code), TelegramError: optionalName(fault.TelegramError),
			Operation: optionalName(fault.Operation), Kind: optionalName(fault.Kind), RequestId: optionalName(fault.RequestID),
		}
		item.SqlState = optionalName(fault.SQLState)
		if fault.Status != 0 {
			item.Status = gen.NewOptInt32(int32(fault.Status))
		}
		if fault.Error {
			item.Severity = gen.ProblemSeverityError
		}
		if !fault.Until.IsZero() {
			item.Until = gen.NewOptDateTime(fault.Until)
		}
		if fault.JobID != 0 {
			item.JobId = gen.NewOptString(strconv.FormatInt(fault.JobID, 10))
		}
		if fault.BotID != 0 {
			item.BotId = gen.NewOptInt64(fault.BotID)
		}
		if fault.ChannelID != 0 {
			item.ChannelId = gen.NewOptInt64(fault.ChannelID)
		}
		if id, err := uuid.Parse(fault.FileID); err == nil {
			item.FileId = gen.NewOptUUID(gen.UUID(id))
		}
		if id, err := uuid.Parse(fault.UploadID); err == nil {
			item.UploadId = gen.NewOptUUID(gen.UUID(id))
		}
		items = append(items, item)
	}
	return items, nil
}

// nameProblems gives a line of the server log the name of what it concerns. Names of others stay out,
// also for an administrator.
func (h *Handler) nameProblems(ctx context.Context, userID int64, items []gen.Problem) error {
	var uploads, files []pgtype.UUID
	var botIDs, channelIDs []int64
	for _, item := range items {
		if item.Source != gen.ProblemSourceServer {
			continue
		}
		if item.UploadId.Set {
			uploads = append(uploads, dbtypes.UUID(uuid.UUID(item.UploadId.Value)))
		}
		if item.FileId.Set {
			files = append(files, dbtypes.UUID(uuid.UUID(item.FileId.Value)))
		}
		if item.BotId.Set {
			botIDs = append(botIDs, item.BotId.Value)
		}
		if item.Code.Value == channelUnavailable {
			channelIDs = append(channelIDs, item.ChannelId.Value)
		}
	}
	if len(uploads)+len(files)+len(botIDs)+len(channelIDs) == 0 {
		return nil
	}
	rows, err := h.Catalog.ProblemNames(ctx, userID, uploads, files, botIDs, channelIDs)
	if err != nil {
		return err
	}
	names := make(map[string]string, len(rows))
	for _, row := range rows {
		names[row.Kind+row.ID] = row.Name
	}
	for i := range items {
		item := &items[i]
		if item.Source == gen.ProblemSourceServer {
			if item.Code.Value == channelUnavailable { // the page says so of the channel, not of the upload
				item.Subject = optionalName(names["channel"+strconv.FormatInt(item.ChannelId.Value, 10)])
				continue
			}
			item.Subject = optionalName(cmp.Or(
				names["upload"+uuid.UUID(item.UploadId.Value).String()],
				names["file"+uuid.UUID(item.FileId.Value).String()],
				names["bot"+strconv.FormatInt(item.BotId.Value, 10)],
			))
		}
	}
	return nil
}

func optionalName(value string) gen.OptString {
	if value == "" {
		return gen.OptString{}
	}
	return gen.NewOptString(value)
}

func optionalUUID(id pgtype.UUID) gen.OptUUID {
	if !id.Valid {
		return gen.OptUUID{}
	}
	return gen.NewOptUUID(gen.UUID(id.Bytes))
}
