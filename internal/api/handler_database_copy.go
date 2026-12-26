package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/backup"
	"github.com/tgdrive/teldrive/v2/internal/shares"
)

const (
	copyTestTime  = time.Minute
	copyWriteIdle = 2 * time.Minute // a download holds a snapshot of the database
	copyOverdue   = 48 * time.Hour
)

// ownerCopies refuses everybody but the owner of the installation: a copy holds the data of all users
// and the keys of the server, and an administrator is a user whom the owner has given a role.
func (h *Handler) ownerCopies(ctx context.Context) (*backup.Service, error) {
	identity, ok := IdentityFromContext(ctx)
	if !ok {
		return nil, mapServiceError(ErrUnauthenticated)
	}
	if !HasRole(ctx, "owner") || identity.Source != "bearer" || identity.SessionID == uuid.Nil {
		return nil, problem(http.StatusForbidden, "forbidden", "only the owner of this installation may use the database copy, signed in with a browser", shares.ErrForbidden)
	}
	if h.Copies == nil {
		return nil, mapServiceError(ErrOperationUnavailable)
	}
	return h.Copies, nil
}

func mapCopyError(err error) error {
	switch {
	case errors.Is(err, backup.ErrRunning):
		return problem(http.StatusConflict, "database_copy_running", "a copy, a download or a test is running already", err)
	case errors.Is(err, backup.ErrNotConfigured):
		return problem(http.StatusConflict, "database_copy_not_configured", "the database copy is not set up completely", err)
	case errors.Is(err, backup.ErrNotTested), errors.Is(err, backup.ErrHostKeyUnknown):
		return problem(http.StatusConflict, "database_copy_not_tested", "test the connection with these settings first", err)
	case errors.Is(err, backup.ErrInvalidSettings):
		return problem(http.StatusUnprocessableEntity, "database_copy_invalid", err.Error(), err)
	}
	return mapServiceError(err)
}

func (h *Handler) GetDatabaseCopy(ctx context.Context) (gen.GetDatabaseCopyRes, error) {
	copies, err := h.ownerCopies(ctx)
	if err != nil {
		return nil, err
	}
	status, err := copies.Status(ctx)
	if err != nil {
		return nil, mapCopyError(err)
	}
	response := gen.DatabaseCopyStatus{
		Settings: databaseCopySettings(status.Settings), Runs: make([]gen.DatabaseCopyRun, len(status.Runs)), KeptCopies: backup.KeptCopies,
	}
	for i, run := range status.Runs {
		response.Runs[i] = databaseCopyRun(run)
	}
	if status.LastGood != nil {
		response.LastGood = gen.NewOptDatabaseCopyRun(databaseCopyRun(*status.LastGood))
	}
	if status.Hold != nil {
		response.Hold = gen.NewOptDatabaseCopyHold(gen.DatabaseCopyHold{CopiedAt: status.Hold.CopiedAt, RestoredAt: status.Hold.RestoredAt})
	}
	return &response, nil
}

func (h *Handler) UpdateDatabaseCopy(ctx context.Context, req *gen.DatabaseCopySettingsUpdate) (gen.UpdateDatabaseCopyRes, error) {
	copies, err := h.ownerCopies(ctx)
	if err != nil {
		return nil, err
	}
	input := backup.SettingsInput{
		Enabled: req.Enabled, MinuteOfDay: int(req.MinuteOfDay), Host: req.Host, Port: int(req.Port), Username: req.Username, Folder: req.Folder,
	}
	if password := req.Password.Value; password != "" {
		input.Password = &password
	}
	settings, err := copies.Save(ctx, input)
	if err != nil {
		return nil, mapCopyError(err)
	}
	response := databaseCopySettings(settings)
	return &response, nil
}

// TestDatabaseCopy answers 200 also when the other machine fails: the request itself was carried out.
func (h *Handler) TestDatabaseCopy(ctx context.Context, req *gen.DatabaseCopyTestRequest) (gen.TestDatabaseCopyRes, error) {
	copies, err := h.ownerCopies(ctx)
	if err != nil {
		return nil, err
	}
	testCtx, cancel := context.WithTimeout(ctx, copyTestTime)
	defer cancel()
	result, err := copies.Test(testCtx, req.TrustFingerprint.Value)
	response := gen.DatabaseCopyTestResult{Succeeded: err == nil, Trusted: result.Trusted, HostKeyFingerprint: optionalName(result.HostKeyFingerprint)}
	if result.FreeBytes != nil {
		response.FreeBytes = gen.NewOptInt64(int64(min(*result.FreeBytes, 1<<62)))
	}
	if err != nil {
		mapped := mapCopyError(err)
		if p, ok := errors.AsType[*Problem](mapped); ctx.Err() != nil || isPgxError(err) || ok && p.Status == http.StatusConflict {
			return nil, mapped
		}
		response.ErrorCode, response.ErrorMessage = gen.NewOptString(backup.ErrorCode(err)), gen.NewOptString(backup.ErrorText(err))
	}
	return &response, nil
}

func (h *Handler) ForgetDatabaseCopyHostKey(ctx context.Context) (gen.ForgetDatabaseCopyHostKeyRes, error) {
	copies, err := h.ownerCopies(ctx)
	if err != nil {
		return nil, err
	}
	if err := copies.ForgetHostKey(ctx); err != nil {
		return nil, mapCopyError(err)
	}
	return &gen.ForgetDatabaseCopyHostKeyNoContent{}, nil
}

func (h *Handler) StartDatabaseCopy(ctx context.Context) (gen.StartDatabaseCopyRes, error) {
	copies, err := h.ownerCopies(ctx)
	if err != nil {
		return nil, err
	}
	run, err := copies.Start(ctx)
	if err != nil {
		return nil, mapCopyError(err)
	}
	response := databaseCopyRun(run)
	return &response, nil
}

func (h *RawHandler) DownloadDatabaseCopy(ctx context.Context, params gen.DownloadDatabaseCopyParams, w http.ResponseWriter) error {
	if h.handler == nil {
		return mapServiceError(ErrOperationUnavailable)
	}
	copies, err := h.handler.ownerCopies(ctx)
	if err != nil {
		return err
	}
	// A link of another site brings the cookie along, and each copy is work for the database.
	if site := params.SecFetchSite.Or("same-origin"); site != "same-origin" && site != "none" {
		return problem(http.StatusForbidden, "csrf_rejected", "the browser request did not originate from this Teldrive server", nil)
	}
	return sendCopy(ctx, idleWriter(ctx, w, h.handler.StreamReadIdle, copyWriteIdle), copies.Write)
}

func sendCopy(ctx context.Context, w http.ResponseWriter, write func(context.Context, io.Writer) error) error {
	file := &copyDownload{ctx: ctx, w: w}
	err := write(ctx, file)
	if err == nil {
		return nil
	}
	if !file.started {
		return mapCopyError(err)
	}
	if ctx.Err() == nil && file.failed == nil {
		slog.ErrorContext(ctx, "database_copy.download_failed", "error", err)
	}
	// There is no Content-Length: only a connection that breaks off tells the browser that the file is not whole.
	panic(http.ErrAbortHandler)
}

// copyDownload sends the headers with the first byte, so that an earlier failure still gets its own answer.
type copyDownload struct {
	ctx     context.Context
	w       http.ResponseWriter
	started bool
	failed  error
}

func (d *copyDownload) Write(p []byte) (int, error) {
	if !d.started {
		d.started = true
		header := d.w.Header()
		header.Set("Content-Type", "application/octet-stream")
		header.Set("Content-Disposition", contentDisposition(backup.DownloadName(time.Now()), true))
		header.Set("Cache-Control", "no-store")
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("X-Accel-Buffering", "no")
		NoteFirstByte(d.ctx)
		d.w.WriteHeader(http.StatusOK)
	}
	n, err := d.w.Write(p)
	if err != nil {
		d.failed = err
	}
	return n, err
}

func databaseCopySettings(settings backup.Settings) gen.DatabaseCopySettings {
	return gen.DatabaseCopySettings{
		Enabled: settings.Enabled, MinuteOfDay: int32(settings.MinuteOfDay), Host: settings.Host, Port: int32(settings.Port),
		Username: settings.Username, Folder: settings.Folder, PasswordSet: settings.PasswordSet, PublicKey: settings.PublicKey,
		HostKeyFingerprint: optionalName(settings.HostKeyFingerprint), TestedAt: optionalTime(settings.TestedAt),
	}
}

func databaseCopyRun(run backup.Run) gen.DatabaseCopyRun {
	result := gen.DatabaseCopyRun{
		ID: apiUUID(run.ID), Scheduled: run.Scheduled, State: gen.DatabaseCopyState(run.State), StartedAt: run.StartedAt,
		FinishedAt: optionalTime(run.FinishedAt), FileName: run.FileName, ErrorCode: optionalName(run.ErrorCode), ErrorMessage: optionalName(run.ErrorMessage),
	}
	if run.SizeBytes != nil {
		result.SizeBytes = gen.NewOptInt64(*run.SizeBytes)
	}
	if run.Rows != nil {
		result.Rows = gen.NewOptInt64(*run.Rows)
	}
	if run.Progress != nil {
		result.SentBytes, result.CheckedBytes = gen.NewOptInt64(run.Progress.SentBytes), gen.NewOptInt64(run.Progress.CheckedBytes)
	}
	return result
}

func optionalTime(value *time.Time) gen.OptDateTime {
	if value == nil {
		return gen.OptDateTime{}
	}
	return gen.NewOptDateTime(*value)
}

// copyProblems tells only the owner: nobody else can open the page of the copy.
func (h *Handler) copyProblems(ctx context.Context, _ int64, _ time.Time) ([]gen.Problem, error) {
	if h.Copies == nil || !HasRole(ctx, "owner") {
		return nil, nil
	}
	health, err := h.Copies.Health(ctx)
	if err != nil {
		return nil, err
	}
	return copyProblemsOf(health, health.Now), nil
}

// copyProblemsOf takes a time in the future, which a clock that was wrong has left, as not known.
func copyProblemsOf(health backup.Health, now time.Time) []gen.Problem {
	var items []gen.Problem
	add := func(event string, severity gen.ProblemSeverity, at time.Time) *gen.Problem {
		if at.After(now) {
			at = now
		}
		items = append(items, gen.Problem{Source: gen.ProblemSourceCopy, Severity: severity, Event: event, Count: 1, FirstAt: at, LastAt: at})
		return &items[len(items)-1]
	}
	if health.Hold != nil {
		add("workers_held", gen.ProblemSeverityWarning, health.Hold.RestoredAt)
	}
	// With the daily copy off, a failure of a copy by hand is news for a while and then history.
	if last := health.Last; last != nil && last.State == "failed" && last.FinishedAt != nil && (health.Enabled || !last.FinishedAt.After(now) && now.Sub(*last.FinishedAt) < copyOverdue) {
		add("copy_failed", gen.ProblemSeverityError, *last.FinishedAt).Reason = optionalName(last.ErrorCode)
	}
	if health.Enabled {
		since := health.ChangedAt
		if health.LastGood != nil {
			since = health.LastGood.StartedAt
		}
		if late := since.Add(copyOverdue); late.Before(now) || since.After(now) {
			add("copy_overdue", gen.ProblemSeverityError, late)
		}
	}
	return items
}
