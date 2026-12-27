package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/ogen-go/ogen/ogenerrors"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/events"
	"github.com/tgdrive/teldrive/v2/internal/fileops"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/shares"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

type Problem struct {
	Status  int
	Code    string
	Message string
	Cause   error
}

func (p *Problem) Error() string {
	if p.Cause == nil {
		return p.Message
	}
	return p.Message + ": " + p.Cause.Error()
}
func (p *Problem) Unwrap() error { return p.Cause }

func problem(status int, code, message string, cause error) error {
	return &Problem{Status: status, Code: code, Message: message, Cause: cause}
}

// noCredential is the reason of a request that names nobody, such as the first one of a signed-out browser.
const noCredential = "no_credential"

func authFailureReason(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, authn.ErrInvalidCredential):
		return "invalid_credential"
	case errors.Is(err, authn.ErrPasswordInvalid):
		return "password_invalid"
	case errors.Is(err, authn.ErrUserNotAllowed):
		return "user_not_allowed"
	case errors.Is(err, shares.ErrPasswordNeeded):
		return "share_password_required"
	case errors.Is(err, shares.ErrInvalidPassword):
		return "share_password_invalid"
	case errors.Is(err, ogenerrors.ErrSecurityRequirementIsNotSatisfied):
		return noCredential
	case errors.Is(err, ErrUnauthenticated):
		return "unauthenticated"
	default:
		return "other"
	}
}

func mapServiceError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, uploads.ErrRecoveryChanged):
		return problem(http.StatusPreconditionFailed, "upload_recovery_changed", "upload recovery incarnation changed", err)
	case errors.Is(err, uploads.ErrGuardConflict):
		return problem(http.StatusPreconditionFailed, "upload_destination_changed", "upload destination changed", err)
	case errors.Is(err, uploads.ErrGuardedRouteRequired):
		return problem(http.StatusConflict, "conflict", "upload route does not match the session", err)
	case errors.Is(err, uploads.ErrParentUnavailable), errors.Is(err, catalog.ErrParentUnavailable), errors.Is(err, lifecycle.ErrCopyDestinationUnavailable):
		return problem(http.StatusConflict, "upload_parent_unavailable", "upload destination folder is unavailable", err)
	case errors.Is(err, fileops.ErrCopyFailed):
		// Final all the same: released rclone clients copy again with a new key only after a 5xx.
		return problem(http.StatusServiceUnavailable, "copy_failed", "the copy failed and created nothing; try again with a new Idempotency-Key", err)
	case errors.Is(err, fileops.ErrCopyConflict):
		return problem(http.StatusConflict, "copy_conflict", "the copy ended in a conflict and created nothing; try again with a new Idempotency-Key", err)
	case errors.Is(err, lifecycle.ErrChannelWriteUnavailable), errors.Is(err, lifecycle.ErrRequestMismatch), errors.Is(err, jobs.ErrReceiptRetryUnavailable):
		return problem(http.StatusConflict, "conflict", "operation conflicts with current state", err)
	case errors.Is(err, context.Canceled):
		return err
	case logging.DatabaseErrorKind(err) == logging.ErrorKindDBConnectFailed: // may be a connect timeout, which is not the request's deadline
		return problem(http.StatusServiceUnavailable, "service_unavailable", "database is temporarily unavailable", err)
	case errors.Is(err, context.DeadlineExceeded):
		return problem(http.StatusGatewayTimeout, "request_timeout", "request timed out", err)
	case floodWait(err) > 0:
		return problem(http.StatusServiceUnavailable, "service_unavailable", "Telegram asked to wait before the next request", err)
	case errors.As(err, new(*telegramstore.LoginLostError)):
		return problem(http.StatusServiceUnavailable, "telegram_login_lost", "the Telegram sign-in has expired; sign in again", err)
	case errors.Is(err, authn.ErrPasswordInvalid):
		return problem(http.StatusUnauthorized, "telegram_password_invalid", "Telegram two-step password is invalid", err)
	case errors.Is(err, ErrUnauthenticated), errors.Is(err, authn.ErrInvalidCredential), errors.Is(err, authn.ErrUserNotAllowed):
		return problem(http.StatusUnauthorized, "unauthorized", "authentication is required", err)
	case errors.Is(err, shares.ErrPasswordNeeded), errors.Is(err, shares.ErrInvalidPassword):
		return problem(http.StatusUnauthorized, "share_password_required", "a valid share password is required", err)
	case errors.Is(err, shares.ErrForbidden):
		return problem(http.StatusForbidden, "forbidden", "operation is not permitted", err)
	case errors.Is(err, events.ErrInvalidCursor):
		return problem(http.StatusUnprocessableEntity, "invalid_event_cursor", "event cursor is invalid", err)
	case errors.Is(err, events.ErrTooManyConnections):
		return problem(http.StatusTooManyRequests, "too_many_event_streams", "too many event streams are open", err)
	case errors.Is(err, events.ErrServiceClosed), errors.Is(err, ErrOperationUnavailable), errors.Is(err, transfer.ErrUploadNotConfigured), errors.Is(err, transfer.ErrDownloadNotConfigured):
		return problem(http.StatusServiceUnavailable, "service_unavailable", "operation is not available", err)
	case errors.Is(err, catalog.ErrNotFound), errors.Is(err, uploads.ErrNotFound), errors.Is(err, authn.ErrSessionNotFound), errors.Is(err, authn.ErrAPIKeyNotFound), errors.Is(err, bots.ErrNotFound), errors.Is(err, channels.ErrInvalidChannel), errors.Is(err, shares.ErrNotFound), errors.Is(err, fileops.ErrNotFound):
		return problem(http.StatusNotFound, "not_found", "resource was not found", err)
	case errors.Is(err, telegramstore.ErrMessageNotFound), errors.Is(err, telegramstore.ErrDocumentNotFound):
		return problem(http.StatusGone, "content_unavailable", "file content is unavailable", err)
	case isContentDamaged(err):
		return problem(http.StatusGone, "content_unavailable", "a part of the file content is damaged; upload the file again", err)
	case errors.Is(err, uploads.ErrExpired):
		return problem(http.StatusGone, "upload_expired", "upload session has expired", err)
	case errors.Is(err, shares.ErrExpired):
		return problem(http.StatusGone, "share_expired", "share has expired or reached its download limit", err)
	case errors.Is(err, authn.ErrFlowNotFound):
		return problem(http.StatusGone, "login_expired", "login flow has expired", err)
	case errors.Is(err, uploads.ErrPartBusy):
		return problem(http.StatusConflict, "upload_part_busy", "upload part is still being uploaded; retry after the active attempt finishes", err)
	case errors.Is(err, uploads.ErrPartConflict):
		return problem(http.StatusConflict, "upload_part_conflict", "upload part size or checksum differs from the stored part", err)
	case errors.Is(err, uploads.ErrIncomplete):
		return problem(http.StatusConflict, "upload_incomplete", "upload parts do not cover the completion manifest", err)
	case errors.Is(err, transfer.ErrBodyTooShort), errors.Is(err, transfer.ErrBodyTooLong):
		return problem(http.StatusUnprocessableEntity, "invalid_request", "upload body length does not match", err)
	case errors.Is(err, uploads.ErrInvalidState):
		return problem(http.StatusConflict, "upload_invalid_state", "upload session is no longer open", err)
	case errors.Is(err, uploads.ErrNameConflict):
		return problem(http.StatusConflict, "upload_name_conflict", "destination name already exists", err)
	case errors.Is(err, channels.ErrChannelDeleting):
		return problem(http.StatusConflict, "channel_deleting", "channel is already being deleted; try again in two minutes if it is still listed", err)
	case errors.Is(err, lifecycle.ErrWorkersHeld):
		return problem(http.StatusConflict, "workers_held", "this database was restored from a copy; nothing is deleted in Telegram until its files are checked and \"teldrive resume-workers\" has run on the server", err)
	case errors.Is(err, jobs.ErrLibraryCheckRunning):
		return problem(http.StatusConflict, "library_check_running", "a check of your library is already waiting or running", err)
	case errors.Is(err, channels.ErrNoSelected):
		return problem(http.StatusConflict, "channel_not_selected", "no storage channel is selected and automatic channel creation is off; select a channel in the settings", err)
	case errors.Is(err, channels.ErrAutoCreateOff):
		return problem(http.StatusConflict, "channel_full", "the selected storage channel is full or unavailable and automatic channel creation is off; select another channel in the settings", err)
	case errors.As(err, new(*telegramstore.ChannelUnavailableError)):
		return problem(http.StatusConflict, channelUnavailable, "Telegram no longer has the storage channel, or it is closed to your account; create or select another channel in the settings", err)
	case errors.As(err, new(*telegramstore.BotsRefusedError)):
		message := "Telegram refused too many bots in the new storage channel; the server log names the reason"
		if refused, _ := errors.AsType[*telegramstore.BotsRefusedError](err); refused.AdminLimit() {
			message = "the new storage channel takes no more administrators; remove bots, then try again"
		}
		return problem(http.StatusConflict, "channel_bots_refused", message, err)
	case errors.Is(err, fileops.ErrCopyReplacesSource):
		return problem(http.StatusConflict, "conflict", "a copy cannot replace its source, a folder that contains it or an entry of another kind; choose another name", err)
	case errors.Is(err, catalog.ErrConflict), errors.Is(err, catalog.ErrCycle), errors.Is(err, channels.ErrSelectedChannel), errors.Is(err, channels.ErrChannelInUse), errors.Is(err, channels.ErrChannelFull), errors.Is(err, channels.ErrChannelUnhealthy), errors.Is(err, fileops.ErrNotTrashed):
		return problem(http.StatusConflict, "conflict", "operation conflicts with current state", err)
	case errors.Is(err, catalog.ErrPrecondition):
		return problem(http.StatusPreconditionFailed, "precondition_failed", "resource generation does not match", err)
	case errors.Is(err, transfer.ErrRangeNotSatisfiable):
		return problem(http.StatusRequestedRangeNotSatisfiable, "range_not_satisfiable", "requested byte range is not satisfiable", err)
	case errors.Is(err, fileops.ErrCopyTooLarge):
		return problem(http.StatusUnprocessableEntity, "copy_too_large", "folder has too many files for one copy; copy its subfolders one at a time", err)
	case errors.Is(err, catalog.ErrTrashTooLarge):
		return problem(http.StatusUnprocessableEntity, "trash_too_large", "folder has too many entries for one step; trash its subfolders one at a time", err)
	case errors.Is(err, catalog.ErrRestoreTooLarge):
		return problem(http.StatusUnprocessableEntity, "restore_too_large", "folder has too many entries for one step; restore it when the server is less busy", err)
	case errors.Is(err, uploads.ErrHashMismatch), errors.Is(err, transfer.ErrChecksumMismatch):
		return problem(http.StatusUnprocessableEntity, "hash_mismatch", "content hash does not match", err)
	case errors.Is(err, catalog.ErrInvalidName), errors.Is(err, catalog.ErrInvalidParent), errors.Is(err, catalog.ErrInvalidOwner), errors.Is(err, uploads.ErrInvalidInput), errors.Is(err, uploads.ErrInvalidParent), errors.Is(err, uploads.ErrInvalidChannel), errors.Is(err, uploads.ErrUnsupportedConflictPolicy), errors.Is(err, transfer.ErrInvalidUpload), errors.Is(err, transfer.ErrInvalidDownload), errors.Is(err, authn.ErrInvalidInput), errors.Is(err, authn.ErrCodeInvalid), errors.Is(err, bots.ErrInvalidInput), errors.Is(err, bots.ErrNotBot), errors.Is(err, shares.ErrInvalidInput), errors.Is(err, fileops.ErrInvalidInput):
		return problem(http.StatusUnprocessableEntity, "invalid_request", "request is invalid", err)
	case errors.Is(err, dbtypes.ErrDate):
		return problem(http.StatusUnprocessableEntity, "invalid_request", dbtypes.ErrDate.Error(), err)
	case refusedText(err):
		return problem(http.StatusUnprocessableEntity, "invalid_request", "a name is blank or has a character that cannot be stored", err)
	case dbUnavailable(err):
		return problem(http.StatusServiceUnavailable, "service_unavailable", "database is temporarily unavailable", err)
	default:
		return problem(http.StatusInternalServerError, "internal_error", "request failed", err)
	}
}

// channelUnavailable is the code of telegramstore.ChannelUnavailableError.
const channelUnavailable = "channel_unavailable"

// floodWait is how long Telegram asked to wait, or 0.
func floodWait(err error) time.Duration {
	wait, _ := tgerr.AsFloodWait(err)
	return wait
}

func dbUnavailable(err error) bool { return logging.DatabaseErrorKind(err) != "" }

// refusedText reports a NUL character or a name that the ..._not_blank checks of the tables refuse.
func refusedText(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (pgErr.Code == "22021" || pgErr.Code == "22P05" || pgErr.Code == "23514" && strings.HasSuffix(pgErr.ConstraintName, "_not_blank"))
}

// isPgxError recognises server errors and pgconn's unexported ones, which share only the SafeToRetry method.
func isPgxError(err error) bool {
	var driverErr interface{ SafeToRetry() bool }
	return logging.SQLState(err) != "" || errors.As(err, &driverErr)
}

func ErrorHandler(ctx context.Context, w http.ResponseWriter, r *http.Request, err error) {
	var p *Problem
	canceled := errors.Is(ctx.Err(), context.Canceled)
	interrupted := canceled || errors.Is(err, context.Canceled) && !errors.As(err, &p)
	failed := !errors.Is(err, context.Canceled)
	if interrupted {
		// Without an answer net/http sends an empty 200, which a connected client takes for success.
		err = problem(http.StatusServiceUnavailable, "service_unavailable", "request was interrupted; retry", err)
	}
	requestID := middleware.GetReqID(ctx)
	status := http.StatusInternalServerError
	code := "internal_error"
	message := "request failed"
	var securityErr *ogenerrors.SecurityError
	var decodeRequestErr *ogenerrors.DecodeRequestError
	var decodeParamsErr *ogenerrors.DecodeParamsError
	var tooLargeErr *http.MaxBytesError
	switch {
	case errors.Is(err, ErrAuthUnavailable):
		status = http.StatusServiceUnavailable
		code = "auth_unavailable"
		message = "authentication is temporarily unavailable"
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, events.ErrTooManyConnections):
		status = http.StatusTooManyRequests
		code = "too_many_event_streams"
		message = "too many event streams are open"
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, context.DeadlineExceeded):
		status = http.StatusGatewayTimeout
		code = "request_timeout"
		message = "request timed out"
	case errors.As(err, &securityErr), errors.Is(err, ErrUnauthenticated):
		status = http.StatusUnauthorized
		code = "unauthorized"
		message = "authentication is required"
	case errors.As(err, &tooLargeErr):
		status = http.StatusRequestEntityTooLarge
		code = "request_too_large"
		message = "request body is too large"
	case errors.As(err, &decodeRequestErr), errors.As(err, &decodeParamsErr):
		if decodeParamsErr != nil && decodeParamsErr.OperationContext.Name == gen.StreamEventsOperation {
			facts := streamQueryContext(ctx)
			if facts.modePresent && !facts.modeValid {
				status = http.StatusUnprocessableEntity
				code = "invalid_event_mode"
				message = "event stream mode is invalid"
				break
			}
			if facts.modeValid && facts.afterPresent {
				status = http.StatusUnprocessableEntity
				code = "invalid_event_cursor"
				message = "event cursor is invalid"
				break
			}
		}
		status = http.StatusBadRequest
		code = "invalid_request"
		message = "request could not be decoded"
	case errors.Is(err, ErrOperationUnavailable):
		status = http.StatusServiceUnavailable
		code = "service_unavailable"
		message = "operation is not available"
	}
	if errors.As(err, &p) {
		if p.Status >= 400 && p.Status <= 599 {
			status = p.Status
		}
		if p.Code != "" {
			code = p.Code
		}
		if p.Message != "" {
			message = p.Message
		}
	}
	if lost, ok := errors.AsType[*telegramstore.LoginLostError](err); ok {
		if identity, _ := principal.FromContext(ctx); identity.UserID != lost.UserID {
			code, message = "service_unavailable", "operation is not available" // a visitor cannot sign in for the owner
		}
	}
	gone, unavailable := errors.AsType[*telegramstore.ChannelUnavailableError](err)
	unavailable = unavailable && code == channelUnavailable
	if unavailable {
		if identity, _ := principal.FromContext(ctx); identity.UserID != gone.UserID {
			message = "the storage channel of this folder is not available; its owner has to select another one"
		}
	}
	if interrupted || status == http.StatusGatewayTimeout || (status == http.StatusServiceUnavailable && dbUnavailable(err)) {
		w.Header().Set("Retry-After", "1")
	} else if wait := floodWait(err); wait > 0 && status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", strconv.Itoa(int(wait/time.Second)))
	}
	notes := requestNotes(ctx)
	if notes != nil {
		notes.Attrs = append(notes.Attrs, slog.String("code", code))
		identity, ok := principal.FromContext(ctx)
		if unavailable { // only the owner can select another channel, so the line is for the owner
			identity.UserID, ok = gone.UserID, true
		}
		if ok {
			notes.Attrs = append(notes.Attrs, slog.Int64("user_id", identity.UserID))
		}
		if part, ok := errors.AsType[*transfer.PartError](err); ok {
			notes.Attrs = append(notes.Attrs, slog.Any("upload_id", part.UploadID), slog.Any("part", part.PartNo), slog.String("reason", part.Reason),
				slog.String("consequence", "this part is not stored; the client has to send it again"))
		}
	}
	if unavailable && notes != nil {
		notes.Attrs = append(append(notes.Attrs, slog.Int64("channel_id", gone.ChannelID)), failureAttrs(err)...)
	}
	if status >= http.StatusInternalServerError && (failed || !canceled) {
		attrs := failureAttrs(err)
		if notes != nil {
			notes.Attrs, notes.Failed = append(notes.Attrs, attrs...), failed
		} else {
			level := slog.LevelError
			if canceled {
				level = slog.LevelWarn
			}
			slog.LogAttrs(ctx, level, "api.request_failed", append(attrs, slog.Int("status", status), slog.String("code", code), slog.String("request_id", requestID))...)
		}
	}
	if status == http.StatusUnauthorized {
		reason := authFailureReason(err)
		if reason == noCredential && (r.Header.Get("Authorization") != "" || len(r.CookiesNamed(refreshCookieName)) > 0) {
			reason = "invalid_credential" // of another form, or the cookie of a session that has ended
		}
		metrics.ObserveAuthFailure(reason)
		level := slog.LevelWarn
		if reason == noCredential {
			level = slog.LevelInfo
			if notes != nil {
				notes.SignedOut = true
			}
		}
		slog.Log(ctx, level, "api.auth_failed", "status", status, "code", code, "request_id", requestID, "reason", reason)
	}
	if responseStarted(w) {
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"code": code, "message": message,
		},
	})
}

// responseStarted asks the access logger's writer, which wraps every API route, whether a status was sent.
func responseStarted(w http.ResponseWriter) bool {
	for {
		if recorder, ok := w.(interface{ Status() int }); ok && recorder.Status() != 0 {
			return true
		}
		wrapper, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return false
		}
		w = wrapper.Unwrap()
	}
}

func NewServer(handler *Handler, security *Security, opts ...gen.ServerOption) (*Server, error) {
	opts = append([]gen.ServerOption{gen.WithErrorHandler(ErrorHandler)}, opts...)
	generated, err := gen.NewServer(handler, NewRawHandler(handler), security, opts...)
	if err != nil {
		return nil, err
	}
	server := streamQueryFactsHandler(boundRequestBodies(handler, generated, generated))
	var result http.Handler = server
	if security != nil && security.publicFileContent {
		result = publicFileContentHandler(server)
	}
	return &Server{Handler: result, routes: generated}, nil
}

type streamQueryFactsKey struct{}

type streamQueryFacts struct {
	modePresent  bool
	modeValid    bool
	afterPresent bool
}

// streamQueryFactsHandler records ordered-mode and raw after presence before
// ogen decodes parameters. It never responds or rejects; malformed escapes are
// classified from raw keys so ordered cursor rejection survives decode errors.
func streamQueryFactsHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/events" {
			next.ServeHTTP(w, r)
			return
		}
		facts := classifyStreamQuery(r.URL.RawQuery)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), streamQueryFactsKey{}, facts)))
	})
}

func classifyStreamQuery(rawQuery string) streamQueryFacts {
	var facts streamQueryFacts
	modeCount, orderedCount := 0, 0
	for _, part := range strings.Split(rawQuery, "&") {
		if part == "" {
			continue
		}
		key, value, _ := strings.Cut(part, "=")
		decodedKey, err := url.QueryUnescape(key)
		if err != nil {
			continue
		}
		switch decodedKey {
		case "after":
			facts.afterPresent = true
		case "mode":
			modeCount++
			if decoded, err := url.QueryUnescape(value); err == nil && decoded == "ordered" {
				orderedCount++
			}
		}
	}
	facts.modePresent = modeCount > 0
	facts.modeValid = modeCount == 1 && orderedCount == 1
	return facts
}

func streamQueryContext(ctx context.Context) streamQueryFacts {
	facts, _ := ctx.Value(streamQueryFactsKey{}).(streamQueryFacts)
	return facts
}

func isOrderedStreamRequest(ctx context.Context) bool {
	return streamQueryContext(ctx).modeValid
}

func streamAfterPresent(ctx context.Context) bool {
	return streamQueryContext(ctx).afterPresent
}

// publicFileContentHandler activates the configured bypass only for the two
// file-content URL patterns (with and without a filename), for GET and HEAD.
// ogen invokes its security handler only when a credential is present, so a
// private context marker and an internal bearer credential trigger that check.
func publicFileContentHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if !isFileContentRequest(r) || query.Has("w") || query.Has("h") || query.Has("q") {
			next.ServeHTTP(w, r)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), publicFileContentContextKey{}, true))
		r.Header = r.Header.Clone()
		r.Header.Del("Cookie")
		r.Header.Del("X-Api-Key")
		r.Header.Set("Authorization", "Bearer "+publicFileContentToken)
		next.ServeHTTP(w, r)
	})
}

func isFileContentRequest(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	parts := strings.Split(r.URL.Path, "/")
	if (len(parts) != 5 && len(parts) != 6) ||
		parts[0] != "" || parts[1] != "v1" || parts[2] != "files" || parts[4] != "content" {
		return false
	}
	if _, err := uuid.Parse(parts[3]); err != nil {
		return false
	}
	return len(parts) == 5 || parts[5] != ""
}

func generationETag(generation int64) gen.ETag {
	return gen.ETag(fmt.Sprintf(`"%d"`, generation))
}

func parseGenerationETag(value gen.OptETag) (*int64, error) {
	etag, ok := value.Get()
	if !ok {
		return nil, nil
	}
	raw := strings.TrimSpace(string(etag))
	raw = strings.TrimPrefix(raw, "W/")
	raw = strings.Trim(raw, `"`)
	generation, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || generation < 0 {
		return nil, errors.New("invalid generation ETag")
	}
	return &generation, nil
}

func googleUUID(value gen.UUID) uuid.UUID { return uuid.UUID(value) }
func apiUUID(value uuid.UUID) gen.UUID    { return gen.UUID(value) }

func optionalAPIUUID(value pgtype.UUID) gen.OptUUID {
	id, ok := dbtypes.GoogleUUID(value)
	if !ok {
		return gen.OptUUID{}
	}
	return gen.NewOptUUID(apiUUID(id))
}

func optionalGoogleUUID(value gen.OptUUID) *uuid.UUID {
	id, ok := value.Get()
	if !ok {
		return nil
	}
	converted := googleUUID(id)
	return &converted
}

func fileEntry(file *sqlcgen.File) (gen.FileEntry, error) {
	id, ok := dbtypes.GoogleUUID(file.ID)
	if !ok {
		return gen.FileEntry{}, errors.New("file has invalid id")
	}
	entry := gen.FileEntry{
		ID: apiUUID(id), ParentId: optionalAPIUUID(file.ParentID), Name: file.Name,
		Kind: gen.FileKind(file.Kind), Encryption: file.Encryption,
		Status: gen.FileStatus(file.Status), ModTime: file.ModTime.Time, Generation: file.Generation,
		CreatedAt: file.CreatedAt.Time, UpdatedAt: file.UpdatedAt.Time,
	}
	if file.MimeType.Valid {
		entry.MimeType = gen.NewOptString(file.MimeType.String)
	}
	if file.Size.Valid {
		entry.Size = gen.NewOptInt64(file.Size.Int64)
	}
	if file.HashAlgorithm.Valid && file.HashValue.Valid {
		entry.Hash = gen.NewOptFileHash(gen.FileHash{
			Algorithm: gen.HashAlgorithm(file.HashAlgorithm.String), Value: gen.Checksum(file.HashValue.String),
		})
	}
	return entry, nil
}

func uploadSession(session *sqlcgen.UploadSession) (gen.UploadSession, error) {
	id, ok := dbtypes.GoogleUUID(session.ID)
	if !ok {
		return gen.UploadSession{}, errors.New("upload has invalid id")
	}
	result := gen.UploadSession{
		ID: apiUUID(id), ParentId: optionalAPIUUID(session.ParentID), Name: session.Name,
		ExpectedSize: session.ExpectedSize, ModTime: session.ModTime.Time,
		Encryption: session.Encryption, ConflictPolicy: gen.NameConflictPolicy(session.ConflictPolicy),
		PartSize: session.PartSize, State: gen.UploadState(session.State), ExpiresAt: session.ExpiresAt.Time,
		CreatedAt: session.CreatedAt.Time, FileId: optionalAPIUUID(session.FileID),
		RequiresCompletionManifest: true,
	}
	if session.ExpectedHashAlgorithm.Valid && session.ExpectedHashValue.Valid {
		result.ExpectedHash = gen.NewOptFileHash(gen.FileHash{
			Algorithm: gen.HashAlgorithm(session.ExpectedHashAlgorithm.String), Value: gen.Checksum(session.ExpectedHashValue.String),
		})
	}
	if session.MimeType.Valid {
		result.MimeType = gen.NewOptString(session.MimeType.String)
	}
	if session.CompletedAt.Valid {
		result.CompletedAt = gen.NewOptDateTime(session.CompletedAt.Time)
	}
	return result, nil
}

func uploadPart(part *sqlcgen.UploadPart) (gen.UploadPart, error) {
	uploadID, ok := dbtypes.GoogleUUID(part.UploadID)
	if !ok {
		return gen.UploadPart{}, errors.New("upload part has invalid upload id")
	}
	result := gen.UploadPart{
		UploadId: apiUUID(uploadID), PartNo: part.PartNo, State: gen.UploadPartState(part.State),
		PlainSize: part.PlainSize, CreatedAt: part.CreatedAt.Time, UpdatedAt: part.UpdatedAt.Time,
	}
	if part.StoredSize.Valid {
		result.StoredSize = gen.NewOptInt64(part.StoredSize.Int64)
	}
	if part.Checksum.Valid {
		result.Checksum = gen.NewOptChecksum(gen.Checksum(part.Checksum.String))
	}
	return result, nil
}

func encodeCursor(value any) gen.OptCursor {
	data, err := json.Marshal(value)
	if err != nil {
		return gen.OptCursor{}
	}
	return gen.NewOptCursor(gen.Cursor(base64.RawURLEncoding.EncodeToString(data)))
}

func decodeCursor(value gen.OptCursor, target any) error {
	cursor, ok := value.Get()
	if !ok {
		return nil
	}
	data, err := base64.RawURLEncoding.DecodeString(string(cursor))
	if err != nil {
		return errors.New("invalid cursor")
	}
	if err := json.Unmarshal(data, target); err != nil {
		return errors.New("invalid cursor")
	}
	return nil
}

type fileCursor struct {
	Name        string    `json:"name,omitempty"`
	Sort        string    `json:"sort,omitempty"`
	Order       string    `json:"order,omitempty"`
	Value       string    `json:"value,omitempty"`
	ID          uuid.UUID `json:"id"`
	Scope       string    `json:"scope,omitempty"`
	Fingerprint string    `json:"fingerprint,omitempty"`
	FolderID    string    `json:"folder_id,omitempty"`
	Folder      *bool     `json:"folder,omitempty"` // whether ID is a folder; absent in old cursors
}
type uploadCursor struct {
	CreatedAt time.Time `json:"created_at"`
	ID        uuid.UUID `json:"id"`
}
type partCursor struct {
	PartNo int32 `json:"part_no"`
}

type byteRange struct{ Offset, Length int64 }

func parseRange(value gen.OptString, size int64) (byteRange, bool, error) {
	if size < 0 {
		return byteRange{}, value.IsSet(), transfer.ErrRangeNotSatisfiable
	}
	raw, ok := value.Get()
	if !ok || strings.TrimSpace(raw) == "" {
		return byteRange{Offset: 0, Length: size}, false, nil
	}
	if !strings.HasPrefix(raw, "bytes=") || strings.Contains(raw, ",") {
		return byteRange{}, true, transfer.ErrRangeNotSatisfiable
	}
	parts := strings.SplitN(strings.TrimPrefix(raw, "bytes="), "-", 2)
	if len(parts) != 2 {
		return byteRange{}, true, transfer.ErrRangeNotSatisfiable
	}
	if parts[0] == "" {
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 || size == 0 {
			return byteRange{}, true, transfer.ErrRangeNotSatisfiable
		}
		if suffix > size {
			suffix = size
		}
		return byteRange{Offset: size - suffix, Length: suffix}, true, nil
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || start < 0 || start >= size {
		return byteRange{}, true, transfer.ErrRangeNotSatisfiable
	}
	if parts[1] == "" {
		return byteRange{Offset: start, Length: size - start}, true, nil
	}
	end, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || end < start {
		return byteRange{}, true, transfer.ErrRangeNotSatisfiable
	}
	if end >= size {
		end = size - 1
	}
	return byteRange{Offset: start, Length: end - start + 1}, true, nil
}

func contentDisposition(name string, attachment bool) string {
	disposition := "inline"
	if attachment {
		disposition = "attachment"
	}
	value := mime.FormatMediaType(disposition, map[string]string{"filename": name})
	if value == "" {
		return disposition
	}
	return value
}
