package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/events"
	"github.com/tgdrive/teldrive/v2/internal/fileops"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/shares"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

func TestMapServiceErrorContextLifecycle(t *testing.T) {
	t.Parallel()

	if err := mapServiceError(context.Canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled error = %v", err)
	}

	err := mapServiceError(context.DeadlineExceeded)
	var problem *Problem
	if !errors.As(err, &problem) {
		t.Fatalf("deadline error = %T, want *Problem", err)
	}
	if problem.Status != http.StatusGatewayTimeout || problem.Code != "request_timeout" {
		t.Fatalf("deadline problem = %#v", problem)
	}
}

func TestMapServiceErrorUploadConflicts(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{uploads.ErrPartBusy, "upload_part_busy"},
		{uploads.ErrPartConflict, "upload_part_conflict"},
		{uploads.ErrInvalidState, "upload_invalid_state"},
		{uploads.ErrNameConflict, "upload_name_conflict"},
		{channels.ErrChannelDeleting, "channel_deleting"},
		{lifecycle.ErrWorkersHeld, "workers_held"},
		{channels.ErrNoSelected, "channel_not_selected"},
		{jobs.ErrLibraryCheckRunning, "library_check_running"},
		{channels.ErrAutoCreateOff, "channel_full"},
		{&telegramstore.ChannelUnavailableError{ChannelID: 7, Err: tgerr.New(400, "CHANNEL_PRIVATE")}, "channel_unavailable"},
		{&telegramstore.BotsRefusedError{Refused: 13, Total: 48, Err: tgerr.New(400, "ADMINS_TOO_MUCH")}, "channel_bots_refused"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			t.Parallel()
			err := mapServiceError(fmt.Errorf("upload failed: %w", tc.err))
			var problem *Problem
			if !errors.As(err, &problem) || problem.Status != http.StatusConflict || problem.Code != tc.code {
				t.Fatalf("mapServiceError() = %#v, want HTTP 409 with code %s", err, tc.code)
			}
			if !errors.Is(err, tc.err) {
				t.Fatal("mapping lost underlying conflict cause")
			}
		})
	}
}

func TestMapServiceErrorMissingTelegramContent(t *testing.T) {
	t.Parallel()

	for _, cause := range []error{telegramstore.ErrMessageNotFound, telegramstore.ErrDocumentNotFound} {
		err := mapServiceError(fmt.Errorf("open content: %w", cause))
		var problem *Problem
		if !errors.As(err, &problem) || problem.Status != http.StatusGone || problem.Code != "content_unavailable" {
			t.Fatalf("mapServiceError(%v) = %#v, want HTTP 410 content_unavailable", cause, err)
		}
		if !errors.Is(err, cause) {
			t.Fatalf("mapping lost cause %v", cause)
		}
	}
}

func TestMapServiceErrorCopyTooLargeIsFinal(t *testing.T) {
	var problem *Problem
	err := mapServiceError(errors.Join(fileops.ErrCopyTooLarge, errors.New("abandon copy")))
	if !errors.As(err, &problem) || problem.Status != http.StatusUnprocessableEntity || problem.Code != "copy_too_large" {
		t.Fatalf("mapServiceError() = %#v, want HTTP 422 copy_too_large", err)
	}
}

func TestMapServiceErrorRefusedDate(t *testing.T) {
	var problem *Problem
	if err := mapServiceError(fmt.Errorf("create: %w", dbtypes.ErrDate)); !errors.As(err, &problem) || problem.Status != http.StatusUnprocessableEntity || !strings.Contains(problem.Message, "year") {
		t.Fatalf("mapServiceError() = %#v, want HTTP 422 that names the years", err)
	}
}

func TestMapServiceErrorRefusedText(t *testing.T) {
	for _, cause := range []*pgconn.PgError{{Code: "22021"}, {Code: "22P05"}, {Code: "23514", ConstraintName: "files_name_not_blank"}} {
		var problem *Problem
		if err := mapServiceError(fmt.Errorf("create folder: %w", cause)); !errors.As(err, &problem) || problem.Status != http.StatusUnprocessableEntity {
			t.Fatalf("mapServiceError(%s) = %#v, want HTTP 422", cause.Code, err)
		}
	}
	var problem *Problem
	if err := mapServiceError(&pgconn.PgError{Code: "23514", ConstraintName: "files_kind_size_check"}); !errors.As(err, &problem) || problem.Status != http.StatusInternalServerError {
		t.Fatalf("another check = %#v, want HTTP 500", err)
	}
}

// The cause is a database error that a retry outlives elsewhere; here it would run out of time again.
func TestATooLargeStepIsFinal(t *testing.T) {
	for code, tooLarge := range map[string]error{"trash_too_large": catalog.ErrTrashTooLarge, "restore_too_large": catalog.ErrRestoreTooLarge} {
		recorder := httptest.NewRecorder()
		cause := fmt.Errorf("%w: %w", tooLarge, &pgconn.PgError{Code: "25P04"})
		ErrorHandler(t.Context(), recorder, httptest.NewRequest(http.MethodDelete, "/", nil), mapServiceError(cause))
		if recorder.Code != http.StatusUnprocessableEntity || recorder.Header().Get("Retry-After") != "" || !strings.Contains(recorder.Body.String(), `"`+code+`"`) {
			t.Fatalf("answer = %d %v %s, want a final HTTP 422 %s", recorder.Code, recorder.Header(), recorder.Body, code)
		}
	}
}

func TestMapServiceErrorNamesARefusedCopyReplacement(t *testing.T) {
	var problem *Problem
	err := mapServiceError(errors.Join(fileops.ErrCopyReplacesSource, errors.New("abandon copy")))
	if !errors.As(err, &problem) || problem.Status != http.StatusConflict || problem.Code != "conflict" || !strings.Contains(problem.Message, "cannot replace its source") {
		t.Fatalf("mapServiceError() = %#v, want a 409 that names the reason", err)
	}
}

func TestMapServiceErrorNamesAStoredCopyFailure(t *testing.T) {
	for _, tc := range []struct {
		cause  error
		status int
		code   string
	}{
		{fileops.ErrCopyFailed, http.StatusServiceUnavailable, "copy_failed"},
		{fileops.ErrCopyConflict, http.StatusConflict, "copy_conflict"},
		{catalog.ErrConflict, http.StatusConflict, "conflict"},
	} {
		// No Retry-After: the same key gets the same answer.
		assertErrorResponse(t, t.Context(), mapServiceError(fmt.Errorf("replay: %w", tc.cause)), tc.status, tc.code, "")
	}
}

func TestMapServiceErrorNamesWhatExpired(t *testing.T) {
	for cause, code := range map[error]string{
		uploads.ErrExpired: "upload_expired", shares.ErrExpired: "share_expired", authn.ErrFlowNotFound: "login_expired",
	} {
		var problem *Problem
		if err := mapServiceError(fmt.Errorf("resolve: %w", cause)); !errors.As(err, &problem) || problem.Status != http.StatusGone || problem.Code != code {
			t.Errorf("mapServiceError(%v) = %#v, want HTTP 410 %s", cause, err, code)
		}
	}
}

func TestMapServiceErrorTelegramPasswordInvalid(t *testing.T) {
	t.Parallel()

	err := mapServiceError(authn.ErrPasswordInvalid)
	var problem *Problem
	if !errors.As(err, &problem) {
		t.Fatalf("password error = %T, want *Problem", err)
	}
	if problem.Status != http.StatusUnauthorized || problem.Code != "telegram_password_invalid" || problem.Message != "Telegram two-step password is invalid" {
		t.Fatalf("password problem = %#v", problem)
	}
}

func TestParseRangeResolvesFullContentLength(t *testing.T) {
	t.Parallel()

	got, partial, err := parseRange(gen.OptString{}, 557123)
	if err != nil {
		t.Fatalf("parseRange() error = %v", err)
	}
	if partial || got.Offset != 0 || got.Length != 557123 {
		t.Fatalf("parseRange() = (%+v, %t), want full content", got, partial)
	}
}

func TestContentDisposition(t *testing.T) {
	t.Parallel()

	if got := contentDisposition("report 2026.pdf", false); got != `inline; filename="report 2026.pdf"` {
		t.Fatalf("inline disposition = %q", got)
	}
	if got := contentDisposition("report 2026.pdf", true); got != `attachment; filename="report 2026.pdf"` {
		t.Fatalf("attachment disposition = %q", got)
	}
}

func TestErrorHandlerAnswersCancelWith503(t *testing.T) {
	capture := &captureRecords{}
	previous := slog.Default()
	slog.SetDefault(slog.New(capture))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, test := range []struct {
		name string
		ctx  context.Context
		err  error
		log  string
	}{
		{"request canceled", cancelledContext(), mapServiceError(fmt.Errorf("query: %w", context.Canceled)), ""},
		{"request canceled, own status", cancelledContext(), mapServiceError(catalog.ErrNotFound), "WARN upstream <nil>"},
		{"request canceled, database lost", cancelledContext(), mapServiceError(&pgconn.PgError{Code: "57P01"}), "WARN database_connection_lost 57P01"},
		{"request canceled, own deadline", cancelledContext(), mapServiceError(context.DeadlineExceeded), "WARN deadline_exceeded <nil>"},
		{"inner cancel", context.Background(), context.Canceled, "ERROR canceled <nil>"},
	} {
		t.Run(test.name, func(t *testing.T) {
			capture.records = nil
			assertErrorResponse(t, test.ctx, test.err, http.StatusServiceUnavailable, "service_unavailable", "1")
			logged := ""
			for _, record := range capture.records {
				attrs := map[string]any{}
				record.Attrs(func(attr slog.Attr) bool {
					attrs[attr.Key] = attr.Value.Any()
					return true
				})
				logged += fmt.Sprint(record.Level, " ", attrs["error_kind"], " ", attrs["sqlstate"])
			}
			if logged != test.log {
				t.Fatalf("logged %q, want %q", logged, test.log)
			}
		})
	}
}

func TestErrorHandlerPassesOnTheFloodWait(t *testing.T) {
	flood := fmt.Errorf("upload with bot 101: %w", tgerr.New(420, "FLOOD_WAIT_600"))
	assertErrorResponse(t, context.Background(), mapServiceError(flood), http.StatusServiceUnavailable, "service_unavailable", "600")
	assertErrorResponse(t, cancelledContext(), mapServiceError(flood), http.StatusServiceUnavailable, "service_unavailable", "1")
}

func TestErrorHandlerKeepsAStartedResponse(t *testing.T) {
	for name, ctx := range map[string]context.Context{"canceled": cancelledContext(), "live": context.Background()} {
		t.Run(name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			wrapped := idleWriter(ctx, middleware.NewWrapResponseWriter(recorder, 1), 0, 0)
			_, _ = wrapped.Write([]byte("partial"))
			ErrorHandler(ctx, wrapped, httptest.NewRequest(http.MethodGet, "/v1/files", nil), errors.New("write failed"))
			if recorder.Code != http.StatusOK || recorder.Body.String() != "partial" {
				t.Fatalf("status = %d, body = %q, want the started response", recorder.Code, recorder.Body.String())
			}
		})
	}
}

func TestErrorHandlerRedactsCause(t *testing.T) {
	const (
		secret = "PLANTED-QUERY-SECRET"
		host   = "internal.planted.example"
		dir    = "/home/planted/absolute/path"
	)
	capture := &captureRecords{}
	previous := slog.Default()
	slog.SetDefault(slog.New(capture))
	t.Cleanup(func() { slog.SetDefault(previous) })

	cause := fmt.Errorf("dial https://user:%s@%s%s?token=%s", secret, host, dir, secret)
	request := httptest.NewRequest(http.MethodGet, "/v1/files", nil)
	requestID := "req-5xx-planted"
	ctx := context.WithValue(request.Context(), middleware.RequestIDKey, requestID)
	response := httptest.NewRecorder()

	ErrorHandler(ctx, response, request, &Problem{Status: http.StatusInternalServerError, Code: "internal_error", Message: "request failed", Cause: cause})

	if len(capture.records) != 1 {
		t.Fatalf("records = %d, want 1", len(capture.records))
	}
	attrs := map[string]any{}
	capture.records[0].Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value.Any()
		return true
	})
	if attrs["status"] != int64(http.StatusInternalServerError) || attrs["code"] != "internal_error" || attrs["request_id"] != requestID {
		t.Fatalf("attrs = %#v", attrs)
	}
	if attrs["error_types"] != "*api.Problem > *errors.errorString" {
		t.Fatalf("error_types = %#v", attrs["error_types"])
	}
	if attrs["error_kind"] != logging.ErrorKindUpstream {
		t.Fatalf("error_kind = %#v, want %q", attrs["error_kind"], logging.ErrorKindUpstream)
	}
	for _, value := range attrs {
		text, ok := value.(string)
		if !ok {
			continue
		}
		for _, planted := range []string{secret, host, dir} {
			if strings.Contains(text, planted) {
				t.Fatalf("planted literal %q leaked: %#v", planted, attrs)
			}
		}
	}

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusInternalServerError)
	}
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if envelope.Error.Code != "internal_error" || envelope.Error.Message != "request failed" {
		t.Fatalf("envelope = %#v", envelope)
	}
}

func TestUploadSessionJSONPreservesSourceModTime(t *testing.T) {
	for _, stamp := range []string{
		"2026-11-16T23:48:18Z",
		"2026-11-16T23:48:18.677975Z",
		"2026-11-16T23:48:18.677975123+02:00",
	} {
		t.Run(stamp, func(t *testing.T) {
			modTime, err := time.Parse(time.RFC3339Nano, stamp)
			if err != nil {
				t.Fatal(err)
			}
			body, err := json.Marshal(&gen.UploadSession{ModTime: modTime})
			if err != nil {
				t.Fatal(err)
			}
			var client struct {
				ModTime time.Time `json:"modTime"`
			}
			if err := json.Unmarshal(body, &client); err != nil {
				t.Fatal(err)
			}
			if !client.ModTime.Equal(modTime) {
				t.Fatalf("client modTime = %s, want %s", client.ModTime.Format(time.RFC3339Nano), stamp)
			}
		})
	}
}

func TestErrorHandlerTooManyConnectionsSendsRetryAfter(t *testing.T) {
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/events", nil)
	ErrorHandler(request.Context(), response, request, mapServiceError(events.ErrTooManyConnections))
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "1" {
		t.Fatalf("status %d, Retry-After %q; want 429 with Retry-After 1", response.Code, response.Header().Get("Retry-After"))
	}
}

func TestErrorHandlerMapsLostDatabaseTo503(t *testing.T) {
	for _, tc := range []struct {
		name       string
		err        error
		status     int
		code       string
		retryAfter string
	}{
		{"admin_shutdown", fmt.Errorf("list files: %w", &pgconn.PgError{Code: "57P01"}), http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"connection_exception", fmt.Errorf("list files: %w", &pgconn.PgError{Code: "08006"}), http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"lock_timeout", fmt.Errorf("trash: %w", &pgconn.PgError{Code: "55P03"}), http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"statement_timeout", fmt.Errorf("trash: %w", &pgconn.PgError{Code: "57014"}), http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"transaction_timeout", fmt.Errorf("trash: %w", &pgconn.PgError{Code: "25P04"}), http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"deadlock", fmt.Errorf("trash: %w", &pgconn.PgError{Code: "40P01"}), http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"out_of_memory", fmt.Errorf("trash: %w", &pgconn.PgError{Code: "53200"}), http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"unique_violation", fmt.Errorf("create: %w", &pgconn.PgError{Code: "23505"}), http.StatusInternalServerError, "internal_error", ""},
		{"generic", errors.New("boom"), http.StatusInternalServerError, "internal_error", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/api/files", nil)
			response := httptest.NewRecorder()
			ErrorHandler(request.Context(), response, request, mapServiceError(tc.err))
			var body struct {
				Error struct{ Code string } `json:"error"`
			}
			_ = json.NewDecoder(response.Body).Decode(&body)
			if response.Code != tc.status || body.Error.Code != tc.code || response.Header().Get("Retry-After") != tc.retryAfter {
				t.Fatalf("status %d code %q Retry-After %q; want %d %q %q", response.Code, body.Error.Code, response.Header().Get("Retry-After"), tc.status, tc.code, tc.retryAfter)
			}
		})
	}
}

// cutPostgres accepts PostgreSQL logins, then answers the first query by calling end.
func cutPostgres(t *testing.T, end func(*net.TCPConn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				backend := pgproto3.NewBackend(conn, conn)
				if _, err := backend.ReceiveStartupMessage(); err != nil {
					return
				}
				backend.Send(&pgproto3.AuthenticationOk{})
				backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
				backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if backend.Flush() != nil {
					return
				}
				if _, err := backend.Receive(); err != nil {
					return
				}
				end(conn.(*net.TCPConn))
			}()
		}
	}()
	return "postgres://planted_user:planted_password@" + listener.Addr().String() + "/planted_db?sslmode=disable"
}

func TestDBUnavailableClassification(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	release := make(chan struct{})
	defer close(release)
	busyConn, err := pgconn.Connect(ctx, cutPostgres(t, func(*net.TCPConn) { <-release }))
	if err != nil {
		t.Fatal(err)
	}
	defer busyConn.Conn().Close()
	busyConn.Exec(ctx, "SELECT 1")
	_, busy := busyConn.Exec(ctx, "SELECT 2").ReadAll()
	if !pgconn.SafeToRetry(busy) || errors.Is(busy, pgconn.ErrConnClosed) {
		t.Fatalf("busy error = %v, want a connection lock failure", busy)
	}

	cutConn, err := pgx.Connect(ctx, cutPostgres(t, func(conn *net.TCPConn) { _ = conn.Close() }))
	if err != nil {
		t.Fatal(err)
	}
	defer cutConn.Close(ctx)
	_, cut := cutConn.Exec(ctx, "SELECT 1", pgx.QueryExecModeSimpleProtocol)
	if !errors.Is(cut, pgconn.ErrConnClosed) || pgconn.SafeToRetry(cut) {
		t.Fatalf("cut error = %v, want ErrConnClosed during the query", cut)
	}
	_, next := cutConn.Exec(ctx, "SELECT 1", pgx.QueryExecModeSimpleProtocol)
	if !errors.Is(next, pgconn.ErrConnClosed) || !pgconn.SafeToRetry(next) {
		t.Fatalf("next error = %v, want a connection lock failure wrapping ErrConnClosed", next)
	}

	resetConn, err := pgx.Connect(ctx, cutPostgres(t, func(*net.TCPConn) {}))
	if err != nil {
		t.Fatal(err)
	}
	defer resetConn.Close(ctx)
	_ = resetConn.PgConn().Conn().(*net.TCPConn).CloseWrite()
	_, reset := resetConn.Exec(ctx, "SELECT 1", pgx.QueryExecModeSimpleProtocol)
	if !pgconn.SafeToRetry(reset) || errors.Is(reset, pgconn.ErrConnClosed) {
		t.Fatalf("reset error = %v, want a failed write", reset)
	}

	for _, tc := range []struct {
		name       string
		err        error
		status     int
		code       string
		retryAfter string
	}{
		{"write_after_reset", reset, http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"conn_busy", busy, http.StatusInternalServerError, "internal_error", ""},
		{"cut_mid_query", cut, http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"statement_after_cut", next, http.StatusServiceUnavailable, "service_unavailable", "1"},
		{"bare_unexpected_eof", io.ErrUnexpectedEOF, http.StatusInternalServerError, "internal_error", ""},
		{"request_deadline", context.DeadlineExceeded, http.StatusGatewayTimeout, "request_timeout", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "conn_busy" {
				assertErrorResponse(t, ctx, mapStreamError(fmt.Errorf("open stream: %w", tc.err)), tc.status, tc.code, tc.retryAfter)
			}
			assertErrorResponse(t, ctx, mapServiceError(fmt.Errorf("list files: %w", tc.err)), tc.status, tc.code, tc.retryAfter)
		})
	}
}

// assertDatabaseLog checks the api.request_failed record and that it names no user, host or database.
func assertDatabaseLog(t *testing.T, err error, kind, sqlstate string, planted ...string) {
	t.Helper()
	capture := &captureRecords{}
	previous := slog.Default()
	slog.SetDefault(slog.New(capture))
	defer slog.SetDefault(previous)
	assertErrorResponse(t, context.Background(), mapServiceError(err), http.StatusServiceUnavailable, "service_unavailable", "1")
	if len(capture.records) != 1 {
		t.Fatalf("records = %d, want 1", len(capture.records))
	}
	attrs := map[string]string{}
	capture.records[0].Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value.String()
		return true
	})
	if attrs["error_kind"] != kind || attrs["sqlstate"] != sqlstate {
		t.Fatalf("error_kind %q sqlstate %q, want %q %q", attrs["error_kind"], attrs["sqlstate"], kind, sqlstate)
	}
	record := capture.records[0].Message + fmt.Sprint(attrs)
	for _, value := range planted {
		if value == "" || strings.Contains(record, value) {
			t.Fatalf("record %q must not contain %q", record, value)
		}
	}
}

func TestDatabaseUnavailableLog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	planted := []string{"planted_user", "planted_password", "planted_db", "127.0.0.1"}

	_, refused := pgx.Connect(ctx, "postgres://planted_user:planted_password@127.0.0.1:1/planted_db?sslmode=disable")
	conn, err := pgx.Connect(ctx, cutPostgres(t, func(conn *net.TCPConn) { _ = conn.Close() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	_, lost := conn.Exec(ctx, "SELECT 1", pgx.QueryExecModeSimpleProtocol)

	t.Run("refused", func(t *testing.T) { assertDatabaseLog(t, refused, "database_connect_failed", "", planted...) })
	t.Run("lost", func(t *testing.T) { assertDatabaseLog(t, lost, "database_connection_lost", "", planted...) })
}

func TestDatabaseConnectTimeoutIs503(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	pool, err := pgxpool.New(context.Background(), "postgres://planted_user:planted_password@"+listener.Addr().String()+"/planted_db?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	_, timedOut := pool.Exec(context.Background(), "SELECT 1")
	var connectErr *pgconn.ConnectError
	if !errors.As(timedOut, &connectErr) || !errors.Is(timedOut, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want a ConnectError caused by a deadline", timedOut)
	}
	assertDatabaseLog(t, timedOut, "database_connect_failed", "", "planted_user", "planted_password", "planted_db", "127.0.0.1")

	expired, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, own := pool.Exec(expired, "SELECT 1")
	assertErrorResponse(t, expired, mapServiceError(own), http.StatusGatewayTimeout, "request_timeout", "1")
}

func TestListExactNameRejectsOtherFilters(t *testing.T) {
	params := gen.ListFilesParams{Path: gen.NewOptString("/"), Bookmarked: gen.NewOptBool(true)}
	_, err := (&Handler{}).listExactName(t.Context(), params, 1, "folder", nil, "x")
	var p *Problem
	if !errors.As(err, &p) || p.Status != http.StatusUnprocessableEntity {
		t.Fatalf("listExactName() = %v, want 422", err)
	}
}

// The owner has to sign in again. A visitor of a share cannot, and must not be told to.
func TestLostTelegramLoginIsToldToItsUser(t *testing.T) {
	lost := &telegramstore.LoginLostError{UserID: 7}
	user := func(id int64) context.Context {
		return principal.WithIdentity(t.Context(), principal.Identity{UserID: id})
	}
	for _, err := range []error{mapServiceError(fmt.Errorf("sync channels: %w", lost)), mapStreamError(fmt.Errorf("open stream: %w", lost))} {
		assertErrorResponse(t, user(7), err, http.StatusServiceUnavailable, "telegram_login_lost", "")
		assertErrorResponse(t, user(8), err, http.StatusServiceUnavailable, "service_unavailable", "")
		assertErrorResponse(t, t.Context(), err, http.StatusServiceUnavailable, "service_unavailable", "")
	}
}

// Only the owner can select another channel, also when somebody who shares a folder sent the part.
func TestUnavailableChannelIsToldToItsOwner(t *testing.T) {
	err := mapServiceError(fmt.Errorf("upload: %w", &telegramstore.ChannelUnavailableError{UserID: 7, ChannelID: 9, Err: tgerr.New(400, "CHANNEL_PRIVATE")}))
	for _, sender := range []int64{7, 8, 0} {
		ctx, notes := WithRequestNotes(t.Context())
		if sender != 0 {
			ctx = principal.WithIdentity(ctx, principal.Identity{UserID: sender})
		}
		response := httptest.NewRecorder()
		ErrorHandler(ctx, response, httptest.NewRequest(http.MethodPut, "/", nil), err)
		if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), channelUnavailable) ||
			strings.Contains(response.Body.String(), "in the settings") != (sender == 7) {
			t.Errorf("user %d gets %d %s", sender, response.Code, response.Body)
		}
		if !slices.ContainsFunc(notes.Attrs, slog.Int64("user_id", 7).Equal) || !slices.ContainsFunc(notes.Attrs, slog.Int64("channel_id", 9).Equal) {
			t.Errorf("user %d: the log line has %v, want the owner and the channel", sender, notes.Attrs)
		}
	}
}
