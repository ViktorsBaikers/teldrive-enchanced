package app

import (
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"

	api "github.com/tgdrive/teldrive/v2/internal/api"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
)

// safeQueryKeys lists query parameters whose values are enum, numeric, boolean
// or UUID shaped in the TypeSpec contract. Everything else is counted only.
const safeQueryKeys = " limit sort order kind status scope searchType category bookmarked download mode after types state type queue channelId parentId "

func safeQueryKey(key string) bool {
	return strings.Contains(safeQueryKeys, " "+key+" ")
}

// slowRequest is the wait that puts a successful read or health check into the log at info.
// The wait of a read ends with its first byte: a player takes the rest at its own pace.
const slowRequest = 5 * time.Second

func httpRequestLogger(logger *slog.Logger, security *requestSecurity, routes api.RouteResolver) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if security == nil {
		security = &requestSecurity{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !strings.HasPrefix(r.URL.Path, "/v1/") && !strings.HasPrefix(r.URL.Path, "/api/") && !strings.HasPrefix(r.URL.Path, "/health/") {
				next.ServeHTTP(w, r)
				return
			}
			started := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			ctx, notes := api.WithRequestNotes(api.WithIdleTimeout(r.Context()))
			notes.UserAgent = r.UserAgent()
			r = r.WithContext(ctx)

			defer func() {
				status := ww.Status()
				expected, hasExpected := responseContentLength(ww.Header())
				completion := api.ClassifyResponse(r.Context(), status, int64(ww.BytesWritten()), expected, hasExpected && r.Method != http.MethodHead)
				interrupted := completion == api.CompletionClientCancel || completion == api.CompletionShutdown
				level := slog.LevelInfo
				if status >= http.StatusInternalServerError && !interrupted {
					level = slog.LevelError
				} else if status >= http.StatusBadRequest && !notes.SignedOut && (status < http.StatusInternalServerError || completion != api.CompletionClientCancel || notes.Failed) {
					level = slog.LevelWarn
				}

				route, operation, routine := "unmatched", "", false
				if routes != nil {
					if info, ok := routes.Route(r.Method, r.URL); ok {
						route, operation, routine = info.Pattern, info.Operation, info.Routine
					}
				}
				latency := time.Since(started)
				wait := latency
				if !notes.FirstByte.IsZero() {
					wait = notes.FirstByte.Sub(started)
				}
				if notes.Logged || (routine || notes.Routine) && status < http.StatusBadRequest && wait < slowRequest {
					level = slog.LevelDebug
				}

				attrs := []slog.Attr{
					slog.Int("status", status),
					slog.String("method", r.Method),
					slog.String("route", route),
					slog.String("operation", operation),
					slog.String("stage", "request"),
					slog.Int64("bytes", int64(ww.BytesWritten())),
					slog.Duration("latency", latency),
					slog.String("request_id", middleware.GetReqID(r.Context())),
					slog.String("ip", security.clientIP(r)),
					slog.String("user_agent", r.UserAgent()),
					slog.String("completion", completion),
				}
				if hasExpected {
					attrs = append(attrs, slog.Int64("expected_bytes", expected))
				}
				if !notes.FirstByte.IsZero() {
					attrs = append(attrs, slog.Duration("first_byte", wait))
				}
				attrs = append(attrs, notes.Attrs...)
				redacted := 0
				for key, values := range r.URL.Query() {
					if safeQueryKey(key) {
						attrs = append(attrs, slog.String("query."+key, strings.Join(values, ",")))
						continue
					}
					redacted += len(values)
				}
				if redacted > 0 {
					attrs = append(attrs, slog.Int("query_redacted_count", redacted))
				}
				if completion == api.CompletionClientCancel && status >= http.StatusInternalServerError {
					status = 0 // nobody received it, so it must not count as a server error
				}
				metrics.ObserveHTTP(r.Method, route, status, latency)
				logger.LogAttrs(r.Context(), level, "http.request", attrs...)
			}()

			next.ServeHTTP(ww, r)
		})
	}
}

func responseContentLength(header http.Header) (int64, bool) {
	value := strings.TrimSpace(header.Get("Content-Length"))
	if value == "" {
		return 0, false
	}
	length, err := strconv.ParseInt(value, 10, 64)
	if err != nil || length < 0 {
		return 0, false
	}
	return length, true
}
