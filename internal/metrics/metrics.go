// Package metrics exposes optional Prometheus metrics for TelDrive.
package metrics

import (
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	registry = prometheus.NewRegistry()

	httpRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "http_requests_total",
		Help:      "Completed TelDrive HTTP requests by method, route, and status.",
	}, []string{"method", "route", "status"})

	httpDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "teldrive",
		Name:      "http_request_duration_seconds",
		Help:      "TelDrive HTTP request duration in seconds by method and route.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"method", "route"})

	streamFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "stream_failures_total",
		Help:      "TelDrive content stream failures by completion class and error kind.",
	}, []string{"completion", "error_kind"})

	authFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "auth_failures_total",
		Help:      "TelDrive authentication failures by reason.",
	}, []string{"reason"})

	telegramRPCs = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "telegram_rpc_total",
		Help:      "Completed Telegram requests by method and outcome. Retries and redirects belong to one request; migrate is a request redirected to another DC. A client with one connection follows redirects inside gotd, where they are not visible: every client except downloads with download-read-parallel or, for warm clients, download-pool-connections above 1.",
	}, []string{"method", "outcome"})

	telegramRPCAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "telegram_rpc_attempts_total",
		Help:      "Telegram request attempts by method and the outcome of that attempt. Each retry, flood wait, and redirected resend is its own attempt; migrate is an attempt answered with a redirect. A client with one connection follows redirects inside gotd, where they are not visible: every client except downloads with download-read-parallel or, for warm clients, download-pool-connections above 1.",
	}, []string{"method", "outcome"})

	telegramRPCDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "teldrive",
		Name:      "telegram_rpc_duration_seconds",
		Help:      "Telegram request duration in seconds by method, including retries, redirects, and flood waits.",
		// Flood waits and retries outlast the 10 s default ceiling.
		Buckets: append(slices.Clone(prometheus.DefBuckets), 30, 60, 300),
	}, []string{"method"})

	telegramDownloadBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "telegram_download_bytes_total",
		Help:      "File bytes received from Telegram by content downloads, including alignment bytes.",
	})

	telegramDownloadRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "telegram_download_requests_total",
		Help:      "upload.getFile requests handed to a connection pool, by route: media_only for the media-only addresses of a DC, regular for the others. A request that changes the route or is sent again after a lost connection counts each time. Clients with one connection have no pool and are not counted.",
	}, []string{"route"})

	telegramUploadRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "telegram_upload_requests_total",
		Help:      "upload.saveBigFilePart requests (512 KiB parts of files above 10 MiB) handed to a connection pool, by route, counted like telegram_download_requests_total.",
	}, []string{"route"})

	telegramPreciseLimitRejected = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "telegram_precise_limit_rejected_total",
		Help:      "Switches to power-of-two upload.getFile limits after Telegram rejected a precise limit, at most one per process.",
	})

	telegramDownloadStreamsWidened = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "teldrive",
		Name:      "telegram_download_streams_widened_total",
		Help:      "Download streams that went on through a further account because Telegram made the others wait.",
	})
)

func init() {
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		httpRequests,
		httpDuration,
		streamFailures,
		authFailures,
		telegramRPCs,
		telegramRPCAttempts,
		telegramRPCDuration,
		telegramDownloadBytes,
		telegramDownloadRequests,
		telegramUploadRequests,
		telegramPreciseLimitRejected,
		telegramDownloadStreamsWidened,
	)
}

// Handler returns the Prometheus exposition handler for TelDrive metrics.
func Handler() http.Handler {
	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}

// ObserveHTTP records one completed HTTP request. Route should be a bounded
// route pattern, never a raw URL or user-controlled path. Unknown methods are
// collapsed because r.Method is client-controlled.
func ObserveHTTP(method, route string, status int, elapsed time.Duration) {
	switch method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "CONNECT":
	default:
		method = "OTHER"
	}
	httpRequests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
	httpDuration.WithLabelValues(method, route).Observe(elapsed.Seconds())
}

// ObserveStreamFailure records a content streaming failure.
func ObserveStreamFailure(completion, errorKind string) {
	streamFailures.WithLabelValues(completion, errorKind).Inc()
}

// ObserveAuthFailure records an authentication failure reason without secrets.
func ObserveAuthFailure(reason string) {
	authFailures.WithLabelValues(reason).Inc()
}

// ObserveTelegramRPC records one completed Telegram request. Method must be a
// TL type name and outcome one of ok, flood_wait, migrate, canceled, error.
func ObserveTelegramRPC(method, outcome string, elapsed time.Duration) {
	telegramRPCs.WithLabelValues(method, outcome).Inc()
	telegramRPCDuration.WithLabelValues(method).Observe(elapsed.Seconds())
}

// ObserveTelegramRPCAttempt records one attempt of a Telegram request, with the
// same method and outcome values as ObserveTelegramRPC.
func ObserveTelegramRPCAttempt(method, outcome string) {
	telegramRPCAttempts.WithLabelValues(method, outcome).Inc()
}

// AddTelegramDownloadBytes records file bytes received from Telegram.
func AddTelegramDownloadBytes(n int) {
	telegramDownloadBytes.Add(float64(n))
}

// AddTelegramDownloadRequest records an upload.getFile request to a connection
// pool. Route is media_only or regular.
func AddTelegramDownloadRequest(route string) {
	telegramDownloadRequests.WithLabelValues(route).Inc()
}

// AddTelegramUploadRequest records an upload.saveBigFilePart request to a
// connection pool. Route is media_only or regular.
func AddTelegramUploadRequest(route string) {
	telegramUploadRequests.WithLabelValues(route).Inc()
}

// AddTelegramDownloadStreamWidened records a stream that uses its first further account.
func AddTelegramDownloadStreamWidened() {
	telegramDownloadStreamsWidened.Inc()
}

// AddTelegramPreciseLimitRejected records the switch to power-of-two limits.
func AddTelegramPreciseLimitRejected() {
	telegramPreciseLimitRejected.Inc()
}
