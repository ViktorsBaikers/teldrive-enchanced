// Package metrics exposes optional Prometheus metrics for TelDrive.
package metrics

import (
	"net/http"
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
)

func init() {
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		httpRequests,
		httpDuration,
		streamFailures,
		authFailures,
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
