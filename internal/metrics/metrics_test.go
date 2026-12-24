package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHandlerExposesRecordedMetrics(t *testing.T) {
	ObserveHTTP("GET", "/api/v1/files", 200, 25*time.Millisecond)
	ObserveHTTP("CLIENT-CONTROLLED", "/api/v1/files", 405, time.Millisecond)
	ObserveStreamFailure("preflight", "telegram_message_missing")
	ObserveAuthFailure("invalid_credential")

	response := httptest.NewRecorder()
	Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if response.Code != 200 {
		t.Fatalf("metrics status = %d", response.Code)
	}
	body := response.Body.String()
	for _, want := range []string{
		`teldrive_http_requests_total{method="GET",route="/api/v1/files",status="200"}`,
		`teldrive_http_requests_total{method="OTHER",route="/api/v1/files",status="405"}`,
		`teldrive_stream_failures_total{completion="preflight",error_kind="telegram_message_missing"}`,
		`teldrive_auth_failures_total{reason="invalid_credential"}`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics body missing %q", want)
		}
	}
}

func TestTelegramRPCMetricsExposed(t *testing.T) {
	telegramRPCs.Reset()
	telegramRPCDuration.Reset()
	ObserveTelegramRPC("upload.getFile", "ok", 25*time.Second)
	AddTelegramDownloadBytes(1536)
	AddTelegramDownloadRequest("media_only")
	AddTelegramUploadRequest("media_only")

	response := httptest.NewRecorder()
	Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	body := response.Body.String()
	for _, want := range []string{
		`teldrive_telegram_rpc_total{method="upload.getFile",outcome="ok"} 1` + "\n",
		`teldrive_telegram_rpc_duration_seconds_count{method="upload.getFile"} 1` + "\n",
		`teldrive_telegram_rpc_duration_seconds_bucket{method="upload.getFile",le="30"} 1` + "\n",
		"\nteldrive_telegram_download_bytes_total ",
		`teldrive_telegram_download_requests_total{route="media_only"} 1` + "\n",
		`teldrive_telegram_upload_requests_total{route="media_only"} 1` + "\n",
		"\nteldrive_telegram_precise_limit_rejected_total 0\n",
		"\nteldrive_telegram_download_streams_widened_total 0\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics body missing %q", want)
		}
	}
}
