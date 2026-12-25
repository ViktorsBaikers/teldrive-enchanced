package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestP95NearestRank(t *testing.T) {
	sequence := func(n int) []float64 {
		values := make([]float64, n)
		for i := range values {
			values[i] = float64(n - i)
		}
		return values
	}
	for n, want := range map[int]float64{20: 19, 100: 95, 1: 1, 21: 20, 19: 19} {
		if got := p95(sequence(n)); got != want {
			t.Errorf("p95(1..%d) = %v, want %v", n, got, want)
		}
	}
	if got := median([]float64{4, 1, 3, 2}); got != 2.5 {
		t.Errorf("median = %v, want 2.5", got)
	}
}

func TestSummarizeReportsN(t *testing.T) {
	var rows []row
	for i := 1; i <= 20; i++ {
		for _, metric := range []string{"http_ttfb_ns", "http_seek_ttfb_ns", "http_seek_ttfb_ns"} {
			rows = append(rows, row{series: "s", variant: "v", attempt: i, layer: "http", metric: metric,
				value: fmt.Sprint(i), unit: "ns", sha: "true", counters: counters{body: 10, rpcTotal: 3, retries: 1}})
		}
	}
	rows = append(rows,
		row{series: "s", variant: "v", attempt: 21, layer: "http", metric: metricFailed, value: "background_activity", counters: counters{errors: 1}},
		row{series: "s", variant: "v", attempt: 21, layer: "http", metric: metricStop, value: "attempts_done"})
	var out bytes.Buffer
	if err := summarize(&out, rows, nil); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"| s | v | http | http_ttfb_ns | ns | 20 | 20 | 10.5 | 19 | 1 | 20 |",
		"| s | v | http | http_seek_ttfb_ns | ns | 40 | 20 | 10.5 | 19 | 1 | 20 |",
		"| s | v | http | 20 | 1 | 200 | 60 | 0 | 0 | 0 | 0 | 20 | 1 | 20/20 |",
		"background_activity x1", "attempts_done x1",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("summary lacks %q:\n%s", want, out.String())
		}
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { return len(p), nil }

func TestLimitStopsAtBytes(t *testing.T) {
	var out bytes.Buffer
	limits := limits{attempts: 10, maxBytes: 2500, maxTime: time.Minute}
	calls := 0
	err := runSeries(t.Context(), limits, 1, newCSV(&out, "s", "v", "http"), func(_ context.Context, _ int, b *budget) ([]window, error) {
		calls++
		if _, err := io.CopyN(io.Discard, b.reader(zeroReader{}), 1000); err != nil {
			return nil, err
		}
		return []window{{layer: "http", samples: []sample{{"http_ttfb_ns", 1, "ns"}}, sha: "true"}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := readCSV(&out)
	if err != nil {
		t.Fatal(err)
	}
	last := rows[len(rows)-1]
	if calls != 3 || len(rows) != 3 || last.metric != "stop_reason" || last.value != "byte_limit" || last.body != 500 {
		t.Fatalf("calls %d, rows %+v; want 2 measured attempts and stop_reason=byte_limit with 500 bytes", calls, rows)
	}
}

func TestLimitStopsAtTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out bytes.Buffer
		err := runSeries(t.Context(), limits{attempts: 10, maxBytes: 1, maxTime: 20 * time.Millisecond}, 1, newCSV(&out, "s", "v", "http"),
			func(ctx context.Context, _ int, _ *budget) ([]window, error) { <-ctx.Done(); return nil, ctx.Err() })
		if err != nil || !strings.Contains(out.String(), "stop_reason,time_limit") {
			t.Fatalf("err %v, csv %s", err, out.String())
		}
	})
}

// On a busy machine an attempt is given up before its context has ended.
func TestOverrunEndsTheRun(t *testing.T) {
	var out bytes.Buffer
	calls := 0
	err := runSeries(t.Context(), limits{attempts: 10, maxBytes: 1, maxTime: time.Minute}, 1, newCSV(&out, "s", "v", "http"),
		func(context.Context, int, *budget) ([]window, error) { calls++; return nil, errOverrun })
	if !errors.Is(err, errOverrun) || calls != 1 || !strings.Contains(out.String(), "stop_reason,teardown_overrun") {
		t.Fatalf("err %v after %d attempts, csv %s", err, calls, out.String())
	}
}

func TestDeltaCounters(t *testing.T) {
	parse := func(text string) snapshot {
		t.Helper()
		s, err := parseMetrics(strings.NewReader("process_start_time_seconds 5\n" + text))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := parse("teldrive_telegram_download_bytes_total 0\nteldrive_telegram_precise_limit_rejected_total 0\n")
	after := parse(`teldrive_telegram_download_bytes_total 4096
teldrive_telegram_precise_limit_rejected_total 0
teldrive_http_requests_total{method="GET",route="/v1/events",status="200"} 1
teldrive_http_requests_total{method="GET",route="/v1/files/{fileId}/content",status="206"} 7
teldrive_http_requests_total{method="GET",route="/v1/files",status="503"} 2
teldrive_stream_failures_total{completion="client_cancel",error_kind="canceled"} 4
teldrive_stream_failures_total{completion="partial",error_kind="timeout"} 1
teldrive_telegram_rpc_total{method="upload.getFile",outcome="ok"} 10
teldrive_telegram_rpc_total{method="upload.getFile",outcome="migrate"} 2
teldrive_telegram_rpc_total{method="upload.getFile",outcome="canceled"} 3
teldrive_telegram_rpc_total{method="channels.getMessages",outcome="ok"} 1
teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="ok"} 12
teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="migrate"} 2
teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="flood_wait"} 5
teldrive_telegram_rpc_attempts_total{method="channels.getMessages",outcome="ok"} 1
`)
	got, err := delta(before, after)
	// 15 getFile requests, 3 cancelled before they were sent: 19 attempts - 12 sent = 7 retries.
	want := counters{rpcTotal: 16, rpcGetFile: 15, rpcMigrate: 2, floodWaits: 5, httpRequests: 9, retries: 7, errors: 3}
	if err != nil || got != want {
		t.Fatalf("delta = %+v, %v; want %+v", got, err, want)
	}
	if _, err := delta(after, before); err == nil {
		t.Error("a counter that went backwards was accepted")
	}
	if _, err := parseMetrics(strings.NewReader("process_start_time_seconds 5\n")); err == nil {
		t.Error("a server without the Telegram counters was accepted")
	}
}

const (
	testKey    = "secret-api-key-value"
	testFileID = "11111111-2222-3333-4444-555555555555"
	testName   = "private film name.mkv"
)

type fakeServer struct {
	*httptest.Server
	content    []byte
	noise      atomic.Bool
	lateNoise  atomic.Bool
	foreign    atomic.Bool
	corrupt    atomic.Bool
	requests   atomic.Int64
	scrapes    atomic.Int64
	background atomic.Int64
	floods     atomic.Int64
	flooding   atomic.Bool
	broken     atomic.Bool
	hang       atomic.Bool
	uncounted  atomic.Bool
	precise    atomic.Int64
	// metricsElsewhere redirects /metrics.
	metricsElsewhere string
	// brokenAfter is the number of requests that still work; 0 turns it off.
	brokenAfter atomic.Int64
}

func newFakeServer(t *testing.T) *fakeServer {
	f := &fakeServer{content: make([]byte, 5<<20)}
	_, _ = rand.Read(f.content)
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			if f.metricsElsewhere != "" {
				http.Redirect(w, r, f.metricsElsewhere, http.StatusFound)
				return
			}
			requests := f.requests.Load()
			if f.uncounted.Load() {
				requests = 0
			}
			if f.noise.Load() || f.lateNoise.Load() && f.scrapes.Add(1) == 4 {
				f.background.Add(1)
			}
			fmt.Fprintf(w, "process_start_time_seconds 1\nteldrive_telegram_download_bytes_total 0\nteldrive_telegram_precise_limit_rejected_total %d\n"+
				"teldrive_http_requests_total{method=\"GET\",route=\"/v1/files/{fileId}/content\",status=\"206\"} %d\n"+
				"teldrive_telegram_rpc_total{method=\"upload.getFile\",outcome=\"ok\"} %d\n"+
				"teldrive_telegram_rpc_attempts_total{method=\"upload.getFile\",outcome=\"ok\"} %d\n"+
				"teldrive_telegram_rpc_attempts_total{method=\"upload.getFile\",outcome=\"flood_wait\"} %d\n",
				f.precise.Load(), requests, f.requests.Load()+f.background.Load(), f.requests.Load()+f.background.Load(), f.floods.Load())
			return
		}
		if r.Header.Get("X-Api-Key") != testKey || r.URL.Path != "/api/v1/files/"+testFileID+"/content" {
			http.Error(w, testName+testKey, http.StatusNotFound)
			return
		}
		f.requests.Add(1)
		if f.foreign.Load() {
			f.requests.Add(1)
		}
		if f.flooding.Load() {
			f.floods.Add(1)
		}
		if f.hang.Load() {
			<-r.Context().Done()
			return
		}
		if n := f.brokenAfter.Load(); f.broken.Load() || n > 0 && f.requests.Load() > n {
			http.Error(w, testName, http.StatusInternalServerError)
			return
		}
		body := f.content
		if f.corrupt.Load() {
			body = make([]byte, len(f.content))
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(body))
	}))
	t.Cleanup(f.Close)
	return f
}

func runHTTPMode(t *testing.T, f *fakeServer, id string, extra ...string) (rows []row, all string, err error) {
	t.Helper()
	oldIdle, oldSettle := idleInterval, settleLimit
	idleInterval, settleLimit = 5*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { idleInterval, settleLimit = oldIdle, oldSettle })
	dir := t.TempDir()
	write := func(name string, body []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	spec, _ := json.Marshal(target{Alias: "fixture-1", FileID: id, Path: "__teldrive_audit_0a1b/" + testName, Size: int64(len(f.content)), Source: write(testName, f.content)})
	out := filepath.Join(dir, "out.csv")
	var stdout, stderr bytes.Buffer
	err = run(t.Context(), append([]string{"http", "--series", "s", "--variant", "v", "--attempts", "2", "--api-host", f.URL,
		"--api-key-file", write("key", []byte(testKey+"\n")), "--target-file", write("target", spec),
		"--setting", "download-read-parallel=4", "--out", out}, extra...), &stdout, &stderr)
	csvBody, _ := os.ReadFile(out)
	settings, _ := os.ReadFile(out + settingsSuffix)
	rows, readErr := readCSV(bytes.NewReader(csvBody))
	if readErr != nil && len(csvBody) > 0 {
		t.Fatal(readErr)
	}
	return rows, stdout.String() + stderr.String() + string(csvBody) + string(settings) + fmt.Sprint(err), err
}

func TestHarnessNeverLogsSecrets(t *testing.T) {
	f := newFakeServer(t)
	for _, id := range []string{testFileID, "99999999-2222-3333-4444-555555555555"} {
		rows, all, err := runHTTPMode(t, f, id)
		if ok := err == nil; ok != (id == testFileID) {
			t.Fatalf("run error = %v", err)
		}
		if len(rows) == 0 || rows[0].variant != "fixture-1/v" {
			t.Fatalf("rows %+v", rows)
		}
		for _, secret := range []string{testKey, id, testName, "private"} {
			if strings.Contains(all, secret) {
				t.Errorf("output contains %q:\n%s", secret, all)
			}
		}
		if id != testFileID {
			continue
		}
		seeks := 0
		for _, r := range rows {
			if r.layer == "http" && r.metric != metricStop && (r.rpcGetFile != 7 || r.httpRequests != 7 || r.body != 3407872 || r.retries != 0 || r.errors != 0 || r.sha != "true") {
				t.Errorf("row %+v; want the counters of seven ranges", r)
			}
			if r.metric == "http_seek_ttfb_ns" {
				seeks++
			}
		}
		if seeks != 12 {
			t.Errorf("seek rows = %d, want 6 per attempt", seeks)
		}
	}
}

func TestBackgroundActivityFailsAttempt(t *testing.T) {
	for name, enable := range map[string]func(*fakeServer){
		"idle scrape not flat":          func(f *fakeServer) { f.noise.Store(true) },
		"activity after two flat ones":  func(f *fakeServer) { f.lateNoise.Store(true) },
		"foreign request in the window": func(f *fakeServer) { f.foreign.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeServer(t)
			enable(f)
			rows, _, err := runHTTPMode(t, f, testFileID)
			if err == nil || rows[0].metric != metricFailed || rows[0].value != "background_activity" {
				t.Fatalf("err %v, rows %+v", err, rows)
			}
		})
	}
}

func TestWrongBytesStopSeries(t *testing.T) {
	f := newFakeServer(t)
	f.corrupt.Store(true)
	rows, _, err := runHTTPMode(t, f, testFileID)
	if !errors.Is(err, errMismatch) || len(rows) != 2 || rows[0].sha != "false" || rows[1].value != string(errMismatch) {
		t.Fatalf("err %v, rows %+v", err, rows)
	}
}

func TestMountFlagsRejectPrivateValues(t *testing.T) {
	if err := checkMountFlags([]string{"--vfs-cache-mode=full", "--buffer-size=16M"}); err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"--teldrive-api-key=x", "--cache-dir=x", "--log-file=/home/x", "td:", "--teldrive-api-host=x"} {
		if checkMountFlags([]string{flag}) == nil {
			t.Errorf("accepted %s", flag)
		}
	}
}

func TestUnmeasuredAttemptsKeepCounters(t *testing.T) {
	for name, tc := range map[string]struct {
		broken        bool
		args          []string
		metric, value string
		stop          string
		floods        int64
	}{
		"failed":          {true, nil, metricFailed, "unexpected_response", "flood_wait", 1},
		"cut and flooded": {false, []string{"--max-bytes", "1MiB"}, metricStop, "flood_wait", "flood_wait", 2},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeServer(t)
			f.flooding.Store(true)
			f.broken.Store(tc.broken)
			rows, all, _ := runHTTPMode(t, f, testFileID, tc.args...)
			if len(rows) == 0 {
				t.Fatal(all)
			}
			var floods, retries int64
			for _, r := range rows {
				floods += r.floodWaits
				retries += r.retries
			}
			if rows[0].metric != tc.metric || rows[0].value != tc.value || rows[len(rows)-1].value != tc.stop || floods != tc.floods || retries != tc.floods {
				t.Fatalf("floods %d, retries %d, rows %+v", floods, retries, rows)
			}
			var out bytes.Buffer
			if err := summarize(&out, rows, nil); err != nil {
				t.Fatal(err)
			}
			if want := fmt.Sprintf("| 0 | 0 | 0 | 0 | %d | 0 | %d |", tc.floods, tc.floods); !strings.Contains(out.String(), want) {
				t.Errorf("summary lacks %q:\n%s", want, out.String())
			}
		})
	}
}

// runLoadMode uses a client that exits at once, so a run that passes the checks
// fails its attempt without mounting anything.
func runLoadMode(t *testing.T, args ...string) ([]row, error) {
	t.Helper()
	f := newFakeServer(t)
	dir := t.TempDir()
	mountpoint := filepath.Join(dir, "mnt")
	if err := os.Mkdir(mountpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"conf": "", "target": `{"alias":"fixture-1","path":"__teldrive_audit_0a1b/b","size":5242880}`} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(dir, "out.csv")
	err := run(t.Context(), append([]string{"load", "--series", "s", "--variant", "v", "--attempts", "1", "--api-host", f.URL,
		"--target-file", filepath.Join(dir, "target"), "--setting", "download-read-parallel=4", "--out", out, "--rclone", "/bin/false",
		"--rclone-config", filepath.Join(dir, "conf"), "--mountpoint", mountpoint, "--work-dir", dir, "--upload-dir", "__teldrive_audit_0a1b/up"}, args...), io.Discard, io.Discard)
	body, readErr := os.ReadFile(out)
	if readErr != nil {
		return nil, err
	}
	rows, readErr := readCSV(bytes.NewReader(body))
	if readErr != nil {
		t.Fatal(readErr)
	}
	return rows, err
}

func TestLoadRestrictsRemoteAndLabels(t *testing.T) {
	rows, err := runLoadMode(t, "--remote", "td:")
	if err == nil || len(rows) != 2 || rows[0].variant != "mixed/v" || rows[0].value != "mount_failed" {
		t.Fatalf("err %v, rows %+v", err, rows)
	}
	for _, args := range [][]string{
		{"--remote", "td:Movies/"}, {"--remote", "td,api_host=http://x:"}, {"--remote", ":teldrive:"}, {"--remote", "td"},
		{"--upload-dir", "__teldrive_audit_"}, {"--upload-dir", "__teldrive_audit_/up"}, {"--upload-dir", "__teldrive_audit_1/../x"}, {"--upload-dir", "Movies"},
		{"--variant", "11111111-2222-3333-4444-555555555555"}, {"--variant", "a b"}, {"--variant", "c-1001234567890"},
		{"--setting", "channel=-1001234567890"}, {"--setting", "file=/home/x"},
		{"--", "--teldrive-channel-id=5"}, {"--", "--include=film"}, {"--", "--vfs-cache-mode=/x"},
	} {
		if rows, err := runLoadMode(t, args...); rows != nil || err == nil {
			t.Errorf("%q accepted: err %v, rows %+v", args, err, rows)
		}
	}
}

func TestSummarizeRejectsDuplicateAttempts(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, attempts ...int) string {
		var out bytes.Buffer
		w := newCSV(&out, "s", "v", "http")
		for _, attempt := range attempts {
			for range 2 {
				if err := w.write(row{attempt: attempt, metric: "http_ttfb_ns", value: "1", unit: "ns"}); err != nil {
					t.Fatal(err)
				}
			}
		}
		file := filepath.Join(dir, name)
		if err := os.WriteFile(file, out.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	one, other, two, repeated := write("one", 1), write("other", 1), write("two", 2), write("repeated", 1, 2, 1)
	if err := summarizeFiles(io.Discard, []string{one, two}, "", ""); err != nil {
		t.Fatal(err)
	}
	for _, files := range [][]string{{one, other}, {one, one}, {repeated}} {
		if err := summarizeFiles(io.Discard, files, "", ""); err == nil {
			t.Errorf("duplicate attempts accepted in %d files", len(files))
		}
	}
}

func TestGateCountsWhatTheServerSees(t *testing.T) {
	f := newFakeServer(t)
	b := &budget{max: 1 << 30, stop: func(error) {}}
	g, err := startGate(t.Context(), f.URL, b)
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	for i := range 6 {
		ctx, cancel := context.WithCancel(t.Context())
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, g.url+"/api/v1/files/"+testFileID+"/content", nil)
		request.Header.Set("X-Api-Key", testKey)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			cancel()
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		cancel()
	}
	if g.requests.Load() != 6 || g.requests.Load() != f.requests.Load() {
		t.Errorf("gate %d, server %d", g.requests.Load(), f.requests.Load())
	}
	s := &session{options: &options{rclone: "rclone", remote: "td:"}, gate: g, dir: "/work/attempt-1"}
	cmd, err := s.command(t.Context(), "copyto", "/work/attempt-1/upload.bin", "td:__teldrive_audit_0a1b/attempt-1.bin")
	if err != nil {
		t.Fatal(err)
	}
	if args := strings.Join(cmd.Args, " "); !strings.Contains(args, "--teldrive-upload-host "+g.url) {
		t.Errorf("uploads bypass the gate: %s", args)
	}
}
