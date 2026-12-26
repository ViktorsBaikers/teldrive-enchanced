package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// TestMain lets the test binary stand in for rclone and fusermount.
func TestMain(m *testing.M) {
	if filepath.Base(os.Args[0]) == "fusermount" {
		entries, _ := os.ReadDir(os.Args[len(os.Args)-1])
		for _, e := range entries {
			_ = os.RemoveAll(filepath.Join(os.Args[len(os.Args)-1], e.Name()))
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http" {
		main()
		return
	}
	if len(os.Args) > 1 && slices.Contains([]string{"mount", "copyto", "deletefile"}, os.Args[1]) {
		if err := fakeRclone(os.Args[1:]); err != nil {
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

const marker = ".mounted"

func fakeRclone(args []string) error {
	host := args[slices.Index(args, "--teldrive-api-host")+1]
	send := func(method, url string, body io.Reader) (io.ReadCloser, error) {
		request, err := http.NewRequest(method, url, body)
		if err != nil {
			return nil, err
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return nil, err
		}
		if response.StatusCode >= 300 {
			response.Body.Close()
			return nil, errors.New(response.Status)
		}
		return response.Body, nil
	}
	name := func(remote string) string { return path.Base(strings.TrimPrefix(remote, "td:")) }
	switch args[0] {
	case "mount":
		file := filepath.Join(args[2], filepath.FromSlash(loadPath))
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(file, make([]byte, loadSize), 0o600); err != nil {
			return err
		}
		// The mount shows the upload directory once something is in it.
		if _, err := os.Stat(filepath.Join(os.Getenv("MEASURE_FAKE_REMOTE"), loadUploads)); err == nil {
			if err := os.MkdirAll(filepath.Join(args[2], loadUploads), 0o700); err != nil {
				return err
			}
		}
		if err := os.WriteFile(filepath.Join(args[2], marker), nil, 0o600); err != nil {
			return err
		}
		for fakeMounted(args[2]) {
			time.Sleep(5 * time.Millisecond)
		}
	case "deletefile":
		body, err := send(http.MethodDelete, host+"/api/v1/files/"+name(args[1]), nil)
		if err != nil {
			return err
		}
		return body.Close()
	case "copyto":
		if source, ok := strings.CutPrefix(args[1], "td:"); ok {
			body, err := send(http.MethodGet, host+"/api/v1/files/"+name(source)+"/content", nil)
			if err != nil {
				return err
			}
			defer body.Close()
			file, err := os.Create(args[2])
			if err != nil {
				return err
			}
			_, err = io.Copy(file, body)
			return errors.Join(err, file.Close())
		}
		if err := os.MkdirAll(filepath.Join(os.Getenv("MEASURE_FAKE_REMOTE"), loadUploads), 0o700); err != nil {
			return err
		}
		file, err := os.Open(args[1])
		if err != nil {
			return err
		}
		body, err := send(http.MethodPut, host+"/api/v1/uploads/"+name(args[2])+"/parts/1", file)
		if err != nil {
			return err
		}
		return body.Close()
	}
	return nil
}

func fakeMounted(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, marker))
	return err == nil
}

const (
	loadPath    = "__teldrive_audit_0a1b/film.bin"
	loadSize    = 5 << 20
	loadUploads = "__teldrive_audit_0a1b/up"
)

// loadServer is a TelDrive server that stores uploads by name.
type loadServer struct {
	*httptest.Server
	mu        sync.Mutex
	files     map[string][]byte
	calls     []string
	requests  atomic.Int64
	floods    atomic.Int64
	fastFails atomic.Int64
	precise   atomic.Int64
	old       bool // without the counter of rejected precise limits
	// uploadsExist makes the upload directory exist before the run.
	uploadsExist bool
	bodyBytes    atomic.Int64
	onUpload     func(r *http.Request)
	onDelete     func(r *http.Request)
	// blind makes /metrics hang.
	blind atomic.Bool
}

func (s *loadServer) called(prefix string) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

func (s *loadServer) stored() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.files)
}

func newLoadServer(t *testing.T) *loadServer {
	s := &loadServer{files: map[string][]byte{"film.bin": make([]byte, loadSize)}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			if s.blind.Load() {
				<-r.Context().Done()
				return
			}
			if !s.old {
				fmt.Fprintf(w, "teldrive_telegram_precise_limit_rejected_total %d\n", s.precise.Load())
			}
			fmt.Fprintf(w, "process_start_time_seconds 1\nteldrive_telegram_download_bytes_total 0\n"+
				"teldrive_http_requests_total{method=\"GET\",route=\"/v1/files\",status=\"200\"} %d\n"+
				"teldrive_telegram_rpc_total{method=\"upload.getFile\",outcome=\"flood_wait\"} %d\n"+
				"teldrive_telegram_rpc_attempts_total{method=\"upload.getFile\",outcome=\"flood_wait\"} %d\n",
				s.requests.Load(), s.fastFails.Load(), s.floods.Load())
			return
		}
		defer s.requests.Add(1)
		s.mu.Lock()
		s.calls = append(s.calls, r.Method+" "+r.URL.Path)
		s.mu.Unlock()
		parts := strings.Split(r.URL.Path, "/")
		name := parts[4]
		switch r.Method {
		case http.MethodPut:
			if s.onUpload != nil {
				s.onUpload(r)
			}
			body, err := io.ReadAll(r.Body)
			s.bodyBytes.Add(int64(len(body)))
			if err != nil {
				return
			}
			s.mu.Lock()
			s.files[name] = body
			s.mu.Unlock()
		case http.MethodDelete:
			if s.onDelete != nil {
				s.onDelete(r)
			}
			s.mu.Lock()
			_, ok := s.files[name]
			delete(s.files, name)
			s.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
			}
		default:
			s.mu.Lock()
			body, ok := s.files[name]
			s.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			n, _ := w.Write(body)
			s.bodyBytes.Add(int64(n))
		}
	}))
	t.Cleanup(s.CloseClientConnections)
	return s
}

type loadRun struct {
	rows     []row
	settings string
	err      error
	stdout   string
	took     time.Duration
	work     string
}

func (r loadRun) value(metric string) (values []string) {
	for _, row := range r.rows {
		if row.metric == metric {
			values = append(values, row.value)
		}
	}
	return values
}

func shortLoad(t *testing.T, reads int) {
	oldIdle, oldSettle, oldReads, oldPause, oldMounted := idleInterval, settleLimit, loadMinReads, loadPause, mounted
	idleInterval, settleLimit, loadMinReads, loadPause, mounted = 5*time.Millisecond, 500*time.Millisecond, reads, 5*time.Millisecond, fakeMounted
	t.Cleanup(func() {
		idleInterval, settleLimit, loadMinReads, loadPause, mounted = oldIdle, oldSettle, oldReads, oldPause, oldMounted
	})
	bin := t.TempDir()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(self, filepath.Join(bin, "fusermount")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0") // a race build waits one second at its exit
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
}

func runLoad(t *testing.T, s *loadServer, args ...string) loadRun {
	t.Helper()
	return runLoadReads(t, s, 3, args...)
}

func runLoadReads(t *testing.T, s *loadServer, reads int, args ...string) loadRun {
	t.Helper()
	shortLoad(t, reads)
	self, _ := os.Executable()
	dir := t.TempDir()
	mountpoint := filepath.Join(dir, "mnt")
	if err := os.Mkdir(mountpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	spec, _ := json.Marshal(target{Alias: "fixture-1", Path: loadPath, Size: loadSize})
	remote := filepath.Join(dir, "remote")
	t.Setenv("MEASURE_FAKE_REMOTE", remote)
	if s.uploadsExist {
		if err := os.MkdirAll(filepath.Join(remote, loadUploads), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for name, body := range map[string]string{"conf": "", "target": string(spec)} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(dir, "out.csv")
	var stdout bytes.Buffer
	started := time.Now()
	err := run(t.Context(), append([]string{"load", "--series", "s", "--variant", "v", "--attempts", "1", "--api-host", s.URL,
		"--target-file", filepath.Join(dir, "target"), "--setting", "download-read-parallel=4", "--out", out, "--rclone", self,
		"--rclone-config", filepath.Join(dir, "conf"), "--mountpoint", mountpoint, "--work-dir", dir, "--upload-bytes", "1MiB",
		"--upload-dir", loadUploads}, args...), &stdout, io.Discard)
	r := loadRun{err: err, stdout: stdout.String(), took: time.Since(started), work: dir}
	if fakeMounted(mountpoint) {
		t.Error("the mount is still there")
	}
	if body, readErr := os.ReadFile(out); readErr == nil && len(body) > 0 {
		if r.rows, readErr = readCSV(bytes.NewReader(body)); readErr != nil {
			t.Fatal(readErr)
		}
	}
	settings, _ := os.ReadFile(out + settingsSuffix)
	r.settings = string(settings)
	return r
}

func (r loadRun) manifestID(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(r.work, "upload-manifest.sha256"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(body))[1]
}

func TestLoadDeletesUploadAndComparesRequests(t *testing.T) {
	s := newLoadServer(t)
	r := runLoad(t, s, "--attempts", "2")
	if r.err != nil || s.stored() != 1 || s.called("DELETE") != 2 || len(r.value("not_deleted")) != 0 {
		t.Fatalf("err %v, files %d, rows %+v", r.err, s.stored(), r.rows)
	}
	enough := func(text string) bool { n, err := strconv.Atoi(text); return err == nil && n >= 17 }
	// 4 readers with 3 reads, and mount, upload, download, check and delete.
	if want, got := r.value("requests_expected"), r.value("requests_actual"); !slices.Equal(want, []string{"17", "17"}) || len(got) != 2 || !enough(got[0]) || !enough(got[1]) {
		t.Fatalf("expected %v, actual %v", want, got)
	}
	if !strings.Contains(r.stdout, "expects 34 requests") || !strings.Contains(r.stdout, "requests: expected 34, actual ") {
		t.Errorf("stdout %s", r.stdout)
	}
}

func TestPlanSendsNothing(t *testing.T) {
	s := newLoadServer(t)
	r := runLoad(t, s, "--attempts", "3", "--plan")
	if r.err != nil || r.rows != nil || s.called("") != 0 || !strings.Contains(r.stdout, "expects 51 requests") {
		t.Fatalf("err %v, calls %v, stdout %s", r.err, s.calls, r.stdout)
	}
}

func TestFloodWaitStopsInsideAttempt(t *testing.T) {
	for name, count := range map[string]func(*loadServer){
		"attempt answered with a flood wait": func(s *loadServer) { s.floods.Add(1) },
		"request refused by the closed gate": func(s *loadServer) { s.fastFails.Add(1) },
	} {
		t.Run(name, func(t *testing.T) {
			s := newLoadServer(t)
			var flooded time.Time
			cancelled := make(chan time.Duration, 1)
			s.onUpload = func(r *http.Request) {
				flooded = time.Now()
				count(s)
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
				cancelled <- time.Since(flooded)
			}
			r := runLoad(t, s, "--attempts", "3", "--max-seconds", "8")
			if !errors.Is(r.err, errFloodWait) || r.rows[len(r.rows)-1].value != "flood_wait" || r.rows[len(r.rows)-1].attempt != 1 {
				t.Fatalf("err %v, rows %+v", r.err, r.rows)
			}
			select {
			case reaction := <-cancelled:
				t.Logf("the request was cancelled %v after the flood wait", reaction)
				if reaction > time.Second {
					t.Errorf("reaction took %v", reaction)
				}
			case <-time.After(time.Second):
				t.Error("the request was not cancelled")
			}
			if s.called("DELETE") != 0 || s.called("PUT") != 1 {
				t.Errorf("requests after the flood wait: %v", s.calls)
			}
			if left := r.value("not_deleted"); !slices.Equal(left, []string{r.manifestID(t)}) {
				t.Errorf("not_deleted %v", left)
			}
		})
	}
}

func TestRejectedPreciseLimitStopsRun(t *testing.T) {
	stopped := func(t *testing.T, s *loadServer, r loadRun, deletions int) {
		t.Helper()
		last := r.rows[len(r.rows)-1]
		if r.err == nil || safeReason(r.err) != "precise_limit_rejected" || last.value != "precise_limit_rejected" || last.attempt != 1 || s.called("DELETE") != deletions ||
			!slices.Equal(r.value("not_deleted"), []string{r.manifestID(t)}) {
			t.Fatalf("err %v, calls %v, rows %+v", r.err, s.calls, r.rows)
		}
	}
	t.Run("inside an attempt", func(t *testing.T) {
		s := newLoadServer(t)
		cancelled := make(chan time.Duration, 1)
		s.onUpload = func(r *http.Request) {
			rejected := time.Now()
			s.precise.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			cancelled <- time.Since(rejected)
		}
		stopped(t, s, runLoad(t, s, "--attempts", "3", "--max-seconds", "8"), 0)
		if reaction := <-cancelled; reaction > time.Second {
			t.Errorf("reaction took %v", reaction)
		}
	})
	t.Run("during the deletion", func(t *testing.T) {
		s := newLoadServer(t)
		s.onDelete = func(r *http.Request) { s.precise.Add(1); <-r.Context().Done() }
		stopped(t, s, runLoad(t, s, "--attempts", "3", "--max-seconds", "20"), 1)
	})
	t.Run("between two polls", func(t *testing.T) {
		var precise atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprintf(w, "process_start_time_seconds 1\nteldrive_telegram_download_bytes_total 0\nteldrive_telegram_precise_limit_rejected_total %d\n", precise.Load())
		}))
		defer server.Close()
		for _, failure := range []error{nil, errors.New("failed")} {
			precise.Store(0)
			guard := newMeter(server.URL, false)
			mark, err := guard.start(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			calls := 0
			err = runSeries(t.Context(), limits{attempts: 3, maxBytes: 1, maxTime: time.Minute, guard: guard, mark: mark}, 1,
				newCSV(&out, "s", "v", "load"), func(context.Context, int, *budget) ([]window, error) { calls++; precise.Add(1); return nil, failure })
			if err == nil || calls != 1 || !strings.Contains(out.String(), "stop_reason,precise_limit_rejected") {
				t.Fatalf("err %v after %d attempts, csv %s", err, calls, out.String())
			}
		}
	})
}

func TestServerWithoutPreciseCounterIsRefused(t *testing.T) {
	s := newLoadServer(t)
	s.old = true
	r := runLoad(t, s, "--max-seconds", "8")
	if r.err == nil || safeReason(r.err) != "metrics_missing_precise_limit_rejected" || s.called("") != 0 {
		t.Fatalf("err %v, calls %v", r.err, s.calls)
	}
}

func TestFloodWaitStopsRangeRead(t *testing.T) {
	f := newFakeServer(t)
	f.flooding.Store(true)
	f.hang.Store(true)
	started := time.Now()
	rows, _, err := runHTTPMode(t, f, testFileID, "--max-seconds", "8")
	if !errors.Is(err, errFloodWait) || len(rows) != 1 || rows[0].value != "flood_wait" || rows[0].floodWaits != 1 || f.requests.Load() != 1 || time.Since(started) > 2*time.Second {
		t.Fatalf("err %v after %v, %d requests, rows %+v", err, time.Since(started), f.requests.Load(), rows)
	}
}

func TestFloodWaitStopsDeletion(t *testing.T) {
	s := newLoadServer(t)
	s.onDelete = func(r *http.Request) { s.floods.Add(1); <-r.Context().Done() }
	r := runLoad(t, s, "--max-seconds", "20")
	if !errors.Is(r.err, errFloodWait) || !slices.Equal(r.value("not_deleted"), []string{r.manifestID(t)}) || r.took > 5*time.Second {
		t.Fatalf("err %v after %v, rows %+v", r.err, r.took, r.rows)
	}
}

func TestBlindFloodGuardStopsRun(t *testing.T) {
	s := newLoadServer(t)
	cancelled := make(chan time.Duration, 1)
	s.onUpload = func(r *http.Request) {
		blind := time.Now()
		s.blind.Store(true)
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
		cancelled <- time.Since(blind)
	}
	r := runLoad(t, s, "--max-seconds", "8")
	if !errors.Is(r.err, errNoCounters) || s.called("DELETE") != 0 {
		t.Fatalf("err %v, rows %+v", r.err, r.rows)
	}
	if reaction := <-cancelled; reaction > 1500*time.Millisecond {
		t.Errorf("reaction took %v", reaction)
	}
}

func TestDeadlineCoversTeardown(t *testing.T) {
	block := func(r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() }
	t.Run("upload and deletion hang", func(t *testing.T) {
		s := newLoadServer(t)
		s.onUpload, s.onDelete = block, block
		r := runLoad(t, s, "--max-seconds", "2")
		if r.err != nil || r.took > 2*time.Second || r.rows[len(r.rows)-1].value != "time_limit" {
			t.Fatalf("err %v after %v, rows %+v", r.err, r.took, r.rows)
		}
		if s.called("DELETE") != 1 || !slices.Equal(r.value("not_deleted"), []string{r.manifestID(t)}) {
			t.Errorf("calls %v, rows %+v", s.calls, r.rows)
		}
	})
	t.Run("deletion after the time limit", func(t *testing.T) {
		s := newLoadServer(t)
		var checked atomic.Bool
		s.onUpload = func(*http.Request) { checked.Store(true) }
		// The readers never finish, so the limit cuts the attempt after the upload.
		r := runLoadReads(t, s, 1<<30, "--max-seconds", "3")
		if r.err != nil || r.took > 3*time.Second || !checked.Load() || s.stored() != 1 || len(r.value("not_deleted")) != 0 {
			t.Fatalf("err %v after %v, files %d, rows %+v", r.err, r.took, s.stored(), r.rows)
		}
	})
	t.Run("attempt ignores its context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var out bytes.Buffer
			release := make(chan struct{})
			defer close(release)
			started := time.Now()
			err := runSeries(t.Context(), limits{attempts: 2, maxBytes: 1, maxTime: 200 * time.Millisecond}, 1, newCSV(&out, "s", "v", "load"),
				func(_ context.Context, _ int, b *budget) ([]window, error) {
					b.track("attempt-1.bin")
					<-release
					return nil, nil
				})
			if !errors.Is(err, errOverrun) || time.Since(started) > 200*time.Millisecond ||
				!strings.Contains(out.String(), "not_deleted,attempt-1.bin") || !strings.Contains(out.String(), "stop_reason,teardown_overrun") {
				t.Fatalf("err %v after %v, csv %s", err, time.Since(started), out.String())
			}
		})
	})
	t.Run("preparation counts", func(t *testing.T) {
		var out bytes.Buffer
		err := runSeries(t.Context(), limits{attempts: 2, maxBytes: 1, maxTime: time.Minute, started: time.Now().Add(-45 * time.Second)}, 1, newCSV(&out, "s", "v", "load"),
			func(context.Context, int, *budget) ([]window, error) {
				t.Error("attempt started in the teardown share")
				return nil, nil
			})
		if err != nil || !strings.Contains(out.String(), "stop_reason,time_limit") {
			t.Fatalf("err %v, csv %s", err, out.String())
		}
	})
}

func TestSourceAndCheckHonourContext(t *testing.T) {
	dir := t.TempDir()
	s := &session{options: &options{workDir: dir, uploadBytes: hardMaxBytes}, dir: dir}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, _, err := s.newSource(ctx, 1); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > time.Second {
		t.Fatalf("newSource: %v after %v", err, time.Since(started))
	}
	name := filepath.Join(dir, "sparse")
	if err := os.WriteFile(name, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(name, 64<<30); err != nil {
		t.Fatal(err)
	}
	started = time.Now()
	if err := checkFile(ctx, name, ""); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > time.Second {
		t.Fatalf("checkFile: %v after %v", err, time.Since(started))
	}
}

// A read that got less than it asked for must not end the run for the others.
func TestByteLimitWaitsForRunningReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopped := false
		b := &budget{max: 100, stop: func(error) { stopped = true }}
		slow, late := io.Pipe()
		go func() { _, _ = b.reader(slow).Read(make([]byte, 100)) }()
		synctest.Wait()
		read := make(chan int)
		go func() {
			n, _ := io.ReadFull(b.reader(strings.NewReader(strings.Repeat("x", 100))), make([]byte, 100))
			read <- n
		}()
		synctest.Wait()
		_, _ = late.Write(make([]byte, 30))
		if n := <-read; n != 70 || b.total() != 100 || !stopped {
			t.Errorf("read %d bytes, total %d, stopped %t", n, b.total(), stopped)
		}
	})
}

func TestByteLimitCountsBothDirections(t *testing.T) {
	s := newLoadServer(t)
	// 1 MiB up and 5 MiB down fit into 7 MiB; the check download of 1 MiB does too, 6.5 MiB cuts it.
	r := runLoad(t, s, "--attempts", "5", "--max-bytes", "6656KiB")
	last := r.rows[len(r.rows)-1]
	if r.err != nil || last.value != "byte_limit" || last.attempt != 1 || last.body != 6656<<10 {
		t.Fatalf("err %v, rows %+v", r.err, r.rows)
	}
	if s.stored() != 1 {
		t.Error("the upload was not deleted")
	}

	// Failed attempts count: the server takes the upload and then drops the connection.
	s = newLoadServer(t)
	s.onUpload = func(r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); panic(http.ErrAbortHandler) }
	r = runLoad(t, s, "--attempts", "50", "--upload-bytes", "2MiB", "--max-bytes", "20MiB")
	var body int64
	for _, row := range r.rows {
		body += row.body
	}
	last = r.rows[len(r.rows)-1]
	if last.value != "byte_limit" || last.attempt < 2 || last.attempt > 10 || body != 20<<20 {
		t.Fatalf("err %v, %d bytes, rows %+v", r.err, body, r.rows)
	}
}

func TestFailedBulkWindowHasOwnLayer(t *testing.T) {
	f := newFakeServer(t)
	f.brokenAfter.Store(7)
	rows, _, err := runHTTPMode(t, f, testFileID, "--attempts", "1")
	if err == nil || rows[0].metric != metricFailed || rows[0].layer != "http-bulk" {
		t.Fatalf("err %v, rows %+v", err, rows)
	}
}

func TestRemotePathGuard(t *testing.T) {
	b := &budget{max: 1, stop: func(error) {}}
	g, err := startGate(t.Context(), "http://127.0.0.1:1", b)
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	s := &session{options: &options{rclone: "rclone", remote: "td:"}, gate: g, dir: "/work/attempt-1", budget: b}
	const good = "td:__teldrive_audit_0a1b/up/attempt-1.bin"
	bad := []string{
		"td:Movies/film.bin", "td:film.bin", "td:", "td:/__teldrive_audit_0a1b/x.bin", "td:__teldrive_audit_0a1b.bin",
		"td:__teldrive_audit_0a1b/../Movies/film.bin", "td:__teldrive_audit_0a1b/up/../../Movies/film.bin", "td:__teldrive_audit_0a1b//x.bin",
		"td:__teldrive_audit_0a1b/./x.bin", "td:__TELDRIVE_AUDIT_0a1b/x.bin", "td:__teldrive_audit_/x.bin", "td:Movies/__teldrive_audit_0a1b/x.bin",
		"td:__teldrive_audit_0a1b/．．/x.bin", "other:__teldrive_audit_0a1b/x.bin", "td:__teldrive_audit_0a1b", "td:__teldrive_audit_0a1b/up/", "/mnt/x.bin",
		"/work/attempt-1/../x.bin", good + "\n",
	}
	accepted := func(args ...string) bool { _, err := s.command(t.Context(), args...); return err == nil }
	for _, args := range [][]string{{"copyto", "/work/attempt-1/upload.bin", good}, {"copyto", good, "/work/attempt-1/uploaded.bin"}, {"deletefile", good}, {"mount", "td:", "/m", "--read-only"}} {
		if !accepted(args...) {
			t.Errorf("refused %q", args)
		}
	}
	for _, name := range bad {
		if accepted("copyto", "/work/attempt-1/upload.bin", name) || accepted("deletefile", name) {
			t.Errorf("accepted a write to %q", name)
		}
	}
	for _, args := range [][]string{{"mount", "td:", "/m"}, {"moveto", good, good}, {"purge", good}, {"deletefile", good, good}, {"cleanup", "td:"}, {"copyto", "td:Movies/film.bin", "/work/attempt-1/x.bin"}, nil} {
		if accepted(args...) {
			t.Errorf("accepted %q", args)
		}
	}
	s.libraryReads = true
	if !accepted("copyto", "td:Movies/film.bin", "/work/attempt-1/x.bin") {
		t.Error("the flag does not allow a library read")
	}
	if accepted("deletefile", "td:Movies/film.bin") || accepted("copyto", "td:Movies/film.bin", "td:Movies/film.bin") {
		t.Error("the flag allows library writes")
	}
}

func TestLibraryReadNeedsFlag(t *testing.T) {
	for _, name := range []string{"Movies/film.mkv", "__TELDRIVE_AUDIT_0a1b/x", "__teldrive_audit_/x", "__teldrive_audit_0a1b", "__teldrive_audit_0a1b/．．/x", ""} {
		file := filepath.Join(t.TempDir(), "target")
		spec, _ := json.Marshal(target{Alias: "heavy", Path: name, Size: loadSize})
		if err := os.WriteFile(file, spec, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadTarget(file, false); err == nil {
			t.Errorf("%q accepted without the flag", name)
		}
		if _, err := loadTarget(file, true); err != nil {
			t.Errorf("%q refused with the flag: %v", name, err)
		}
	}
}

func TestClosedGateSendsNothing(t *testing.T) {
	s := newLoadServer(t)
	ctx, cancel := context.WithCancel(t.Context())
	g, err := startGate(ctx, s.URL, &budget{max: 1 << 30, stop: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	reached, ended := make(chan struct{}), make(chan struct{})
	s.onDelete = func(r *http.Request) { close(reached); <-r.Context().Done(); close(ended) }
	request, _ := http.NewRequest(http.MethodDelete, g.url+"/api/v1/files/x", nil)
	go func() {
		if response, err := http.DefaultClient.Do(request); err == nil {
			response.Body.Close()
		}
	}()
	<-reached
	cancel()
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("the running request goes on")
	}
	response, err := http.Get(g.url + "/api/v1/files/film.bin/content")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable || s.called("GET") != 0 {
		t.Fatalf("status %d, calls %v", response.StatusCode, s.calls)
	}
}

func TestSummarizeListsWhatIsLeft(t *testing.T) {
	var out bytes.Buffer
	if err := summarize(&out, []row{{series: "s", variant: "v", attempt: 1, layer: "load", metric: metricLeft, value: "attempt-1.bin"}}, nil); err != nil || !strings.Contains(out.String(), "not_deleted attempt-1.bin") {
		t.Fatalf("err %v, %s", err, out.String())
	}
}

func TestUncountedRequestsEndRun(t *testing.T) {
	f := newFakeServer(t)
	f.uncounted.Store(true)
	rows, _, err := runHTTPMode(t, f, testFileID, "--attempts", "3")
	if !errors.Is(err, errUncounted) || len(rows) != 2 || rows[0].metric != metricFailed || rows[1].metric != metricStop || rows[1].value != "requests_not_counted" {
		t.Fatalf("err %v, rows %+v", err, rows)
	}
}

func TestMetricsAddressIsFixed(t *testing.T) {
	f, other := newFakeServer(t), newFakeServer(t)
	if _, _, err := runHTTPMode(t, f, testFileID, "--metrics-url", other.URL+"/metrics"); err == nil || f.requests.Load() != 0 {
		t.Errorf("another metrics address: err %v, %d requests", err, f.requests.Load())
	}
	f.metricsElsewhere = other.URL + "/metrics"
	if _, _, err := runHTTPMode(t, f, testFileID); err == nil || f.requests.Load() != 0 {
		t.Errorf("redirected metrics: err %v, %d requests", err, f.requests.Load())
	}
}

func TestEarlierAlarmRefusesStart(t *testing.T) {
	for name, tc := range map[string]struct {
		set  func(*loadServer)
		want string
	}{
		"flood wait":        {func(s *loadServer) { s.floods.Add(1) }, "flood_wait_before_start"},
		"closed flood gate": {func(s *loadServer) { s.fastFails.Add(1) }, "flood_wait_before_start"},
		"rejected limit":    {func(s *loadServer) { s.precise.Add(1) }, "precise_limit_rejected_before_start"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newLoadServer(t)
			tc.set(s)
			r := runLoad(t, s, "--max-seconds", "8")
			if r.err == nil || safeReason(r.err) != tc.want || s.called("") != 0 || r.rows != nil || r.settings != "" {
				t.Fatalf("err %v, calls %v, rows %+v, settings %s", r.err, s.calls, r.rows, r.settings)
			}
		})
	}
}

func TestFloodWaitAllowanceIsPerRun(t *testing.T) {
	for name, tc := range map[string]struct {
		before, perAttempt int64
		allowed, want      string
	}{
		"within the allowance, waits before the run": {5, 1, "2", ""},
		"over the allowance in the second attempt":   {0, 2, "3", "flood_wait"},
		"none is allowed by default":                 {0, 1, "0", "flood_wait"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newLoadServer(t)
			s.floods.Add(tc.before)
			s.onUpload = func(*http.Request) { s.floods.Add(tc.perAttempt) }
			r := runLoad(t, s, "--attempts", "2", "--max-seconds", "20", "--max-flood-waits", tc.allowed)
			if tc.want == "" && r.err != nil || tc.want != "" && (r.err == nil || safeReason(r.err) != tc.want) {
				t.Fatalf("err %v, rows %+v", r.err, r.rows)
			}
			if stops := strings.Contains(r.settings, `"stop_on_flood_wait":true`); stops != (tc.allowed == "0") {
				t.Errorf("settings %s", r.settings)
			}
		})
	}
	s := newLoadServer(t)
	s.precise.Add(1)
	if r := runLoad(t, s, "--max-seconds", "8", "--max-flood-waits", "3"); r.err == nil || safeReason(r.err) != "precise_limit_rejected_before_start" {
		t.Errorf("err %v", r.err)
	}
	if r := runLoad(t, newLoadServer(t), "--max-seconds", "8", "--max-flood-waits", "101"); r.err == nil || safeReason(r.err) != "limit_invalid" {
		t.Errorf("err %v", r.err)
	}
}

func TestServerWithoutPreciseCounterNeedsFlag(t *testing.T) {
	const flag = "--server-without-precise-counter"
	old := newLoadServer(t)
	old.old = true
	if r := runLoad(t, old, flag); r.err != nil || !strings.Contains(r.settings, `"precise_counter":false`) {
		t.Errorf("old server: err %v, settings %s", r.err, r.settings)
	}
	old.onUpload = func(r *http.Request) { old.floods.Add(1); _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() }
	if r := runLoad(t, old, flag, "--max-seconds", "8"); safeReason(cmp.Or(r.err, error(reason("none")))) != "flood_wait" {
		t.Errorf("old server with a flood wait: err %v", r.err)
	}
	current := newLoadServer(t)
	if r := runLoad(t, current, flag); r.err == nil || safeReason(r.err) != "precise_counter_exists" || current.called("") != 0 {
		t.Errorf("current server with the flag: err %v", r.err)
	}
	if r := runLoad(t, current); r.err != nil || !strings.Contains(r.settings, `"precise_counter":true`) {
		t.Errorf("current server: err %v, settings %s", r.err, r.settings)
	}
}

func TestLocalFilesNeverOnFUSE(t *testing.T) {
	library, dir := t.TempDir(), t.TempDir()
	before := fileSystem
	fileSystem = func(name string) (int64, error) {
		if name == library || strings.HasPrefix(name, library+"/") {
			return fuseMagic, nil
		}
		return before(name)
	}
	t.Cleanup(func() { fileSystem = before })
	link := func(to, name string) string {
		name = filepath.Join(dir, name)
		if err := os.Symlink(to, name); err != nil {
			t.Fatal(err)
		}
		return name
	}
	if err := os.WriteFile(filepath.Join(library, "film"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "linked-settings.csv")
	link(filepath.Join(library, "film"), "linked-settings.csv"+settingsSuffix)
	manifestDir := filepath.Join(dir, "work")
	if err := os.Mkdir(manifestDir, 0o700); err != nil {
		t.Fatal(err)
	}
	link(filepath.Join(library, "film"), "work/upload-manifest.sha256")
	for name, args := range map[string][]string{
		"out in the library":       {"--out", filepath.Join(library, "x.csv")},
		"out through a link":       {"--out", filepath.Join(link(library, "dir-link"), "x.csv")},
		"out leaves a link":        {"--out", link(library, "left-link") + "/../x.csv"},
		"out is a link to a file":  {"--out", link(filepath.Join(library, "film"), "file-link")},
		"out is a dangling link":   {"--out", link(filepath.Join(library, "new"), "dangling")},
		"settings are a link":      {"--out", out},
		"work directory":           {"--work-dir", library},
		"work directory by a link": {"--work-dir", link(library, "work-link")},
		"manifest is a link":       {"--work-dir", manifestDir},
	} {
		s := newLoadServer(t)
		if r := runLoad(t, s, append(args, "--max-seconds", "8")...); r.err == nil || !strings.HasPrefix(safeReason(r.err), "local_path_") || s.called("") != 0 {
			t.Errorf("%s: err %v, calls %v", name, r.err, s.calls)
		}
	}
	if entries, _ := os.ReadDir(library); len(entries) != 1 {
		t.Errorf("written into the library: %v", entries)
	}
}

func TestSummaryShowsHowRunsEnded(t *testing.T) {
	measured := func(layer string) row {
		return row{series: "s", variant: "v", attempt: 1, layer: layer, metric: "x_ns", value: "1", unit: "ns"}
	}
	stop := func(layer, why string) row {
		return row{series: "s", variant: "v", attempt: 1, layer: layer, metric: metricStop, value: why}
	}
	for name, tc := range map[string]struct {
		rows []row
		want map[string]string
	}{
		"done":       {[]row{measured("http"), measured("http-bulk"), stop("http", "attempts_done")}, map[string]string{"http": "attempts_done x1", "http-bulk": "attempts_done x1"}},
		"limit":      {[]row{measured("http"), measured("http-bulk"), stop("http", "time_limit")}, map[string]string{"http": "time_limit x1, series incomplete", "http-bulk": "time_limit x1, series incomplete"}},
		"killed":     {[]row{measured("http"), measured("http-bulk")}, map[string]string{"http": "no stop_reason, series incomplete", "http-bulk": "no stop_reason, series incomplete"}},
		"other mode": {[]row{measured("http"), stop("http", "attempts_done"), measured("vfs")}, map[string]string{"http": "attempts_done x1", "vfs": "no stop_reason, series incomplete"}},
	} {
		var out bytes.Buffer
		if err := summarize(&out, tc.rows, nil); err != nil {
			t.Fatal(err)
		}
		for layer, want := range tc.want {
			found := false
			for line := range strings.Lines(out.String()) {
				found = found || strings.HasPrefix(line, "| s | v | "+layer+" | ") && strings.HasSuffix(line, " | "+want+" |\n")
			}
			if !found {
				t.Errorf("%s: layer %s lacks %q:\n%s", name, layer, want, out.String())
			}
		}
	}
}

func TestStoppedAttemptIsNotMeasured(t *testing.T) {
	f := newFakeServer(t)
	f.flooding.Store(true)
	rows, _, err := runHTTPMode(t, f, testFileID)
	if !errors.Is(err, errFloodWait) || len(rows) != 1 || rows[0].metric != metricStop || rows[0].value != "flood_wait" || rows[0].floodWaits != 8 || rows[0].body == 0 {
		t.Fatalf("err %v, rows %+v", err, rows)
	}
}

func TestExistingUploadDirIsRefused(t *testing.T) {
	s := newLoadServer(t)
	s.uploadsExist = true
	r := runLoad(t, s, "--attempts", "3")
	if r.err == nil || safeReason(r.err) != "upload_dir_exists" || s.called("PUT") != 0 || s.called("DELETE") != 0 || len(r.value(metricFailed)) != 1 {
		t.Fatalf("err %v, calls %v, rows %+v", r.err, s.calls, r.rows)
	}
}

func TestMountpointIsLocked(t *testing.T) {
	shortLoad(t, 3)
	dir := t.TempDir()
	conf := filepath.Join(dir, "conf")
	if err := os.WriteFile(conf, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	mountpoint := filepath.Join(dir, "mnt")
	if err := os.Mkdir(mountpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(mountpoint, link); err != nil {
		t.Fatal(err)
	}
	options := func(mountpoint string) *options {
		return &options{mode: "vfs", rclone: "rclone", rcloneConfig: conf, workDir: dir, remote: "td:", mountpoint: mountpoint, targets: []*target{{Path: loadPath}}}
	}
	first := options(mountpoint)
	if err := first.checkMount(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{mountpoint, link} {
		if err := options(name).checkMount(); err == nil || safeReason(err) != "mountpoint_in_use" {
			t.Errorf("second run on the same mountpoint: %v", err)
		}
	}
	runtime.KeepAlive(first)
}

// TestMainProcess runs the real program, for its signals, exit code and messages.
func TestMainProcess(t *testing.T) {
	start := func(t *testing.T, f *fakeServer) (*exec.Cmd, *bytes.Buffer, string) {
		dir := t.TempDir()
		spec, _ := json.Marshal(target{Alias: "fixture-1", FileID: testFileID, Path: loadPath, Size: int64(len(f.content))})
		for name, body := range map[string]string{"key": testKey, "target": string(spec)} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		self, _ := os.Executable()
		out := filepath.Join(dir, "out.csv")
		cmd := exec.Command(self, "http", "--series", "s", "--variant", "v", "--attempts", "2", "--max-seconds", "10", "--api-host", f.URL,
			"--api-key-file", filepath.Join(dir, "key"), "--target-file", filepath.Join(dir, "target"), "--setting", "download-read-parallel=4", "--out", out)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		return cmd, &stderr, out
	}
	for _, sig := range []syscall.Signal{syscall.SIGHUP, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
			f := newFakeServer(t)
			f.hang.Store(true)
			cmd, _, out := start(t, f)
			for deadline := time.Now().Add(5 * time.Second); f.requests.Load() == 0 && time.Now().Before(deadline); {
				time.Sleep(5 * time.Millisecond)
			}
			_ = cmd.Process.Signal(sig)
			_ = cmd.Wait()
			body, _ := os.ReadFile(out)
			if cmd.ProcessState.ExitCode() != 1 || !strings.Contains(string(body), "stop_reason,interrupted") {
				t.Fatalf("exit %d, csv %s", cmd.ProcessState.ExitCode(), body)
			}
		})
	}
	t.Run("flood wait during the run", func(t *testing.T) {
		f := newFakeServer(t)
		f.flooding.Store(true)
		cmd, stderr, _ := start(t, f)
		_ = cmd.Wait()
		if cmd.ProcessState.ExitCode() != 1 || !strings.Contains(stderr.String(), "flood_wait") {
			t.Fatalf("exit %d, stderr %s", cmd.ProcessState.ExitCode(), stderr)
		}
	})
	t.Run("flood wait before the run", func(t *testing.T) {
		f := newFakeServer(t)
		f.floods.Store(1)
		cmd, stderr, _ := start(t, f)
		_ = cmd.Wait()
		if cmd.ProcessState.ExitCode() != 1 || !strings.Contains(stderr.String(), "stop the test server") || !strings.Contains(stderr.String(), "controller") {
			t.Fatalf("exit %d, stderr %s", cmd.ProcessState.ExitCode(), stderr)
		}
	})
	t.Run("rejected limit before the run", func(t *testing.T) {
		f := newFakeServer(t)
		f.precise.Store(1)
		cmd, stderr, _ := start(t, f)
		_ = cmd.Wait()
		if cmd.ProcessState.ExitCode() != 1 || !strings.Contains(stderr.String(), "restart the test server") {
			t.Fatalf("exit %d, stderr %s", cmd.ProcessState.ExitCode(), stderr)
		}
	})
}
