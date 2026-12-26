// Command measure runs bounded read and load measurements against a TelDrive
// server and summarizes them. Everything it prints or writes to the CSV is
// built from numbers, validated labels and fixed reason codes, never from an
// error text, because those contain file ids and names.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	hardMaxTime    = 180 * time.Second
	hardMaxBytes   = 8 << 30
	bulkBytes      = 64 << 20
	loadReadBytes  = 4 << 20
	loadReaders    = 4
	loadJumpEvery  = 5
	firstReadBytes = 4096
	settingsSuffix = ".settings.jsonl"
	manifestName   = "upload-manifest.sha256"
)

var (
	idleInterval = 500 * time.Millisecond
	settleLimit  = 15 * time.Second
	loadMinReads = 10
	loadPause    = time.Second
)

// reason is an error that is safe to print and to store.
type reason string

func (r reason) Error() string { return string(r) }

const (
	errByteLimit  = reason("byte_limit")
	errTimeLimit  = reason("time_limit")
	errBackground = reason("background_activity")
	errMismatch   = reason("sha256_mismatch")
	errFloodWait  = reason("flood_wait")
	errUncounted  = reason("requests_not_counted")
	errNoCounters = reason("counters_unavailable")
	// errPreciseLimit: Telegram rejects the request sizes of the server.
	errPreciseLimit     = reason("precise_limit_rejected")
	errFloodBefore      = reason("flood_wait_before_start")
	errPreciseBefore    = reason("precise_limit_rejected_before_start")
	errUploadDir        = reason("upload_dir_exists")
	errUploadDirUnknown = reason("upload_dir_unchecked")
	errOverrun          = reason("teardown_overrun")
)

// advice tells the operator what to do. After a flood wait a restart is wrong:
// the server keeps the end of the wait only in memory.
var advice = map[string]string{
	string(errFloodWait):     floodAdvice,
	string(errFloodBefore):   floodAdvice,
	string(errPreciseLimit):  preciseAdvice,
	string(errPreciseBefore): preciseAdvice,
}

const (
	floodAdvice   = ": Telegram asked this server to wait; stop the test server, do not restart it early, wait 30 minutes and get a decision from the controller"
	preciseAdvice = ": this server has switched to other request sizes; restart the test server before the next run"
)

func safeReason(err error) string {
	var r reason
	switch {
	case errors.As(err, &r):
		return string(r)
	case errors.Is(err, context.Canceled):
		return "interrupted"
	default:
		return "io_error"
	}
}

// budget caps the file bytes and the time of one run. It never lets more than
// max through.
type budget struct {
	mu        sync.Mutex
	used, max int64
	reading   int       // reads that hold bytes in used which they may give back
	readDone  sync.Cond // of reading
	stop      context.CancelCauseFunc
	left      []string
	clock
}

func (b *budget) total() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func (b *budget) reader(in io.Reader) io.Reader { return &budgetReader{b, in} }

type budgetReader struct {
	*budget
	in io.Reader
}

func (r *budgetReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	r.readDone.L = &r.mu
	for r.used == r.max && r.reading > 0 {
		r.readDone.Wait()
	}
	allowed := min(int64(len(p)), r.max-r.used)
	if allowed == 0 && len(p) > 0 {
		r.mu.Unlock()
		r.stop(errByteLimit)
		return 0, errByteLimit
	}
	r.used += allowed
	r.reading++
	r.mu.Unlock()
	n, err := r.in.Read(p[:allowed])
	r.mu.Lock()
	r.used -= allowed - int64(n)
	r.reading--
	r.readDone.Broadcast()
	r.mu.Unlock()
	return n, err
}

type limits struct {
	attempts int
	maxBytes int64
	// maxTime runs from started, or from the start of the series, to the end of the teardown.
	maxTime time.Duration
	started time.Time
	// guard counts whole attempts, including failed ones, and stops the run at an alarm.
	guard *meter
	mark  snapshot // of guard, from its start
}

type sample struct {
	metric string
	value  float64
	unit   string
}

type window struct {
	layer   string
	samples []sample
	counters
	sha string
}

type csvWriter struct {
	out                    *csv.Writer
	series, variant, layer string
	needHeader             bool
}

func newCSV(out io.Writer, series, variant, layer string) *csvWriter {
	return &csvWriter{out: csv.NewWriter(out), series: series, variant: variant, layer: layer, needHeader: true}
}

func (w *csvWriter) write(r row) error {
	if w.needHeader {
		_ = w.out.Write(csvHeader)
		w.needHeader = false
	}
	r.series, r.variant = w.series, w.variant
	if r.layer == "" {
		r.layer = w.layer
	}
	_ = w.out.Write(r.record())
	w.out.Flush()
	return w.out.Error()
}

type attemptFunc func(ctx context.Context, attempt int, b *budget) ([]window, error)

// runSeries repeats do until the attempts are done or the first limit is hit.
// An attempt cut off by a limit is not measured: its bytes and counters appear in
// the stop_reason row. A failed attempt puts them in its own row. Neither enters
// the statistics, but their guardrail counters enter the totals.
func runSeries(parent context.Context, l limits, first int, out *csvWriter, do attemptFunc) error {
	if l.started.IsZero() {
		l.started = time.Now()
	}
	clock, stop, cancel := startClock(parent, l)
	defer cancel()
	ctx := clock.work
	b := &budget{max: l.maxBytes, stop: stop, clock: clock}
	mark := l.mark
	if l.guard != nil {
		go l.guard.watch(b.live, mark, b.stopLive)
	}
	failures := 0
	for attempt := first; ; attempt++ {
		finish := func(why string, c counters) error {
			return out.write(row{attempt: attempt, metric: metricStop, value: why, counters: c})
		}
		if attempt == first+l.attempts {
			attempt--
			if err := finish("attempts_done", counters{}); err != nil {
				return err
			}
			if failures > 0 {
				return reason("attempts_failed")
			}
			return nil
		}
		used := b.total()
		var windows []window
		err := context.Cause(ctx)
		if err == nil {
			windows, err = b.attempt(do, attempt)
		}
		var total counters
		var countErr error
		earlier := mark
		if l.guard != nil {
			total, countErr = l.guard.since(b, &mark, err != nil)
		}
		total.body = b.total() - used
		// halt ends the run. An attempt with a halt is listed as stopped, not measured.
		halt := l.guard.alarm(earlier, mark)
		if cause := context.Cause(b.live); halt == nil && (errors.Is(cause, errFloodWait) || errors.Is(cause, errPreciseLimit) || errors.Is(cause, errNoCounters)) {
			halt = cause
		}
		if halt == nil && countErr != nil && !errors.Is(err, errOverrun) {
			halt = errNoCounters
		}
		for _, id := range b.takeLeft() {
			if err := out.write(row{attempt: attempt, metric: metricLeft, value: id}); err != nil {
				return err
			}
		}
		if err != nil {
			// The attempt can be given up before the deadline of ctx has taken effect.
			if cause := context.Cause(ctx); cause != nil || errors.Is(err, errOverrun) {
				switch {
				case halt != nil:
					return errors.Join(halt, finish(safeReason(halt), total))
				case errors.Is(err, errOverrun):
					return errors.Join(err, finish(string(errOverrun), total))
				case errors.Is(cause, errByteLimit) || errors.Is(cause, errTimeLimit):
					return finish(safeReason(cause), total)
				}
				return errors.Join(cause, finish(safeReason(cause), total))
			}
			failures++
			total.errors++
			r := row{attempt: attempt, metric: metricFailed, value: safeReason(err), counters: total}
			if errors.Is(err, errMismatch) {
				r.sha = "false"
			}
			var window layerError
			if errors.As(err, &window) {
				r.layer = window.layer
			}
			if writeErr := out.write(r); writeErr != nil {
				return writeErr
			}
			if end := endsRun(err); end != "" && halt == nil {
				return errors.Join(err, finish(string(end), counters{}))
			}
			total = counters{} // they are in the row of the failure
		}
		if halt != nil {
			return errors.Join(halt, finish(safeReason(halt), total))
		}
		for _, w := range windows {
			for _, s := range w.samples {
				if err := out.write(row{attempt: attempt, layer: w.layer, metric: s.metric, unit: s.unit,
					value: strconv.FormatFloat(s.value, 'g', -1, 64), counters: w.counters, sha: w.sha}); err != nil {
					return err
				}
			}
		}
	}
}

// endsRun returns the reason of a failure that a new attempt cannot mend.
func endsRun(err error) reason {
	for _, end := range []reason{errMismatch, errUncounted, errUploadDir, errUploadDirUnknown} {
		if errors.Is(err, end) {
			return end
		}
	}
	return ""
}

// attempt gives up on an attempt that does not end in time, so that the final
// counters and the list of remaining objects are still written.
func (b *budget) attempt(do attemptFunc, attempt int) ([]window, error) {
	type result struct {
		windows []window
		err     error
	}
	done := make(chan result, 1)
	go func() {
		windows, err := do(b.work, attempt, b)
		done <- result{windows, err}
	}()
	select {
	case r := <-done:
		return r.windows, r.err
	case <-time.After(time.Until(b.hard.Add(-b.share(countShare + writeShare)))):
		return nil, errOverrun
	}
}

// meter scrapes the server-wide counters around a window.
type meter struct {
	url    string
	client *http.Client
	// noPrecise is set for a server without the counter of rejected precise limits.
	noPrecise bool
	// maxFloods is the number of flood waits that a run may see, normally none.
	maxFloods   int
	startFloods float64
}

func newMeter(apiHost string, noPrecise bool) *meter {
	return &meter{url: strings.TrimSuffix(apiHost, "/") + "/metrics", noPrecise: noPrecise, client: &http.Client{
		Timeout: 10 * time.Second, Transport: &http.Transport{},
		// A redirect could lead to the counters of another server.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// start is the first scrape. It refuses a server that has had an alarm since its
// start, because nobody knows whether that is over.
func (m *meter) start(ctx context.Context) (snapshot, error) {
	mark, err := m.scrape(ctx)
	if err != nil {
		return mark, err
	}
	m.startFloods = mark.floods()
	switch m.alarm(snapshot{}, mark) {
	case errFloodWait:
		return mark, errFloodBefore
	case errPreciseLimit:
		return mark, errPreciseBefore
	}
	return mark, nil
}

func (m *meter) scrape(ctx context.Context) (snapshot, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, m.url, nil)
	if err != nil {
		return snapshot{}, reason("metrics_unavailable")
	}
	response, err := m.client.Do(request)
	if err != nil {
		return snapshot{}, reason("metrics_unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return snapshot{}, reason("metrics_unavailable")
	}
	s, err := parseMetrics(response.Body)
	if err != nil {
		return s, err
	}
	if _, ok := s.values[preciseCounter]; ok == m.noPrecise {
		if ok {
			return s, reason("precise_counter_exists")
		}
		return s, reason("metrics_missing_precise_limit_rejected")
	}
	return s, nil
}

func (m *meter) settled(ctx context.Context) (snapshot, error) {
	last, err := m.scrape(ctx)
	for deadline := time.Now().Add(settleLimit); err == nil; {
		var next snapshot
		if next, err = m.afterIdle(ctx); err != nil || last.flat(next) {
			return next, err
		}
		if time.Now().After(deadline) {
			return next, errBackground
		}
		last = next
	}
	return last, err
}

func (m *meter) afterIdle(ctx context.Context) (snapshot, error) {
	select {
	case <-ctx.Done():
		return snapshot{}, ctx.Err()
	case <-time.After(idleInterval):
		return m.scrape(ctx)
	}
}

// begin waits for earlier work to finish and then requires one more flat interval.
func (m *meter) begin(ctx context.Context) (snapshot, error) {
	settled, err := m.settled(ctx)
	if err != nil {
		return settled, err
	}
	idle, err := m.afterIdle(ctx)
	if err == nil && !settled.flat(idle) {
		err = errBackground
	}
	return idle, err
}

// since returns what the server counted after mark and moves mark forward, so
// nothing between two attempts is lost. After a failure it waits for the
// remaining requests and works even when the context of the run is over.
func (m *meter) since(b *budget, mark *snapshot, settle bool) (counters, error) {
	ctx, cancel := b.step(b.final, countShare)
	defer cancel()
	now, err := m.scrape(ctx)
	for deadline := time.Now().Add(min(settleLimit, b.share(countShare)/2)); err == nil && settle; {
		last := now
		if now, err = m.afterIdle(ctx); err != nil || last.flat(now) || time.Now().After(deadline) {
			break
		}
	}
	if err != nil {
		return counters{}, err
	}
	c, err := delta(*mark, now)
	*mark = now
	return c, err
}

// end returns what the window cost. own is the number of requests the harness
// sent in it. More on the server means that somebody else used it; fewer means
// that the scraped server is not the one that did the work.
func (m *meter) end(ctx context.Context, before snapshot, own int64) (counters, error) {
	after, err := m.settled(ctx)
	if err != nil {
		return counters{}, err
	}
	c, err := delta(before, after)
	switch {
	case err != nil:
		return c, err
	case c.httpRequests > own:
		return c, errBackground
	case c.httpRequests < own:
		return c, errUncounted
	}
	return c, nil
}

type target struct {
	Alias  string `json:"alias"`
	FileID string `json:"file_id"`
	Path   string `json:"path"` // below the remote root, for vfs and load
	Size   int64  `json:"size"`
	Source string `json:"source"` // local original; reads are compared with it
	// RangesSHA256 are pinned digests of the seven ranges, used without a source.
	RangesSHA256 []string `json:"ranges_sha256"`
	SHA256       string   `json:"sha256"` // whole file, for the download of load
}

type span struct{ offset, length int64 }

// sevenRanges is the range sample of b0-protocol.md.
func sevenRanges(size int64) []span {
	const mib, block = 1 << 20, 64 << 10
	return []span{{0, mib}, {size / 2, mib}, {size - mib, mib}, {block, block}, {size/2 + block, block}, {2 * block, block}, {size - 2*block, block}}
}

const sequenceBytes = 3*(1<<20) + 4*(64<<10)

// verify compares read bytes with the original. It returns "unverified" when
// the target has neither a source nor a pinned digest for the range.
func (t *target) verify(s span, index int, body []byte) (string, error) {
	got := sha256.Sum256(body)
	want := make([]byte, 0, len(got))
	switch {
	case t.Source != "":
		source, err := os.Open(t.Source)
		if err != nil {
			return "", reason("source_unreadable")
		}
		defer source.Close()
		original := make([]byte, s.length)
		if _, err := source.ReadAt(original, s.offset); err != nil && !errors.Is(err, io.EOF) {
			return "", reason("source_unreadable")
		}
		sum := sha256.Sum256(original)
		want = sum[:]
	case index >= 0 && index < len(t.RangesSHA256):
		want, _ = hex.DecodeString(t.RangesSHA256[index])
	default:
		return "unverified", nil
	}
	if !slices.Equal(got[:], want) {
		return "", errMismatch
	}
	return "true", nil
}

func readPrivate(name string) ([]byte, error) {
	info, err := os.Lstat(name)
	if err != nil {
		return nil, reason("private_file_unreadable")
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > 64<<10 {
		return nil, reason("private_file_must_be_0600")
	}
	body, err := os.ReadFile(name)
	if err != nil {
		return nil, reason("private_file_unreadable")
	}
	return body, nil
}

var (
	// Labels end up in the ledger. The length keeps out keys and UUIDs, and no
	// run of eight digits keeps out channel ids.
	labelText     = regexp.MustCompile(`^[A-Za-z0-9._-]{1,32}$`)
	settingName   = regexp.MustCompile(`^[a-z][a-z.-]{0,31}$`)
	longNumber    = regexp.MustCompile(`[0-9]{8}`)
	aliasText     = regexp.MustCompile(`^(normal-[a-z]|heavy|fixture-[0-9]+)$`)
	mountFlag     = regexp.MustCompile(`^--(vfs-[a-z-]+|buffer-size)(=[A-Za-z0-9.]{1,16})?$`)
	remoteText    = regexp.MustCompile(`^[A-Za-z0-9_-]+:$`)
	uploadDirText = regexp.MustCompile(`^__teldrive_audit_[A-Za-z0-9]+(/[A-Za-z0-9_-]+)*$`)
)

func safeLabel(text string) bool {
	return labelText.MatchString(text) && !longNumber.MatchString(text)
}

func safeSetting(text string) bool {
	name, value, ok := strings.Cut(text, "=")
	return ok && settingName.MatchString(name) && safeLabel(value)
}

func loadTarget(name string, libraryReads bool) (*target, error) {
	body, err := readPrivate(name)
	if err != nil {
		return nil, err
	}
	t := new(target)
	if err := json.Unmarshal(body, t); err != nil {
		return nil, reason("target_file_invalid")
	}
	clean := path.Clean("/" + t.Path)[1:]
	if !aliasText.MatchString(t.Alias) || t.Size < 4<<20 || clean != t.Path ||
		(len(t.RangesSHA256) != 0 && len(t.RangesSHA256) != 7) {
		return nil, reason("target_file_invalid")
	}
	if !libraryReads && !auditRead.MatchString(t.Path) {
		return nil, reason("library_read_needs_flag")
	}
	return t, nil
}

// checkMountFlags allows only cache and buffer tuning. Other rclone flags can
// carry ids, names or paths, or replace the ones the harness sets itself.
func checkMountFlags(flags []string) error {
	for _, f := range flags {
		if !mountFlag.MatchString(f) || longNumber.MatchString(f) {
			return reason("mount_flag_not_allowed")
		}
	}
	return nil
}

type options struct {
	mode, series, variant string
	limits
	apiHost, apiKey string
	targets         []*target
	settings        []string
	mountFlags      []string
	out             string

	rclone, rcloneConfig, remote, mountpoint, workDir, uploadDir string
	uploadBytes                                                  int64
	meter                                                        *meter
	libraryReads                                                 bool
	requests                                                     atomic.Int64
	lock                                                         *os.File // of the mountpoint
	uploadDirChecked                                             bool
}

type list []string

func (l *list) String() string     { return "" }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

func parseBytes(text string) (int64, error) {
	shift := 0
	for suffix, s := range map[string]int{"GiB": 30, "MiB": 20, "KiB": 10} {
		if number, ok := strings.CutSuffix(text, suffix); ok {
			text, shift = number, s
		}
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil || n <= 0 || n > hardMaxBytes>>shift {
		return 0, reason("byte_value_invalid")
	}
	return n << shift, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "measure:", safeReason(err)+advice[safeReason(err)])
		}
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	started := time.Now()
	if len(args) == 0 || !slices.Contains([]string{"http", "vfs", "load", "summarize"}, args[0]) {
		fmt.Fprintln(stderr, "usage: measure http|vfs|load|summarize [flags] [-- mount flags | CSV files]")
		return flag.ErrHelp
	}
	o := &options{mode: args[0]}
	var keyFile, maxBytes, uploadBytes string
	var maxSeconds, maxFloods int
	var plan, noPrecise bool
	var targetFiles, settings list
	fs := flag.NewFlagSet(o.mode, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.series, "series", "", "series name; a filter in summarize")
	fs.StringVar(&o.variant, "variant", "", "variant name; the CSV holds <alias>/<variant>, or mixed/<variant> for load")
	fs.IntVar(&o.attempts, "attempts", 20, "attempts of this run")
	fs.IntVar(&maxSeconds, "max-seconds", 180, "wall time limit of this run including its teardown, at most 180")
	fs.StringVar(&maxBytes, "max-bytes", "8GiB", "file byte limit of this run, at most 8GiB")
	fs.BoolVar(&o.libraryReads, "allow-library-read", false, "accept targets outside __teldrive_audit_<random>/; they are only read")
	fs.BoolVar(&plan, "plan", false, "print the number of requests that the run expects and exit (load)")
	fs.StringVar(&o.out, "out", "", "CSV file; an existing one is appended to")
	fs.StringVar(&o.apiHost, "api-host", "", "TelDrive base URL; /metrics is read from the same host")
	fs.BoolVar(&noPrecise, "server-without-precise-counter", false, "accept a server that is too old to count rejected precise limits; refused if it does")
	fs.IntVar(&maxFloods, "max-flood-waits", 0, "answers with a flood wait that this run may see before it stops, at most 100; only if something else checks how long the waits are")
	fs.StringVar(&keyFile, "api-key-file", "", "0600 file with the API key (http)")
	fs.Var(&targetFiles, "target-file", "0600 JSON target; load takes several: readers use all but the last, the download uses the last")
	fs.Var(&settings, "setting", "name=value recorded with the run; download-read-parallel is required")
	fs.StringVar(&o.rclone, "rclone", "", "rclone binary (vfs, load)")
	fs.StringVar(&o.rcloneConfig, "rclone-config", "", "0600 rclone config (vfs, load)")
	fs.StringVar(&o.remote, "remote", "td:", "remote to mount (vfs, load)")
	fs.StringVar(&o.mountpoint, "mountpoint", "", "empty directory to mount on (vfs, load)")
	fs.StringVar(&o.workDir, "work-dir", "", "private directory for per-attempt caches and logs (vfs, load)")
	fs.StringVar(&o.uploadDir, "upload-dir", "", "remote directory below __teldrive_audit_<random>/ that does not exist yet (load)")
	fs.StringVar(&uploadBytes, "upload-bytes", "256MiB", "size of the disposable upload (load)")
	if err := fs.Parse(args[1:]); err != nil {
		return flag.ErrHelp
	}
	if o.mode == "summarize" {
		return summarizeFiles(stdout, fs.Args(), o.series, o.variant)
	}

	var err error
	o.settings, o.mountFlags = settings, fs.Args()
	if o.maxBytes, err = parseBytes(maxBytes); err != nil {
		return err
	}
	if o.uploadBytes, err = parseBytes(uploadBytes); err != nil {
		return err
	}
	o.started, o.maxTime = started, time.Duration(maxSeconds)*time.Second
	if o.attempts < 1 || o.maxTime <= 0 || o.maxTime > hardMaxTime || maxFloods < 0 || maxFloods > 100 {
		return reason("limit_invalid")
	}
	host, err := url.Parse(o.apiHost)
	if err != nil || host.Host == "" || o.out == "" || !safeLabel(o.series) || !safeLabel(o.variant) {
		return reason("flags_invalid")
	}
	if !slices.ContainsFunc(o.settings, func(s string) bool { return strings.HasPrefix(s, "download-read-parallel=") }) ||
		slices.ContainsFunc(o.settings, func(s string) bool { return !safeSetting(s) }) {
		return reason("setting_missing_or_invalid")
	}
	for _, name := range targetFiles {
		t, err := loadTarget(name, o.libraryReads)
		if err != nil {
			return err
		}
		o.targets = append(o.targets, t)
	}
	if len(o.targets) == 0 || (o.mode != "load" && len(o.targets) != 1) {
		return reason("target_count_invalid")
	}
	if o.mode == "load" {
		o.variant = "mixed/" + o.variant
	} else {
		o.variant = o.targets[0].Alias + "/" + o.variant
	}
	if o.out != filepath.Clean(o.out) {
		return reason("local_path_not_clean") // cleaning drops the link before a "..", the kernel follows it
	}
	for _, name := range []string{o.out, o.out + settingsSuffix} {
		if err := checkLocal(name); err != nil {
			return err
		}
	}
	o.meter = newMeter(o.apiHost, noPrecise)
	o.meter.maxFloods = maxFloods
	o.guard = o.meter

	var do attemptFunc
	if plan && o.mode != "load" {
		return reason("flags_invalid")
	}
	if o.mode == "http" {
		key, err := readPrivate(keyFile)
		if err != nil {
			return err
		}
		o.apiKey = strings.TrimSpace(string(key))
		if len(o.mountFlags) != 0 || o.targets[0].FileID == "" {
			return reason("flags_invalid")
		}
		do = o.httpAttempt
	} else {
		if err := o.checkMount(); err != nil {
			return err
		}
		defer o.lock.Close()
		do = o.vfsAttempt
		if o.mode == "load" {
			do = o.loadAttempt
		}
	}

	planned := int64(o.attempts) * plannedRequests()
	if o.mode == "load" {
		fmt.Fprintf(stdout, "%s %s %s: expects %d requests: %d reads of the mount and rclone commands in each of %d attempts\n",
			o.mode, o.series, o.variant, planned, plannedRequests(), o.attempts)
	}
	if plan {
		return nil
	}

	startCtx, cancel := context.WithDeadline(ctx, started.Add(o.maxTime))
	o.mark, err = o.meter.start(startCtx)
	cancel()
	if err != nil {
		return err
	}
	csvFile, first, err := o.openCSV()
	if err != nil {
		return err
	}
	defer csvFile.Close()
	out := newCSV(csvFile, o.series, o.variant, o.mode)
	out.needHeader = first < 0
	first = max(1, first)
	if err := o.recordSettings(first); err != nil {
		return err
	}
	err = runSeries(ctx, o.limits, first, out, do)
	fmt.Fprintf(stdout, "%s %s %s: finished from attempt %d\n", o.mode, o.series, o.variant, first)
	if o.mode == "load" {
		fmt.Fprintf(stdout, "requests: expected %d, actual %d\n", planned, o.requests.Load())
	}
	return err
}

// openCSV appends to the CSV. It returns the next attempt number of this series
// and variant, or -1 when the file is new and still needs a header.
func (o *options) openCSV() (*os.File, int, error) {
	file, err := os.OpenFile(o.out, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, 0, reason("csv_unwritable")
	}
	info, err := file.Stat()
	if err == nil && info.Size() == 0 {
		return file, -1, nil
	}
	rows, err := readCSV(file)
	if err != nil {
		file.Close()
		return nil, 0, reason("csv_invalid")
	}
	next := 1
	for _, r := range rows {
		if r.series == o.series && r.variant == o.variant {
			next = max(next, r.attempt+1)
		}
	}
	return file, next, nil
}

func (o *options) recordSettings(first int) error {
	line, err := json.Marshal(struct {
		Series         string   `json:"series"`
		Variant        string   `json:"variant"`
		Mode           string   `json:"mode"`
		FirstAttempt   int      `json:"first_attempt"`
		Attempts       int      `json:"attempts"`
		MaxSeconds     float64  `json:"max_seconds"`
		MaxBytes       int64    `json:"max_bytes"`
		Settings       []string `json:"settings"`
		MountFlags     []string `json:"mount_flags,omitempty"`
		StopOnFlood    bool     `json:"stop_on_flood_wait"`
		MaxFloodWaits  int      `json:"max_flood_waits,omitempty"`
		PreciseCounter bool     `json:"precise_counter"`
		LibraryReads   bool     `json:"library_reads,omitempty"`
		UploadBytes    int64    `json:"upload_bytes,omitempty"`
		IdleMillis     int64    `json:"idle_ms"`
		StartedAtUnix  int64    `json:"started_at_unix"`
	}{o.series, o.variant, o.mode, first, o.attempts, o.maxTime.Seconds(), o.maxBytes, o.settings, o.mountFlags, o.meter.maxFloods == 0, o.meter.maxFloods, !o.meter.noPrecise, o.libraryReads,
		map[bool]int64{true: o.uploadBytes}[o.mode == "load"], idleInterval.Milliseconds(), time.Now().Unix()})
	if err != nil {
		return err
	}
	file, err := os.OpenFile(o.out+settingsSuffix, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return reason("csv_unwritable")
	}
	_, err = file.Write(append(line, '\n'))
	return errors.Join(err, file.Close())
}

func summarizeFiles(stdout io.Writer, files []string, series, variant string) error {
	var rows []row
	var settings []string
	type attemptKey struct {
		series, variant string
		attempt         int
	}
	seen := map[attemptKey]bool{}
	for _, name := range files {
		body, err := os.Open(name)
		if err != nil {
			return reason("csv_unreadable")
		}
		more, err := readCSV(body)
		body.Close()
		if err != nil {
			return reason("csv_invalid")
		}
		// The rows of one attempt stand together, so a second block is a duplicate.
		var last attemptKey
		for _, r := range more {
			if key := (attemptKey{r.series, r.variant, r.attempt}); key != last {
				if seen[key] {
					return reason("duplicate_attempt")
				}
				seen[key], last = true, key
			}
			if (series == "" || r.series == series) && (variant == "" || r.variant == variant) {
				rows = append(rows, r)
			}
		}
		if text, err := os.ReadFile(name + settingsSuffix); err == nil {
			settings = append(settings, strings.Split(strings.TrimSpace(string(text)), "\n")...)
		}
	}
	if len(rows) == 0 {
		return reason("no_rows")
	}
	return summarize(stdout, rows, settings)
}

// httpAttempt measures the seven ranges and one 64 MiB range on a new
// connection. The two windows have separate counters and separate layers.
func (o *options) httpAttempt(ctx context.Context, _ int, b *budget) ([]window, error) {
	t := o.targets[0]
	transport := &http.Transport{DisableCompression: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	ranges := window{layer: "http", sha: "true"}
	before, err := o.meter.begin(ctx)
	if err != nil {
		return nil, err
	}
	used := b.total()
	var bodies [][]byte
	for i, s := range sevenRanges(t.Size) {
		ttfb, _, body, err := o.get(ctx, client, t, s, b)
		if err != nil {
			return nil, err
		}
		metric := "http_seek_ttfb_ns"
		if i == 0 {
			metric = "http_ttfb_ns"
		}
		ranges.samples = append(ranges.samples, sample{metric, float64(ttfb), "ns"})
		bodies = append(bodies, body)
	}
	if ranges.counters, err = o.meter.end(ctx, before, 7); err != nil {
		return nil, err
	}
	ranges.body = b.total() - used
	for i, s := range sevenRanges(t.Size) {
		verdict, err := t.verify(s, i, bodies[i])
		if err != nil {
			return nil, err
		}
		ranges.sha = verdict
	}
	ranges.samples = append(ranges.samples, sample{"telegram_rpc_per_logical_mib", float64(ranges.rpcTotal) / (sequenceBytes / float64(1<<20)), "rpc_per_mib"})

	bulk, err := o.bulkWindow(ctx, client, t, b)
	if err != nil {
		return nil, layerError{bulk.layer, err}
	}
	return []window{ranges, bulk}, nil
}

func (o *options) bulkWindow(ctx context.Context, client *http.Client, t *target, b *budget) (window, error) {
	bulk := window{layer: "http-bulk"}
	s := span{t.Size / 4, min(bulkBytes, t.Size/2)}
	before, err := o.meter.begin(ctx)
	if err != nil {
		return bulk, err
	}
	used := b.total()
	_, elapsed, body, err := o.get(ctx, client, t, s, b)
	if err != nil {
		return bulk, err
	}
	if bulk.counters, err = o.meter.end(ctx, before, 1); err != nil {
		return bulk, err
	}
	bulk.body = b.total() - used
	if bulk.sha, err = t.verify(s, -1, body); err != nil {
		return bulk, err
	}
	bulk.samples = []sample{
		{"http_throughput_bytes_per_second", float64(s.length) / elapsed.Seconds(), "bytes_per_second"},
		{"telegram_rpc_per_logical_mib", float64(bulk.rpcTotal) / (float64(s.length) / (1 << 20)), "rpc_per_mib"},
	}
	return bulk, nil
}

func (o *options) get(ctx context.Context, client *http.Client, t *target, s span, b *budget) (ttfb, elapsed time.Duration, body []byte, err error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(o.apiHost, "/")+"/api/v1/files/"+url.PathEscape(t.FileID)+"/content", nil)
	if err != nil {
		return 0, 0, nil, reason("request_invalid")
	}
	request.Header.Set("X-Api-Key", o.apiKey)
	request.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", s.offset, s.offset+s.length-1))
	body = make([]byte, s.length)
	started := time.Now()
	response, err := client.Do(request)
	if err != nil {
		return 0, 0, nil, reason("request_failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusPartialContent || response.ContentLength != s.length ||
		response.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", s.offset, s.offset+s.length-1, t.Size) {
		return 0, 0, nil, reason("unexpected_response")
	}
	in := b.reader(response.Body)
	if _, err = io.ReadFull(in, body[:1]); err == nil {
		ttfb = time.Since(started)
		_, err = io.ReadFull(in, body[1:])
	}
	elapsed = time.Since(started)
	if err != nil {
		return 0, 0, nil, reason("body_incomplete")
	}
	return ttfb, elapsed, body, nil
}

// gate is the loopback proxy between rclone and the server. It counts the file
// bytes and content requests that the server metrics do not have, applies the
// byte limit, and shows whether a request on the server was not ours.
type gate struct {
	url                        string
	server                     *http.Server
	requests, content, forward atomic.Int64
	transport                  *http.Transport
	// open ends the running requests and refuses new ones when it is done.
	open atomic.Pointer[context.Context]
}

func isContent(p string) bool { return strings.Contains(p, "/content") }

func startGate(ctx context.Context, apiHost string, b *budget) (*gate, error) {
	origin, err := url.Parse(apiHost)
	if err != nil {
		return nil, reason("flags_invalid")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, reason("gate_unavailable")
	}
	g := &gate{url: "http://" + listener.Addr().String(), transport: &http.Transport{DisableCompression: true, MaxIdleConnsPerHost: 64}}
	g.open.Store(&ctx)
	proxy := &httputil.ReverseProxy{
		Transport:     g.transport,
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(origin)
			if strings.Contains(r.In.URL.Path, "/events") {
				return
			}
			// Count what was sent: a request cancelled before that never reaches the
			// server, and a resend on a new connection is still one request.
			var once sync.Once
			r.Out = r.Out.WithContext(httptrace.WithClientTrace(r.Out.Context(), &httptrace.ClientTrace{
				WroteHeaders: func() { once.Do(func() { g.requests.Add(1) }) },
			}))
			if isContent(r.In.URL.Path) {
				g.content.Add(1)
			} else if strings.Contains(r.In.URL.Path, "/parts/") && r.Out.Body != nil {
				r.Out.Body = readCloser{b.reader(r.Out.Body), r.Out.Body}
			}
		},
		ModifyResponse: func(r *http.Response) error {
			if isContent(r.Request.URL.Path) {
				r.Body = readCloser{io.TeeReader(b.reader(r.Body), (*countWriter)(&g.forward)), r.Body}
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) },
	}
	g.server = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		open := *g.open.Load()
		if open.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		defer context.AfterFunc(open, cancel)()
		proxy.ServeHTTP(w, r.WithContext(ctx))
	}), ReadHeaderTimeout: 10 * time.Second, ErrorLog: log.New(io.Discard, "", 0)}
	go func() { _ = g.server.Serve(listener) }()
	return g, nil
}

func (g *gate) close() {
	_ = g.server.Close()
	g.transport.CloseIdleConnections()
}

type readCloser struct {
	io.Reader
	io.Closer
}

type countWriter atomic.Int64

func (c *countWriter) Write(p []byte) (int, error) {
	(*atomic.Int64)(c).Add(int64(len(p)))
	return len(p), nil
}

func (o *options) checkMount() error {
	if err := checkMountFlags(o.mountFlags); err != nil {
		return err
	}
	if _, err := readPrivate(o.rcloneConfig); err != nil {
		return err
	}
	if o.rclone == "" || o.workDir == "" || o.targets[0].Path == "" {
		return reason("flags_invalid")
	}
	if !remoteText.MatchString(o.remote) {
		return reason("remote_not_allowed")
	}
	for _, name := range []string{o.workDir, filepath.Join(o.workDir, manifestName)} {
		if err := checkLocal(name); err != nil {
			return err
		}
	}
	if o.mode == "load" && !uploadDirText.MatchString(o.uploadDir) {
		return reason("upload_dir_not_allowed")
	}
	lock, err := lockDir(o.mountpoint)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(o.mountpoint)
	if err != nil || len(entries) != 0 || mounted(o.mountpoint) {
		lock.Close()
		return reason("mountpoint_not_empty")
	}
	o.lock = lock
	return nil
}

// lockDir keeps a second run away from the mountpoint until the file is closed.
// Between two attempts nothing is mounted, so the check for a mount is not enough.
func lockDir(name string) (*os.File, error) {
	dir, err := os.Open(name)
	if err != nil {
		return nil, reason("mountpoint_not_empty")
	}
	if syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		dir.Close()
		return nil, reason("mountpoint_in_use")
	}
	// Opened while a mount was there, this would be a lock on the mount.
	opened, err := dir.Stat()
	now, statErr := os.Stat(name)
	if err != nil || statErr != nil || !os.SameFile(opened, now) {
		dir.Close()
		return nil, reason("mountpoint_in_use")
	}
	return dir, nil
}

// checkLocal refuses a file or directory on a FUSE file system, where a write
// could end up in a library. A new file counts as its directory.
func checkLocal(name string) error {
	resolved, err := filepath.EvalSymlinks(name)
	if errors.Is(err, os.ErrNotExist) {
		if _, linkErr := os.Lstat(name); linkErr == nil {
			return reason("local_path_is_dangling_link")
		}
		resolved, err = filepath.EvalSymlinks(filepath.Dir(name))
	}
	if err != nil {
		return reason("local_path_unreadable")
	}
	kind, err := fileSystem(resolved)
	if err != nil {
		return reason("local_path_unreadable")
	}
	if kind == fuseMagic {
		return reason("local_path_on_fuse")
	}
	return nil
}

const fuseMagic = 0x65735546

// fileSystem is a variable because a test cannot mount.
var fileSystem = func(name string) (int64, error) {
	var stat syscall.Statfs_t
	err := syscall.Statfs(name, &stat)
	return int64(stat.Type), err
}

// mounted is a variable because a test cannot mount.
var mounted = func(dir string) bool {
	var self, parent syscall.Stat_t
	if syscall.Stat(dir, &self) != nil || syscall.Stat(filepath.Dir(filepath.Clean(dir)), &parent) != nil {
		return true
	}
	return self.Dev != parent.Dev
}

// session is one rclone mount with its own empty cache directory.
type session struct {
	*options
	budget *budget
	gate   *gate
	dir    string
	mount  *exec.Cmd
	exited chan struct{}
	upload string // remote name of the uploaded test object
	closed bool
}

// command builds every rclone command of the harness. The end of ctx kills it:
// its cache is disposable, and the gate lets nothing more through anyway.
func (s *session) command(ctx context.Context, args ...string) (*exec.Cmd, error) {
	if err := s.allowed(args); err != nil {
		return nil, err
	}
	args = append(slices.Clone(args), "--config", s.rcloneConfig, "--teldrive-api-host", s.gate.url, "--teldrive-upload-host", s.gate.url,
		"--cache-dir", filepath.Join(s.dir, "cache"), "--log-file", filepath.Join(s.dir, "rclone.log"))
	cmd := exec.CommandContext(ctx, s.rclone, args...)
	cmd.Env = slices.DeleteFunc(os.Environ(), func(v string) bool { return strings.HasPrefix(v, "RCLONE_") })
	return cmd, nil
}

func (s *session) run(ctx context.Context, args ...string) error {
	cmd, err := s.command(ctx, args...)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return err
	}
	s.requests.Add(1)
	return cmd.Run()
}

func (o *options) startSession(ctx context.Context, b *budget) (*session, error) {
	dir, err := os.MkdirTemp(o.workDir, "attempt-")
	if err != nil {
		return nil, reason("work_dir_unwritable")
	}
	// An absolute name cannot be read as a remote, and its cleaned form is itself.
	if dir, err = filepath.Abs(dir); err != nil {
		return nil, reason("work_dir_unwritable")
	}
	s := &session{options: o, budget: b, dir: dir, exited: make(chan struct{})}
	if s.gate, err = startGate(ctx, o.apiHost, b); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	s.mount, err = s.command(context.WithoutCancel(ctx), append([]string{"mount", o.remote, o.mountpoint, "--read-only"}, o.mountFlags...)...)
	if err == nil {
		s.requests.Add(1)
		err = s.mount.Start()
	}
	if err != nil {
		close(s.exited)
		s.close()
		return nil, reason("mount_failed")
	}
	go func() { _ = s.mount.Wait(); close(s.exited) }()
	// A limit has to end reads that are blocked in the mount. The mount is
	// read-only and its cache is disposable, so killing it loses nothing.
	context.AfterFunc(ctx, s.kill)
	for !mounted(o.mountpoint) {
		select {
		case <-ctx.Done():
			s.close()
			return nil, ctx.Err()
		case <-s.exited:
			s.close()
			return nil, reason("mount_failed")
		case <-time.After(20 * time.Millisecond):
		}
	}
	return s, nil
}

func (s *session) kill() {
	if s.mount != nil && s.mount.Process != nil {
		_ = s.mount.Process.Kill()
	}
}

// unmount ends every request of the mount, so the scrape after it is complete.
// It kills a mount that does not end in half of the time.
func (s *session) unmount() error {
	ctx, cancel := s.budget.step(s.budget.final, unmountShare)
	defer cancel()
	defer time.AfterFunc(s.budget.share(unmountShare)/2, s.kill).Stop()
	exited, how := false, "-u"
	for {
		still := mounted(s.mountpoint)
		if exited && !still {
			return nil
		}
		if still {
			_ = exec.CommandContext(ctx, "fusermount", how, s.mountpoint).Run()
		}
		pause := time.After(100 * time.Millisecond)
		if !exited {
			select {
			case <-s.exited:
				exited, how = true, "-uz"
				continue
			case <-pause:
			}
		} else {
			<-pause
		}
		if ctx.Err() != nil {
			return reason("unmount_failed")
		}
	}
}

// remove deletes the uploaded test object. Only a confirmed deletion counts; the
// rest stays in the list of remaining objects, also after a flood wait.
func (s *session) remove() {
	ctx, cancel := s.budget.step(s.budget.live, deleteShare)
	defer cancel()
	s.gate.open.Store(&ctx)
	if s.run(ctx, "deletefile", s.upload) == nil {
		s.budget.untrack(path.Base(s.upload))
	}
}

func (s *session) close() {
	if s.closed {
		return
	}
	s.closed = true
	// A mount that is still alive must not get the gate back.
	if s.unmount() == nil && s.upload != "" {
		s.remove()
	}
	s.gate.close()
	if s.workDir != "" && !mounted(s.mountpoint) {
		// Keep the log: it is private and explains failed attempts.
		_ = os.Rename(filepath.Join(s.dir, "rclone.log"), s.dir+".log")
		_ = os.RemoveAll(s.dir)
	}
}

func (s *session) logErrors() (n int64) {
	file, err := os.Open(filepath.Join(s.dir, "rclone.log"))
	if err != nil {
		return 0
	}
	defer file.Close()
	for scanner := bufio.NewScanner(file); scanner.Scan(); {
		if strings.Contains(scanner.Text(), " ERROR ") {
			n++
		}
	}
	return n
}

// resolve looks the file up before the window, so the measured open does not
// include the directory listing.
func (s *session) resolve(t *target) (string, error) {
	name := filepath.Join(s.mountpoint, filepath.FromSlash(t.Path))
	info, err := os.Stat(name)
	if err != nil || info.Size() != t.Size {
		return "", reason("target_not_found")
	}
	return name, nil
}

// checkUploadDir refuses a directory from before this run: what is in it is not ours.
func (s *session) checkUploadDir() error {
	if s.uploadDirChecked {
		return nil
	}
	_, err := os.Stat(filepath.Join(s.mountpoint, filepath.FromSlash(s.uploadDir)))
	switch {
	case err == nil:
		return errUploadDir
	case !errors.Is(err, os.ErrNotExist):
		return errUploadDirUnknown
	}
	s.uploadDirChecked = true
	return nil
}

// readAt returns the time until the first 4 KiB arrived.
func readAt(file *os.File, s span) (time.Duration, []byte, error) {
	body := make([]byte, s.length)
	started := time.Now()
	if _, err := file.ReadAt(body[:firstReadBytes], s.offset); err != nil {
		return 0, nil, reason("mount_read_failed")
	}
	first := time.Since(started)
	if _, err := file.ReadAt(body[firstReadBytes:], s.offset+firstReadBytes); err != nil {
		return 0, nil, reason("mount_read_failed")
	}
	return first, body, nil
}

// vfsAttempt reads the seven ranges through a new mount with an empty cache.
// Ranges 4 to 7 lie inside the first three, so they measure the cache and get
// their own metric. Ranges 2 and 3 are seeks to data that is not local; one goes to
// the middle and one to the end of the file, so they are reported apart.
func (o *options) vfsAttempt(ctx context.Context, _ int, b *budget) ([]window, error) {
	t := o.targets[0]
	s, err := o.startSession(ctx, b)
	if err != nil {
		return nil, err
	}
	defer s.close()
	name, err := s.resolve(t)
	if err != nil {
		return nil, err
	}
	before, err := o.meter.begin(ctx)
	if err != nil {
		return nil, err
	}
	requests, content, forward := s.gate.requests.Load(), s.gate.content.Load(), s.gate.forward.Load()

	w := window{layer: "vfs"}
	var bodies [][]byte
	started := time.Now()
	file, err := os.Open(name)
	if err != nil {
		return nil, reason("mount_read_failed")
	}
	opened := time.Since(started)
	for i, part := range sevenRanges(t.Size) {
		first, body, err := readAt(file, part)
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			file.Close()
			return nil, err
		}
		metric := "vfs_reread_ns"
		switch i {
		case 0:
			metric, first = "vfs_first_byte_ns", first+opened
		case 1:
			metric = "vfs_seek_middle_ns"
		case 2:
			metric = "vfs_seek_tail_ns"
		}
		w.samples = append(w.samples, sample{metric, float64(first), "ns"})
		bodies = append(bodies, body)
	}
	file.Close()
	if err := s.unmount(); err != nil {
		return nil, err
	}
	if w.counters, err = o.meter.end(ctx, before, s.gate.requests.Load()-requests); err != nil {
		return nil, err
	}
	w.body = s.gate.forward.Load() - forward
	w.errors += s.logErrors()
	for i, part := range sevenRanges(t.Size) {
		if w.sha, err = t.verify(part, i, bodies[i]); err != nil {
			return nil, err
		}
	}
	w.samples = append(w.samples, ratios(sequenceBytes, s.gate.content.Load()-content, w.body, w.rpcTotal, sequenceBytes)...)
	return []window{w}, nil
}

// ratios relates requests and bytes to what was read, and Telegram requests to
// everything that was moved, uploads included.
func ratios(logical, content, forwarded, rpc, moved int64) []sample {
	return []sample{
		{"origin_request_count_per_logical_byte", float64(content) / float64(logical), "requests_per_byte"},
		{"origin_forwarded_bytes_per_logical_byte", float64(forwarded) / float64(logical), "bytes_per_byte"},
		{"telegram_rpc_per_logical_mib", float64(rpc) / (float64(moved) / (1 << 20)), "rpc_per_mib"},
	}
}

// loadAttempt runs four readers on one mount, one upload and one download at
// the same time. A reader asks for 4 MiB every second and jumps every fifth
// read; it goes on until both transfers are done. Transfer times are those of
// the rclone process, so they include its start and the source hashing.
func (o *options) loadAttempt(ctx context.Context, attempt int, b *budget) ([]window, error) {
	s, err := o.startSession(ctx, b)
	if err != nil {
		return nil, err
	}
	defer s.close()
	readers := o.targets[:max(1, len(o.targets)-1)]
	download := o.targets[len(o.targets)-1]
	names := make([]string, len(readers))
	for i, t := range readers {
		if names[i], err = s.resolve(t); err != nil {
			return nil, err
		}
	}
	if err := s.checkUploadDir(); err != nil {
		return nil, err
	}
	source, uploadSum, err := s.newSource(ctx, attempt)
	if err != nil {
		return nil, err
	}
	requested := o.requests.Load() - 1 // the mount
	before, err := o.meter.begin(ctx)
	if err != nil {
		return nil, err
	}
	requests, content, forward, used := s.gate.requests.Load(), s.gate.content.Load(), s.gate.forward.Load(), b.total()

	loadCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var mu sync.Mutex
	w := window{layer: "load", sha: "true"}
	var logical int64
	add := func(verdict string, bytes int64, samples ...sample) {
		mu.Lock()
		defer mu.Unlock()
		w.samples = append(w.samples, samples...)
		logical += bytes
		if verdict != "true" {
			w.sha = verdict
		}
	}
	var transfers, all sync.WaitGroup
	transfersDone := make(chan struct{})
	transfer := func(metric string, size int64, from, to string) {
		started := time.Now()
		if err := s.run(loadCtx, "copyto", from, to); err != nil {
			cancel(reason("transfer_failed"))
			return
		}
		counted := size
		if metric == "upload_bytes_per_second" {
			counted = 0
		}
		add("true", counted, sample{metric, float64(size) / time.Since(started).Seconds(), "bytes_per_second"})
	}
	downloaded := filepath.Join(s.dir, "download.bin")
	s.upload = o.remote + o.uploadDir + "/" + filepath.Base(s.dir) + ".bin"
	b.track(path.Base(s.upload))
	transfers.Go(func() { transfer("upload_bytes_per_second", o.uploadBytes, source, s.upload) })
	transfers.Go(func() {
		transfer("http_throughput_bytes_per_second", download.Size, o.remote+download.Path, downloaded)
	})
	for reader := range loadReaders {
		all.Go(func() {
			t := readers[reader%len(readers)]
			if err := playback(loadCtx, t, names[reader%len(readers)], uint64(attempt), uint64(reader), transfersDone, &o.requests, add); err != nil {
				cancel(err)
			}
		})
	}
	transfers.Wait()
	close(transfersDone)
	all.Wait()
	if err := context.Cause(loadCtx); err != nil {
		return nil, err
	}
	if err := s.unmount(); err != nil {
		return nil, err
	}
	if w.counters, err = o.meter.end(ctx, before, s.gate.requests.Load()-requests); err != nil {
		return nil, err
	}
	w.body = b.total() - used
	w.errors += s.logErrors()
	w.samples = append(w.samples, ratios(logical, s.gate.content.Load()-content, s.gate.forward.Load()-forward, w.rpcTotal, logical+o.uploadBytes)...)

	if download.SHA256 == "" {
		w.sha = "unverified"
	} else if err := checkFile(ctx, downloaded, download.SHA256); err != nil {
		return nil, err
	}
	check := filepath.Join(s.dir, "uploaded.bin")
	if err := s.run(ctx, "copyto", s.upload, check); err != nil {
		return nil, reason("upload_check_failed")
	}
	if err := checkFile(ctx, check, uploadSum); err != nil {
		return nil, err
	}
	s.close()
	w.samples = append(w.samples, sample{"requests_expected", float64(plannedRequests()), "requests"},
		sample{"requests_actual", float64(o.requests.Load() - requested), "requests"})
	return []window{w}, nil
}

func playback(ctx context.Context, t *target, name string, attempt, reader uint64, transfersDone <-chan struct{}, requests *atomic.Int64, add func(string, int64, ...sample)) error {
	file, err := os.Open(name)
	if err != nil {
		return reason("mount_read_failed")
	}
	defer file.Close()
	random := mathrand.New(mathrand.NewPCG(attempt, reader))
	var part span
	for n := 0; ctx.Err() == nil; n++ {
		if n >= loadMinReads {
			select {
			case <-transfersDone:
				return nil
			default:
			}
		}
		next := time.After(loadPause)
		jump := n%loadJumpEvery == 0 || part.offset+2*loadReadBytes > t.Size
		if jump {
			part = span{random.Int64N(t.Size - loadReadBytes + 1), loadReadBytes}
		} else {
			part.offset += loadReadBytes
		}
		requests.Add(1)
		started := time.Now()
		first, body, err := readAt(file, part)
		if err != nil {
			return err
		}
		samples := []sample{{"load_read_4mib_ns", float64(time.Since(started)), "ns"}}
		if n == 0 {
			samples = append(samples, sample{"vfs_first_byte_ns", float64(first), "ns"})
		} else if jump {
			samples = append(samples, sample{"vfs_seek_ns", float64(first), "ns"})
		}
		verdict, err := t.verify(part, -1, body)
		if err != nil {
			return err
		}
		add(verdict, part.length, samples...)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-next:
		}
	}
	return ctx.Err()
}

// newSource writes the disposable upload source and its manifest before the upload.
func (s *session) newSource(ctx context.Context, attempt int) (string, string, error) {
	name := filepath.Join(s.dir, "upload.bin")
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", "", reason("work_dir_unwritable")
	}
	hash := sha256.New()
	_, err = io.CopyN(io.MultiWriter(file, hash), ctxReader{ctx, rand.Reader}, s.uploadBytes)
	if err = errors.Join(err, file.Close()); err != nil {
		if ctx.Err() != nil {
			return "", "", ctx.Err()
		}
		return "", "", reason("work_dir_unwritable")
	}
	sum := hex.EncodeToString(hash.Sum(nil))
	manifest, err := os.OpenFile(filepath.Join(s.workDir, manifestName), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return "", "", reason("work_dir_unwritable")
	}
	_, err = fmt.Fprintf(manifest, "%s  %s.bin %d attempt %d\n", sum, filepath.Base(s.dir), s.uploadBytes, attempt)
	if err = errors.Join(err, manifest.Close()); err != nil {
		return "", "", reason("work_dir_unwritable")
	}
	return name, sum, nil
}

func checkFile(ctx context.Context, name, want string) error {
	file, err := os.Open(name)
	if err != nil {
		return reason("download_unreadable")
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, ctxReader{ctx, file}); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return reason("download_unreadable")
	}
	if hex.EncodeToString(hash.Sum(nil)) != strings.ToLower(want) {
		return errMismatch
	}
	return nil
}
