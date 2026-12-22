package main

import (
	"bufio"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const (
	metricStop   = "stop_reason"
	metricFailed = "attempt_failed"
	// metricLeft names an uploaded test object, as in the manifest, that is still on the server.
	metricLeft = "not_deleted"
)

var csvHeader = []string{"series", "variant", "attempt", "layer", "metric", "value", "unit", "body_bytes", "rpc_total",
	"rpc_getfile", "rpc_migrate", "flood_waits", "http_requests", "retries", "errors", "sha256_ok"}

// counters describe one measured window; every row of that window repeats them.
//
//   - body: file bytes that crossed the client side of the server, both directions.
//   - rpcTotal, rpcGetFile: logical Telegram requests (telegram_rpc_total).
//   - rpcMigrate, floodWaits: attempts answered with that outcome (telegram_rpc_attempts_total).
//   - httpRequests: completed API and health requests except event streams.
//   - retries: attempts beyond the first of each logical request, for any reason, so
//     migrate and flood-wait resends are included. Requests whose non-ok outcome has no
//     attempt with the same outcome never reached Telegram and are not subtracted.
//   - errors: HTTP responses >= 400, stream failures except client cancels, ERROR lines in the
//     rclone log, and one for a failed attempt. One fault can be counted in more than one place.
type counters struct {
	body, rpcTotal, rpcGetFile, rpcMigrate, floodWaits, httpRequests, retries, errors int64
}

func (c *counters) fields() []*int64 {
	return []*int64{&c.body, &c.rpcTotal, &c.rpcGetFile, &c.rpcMigrate, &c.floodWaits, &c.httpRequests, &c.retries, &c.errors}
}

type row struct {
	series, variant            string
	attempt                    int
	layer, metric, value, unit string
	counters
	sha string
}

func (r row) record() []string {
	record := []string{r.series, r.variant, strconv.Itoa(r.attempt), r.layer, r.metric, r.value, r.unit}
	for _, field := range r.fields() {
		record = append(record, strconv.FormatInt(*field, 10))
	}
	return append(record, r.sha)
}

func readCSV(in io.Reader) ([]row, error) {
	records, err := csv.NewReader(in).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(records) == 0 || !slices.Equal(records[0], csvHeader) {
		return nil, errors.New("unexpected CSV header")
	}
	rows := make([]row, 0, len(records)-1)
	for _, record := range records[1:] {
		r := row{series: record[0], variant: record[1], layer: record[3], metric: record[4], value: record[5], unit: record[6], sha: record[15]}
		if r.attempt, err = strconv.Atoi(record[2]); err != nil {
			return nil, err
		}
		for i, field := range r.fields() {
			if *field, err = strconv.ParseInt(record[7+i], 10, 64); err != nil {
				return nil, err
			}
		}
		rows = append(rows, r)
	}
	return rows, nil
}

// p95 is the nearest-rank percentile: the value at rank ceil(0.95 n).
func p95(values []float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	return slices.Sorted(slices.Values(values))[(95*len(values)+99)/100-1]
}

func median(values []float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	sorted := slices.Sorted(slices.Values(values))
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2
}

type group struct{ series, variant, layer string }

type metricKey struct {
	group
	metric, unit string
}

type distribution struct {
	values   []float64
	attempts map[int]bool
}

func summarize(out io.Writer, rows []row, settings []string) error {
	var groups []group
	var metrics []metricKey
	dists := map[metricKey]*distribution{}
	windows := map[group]map[int]row{}
	failed := map[group]int{}
	unmeasured := map[group]counters{}
	reasons := map[group]map[string]int{}
	// The layers of one mode share its stop reasons.
	stops := map[group]map[string]int{}
	mode := func(g group) group { g.layer = strings.TrimSuffix(g.layer, "-bulk"); return g }
	add := func(key metricKey, attempt int, value float64) {
		if dists[key] == nil {
			dists[key] = &distribution{attempts: map[int]bool{}}
			metrics = append(metrics, key)
		}
		dists[key].values = append(dists[key].values, value)
		dists[key].attempts[attempt] = true
	}
	for _, r := range rows {
		g := group{r.series, r.variant, r.layer}
		if windows[g] == nil {
			windows[g], reasons[g] = map[int]row{}, map[string]int{}
			groups = append(groups, g)
		}
		if r.metric == metricLeft {
			reasons[g][metricLeft+" "+r.value]++
			continue
		}
		if r.metric == metricStop || r.metric == metricFailed {
			if r.metric == metricFailed {
				reasons[g][r.value]++
				failed[g]++
			} else {
				if stops[mode(g)] == nil {
					stops[mode(g)] = map[string]int{}
				}
				stops[mode(g)][r.value]++
			}
			c := unmeasured[g]
			c.rpcMigrate += r.rpcMigrate
			c.floodWaits += r.floodWaits
			c.retries += r.retries
			c.errors += r.errors
			unmeasured[g] = c
			continue
		}
		value, err := strconv.ParseFloat(r.value, 64)
		if err != nil {
			return err
		}
		add(metricKey{g, r.metric, r.unit}, r.attempt, value)
		windows[g][r.attempt] = r
	}
	for _, g := range groups {
		for _, attempt := range slices.Sorted(maps.Keys(windows[g])) {
			r := windows[g][attempt]
			for metric, value := range map[string]int64{"body_bytes": r.body, "rpc_total": r.rpcTotal, "rpc_getfile": r.rpcGetFile, "http_requests": r.httpRequests} {
				add(metricKey{g, metric, "per_attempt"}, attempt, float64(value))
			}
		}
	}
	slices.SortStableFunc(metrics, func(a, b metricKey) int {
		return strings.Compare(a.series+"\x00"+a.variant+"\x00"+a.layer+"\x00"+a.unit+"\x00"+a.metric, b.series+"\x00"+b.variant+"\x00"+b.layer+"\x00"+b.unit+"\x00"+b.metric)
	})

	fmt.Fprint(out, "| series | variant | layer | metric | unit | n | attempts | median | p95 | min | max |\n| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, key := range metrics {
		d := dists[key]
		fmt.Fprintf(out, "| %s | %s | %s | %s | %s | %d | %d | %s | %s | %s | %s |\n", key.series, key.variant, key.layer, key.metric, key.unit,
			len(d.values), len(d.attempts), number(median(d.values)), number(p95(d.values)), number(slices.Min(d.values)), number(slices.Max(d.values)))
	}
	fmt.Fprint(out, "\nTotals over the measured attempts. `rpc_migrate`, `flood_waits`, `retries` and `errors` also include failed attempts and attempts cut by a limit.\n\n| series | variant | layer | ok | failed | body_bytes | rpc_total | rpc_getfile | rpc_migrate | flood_waits | http_requests | retries | errors | sha256_ok | failures and stop reasons |\n| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n")
	for _, g := range groups {
		total := unmeasured[g]
		verified := 0
		for _, r := range windows[g] {
			for i, field := range total.fields() {
				*field += *r.fields()[i]
			}
			if r.sha == "true" {
				verified++
			}
		}
		fmt.Fprintf(out, "| %s | %s | %s | %d | %d |", g.series, g.variant, g.layer, len(windows[g]), failed[g])
		for _, field := range total.fields() {
			fmt.Fprintf(out, " %d |", *field)
		}
		var why []string
		for _, reason := range slices.Sorted(maps.Keys(reasons[g])) {
			why = append(why, fmt.Sprintf("%s x%d", reason, reasons[g][reason]))
		}
		ended := slices.Sorted(maps.Keys(stops[mode(g)]))
		for _, reason := range ended {
			why = append(why, fmt.Sprintf("%s x%d", reason, stops[mode(g)][reason]))
		}
		if len(ended) == 0 {
			why = append(why, "no stop_reason")
		}
		if len(ended) != 1 || ended[0] != "attempts_done" {
			why = append(why, "series incomplete")
		}
		fmt.Fprintf(out, " %d/%d | %s |\n", verified, len(windows[g]), strings.Join(why, ", "))
	}
	if len(settings) > 0 {
		fmt.Fprintf(out, "\nSettings:\n\n```json\n%s\n```\n", strings.Join(settings, "\n"))
	}
	return nil
}

func number(value float64) string {
	if value == math.Trunc(value) || math.Abs(value) >= 1000 {
		return strconv.FormatFloat(value, 'f', 0, 64)
	}
	return strconv.FormatFloat(value, 'g', 4, 64)
}

// snapshot holds the counters of one scrape. The server does not count requests
// to /metrics, so scraping does not change them.
type snapshot struct {
	started float64
	values  map[string]float64
}

var labelPattern = regexp.MustCompile(`(\w+)="((?:[^"\\]|\\.)*)"`)

func label(series, name string) string {
	for _, match := range labelPattern.FindAllStringSubmatch(series, -1) {
		if match[1] == name {
			return match[2]
		}
	}
	return ""
}

const (
	httpCounter     = "teldrive_http_requests_total{"
	streamCounter   = "teldrive_stream_failures_total{"
	requestCounter  = "teldrive_telegram_rpc_total{"
	attemptCounter  = "teldrive_telegram_rpc_attempts_total{"
	downloadCounter = "teldrive_telegram_download_bytes_total"
	preciseCounter  = "teldrive_telegram_precise_limit_rejected_total"
)

func parseMetrics(in io.Reader) (snapshot, error) {
	s := snapshot{values: map[string]float64{}}
	scanner := bufio.NewScanner(in)
	scanner.Buffer(nil, 1<<20)
	for scanner.Scan() {
		name, text, ok := strings.Cut(scanner.Text(), "} ")
		if ok {
			name += "}"
		} else if name, text, ok = strings.Cut(scanner.Text(), " "); !ok {
			continue
		}
		tracked := name == downloadCounter || name == preciseCounter
		for _, prefix := range []string{httpCounter, streamCounter, requestCounter, attemptCounter} {
			tracked = tracked || strings.HasPrefix(name, prefix)
		}
		if !tracked && name != "process_start_time_seconds" {
			continue
		}
		value, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return s, reason("metrics_unreadable")
		}
		if name == "process_start_time_seconds" {
			s.started = value
			continue
		}
		s.values[name] = value
	}
	if err := scanner.Err(); err != nil {
		return s, reason("metrics_unreadable")
	}
	if _, ok := s.values[downloadCounter]; !ok || s.started == 0 {
		return s, reason("metrics_missing")
	}
	return s, nil
}

// flat reports that nothing was counted between two scrapes.
func (s snapshot) flat(next snapshot) bool {
	if s.started != next.started {
		return false
	}
	for name, value := range next.values {
		if s.values[name] != value {
			return false
		}
	}
	return true
}

// floods counts flood waits that Telegram sent and requests that the server
// refused because one is still running.
func (s snapshot) floods() (n float64) {
	for name, value := range s.values {
		if label(name, "outcome") == "flood_wait" {
			n += value
		}
	}
	return n
}

// alarm is the reason to stop a run at once, or nil. The allowance for flood
// waits, if there is one, counts from the start of the run.
func (m *meter) alarm(s, now snapshot) error {
	limit := s.floods()
	if m != nil && m.maxFloods > 0 {
		limit = m.startFloods + float64(m.maxFloods)
	}
	switch {
	case now.floods() > limit:
		return errFloodWait
	case now.values[preciseCounter] > s.values[preciseCounter]:
		return errPreciseLimit
	}
	return nil
}

func delta(before, after snapshot) (counters, error) {
	var c counters
	if before.started != after.started {
		return c, reason("server_restarted")
	}
	for name := range before.values {
		if _, ok := after.values[name]; !ok {
			return c, reason("counter_reset")
		}
	}
	type outcomes map[string]int64
	requests, attempts := map[string]outcomes{}, map[string]outcomes{}
	for name, value := range after.values {
		n := int64(value - before.values[name])
		if n < 0 {
			return c, reason("counter_reset")
		}
		method, outcome := label(name, "method"), label(name, "outcome")
		switch {
		case strings.HasPrefix(name, httpCounter):
			if !strings.Contains(label(name, "route"), "/events") {
				c.httpRequests += n
			}
			if label(name, "status") >= "400" {
				c.errors += n
			}
		case strings.HasPrefix(name, streamCounter):
			if label(name, "completion") != "client_cancel" {
				c.errors += n
			}
		case strings.HasPrefix(name, requestCounter):
			if requests[method] == nil {
				requests[method] = outcomes{}
			}
			requests[method][outcome] += n
			c.rpcTotal += n
			if method == "upload.getFile" {
				c.rpcGetFile += n
			}
		case strings.HasPrefix(name, attemptCounter):
			if attempts[method] == nil {
				attempts[method] = outcomes{}
			}
			attempts[method][outcome] += n
			switch outcome {
			case "migrate":
				c.rpcMigrate += n
			case "flood_wait":
				c.floodWaits += n
			}
		}
	}
	for method, byOutcome := range attempts {
		var extra int64
		for _, n := range byOutcome {
			extra += n
		}
		for outcome, n := range requests[method] {
			extra -= n - max(0, n-byOutcome[outcome])
		}
		c.retries += max(0, extra)
	}
	return c, nil
}
