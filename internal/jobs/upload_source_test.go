package jobs

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/treehash"
)

func TestParseUploadSize(t *testing.T) {
	t.Parallel()
	for input, want := range map[string]int64{
		"0": 0, "1024": 1024, "10MiB": 10 * 1024 * 1024, "1.5GiB": 3 * 1024 * 1024 * 1024 / 2,
	} {
		got, err := parseUploadSize(input)
		if err != nil {
			t.Fatalf("parseUploadSize(%q): %v", input, err)
		}
		if got != want {
			t.Fatalf("parseUploadSize(%q) = %d, want %d", input, got, want)
		}
	}
	for _, input := range []string{"8EiB", "9223372036854775807", "100EB"} { // 2^63 and more
		if got, err := parseUploadSize(input); err == nil {
			t.Fatalf("parseUploadSize(%q) = %d, want an error", input, got)
		}
	}
}

type uploadRoundTripper func(*http.Request) (*http.Response, error)

func (f uploadRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestB1HTTPSourcePolicy(t *testing.T) {
	for _, test := range []struct {
		name     string
		status   int
		encoding string
		size     int64
		reject   bool
	}{
		{"full", 200, "", 4, false}, {"identity", 200, "identity", 4, false},
		{"partial", 206, "", 4, true}, {"gzip", 200, "gzip", 4, true},
		{"unknown-size", 200, "", -1, true}, {"not-modified", 304, "", 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &http.Client{Transport: uploadRoundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Header.Get("If-Range") != "" || r.Header.Get("Range") != "" || r.Header.Get("If-None-Match") != "" || r.Header.Get("Accept-Encoding") != "identity" {
					t.Fatal("unsafe representation headers")
				}
				return &http.Response{StatusCode: test.status, ContentLength: test.size, Header: http.Header{"Content-Encoding": []string{test.encoding}}, Body: io.NopCloser(strings.NewReader("body"))}, nil
			})}
			worker := NewUploadSourceWorker(nil, nil, nil, nil, client, 0, false, nil)
			source := UploadFileSource{Type: "http", Location: "http://synthetic.invalid/source", Size: test.size, Headers: map[string]string{"If-Range": "old", "Range": "bytes=1-2", "If-None-Match": "old", "Accept-Encoding": "gzip"}}
			reader, err := worker.openSource(context.Background(), &source)
			if (err != nil) != test.reject {
				t.Fatalf("openSource=%v", err)
			}
			if reader != nil {
				_ = reader.Close()
			}
			if err == nil && source.Size != test.size {
				t.Fatalf("size = %d, want %d", source.Size, test.size)
			}
		})
	}
	client := NewUploadHTTPClient()
	from, _ := url.Parse("https://first.invalid/source")
	to, _ := url.Parse("https://second.invalid/source")
	request := &http.Request{URL: to, Header: http.Header{"Authorization": {"secret"}, "Cookie": {"secret"}, "Proxy-Authorization": {"secret"}}}
	if err := client.CheckRedirect(request, []*http.Request{{URL: from}}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"Authorization", "Cookie", "Proxy-Authorization"} {
		if request.Header.Get(name) != "" {
			t.Fatal("credential leaked across redirect")
		}
	}
	to.Scheme = "file"
	if client.CheckRedirect(request, []*http.Request{{URL: from}}) == nil {
		t.Fatal("unsafe scheme accepted")
	}
	for _, address := range []string{"127.0.0.1", "::1", "10.1.1.1", "169.254.169.254", "::ffff:127.0.0.1"} {
		if safeUploadAddress(netip.MustParseAddr(address)) {
			t.Fatalf("unsafe address accepted: %s", address)
		}
	}
}

// The size filters of an import saw the queued size only.
func TestOpenSourceRefusesAChangedSize(t *testing.T) {
	root := t.TempDir()
	location := filepath.Join(root, "source.txt")
	if err := os.WriteFile(location, []byte("body"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: uploadRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, ContentLength: 4, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("body"))}, nil
	})}
	worker := NewUploadSourceWorker(nil, nil, nil, nil, client, 0, false, []string{root})
	for _, source := range []UploadFileSource{{Type: "local", Location: location}, {Type: "http", Location: "http://synthetic.invalid/source"}} {
		for _, queued := range []int64{3, 4, 5} {
			source.Size = queued
			reader, err := worker.openSource(context.Background(), &source)
			if reader != nil {
				_ = reader.Close()
			}
			if changed := queued != 4; changed != errors.Is(err, errInvalidUploadSource) || changed == (reader != nil) {
				t.Errorf("%s source of 4 bytes, queued with %d: %v", source.Type, queued, err)
			}
		}
	}
}

func TestInspectHTTPSourceNamesTheFailure(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	secure := httptest.NewTLSServer(http.NotFoundHandler())
	defer secure.Close()
	for name, test := range map[string]struct {
		client *http.Client
		url    string
		want   string
	}{
		"private address": {NewUploadHTTPClient(), closed.URL, "HTTP target has no public address"},
		"refused":         {http.DefaultClient, closed.URL, "refused the connection"},
		"certificate":     {http.DefaultClient, secure.URL, "certificate"},
	} {
		_, err := inspectHTTPSource(t.Context(), test.client, UploadSource{Type: "http", URL: test.url + "/film?token=secret"}, nil)
		if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: inspectHTTPSource() error = %v, want %q without the URL", name, err, test.want)
		}
	}
}

func TestExpandAllReadsTheOtherSources(t *testing.T) {
	root := t.TempDir()
	film := filepath.Join(root, "film.mkv")
	if err := os.WriteFile(film, []byte("body"), 0o600); err != nil {
		t.Fatal(err)
	}
	latin1 := filepath.Join(root, "latin1", "caf\xe9")
	if err := os.MkdirAll(latin1, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(latin1, "a.mkv"), []byte("body"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/dead.mkv" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte("body"))
	}))
	defer server.Close()
	worker := NewUploadBatchWorker(nil, http.DefaultClient, nil, nil, []string{root})
	dead := UploadSource{Type: "http", URL: server.URL + "/dead.mkv?token=secret"}
	args := UploadBatchArgs{Sources: []UploadSource{
		{Type: "local", Path: film}, dead, {Type: "local", Path: filepath.Join(root, "gone.mkv")}, {Type: "http", URL: server.URL + "/live.mkv"},
		{Type: "local", Path: filepath.Dir(latin1)},
	}}
	files, failures, err := worker.expandAll(t.Context(), args, uploadFilter{})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"film.mkv", "", "", "live.mkv", ""} {
		if (want != "") != (len(files[i]) == 1 && files[i][0].DestinationPath == want && failures[i] == nil) {
			t.Errorf("source %d: files %v, failure %v", i+1, files[i], failures[i])
		}
	}
	for _, i := range []int{1, 2} {
		if failures[i] == nil || failures[i].reason != sourceNotFound || strings.Contains(failures[i].Error(), "secret") {
			t.Errorf("source %d: failure %v", i+1, failures[i])
		}
	}
	if failures[4] == nil || failures[4].reason != sourceInvalid {
		t.Errorf("a folder name that PostgreSQL refuses: %v", failures[4])
	}
	// The only source has nothing to wait for: its own job fails and can be tried again.
	args.Sources = []UploadSource{dead}
	if _, _, err := worker.expandAll(t.Context(), args, uploadFilter{}); err == nil || err.Error() != "import source failed: not_found: inspect HTTP upload source: 404 Not Found" {
		t.Errorf("single source: %v", err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	args.Sources = []UploadSource{dead, dead}
	if _, _, err := worker.expandAll(cancelled, args, uploadFilter{}); !errors.Is(err, context.Canceled) {
		t.Errorf("a stopped server blamed the sources: %v", err)
	}
}

// 1,000 links, each second one to a server that takes the connection and says nothing.
func TestExpandAllWaitsOnceForASilentServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &http.Client{Transport: uploadRoundTripper(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "silent.invalid" {
				time.Sleep(30 * time.Second)
				return nil, context.DeadlineExceeded
			}
			return &http.Response{StatusCode: http.StatusOK, ContentLength: 4, Header: http.Header{}, Body: http.NoBody}, r.Context().Err()
		})}
		worker := NewUploadBatchWorker(nil, client, nil, nil, nil)
		var args UploadBatchArgs
		for i := range 1000 {
			args.Sources = append(args.Sources, UploadSource{Type: "http", URL: []string{"http://live.invalid/a.mkv", "http://silent.invalid/a.mkv"}[i%2]})
		}
		args.Sources[0].URL = "http://live.invalid/a%00.mkv" // PostgreSQL would refuse the name, and the whole import with it
		begin := time.Now()
		files, failures, err := worker.expandAll(t.Context(), args, uploadFilter{})
		if err != nil || time.Since(begin) > 3*time.Minute {
			t.Fatalf("after %v: %v", time.Since(begin), err)
		}
		for i := range args.Sources {
			want := []string{"", sourceUnreachable}[i%2]
			if i == 0 {
				want = sourceInvalid
			}
			if got := failures[i]; (want == "") != (got == nil && len(files[i]) == 1) || (got != nil && got.reason != want) {
				t.Fatalf("source %d: files %v, failure %v, want %q", i+1, files[i], got, want)
			}
		}
	})
}

func TestExpandAllNamesTheSourcesItHadNoTimeFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &http.Client{Transport: uploadRoundTripper(func(r *http.Request) (*http.Response, error) {
			select {
			case <-r.Context().Done():
				return nil, r.Context().Err()
			case <-time.After(4 * time.Minute):
				return &http.Response{StatusCode: http.StatusOK, ContentLength: 4, Header: http.Header{}, Body: http.NoBody}, nil
			}
		})}
		var args UploadBatchArgs
		for range 4 * sourceReaders {
			args.Sources = append(args.Sources, UploadSource{Type: "http", URL: "http://slow.invalid/a.mkv"})
		}
		_, failures, err := NewUploadBatchWorker(nil, client, nil, nil, nil).expandAll(t.Context(), args, uploadFilter{})
		if err != nil {
			t.Fatal(err)
		}
		got := make(map[string]int)
		for _, failure := range failures {
			if failure != nil {
				got[failure.reason]++
			}
		}
		if len(got) != 2 || got[sourceUnreachable] != sourceReaders || got[sourceNotAsked] != sourceReaders {
			t.Fatalf("reasons: %v", got)
		}
	})
}

// A server that is only slow for some links is asked for all the others.
func TestSilentHostNeedsTimeoutsInARow(t *testing.T) {
	silent := silentHosts{timeouts: make(map[string]int)}
	for range 3 {
		for range sourceReaders - 1 {
			silent.answered("slow.example", false)
		}
		silent.answered("slow.example", true)
	}
	if silent.skip("slow.example") {
		t.Fatal("a server that answers in between is skipped")
	}
	for range sourceReaders {
		silent.answered("silent.example", false)
	}
	if !silent.skip("silent.example") || silent.skip("slow.example") {
		t.Fatal("only the silent server must be skipped")
	}
}

func TestStorableImportPath(t *testing.T) {
	for value, want := range map[string]bool{
		"a.mkv": true, "a/b/c.mkv": true, "a/ /c.mkv": true, "a /b.mkv": true, "a/\u00a0/b/c.mkv": true, strings.Repeat("\u00e4", 255) + "/a.mkv": true,
		"a/ /b/c.mkv": false, "": false, "a/\x00/b.mkv": false, "a\xe9/b.mkv": false, strings.Repeat("a", 256) + "/a.mkv": false,
	} {
		if got := storableImportPath(value); got != want {
			t.Errorf("%q: %v, want %v", value, got, want)
		}
	}
}

func TestRedirectFailureIsABadAnswer(t *testing.T) {
	client := NewUploadHTTPClient()
	for _, target := range []string{"ftp://other.example/a.mkv", "https://live.invalid/a.mkv"} {
		client.Transport = uploadRoundTripper(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {target}}, Body: http.NoBody, Request: r}, nil
		})
		_, err := inspectHTTPSource(t.Context(), client, UploadSource{Type: "http", URL: "https://live.invalid/a.mkv"}, nil)
		if failure := asSourceFailure(err); err == nil || failure.reason != sourceBadAnswer {
			t.Errorf("redirect to %s: %v", target, err)
		}
	}
}

func TestSourceStatusErrorHoldsNoTextOfTheServer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		defer connection.Close()
		_, _ = http.ReadRequest(bufio.NewReader(connection))
		_, _ = io.WriteString(connection, "HTTP/1.1 404 a\x00b\r\nContent-Length: 0\r\n\r\n")
	}()
	_, err = inspectHTTPSource(t.Context(), &http.Client{Transport: &http.Transport{}}, UploadSource{Type: "http", URL: "http://" + listener.Addr().String() + "/a.mkv"}, nil)
	if err == nil || err.Error() != "import source failed: not_found: inspect HTTP upload source: 404 Not Found" {
		t.Fatalf("inspectHTTPSource() error = %q", err)
	}
}

func TestImportSourceNameHoldsNoToken(t *testing.T) {
	for want, source := range map[string]UploadSource{
		"films/a.mkv":    {Type: "http", URL: "https://user:s3cret@host.example/t0ken?key=s3cret", DestinationPath: "films/a.mkv"},
		"film one.mkv":   {Type: "http", URL: "https://user:s3cret@host.example/get/film%20one.mkv?key=s3cret"},
		"ab.mkv":         {Type: "http", URL: "https://host.example/a%00b.mkv"},
		"host.example":   {Type: "http", URL: "https://user:s3cret@host.example:8443/get/t0ken?key=s3cret"},
		"summer holiday": {Type: "local", Path: "/import/summer holiday"},
	} {
		if got := importSourceName(source); got != want {
			t.Errorf("importSourceName(%s) = %q, want %q", source.URL+source.Path, got, want)
		}
	}
}

func TestInspectHTTPSourceStripsConditionalHeaders(t *testing.T) {
	var got http.Header
	client := &http.Client{Transport: uploadRoundTripper(func(r *http.Request) (*http.Response, error) {
		got = r.Header.Clone()
		return &http.Response{StatusCode: http.StatusOK, ContentLength: 4, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("body"))}, nil
	})}
	conditional := []string{"If-None-Match", "If-Range", "If-Match", "If-Modified-Since", "If-Unmodified-Since"}
	headers := map[string]string{"Accept-Encoding": "gzip", "X-Api-Key": "k"}
	for _, name := range conditional {
		headers[name] = "user"
	}
	if _, err := inspectHTTPSource(context.Background(), client, UploadSource{URL: "http://synthetic.invalid/file.bin", Headers: headers}, nil); err != nil {
		t.Fatal(err)
	}
	for _, name := range conditional {
		if got.Get(name) != "" {
			t.Fatalf("%s forwarded to probe", name)
		}
	}
	if got.Get("Accept-Encoding") != "identity" || got.Get("Range") != "bytes=0-0" || got.Get("X-Api-Key") != "k" {
		t.Fatalf("probe headers = %#v", got)
	}
}

func TestUploadRedirectDropsUserHeadersAcrossHosts(t *testing.T) {
	client := NewUploadHTTPClient()
	for _, test := range []struct {
		from, to string
		keep     bool
	}{
		{"https://first.invalid/a", "https://second.invalid/b", false},
		{"https://first.invalid/a", "https://first.invalid:8443/b", false},
		{"https://first.invalid/a", "http://first.invalid/b", false},
		{"https://first.invalid/a", "https://FIRST.invalid/b", true},
		{"https://first.invalid/a", "https://first.invalid:443/b", true},
		{"http://first.invalid/a", "https://first.invalid/b", false},
	} {
		from, _ := url.Parse(test.from)
		to, _ := url.Parse(test.to)
		initial := &http.Request{URL: from, Header: http.Header{}}
		prepareSourceRequest(initial, map[string]string{"X-Api-Key": "secret"})
		initial.Header.Set("Range", "bytes=0-0")
		request := &http.Request{URL: to, Header: initial.Header.Clone()}
		if err := client.CheckRedirect(request, []*http.Request{initial}); err != nil {
			t.Fatal(err)
		}
		if (request.Header.Get("X-Api-Key") != "") != test.keep {
			t.Fatalf("%s -> %s: X-Api-Key kept=%v, want %v", test.from, test.to, !test.keep, test.keep)
		}
		if request.Header.Get("Range") != "bytes=0-0" || request.Header.Get("Accept-Encoding") != "identity" {
			t.Fatalf("%s -> %s: server headers dropped", test.from, test.to)
		}
	}
	// net/http re-copies the initial headers on every hop, so a second hop on the foreign host must drop them again.
	first, _ := url.Parse("https://first.invalid/a")
	second, _ := url.Parse("https://second.invalid/b")
	third, _ := url.Parse("https://second.invalid/c")
	initial := &http.Request{URL: first, Header: http.Header{"X-Api-Key": {"secret"}}}
	request := &http.Request{URL: third, Header: initial.Header.Clone()}
	if err := client.CheckRedirect(request, []*http.Request{initial, {URL: second, Header: http.Header{}}}); err != nil || request.Header.Get("X-Api-Key") != "" {
		t.Fatalf("X-Api-Key leaked on second foreign hop: %v", err)
	}
	// Once a hop has left the origin, returning to it must not restore the user headers.
	back, _ := url.Parse("https://first.invalid/d")
	request = &http.Request{URL: back, Header: initial.Header.Clone()}
	if err := client.CheckRedirect(request, []*http.Request{initial, {URL: second, Header: http.Header{}}}); err != nil || request.Header.Get("X-Api-Key") != "" {
		t.Fatalf("X-Api-Key restored after returning to origin: %v", err)
	}
	// net/http sets Referer to the previous URL, query included, before CheckRedirect runs.
	signed, _ := url.Parse("https://first.invalid/a?token=secret")
	initial = &http.Request{URL: signed, Header: http.Header{"Accept-Encoding": {"identity"}}}
	request = &http.Request{URL: second, Header: http.Header{"Accept-Encoding": {"identity"}, "Referer": {signed.String()}}}
	if err := client.CheckRedirect(request, []*http.Request{initial}); err != nil {
		t.Fatal(err)
	}
	for name, values := range request.Header {
		if name == "Referer" || strings.Contains(strings.Join(values, ","), "secret") {
			t.Fatalf("source URL leaked to other host via %s", name)
		}
	}
}

func TestSafeUploadAddressBlocksSharedAndTranslationRanges(t *testing.T) {
	for address, want := range map[string]bool{
		"100.64.0.1": false, "198.18.0.1": false, "192.0.0.1": false, "0.1.2.3": false,
		"64:ff9b::7f00:1": false, "64:ff9b:1::1": false, "::ffff:127.0.0.1": false, "::ffff:100.64.0.1": false,
		"::7f00:1": false, "2002:7f00:1::1": false, "2001:0:7f00:1::1": false, "240.0.0.1": false, "::1": false, "::": false,
		"1.1.1.1": true, "2606:4700:4700::1111": true,
	} {
		if got := safeUploadAddress(netip.MustParseAddr(address)); got != want {
			t.Fatalf("safeUploadAddress(%s) = %v, want %v", address, got, want)
		}
	}
}

func TestNormalizeUploadChunkSizeMatchesRclone(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		input int64
		want  int64
	}{
		{name: "default", want: 512 * 1024 * 1024},
		{name: "aligned", input: 64 * 1024 * 1024, want: 64 * 1024 * 1024},
		{name: "round down", input: 71 * 1024 * 1024, want: 64 * 1024 * 1024},
		{name: "round up", input: 73 * 1024 * 1024, want: 80 * 1024 * 1024},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := normalizeUploadChunkSize(test.input)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("normalizeUploadChunkSize(%d) = %d, want %d", test.input, got, test.want)
			}
		})
	}
	for _, input := range []int64{63 * 1024 * 1024, 2001 * 1024 * 1024} {
		if _, err := normalizeUploadChunkSize(input); err == nil {
			t.Fatalf("normalizeUploadChunkSize(%d) succeeded", input)
		}
	}
}

func TestExpandLocalSourceRecursesAndFilters(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"keep.bin": "1234567890", "small.bin": "x", "nested/skip.tmp": "1234567890"} {
		if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(name)), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	filter, err := newUploadFilter([]string{"*.tmp"}, "10", "")
	if err != nil {
		t.Fatal(err)
	}
	files, err := expandLocalSource(UploadSource{Type: "local", Path: root, DestinationPath: "backup"}, filter)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].DestinationPath != "backup/keep.bin" || files[0].Size != 10 {
		t.Fatalf("expanded files = %#v", files)
	}
}

func TestInspectHTTPSourceMergesHeadersAndMetadata(t *testing.T) {
	modified := time.Date(2026, 8, 11, 10, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.Header.Get("Range") != "bytes=0-0" {
			t.Errorf("request = %s, Range %q", request.Method, request.Header.Get("Range"))
		}
		if request.Header.Get("Authorization") != "Bearer source" || request.Header.Get("Referer") != "https://batch.example/" {
			t.Errorf("headers = %#v", request.Header)
		}
		response.Header().Set("Content-Length", "42")
		response.Header().Set("Last-Modified", modified.Format(http.TimeFormat))
		response.Header().Set("Content-Disposition", `inline; filename="remote.bin"`)
	}))
	defer server.Close()
	file, err := inspectHTTPSource(context.Background(), server.Client(), UploadSource{
		Type: "http", URL: server.URL, Headers: map[string]string{"Authorization": "Bearer source"},
	}, map[string]string{"Authorization": "Bearer batch", "Referer": "https://batch.example/"})
	if err != nil {
		t.Fatal(err)
	}
	if file.DestinationPath != "remote.bin" || file.Size != 42 || !file.HasModTime || !file.ModTime.Equal(modified) {
		t.Fatalf("HTTP source = %#v", file)
	}
}

func TestInspectHTTPSourceRangeResponses(t *testing.T) {
	for _, tc := range []struct {
		name, contentRange, contentLength string
		status                            int
		wantSize                          int64
		wantError                         bool
	}{
		{name: "HEAD rejected but range GET supported", status: 206, contentRange: "bytes 0-0/11427624", contentLength: "1", wantSize: 11427624},
		{name: "range ignored", status: 200, contentLength: "42", wantSize: 42},
		{name: "empty file", status: 416, contentRange: "bytes */0", wantSize: 0},
		{name: "missing range", status: 206, contentLength: "1", wantError: true},
		{name: "unknown total", status: 206, contentRange: "bytes 0-0/*", wantError: true},
		{name: "invalid total", status: 206, contentRange: "bytes 0-0/no", wantError: true},
		{name: "overflow total", status: 206, contentRange: "bytes 0-0/9223372036854775808", wantError: true},
		{name: "zero total", status: 206, contentRange: "bytes 0-0/0", wantError: true},
		{name: "negative total", status: 206, contentRange: "bytes 0-0/-1", wantError: true},
		{name: "wrong offset", status: 206, contentRange: "bytes 1-1/42", wantError: true},
		{name: "wrong end", status: 206, contentRange: "bytes 0-1/42", wantError: true},
		{name: "wrong length", status: 206, contentRange: "bytes 0-0/42", contentLength: "2", wantError: true},
		{name: "unknown length", status: 200, wantError: true},
		{name: "not found", status: 404, wantError: true},
		{name: "unauthorized", status: 401, wantError: true},
		{name: "unexpected success", status: 204, wantError: true},
		{name: "unsatisfied nonempty range", status: 416, contentRange: "bytes */42", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.Method != http.MethodGet || r.Header.Get("Range") != "bytes=0-0" {
					t.Errorf("request = %s, Range %q", r.Method, r.Header.Get("Range"))
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Range", tc.contentRange)
				if tc.contentLength != "" {
					w.Header().Set("Content-Length", tc.contentLength)
				}
				w.WriteHeader(tc.status)
				// Flush headers without a body so missing Content-Length stays
				// unknown and inspection must not wait to download the content.
				w.(http.Flusher).Flush()
				if tc.status != http.StatusNoContent {
					<-r.Context().Done()
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			file, err := inspectHTTPSource(ctx, server.Client(), UploadSource{URL: server.URL + "/file.bin"}, nil)
			if (err != nil) != tc.wantError {
				t.Fatalf("inspectHTTPSource() error = %v, want error %v", err, tc.wantError)
			}
			if err == nil && file.Size != tc.wantSize {
				t.Fatalf("size = %d, want %d", file.Size, tc.wantSize)
			}
			if requests != 1 {
				t.Fatalf("requests = %d, want 1", requests)
			}
		})
	}
}

func TestUploadFilterUsesRcloneStyleExclusionsAndInclusiveSizes(t *testing.T) {
	t.Parallel()
	filter, err := newUploadFilter([]string{"*.tmp", ".git/**", "**/node_modules/**"}, "10", "20")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		path string
		size int64
		want string
	}{
		{path: "keep.bin", size: 10},
		{path: "keep.bin", size: 20},
		{path: "scratch.tmp", size: 15, want: skipExcluded},
		{path: ".git/objects/a", size: 15, want: skipExcluded},
		{path: "app/node_modules/pkg/index.js", size: 15, want: skipExcluded},
		{path: "node_modules/pkg/index.js", size: 15, want: skipExcluded},
		{path: "small.bin", size: 9, want: skipBelowMinSize},
		{path: "large.bin", size: 21, want: skipAboveMaxSize},
	} {
		if got := filter.skipReason(test.path, test.size); got != test.want {
			t.Errorf("skipReason(%q, %d) = %q, want %q", test.path, test.size, got, test.want)
		}
	}
}

func TestB1LocalImportDeferredRootBoundary(t *testing.T) {
	for _, replacement := range []string{"none", "root-alias", "leaf", "ancestor", "disabled", "outside"} {
		t.Run(replacement, func(t *testing.T) {
			root := t.TempDir()
			directory := filepath.Join(root, "nested")
			if err := os.Mkdir(directory, 0o700); err != nil {
				t.Fatal(err)
			}
			location := filepath.Join(directory, "source.txt")
			if err := os.WriteFile(location, []byte("allowed"), 0o600); err != nil {
				t.Fatal(err)
			}
			roots := []string{root}
			batch := NewUploadBatchWorker(nil, nil, nil, nil, roots)
			files, err := batch.expand(context.Background(), UploadSource{Type: "local", Path: location}, nil, uploadFilter{})
			if err != nil || len(files) != 1 {
				t.Fatalf("expand() = %v, %v", files, err)
			}
			outside := t.TempDir()
			external := filepath.Join(outside, "source.txt")
			if err := os.WriteFile(external, []byte("private external bytes"), 0o600); err != nil {
				t.Fatal(err)
			}
			switch replacement {
			case "leaf":
				if err := os.Remove(location); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(external, location); err != nil {
					t.Fatal(err)
				}
			case "ancestor":
				if err := os.Rename(directory, directory+".original"); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, directory); err != nil {
					t.Fatal(err)
				}
			case "disabled":
				roots = nil
			case "outside":
				files[0].Location = external
			case "root-alias":
				alias := filepath.Join(t.TempDir(), "alias")
				if err := os.Symlink(root, alias); err != nil {
					t.Fatal(err)
				}
				roots = []string{alias}
			}
			worker := NewUploadSourceWorker(nil, nil, nil, nil, nil, 0, false, roots)
			reader, err := worker.openSource(context.Background(), &files[0])
			if reader != nil {
				defer reader.Close()
			}
			if replacement != "none" && replacement != "root-alias" {
				if err == nil || reader != nil {
					t.Fatal("deferred source escaped current root policy")
				}
				hasher := treehash.NewBlockHasher()
				_, _ = hasher.Write([]byte("private external bytes"))
				expected := treehash.SumToHex(treehash.ComputeTreeHash(hasher.Sum()))
				files[0].Size = int64(len("private external bytes"))
				if worker.localSourceMatches(context.Background(), files[0], expected) {
					t.Fatal("skip verification read outside current root policy")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			payload, err := io.ReadAll(reader)
			if err != nil || string(payload) != "allowed" {
				t.Fatalf("allowed source = %q, %v", payload, err)
			}
		})
	}
}

// TestLocalSourceWalkErrorHidesPath proves a WalkDir failure cannot leak the
// local path either; the earlier test only covered the Lstat/EvalSymlinks wraps.
func TestLocalSourceWalkErrorHidesPath(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions")
	}

	root := t.TempDir()
	planted := filepath.Join(root, "planted-private-directory")
	if err := os.MkdirAll(planted, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(planted, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(planted, 0o700) })

	_, err := expandLocalSource(UploadSource{Type: "local", Path: root}, uploadFilter{})
	if err == nil {
		t.Fatal("want a walk error for an unreadable directory")
	}
	if strings.Contains(err.Error(), "planted-private-directory") {
		t.Fatalf("planted path leaked: %v", err)
	}
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		t.Fatalf("error = %T, want wrapped *os.PathError", err)
	}
	if pathErr.Path != "<redacted>" {
		t.Fatalf("PathError.Path = %q, want <redacted>", pathErr.Path)
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("underlying cause lost: %v", err)
	}
}

func TestLocalSourceErrorHidesPath(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	planted := filepath.Join(root, "planted-private-directory")
	source := filepath.Join(planted, "secret-movie.mkv")

	for _, test := range []struct {
		name string
		err  error
	}{
		{name: "validate", err: validateLocalImportSource(source, []string{root})},
		{name: "expand", err: func() error {
			_, err := expandLocalSource(UploadSource{Type: "local", Path: source}, uploadFilter{})
			return err
		}()},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.err == nil {
				t.Fatal("want an error for a missing source")
			}
			for _, literal := range []string{"planted-private-directory", "secret-movie.mkv"} {
				if strings.Contains(test.err.Error(), literal) {
					t.Fatalf("planted path %q leaked: %v", literal, test.err)
				}
			}
			var pathErr *os.PathError
			if !errors.As(test.err, &pathErr) {
				t.Fatalf("error = %T, want wrapped *os.PathError", test.err)
			}
			if pathErr.Path != "<redacted>" {
				t.Fatalf("PathError.Path = %q, want <redacted>", pathErr.Path)
			}
			if !errors.Is(test.err, os.ErrNotExist) {
				t.Fatalf("underlying cause lost: %v", test.err)
			}
		})
	}
}
