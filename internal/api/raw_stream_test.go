package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

func TestStreamFileAnswersErrorWhenTelegramFailsBeforeTheFirstByte(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"-503 behind the retry deadline", fmt.Errorf("download Telegram document chunk at 0: %w", errors.Join(context.DeadlineExceeded, tgerr.New(-503, "Timeout"))), http.StatusBadGateway, "telegram_part_unavailable"},
		{"message gone", telegramstore.ErrMessageNotFound, http.StatusGone, "content_unavailable"},
		{"flood wait", fmt.Errorf("download Telegram document chunk at 0: %w", tgerr.New(420, "FLOOD_WAIT_600")), http.StatusBadGateway, "telegram_read_failed"},
		{"connection trouble", errors.New("engine was closed"), http.StatusBadGateway, "telegram_read_failed"},
	} {
		file, parts := streamTestFile(64 * 1024)
		handler := &RawHandler{handler: &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{err: tc.err}, nil)}}
		fileID, _ := uuid.FromBytes(file.ID.Bytes[:])
		recorder := httptest.NewRecorder()
		err := handler.streamFile(context.Background(), recorder, file.UserID, fileID, file, gen.NewOptString("bytes=0-"), gen.OptETag{}, gen.OptString{}, false)
		var p *Problem
		if !errors.As(err, &p) || p.Status != tc.status || p.Code != tc.code {
			t.Errorf("%s: streamFile() = %v, want %d %s", tc.name, err, tc.status, tc.code)
			continue
		}
		if len(recorder.Header().Get("Content-Range")) != 0 || recorder.Body.Len() != 0 {
			t.Errorf("%s: the 206 was committed before the error", tc.name)
		}
	}
}

func TestStreamFileAnswersWhenAPartWithoutSizeCannotBeOpened(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{telegramstore.ErrMessageNotFound, http.StatusGone, "content_unavailable"},
		{fmt.Errorf("get document: %w", context.Canceled), http.StatusBadGateway, "telegram_read_failed"}, // not by the client
	} {
		file, parts := streamTestFile(64 * 1024)
		parts[0].PlainSize, parts[0].StoredSize = pgtype.Int8{}, pgtype.Int8{} // an older upload: sizes resolved on open
		handler := &RawHandler{handler: &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{metadataErr: tc.err}, nil)}}
		fileID, _ := uuid.FromBytes(file.ID.Bytes[:])
		err := handler.streamFile(context.Background(), httptest.NewRecorder(), file.UserID, fileID, file, gen.NewOptString("bytes=0-"), gen.OptETag{}, gen.OptString{}, false)
		var p *Problem
		if !errors.As(err, &p) || p.Status != tc.status || p.Code != tc.code {
			t.Errorf("streamFile() = %v, want %d %s", err, tc.status, tc.code)
		}
	}
}

func TestStreamFileStreamsWholeRangeAfterTheFirstRead(t *testing.T) {
	file, parts := streamTestFile(300 * 1024)
	payload := bytes.Repeat([]byte("abcdef"), 50*1024)
	handler := &RawHandler{handler: &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{data: payload}, nil)}}
	fileID, _ := uuid.FromBytes(file.ID.Bytes[:])
	recorder := httptest.NewRecorder()
	if err := handler.streamFile(context.Background(), recorder, file.UserID, fileID, file, gen.NewOptString("bytes=10-"), gen.OptETag{}, gen.OptString{}, false); err != nil {
		t.Fatalf("streamFile() = %v", err)
	}
	if recorder.Code != http.StatusPartialContent || !bytes.Equal(recorder.Body.Bytes(), payload[10:]) {
		t.Fatalf("code %d, %d bytes, want 206 with %d bytes", recorder.Code, recorder.Body.Len(), len(payload)-10)
	}
}

func TestMapStreamErrorKeepsOwnStatuses(t *testing.T) {
	var p *Problem
	if err := mapStreamError(context.DeadlineExceeded); !errors.As(err, &p) || p.Status != http.StatusGatewayTimeout {
		t.Fatalf("deadline: %v, want 504", err)
	}
	if err := mapStreamError(io.ErrUnexpectedEOF); !errors.As(err, &p) || p.Status != http.StatusBadGateway {
		t.Fatalf("short read: %v, want 502", err)
	}
}

func streamTestFile(size int64) (*sqlcgen.File, []*sqlcgen.FilePart) {
	file := &sqlcgen.File{
		ID: pgtype.UUID{Bytes: uuid.New(), Valid: true}, UserID: 7, Name: "film.mkv",
		Kind: sqlcgen.FileKindFile, Size: pgtype.Int8{Int64: size, Valid: true}, Status: sqlcgen.FileStatusActive,
	}
	return file, []*sqlcgen.FilePart{{
		PartNo: 1, ChannelID: 11, MessageID: 101,
		PlainSize: pgtype.Int8{Int64: size, Valid: true}, StoredSize: pgtype.Int8{Int64: size, Valid: true},
	}}
}

type streamTestCatalog struct {
	file  *sqlcgen.File
	parts []*sqlcgen.FilePart
}

func (c streamTestCatalog) Get(context.Context, int64, uuid.UUID) (*sqlcgen.File, error) {
	return c.file, nil
}

func (c streamTestCatalog) Parts(context.Context, int64, uuid.UUID) ([]*sqlcgen.FilePart, error) {
	return c.parts, nil
}

type streamTestStorage struct {
	data          []byte
	err           error
	metadataErr   error
	metadataCalls int
}

func (s *streamTestStorage) OpenRange(_ context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	if s.err != nil {
		return io.NopCloser(failingReader{s.err}), nil
	}
	end := int64(len(s.data))
	if request.Length >= 0 && request.Offset+request.Length < end {
		end = request.Offset + request.Length
	}
	return io.NopCloser(bytes.NewReader(s.data[request.Offset:end])), nil
}

func (s *streamTestStorage) Upload(context.Context, telegramstore.UploadRequest) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, nil
}

func (s *streamTestStorage) DeleteMessages(context.Context, int64, int64, []int64) error { return nil }

func (s *streamTestStorage) CopyPart(context.Context, int64, int64, int64, int64) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, nil
}

func (s *streamTestStorage) CreateChannel(context.Context, int64, string) (telegramstore.Channel, error) {
	return telegramstore.Channel{}, nil
}

func (s *streamTestStorage) DeleteChannel(context.Context, int64, int64) error { return nil }

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

func (s *streamTestStorage) Metadata(_ context.Context, request telegramstore.MetadataRequest) (telegramstore.StoredPart, error) {
	s.metadataCalls++
	if s.metadataErr != nil {
		return telegramstore.StoredPart{}, s.metadataErr
	}
	return telegramstore.StoredPart{ChannelID: request.ChannelID, MessageID: request.MessageID, Size: int64(len(s.data))}, nil
}

func TestStreamFileClientCancelIsNotAnError(t *testing.T) {
	file, parts := streamTestFile(200 * 1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	storage := &cancelMidBodyStorage{streamTestStorage: streamTestStorage{data: make([]byte, 200*1024)}, cancel: cancel}
	handler := &RawHandler{handler: &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil)}}
	fileID, _ := uuid.FromBytes(file.ID.Bytes[:])
	capture := &captureRecords{}
	previous := slog.Default()
	slog.SetDefault(slog.New(capture))
	t.Cleanup(func() { slog.SetDefault(previous) })

	if err := handler.streamFile(ctx, httptest.NewRecorder(), file.UserID, fileID, file, gen.NewOptString("bytes=0-"), gen.OptETag{}, gen.OptString{}, false); err != nil {
		t.Fatalf("streamFile() = %v", err)
	}
	if len(capture.records) != 1 {
		t.Fatalf("records = %d, want 1", len(capture.records))
	}
	record := capture.records[0]
	completion := ""
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == "completion" {
			completion = attr.Value.String()
		}
		return true
	})
	if record.Level >= slog.LevelError || completion != CompletionClientCancel {
		t.Fatalf("record = (%s, completion %q), want below error and %q", record.Level, completion, CompletionClientCancel)
	}
}

// cancelMidBodyStorage serves the first read, then the request context is cancelled.
type cancelMidBodyStorage struct {
	streamTestStorage
	cancel context.CancelFunc
}

func (s *cancelMidBodyStorage) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	return io.NopCloser(&cancelAfterFirstRead{data: s.data[request.Offset:], cancel: s.cancel, ctx: ctx}), nil
}

type cancelAfterFirstRead struct {
	data   []byte
	served bool
	cancel context.CancelFunc
	ctx    context.Context
}

func (r *cancelAfterFirstRead) Read(p []byte) (int, error) {
	if !r.served {
		r.served = true
		return copy(p, r.data[:streamFirstRead]), nil
	}
	r.cancel()
	return 0, r.ctx.Err()
}

// idleTestTimeout is shorter than a whole slow transfer and far longer than one of its steps, also on a busy machine.
const idleTestTimeout = 250 * time.Millisecond

func idleTestServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.Config.ReadTimeout, server.Config.WriteTimeout = idleTestTimeout, idleTestTimeout
	server.Start()
	t.Cleanup(server.Close)
	return server
}

// idleTestClient is the client of a server like that of idleTestServer, but in memory, for a synctest bubble.
func idleTestClient(t *testing.T, handler http.Handler) *http.Client {
	t.Helper()
	listener := pipeListener{make(chan net.Conn), make(chan struct{})}
	server := &http.Server{Handler: handler, ReadTimeout: idleTestTimeout, WriteTimeout: idleTestTimeout}
	go func() { _ = server.Serve(listener) }()
	transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		listener.conns <- server
		return client, nil
	}}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		_ = server.Close()
	})
	return &http.Client{Transport: transport}
}

func idleStreamHandler(storage telegramstore.Storage, file *sqlcgen.File, parts []*sqlcgen.FilePart) http.Handler {
	raw := &RawHandler{handler: &Handler{
		Downloader:     transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil),
		StreamReadIdle: idleTestTimeout, StreamWriteIdle: idleTestTimeout,
	}}
	fileID, _ := uuid.FromBytes(file.ID.Bytes[:])
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ping" {
			_, _ = io.WriteString(w, "pong")
			return
		}
		if err := raw.streamFile(r.Context(), w, file.UserID, fileID, file, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
}

func TestStreamFileOutlivesWriteTimeoutWhileProgressing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunk, chunks = 32 << 10, 20
		file, parts := streamTestFile(chunk * chunks)
		payload := bytes.Repeat([]byte("x"), chunk*chunks)
		storage := &slowStorage{streamTestStorage: streamTestStorage{data: payload}, chunk: chunk, delay: 30 * time.Millisecond}
		client := idleTestClient(t, idleStreamHandler(storage, file, parts))

		response, err := client.Get("http://test")
		if err != nil {
			t.Fatalf("GET: %v", err)
		}
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil || !bytes.Equal(body, payload) {
			t.Fatalf("read %d of %d bytes, err %v", len(body), len(payload), err)
		}
		// The connection must still serve the next request on keep-alive.
		response, err = client.Get("http://test/ping")
		if err != nil {
			t.Fatalf("GET /ping: %v", err)
		}
		body, _ = io.ReadAll(response.Body)
		_ = response.Body.Close()
		if string(body) != "pong" {
			t.Fatalf("ping = %q", body)
		}
	})
}

// silentStorage serves the first read, then nothing until the request ends.
type silentStorage struct {
	streamTestStorage
	silent chan struct{}
}

func (s *silentStorage) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	return io.NopCloser(io.MultiReader(bytes.NewReader(s.data[request.Offset:][:streamFirstRead]), readerFunc(func([]byte) (int, error) {
		close(s.silent)
		<-ctx.Done()
		return 0, ctx.Err()
	}))), nil
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestStreamFileNamesWhoEndedASilentStream(t *testing.T) {
	for _, test := range []struct {
		name       string
		idle       time.Duration
		completion string
		level      slog.Level
	}{
		{"server", idleTestTimeout, CompletionIdleTimeout, slog.LevelError},
		{"client", time.Hour, CompletionClientCancel, slog.LevelDebug},
	} {
		t.Run(test.name, func(t *testing.T) {
			capture := &captureRecords{}
			previous := slog.Default()
			slog.SetDefault(slog.New(capture))
			t.Cleanup(func() { slog.SetDefault(previous) })
			file, parts := streamTestFile(4 * streamFirstRead)
			storage := &silentStorage{streamTestStorage{data: make([]byte, 4*streamFirstRead)}, make(chan struct{})}
			raw := &RawHandler{handler: &Handler{
				Downloader:     transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil),
				StreamReadIdle: test.idle, StreamWriteIdle: time.Hour,
			}}
			access := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx := WithIdleTimeout(r.Context())
				_ = raw.streamFile(ctx, w, file.UserID, uuid.UUID(file.ID.Bytes), file, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false)
				access <- ClassifyResponse(ctx, http.StatusOK, streamFirstRead, 4*streamFirstRead, true)
			}))
			defer server.Close()
			response, err := server.Client().Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			if test.name == "client" {
				<-storage.silent
				_ = response.Body.Close()
			}
			got := <-access
			_ = response.Body.Close()
			var stream string
			capture.records[0].Attrs(func(attr slog.Attr) bool {
				if attr.Key == "completion" {
					stream = attr.Value.String()
				}
				return true
			})
			if got != test.completion || stream != test.completion || capture.records[0].Level != test.level {
				t.Fatalf("access log %q, stream log %q at %s; want %q at %s", got, stream, capture.records[0].Level, test.completion, test.level)
			}
		})
	}
}

// A client that pauses longer than the read limit ends the request too, but the source was not silent.
func TestStreamFileDoesNotBlameTheSourceForAPause(t *testing.T) {
	const size = 64 << 20 // larger than the loopback socket buffers, so writes block
	file, parts := streamTestFile(size)
	raw := &RawHandler{handler: &Handler{
		Downloader:     transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{data: make([]byte, size)}, nil),
		StreamReadIdle: idleTestTimeout, StreamWriteIdle: time.Hour,
	}}
	access := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := WithIdleTimeout(r.Context())
		_ = raw.streamFile(ctx, w, file.UserID, uuid.UUID(file.ID.Bytes), file, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false)
		access <- ClassifyResponse(ctx, http.StatusOK, 1, size, true)
	}))
	defer server.Close()
	response, err := server.Client().Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	time.Sleep(4 * idleTestTimeout)
	_, _ = io.Copy(io.Discard, response.Body)
	if got := <-access; got != CompletionClientCancel {
		t.Fatalf("completion = %q, want %q", got, CompletionClientCancel)
	}
}

func TestPartUploadNamesTheIdleTimeout(t *testing.T) {
	for _, test := range []struct {
		name, body string
		leave      bool
		want       string
	}{
		{"client is silent", "half", false, CompletionIdleTimeout},
		{"Telegram is silent", "complete", false, CompletionIdleTimeout},
		{"client leaves", "half", true, CompletionClientCancel},
	} {
		t.Run(test.name, func(t *testing.T) {
			api := &Handler{StreamReadIdle: idleTestTimeout, StreamWriteIdle: time.Hour}
			routes, err := gen.NewServer(api, NewRawHandler(api), NewSecurity(nil))
			if err != nil {
				t.Fatal(err)
			}
			read := make(chan struct{})
			handler := boundRequestBodies(api, routes, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadFull(r.Body, make([]byte, len(test.body)))
				close(read)
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
				w.WriteHeader(http.StatusInternalServerError)
			}))
			access := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r = r.WithContext(WithIdleTimeout(r.Context()))
				handler.ServeHTTP(w, r)
				access <- ClassifyResponse(r.Context(), http.StatusInternalServerError, 0, 0, false)
			}))
			defer server.Close()
			conn, err := net.Dial("tcp", server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err := fmt.Fprintf(conn, "PUT /v1/uploads/%s/parts/1 HTTP/1.1\r\nHost: test\r\nContent-Length: 8\r\n\r\n%s", uuid.New(), test.body); err != nil {
				t.Fatal(err)
			}
			<-read
			if test.leave {
				_ = conn.Close()
			}
			if got := <-access; got != test.want {
				t.Fatalf("completion = %q, want %q", got, test.want)
			}
		})
	}
}

func TestStreamFileStopsWhenIdle(t *testing.T) {
	const size = 64 << 20 // larger than the loopback socket buffers, so writes block
	file, parts := streamTestFile(size)
	server := idleTestServer(t, idleStreamHandler(&streamTestStorage{data: make([]byte, size)}, file, parts))

	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: test\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	time.Sleep(4 * idleTestTimeout)
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	n, _ := io.Copy(io.Discard, conn)
	if n >= size {
		t.Fatalf("read %d bytes, want the response cut before %d", n, size)
	}
}

func TestUploadPartOutlivesReadTimeoutWhileProgressing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunk, chunks = 32 << 10, 10
		client := idleTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w = idleUpload(w, r, idleTestTimeout, idleTestTimeout)
			n, err := io.Copy(io.Discard, r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			_, _ = fmt.Fprint(w, n)
		}))

		reader, writer := io.Pipe()
		go func() {
			for range chunks {
				time.Sleep(30 * time.Millisecond)
				if _, err := writer.Write(make([]byte, chunk)); err != nil {
					return
				}
			}
			_ = writer.Close()
		}()
		request, _ := http.NewRequest(http.MethodPut, "http://test", reader)
		request.ContentLength = chunk * chunks
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("PUT: %v", err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK || string(body) != strconv.Itoa(chunk*chunks) {
			t.Fatalf("PUT = %d %q, want 200 %d", response.StatusCode, body, chunk*chunks)
		}
	})
}

// slowStorage serves each range in chunks with a pause before every chunk.
type slowStorage struct {
	streamTestStorage
	chunk int
	delay time.Duration
}

func (s *slowStorage) OpenRange(_ context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	return io.NopCloser(&slowReader{data: s.data[request.Offset:], chunk: s.chunk, delay: s.delay}), nil
}

type slowReader struct {
	data  []byte
	chunk int
	delay time.Duration
}

func (r *slowReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	time.Sleep(r.delay)
	n := copy(p[:min(len(p), r.chunk)], r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestStreamFileIfRange(t *testing.T) {
	file, parts := streamTestFile(64)
	file.HashValue = pgtype.Text{String: "abc123", Valid: true}
	payload := bytes.Repeat([]byte("0123456789"), 7)[:64]
	etag := string(contentETag(file))
	for _, tc := range []struct {
		name       string
		rangeValue gen.OptString
		ifRange    gen.OptString
		status     int
		body       []byte
	}{
		{"equal", gen.NewOptString("bytes=10-19"), gen.NewOptString(etag), http.StatusPartialContent, payload[10:20]},
		{"different", gen.NewOptString("bytes=10-19"), gen.NewOptString(`"other"`), http.StatusOK, payload},
		{"weak never matches", gen.NewOptString("bytes=10-19"), gen.NewOptString("W/" + etag), http.StatusOK, payload},
		{"date never matches", gen.NewOptString("bytes=10-19"), gen.NewOptString(file.ModTime.Time.UTC().Format(http.TimeFormat)), http.StatusOK, payload},
		{"no If-Range", gen.NewOptString("bytes=10-19"), gen.OptString{}, http.StatusPartialContent, payload[10:20]},
		{"If-Range without Range", gen.OptString{}, gen.NewOptString(etag), http.StatusOK, payload},
	} {
		handler := &RawHandler{handler: &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{data: payload}, nil)}}
		fileID, _ := uuid.FromBytes(file.ID.Bytes[:])
		recorder := httptest.NewRecorder()
		if err := handler.streamFile(context.Background(), recorder, file.UserID, fileID, file, tc.rangeValue, gen.OptETag{}, tc.ifRange, false); err != nil {
			t.Fatalf("%s: streamFile() = %v", tc.name, err)
		}
		if recorder.Code != tc.status || !bytes.Equal(recorder.Body.Bytes(), tc.body) || recorder.Header().Get("ETag") != etag {
			t.Errorf("%s: code %d, %d bytes, ETag %q; want %d, %d bytes, ETag %q", tc.name, recorder.Code, recorder.Body.Len(), recorder.Header().Get("ETag"), tc.status, len(tc.body), etag)
		}
		if tc.status == http.StatusOK && recorder.Header().Get("Content-Range") != "" {
			t.Errorf("%s: 200 carries Content-Range %q", tc.name, recorder.Header().Get("Content-Range"))
		}
	}
}

func upstreamErrorServer(t *testing.T, storage telegramstore.Storage, http2 bool) *httptest.Server {
	t.Helper()
	file, parts := streamTestFile(300 << 10)
	raw := &RawHandler{handler: &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil)}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := raw.streamFile(r.Context(), w, file.UserID, uuid.UUID(file.ID.Bytes), file, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false); err != nil {
			ErrorHandler(r.Context(), w, r, err)
		}
	}))
	if http2 {
		server.EnableHTTP2 = true
		server.StartTLS()
	} else {
		server.Start()
	}
	t.Cleanup(server.Close)
	return server
}

var upstreamDisconnects = map[string]error{
	"reset":       fmt.Errorf("read tcp: %w", syscall.ECONNRESET),
	"broken pipe": fmt.Errorf("write tcp: %w", syscall.EPIPE),
	"canceled":    fmt.Errorf("telegram client: %w", context.Canceled),
}

func TestStreamFileMapsUpstreamDisconnectBeforeTheFirstByte(t *testing.T) {
	for name, cause := range upstreamDisconnects {
		for stage, storage := range map[string]telegramstore.Storage{
			"read": &streamTestStorage{err: cause},
			"open": &failingSessionStorage{err: cause},
		} {
			t.Run(stage+" "+name, func(t *testing.T) {
				server := upstreamErrorServer(t, storage, false)
				response, err := server.Client().Get(server.URL)
				if err != nil {
					t.Fatalf("GET: %v", err)
				}
				body, err := io.ReadAll(response.Body)
				_ = response.Body.Close()
				if response.StatusCode < http.StatusInternalServerError || err != nil {
					t.Fatalf("client got %d, Content-Length %d, body %q, close %t, read error %v; want a 5xx", response.StatusCode, response.ContentLength, body, response.Close, err)
				}
			})
		}
	}
}

func TestStreamFileCutsTheResponseOnUpstreamDisconnect(t *testing.T) {
	for name, cause := range upstreamDisconnects {
		for _, http2 := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s http2=%t", name, http2), func(t *testing.T) {
				capture := &captureRecords{}
				previous := slog.Default()
				slog.SetDefault(slog.New(capture))
				t.Cleanup(func() { slog.SetDefault(previous) })
				server := upstreamErrorServer(t, &cutMidBodyStorage{err: cause}, http2)
				response, err := server.Client().Get(server.URL)
				if err != nil {
					t.Fatalf("GET: %v", err)
				}
				n, err := io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()
				if response.StatusCode != http.StatusOK || (response.ProtoMajor == 2) != http2 || n >= response.ContentLength || err == nil {
					t.Fatalf("client got %d with %d of %d bytes, read error %v; want a failed read", response.StatusCode, n, response.ContentLength, err)
				}
				server.Close()
				completion, kind, level := streamFailure(capture)
				if completion != CompletionBackendError || kind != ErrorKind(cause) || level != slog.LevelError {
					t.Fatalf("logged %s %s %s, want %s %s ERROR", completion, kind, level, CompletionBackendError, ErrorKind(cause))
				}
			})
		}
	}
}

func TestStreamFileWriteErrorIsAClientCancel(t *testing.T) {
	file, parts := streamTestFile(300 << 10)
	handler := &RawHandler{handler: &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{data: make([]byte, 300<<10)}, nil)}}
	for _, cause := range []error{syscall.EPIPE, syscall.ECONNRESET, os.ErrDeadlineExceeded} {
		for _, after := range []int{0, 1} {
			t.Run(fmt.Sprintf("%v after %d writes", cause, after), func(t *testing.T) {
				capture := &captureRecords{}
				previous := slog.Default()
				slog.SetDefault(slog.New(capture))
				t.Cleanup(func() { slog.SetDefault(previous) })
				w := &failingWriter{ResponseWriter: httptest.NewRecorder(), after: after, err: cause}
				if err := handler.streamFile(context.Background(), w, file.UserID, uuid.UUID(file.ID.Bytes), file, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false); err != nil {
					t.Fatalf("streamFile() = %v", err)
				}
				if completion, _, level := streamFailure(capture); completion != CompletionClientCancel || level != slog.LevelDebug {
					t.Fatalf("logged %s %s, want %s DEBUG", completion, level, CompletionClientCancel)
				}
			})
		}
	}
}

func streamFailure(capture *captureRecords) (completion, kind string, level slog.Level) {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	for _, record := range capture.records {
		if record.Message != "api.stream_failed" {
			continue
		}
		level = record.Level
		record.Attrs(func(attr slog.Attr) bool {
			switch attr.Key {
			case "completion":
				completion = attr.Value.String()
			case "error_kind":
				kind = attr.Value.String()
			}
			return true
		})
	}
	return completion, kind, level
}

type failingWriter struct {
	http.ResponseWriter
	after int
	err   error
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.after == 0 {
		return 0, w.err
	}
	w.after--
	return w.ResponseWriter.Write(p)
}

// failingSessionStorage fails while the stream is being opened.
type failingSessionStorage struct {
	streamTestStorage
	err error
}

func (s *failingSessionStorage) OpenDownloadSession(context.Context, int64) (telegramstore.DownloadSession, error) {
	return nil, s.err
}

// cutMidBodyStorage serves 100 KiB, then fails.
type cutMidBodyStorage struct {
	streamTestStorage
	err error
}

func (s *cutMidBodyStorage) OpenRange(context.Context, telegramstore.RangeRequest) (io.ReadCloser, error) {
	return io.NopCloser(io.MultiReader(bytes.NewReader(make([]byte, 100<<10)), failingReader{s.err})), nil
}

type deadlineWriter struct {
	http.ResponseWriter
	onSet func()
	last  time.Time
	sets  int
}

func (w *deadlineWriter) SetWriteDeadline(at time.Time) error {
	w.last, w.sets = at, w.sets+1
	w.onSet()
	return nil
}

func TestIdleWriterStopsExtendingAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	recorder := &deadlineWriter{ResponseWriter: httptest.NewRecorder(), onSet: func() {}}
	w := idleWriter(ctx, recorder, 0, time.Hour)
	_, _ = w.Write([]byte("x"))
	if recorder.sets != 1 || time.Until(recorder.last) < time.Minute {
		t.Fatalf("live request: %d deadlines, last in %v", recorder.sets, time.Until(recorder.last))
	}
	recorder.onSet = cancel // the cancel arrives while the deadline is moved
	_, _ = w.Write([]byte("x"))
	if time.Until(recorder.last) > StreamEndTimeout {
		t.Fatalf("cancel during the extension: deadline in %v, want at most %v", time.Until(recorder.last), StreamEndTimeout)
	}
	sets := recorder.sets
	_, _ = w.Write([]byte("x"))
	if recorder.sets != sets {
		t.Fatal("a cancelled request got a new deadline")
	}
}
