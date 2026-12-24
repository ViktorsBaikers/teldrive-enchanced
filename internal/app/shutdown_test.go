package app

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/divyam234/gimg/process"

	api "github.com/tgdrive/teldrive/v2/internal/api"
	"github.com/tgdrive/teldrive/v2/internal/images"
)

type streamRoutes struct{}

func (streamRoutes) Route(_ string, u *url.URL) (api.RouteInfo, bool) {
	return api.RouteInfo{Stream: u.Path == "/stream"}, true
}

// A client that stops reading or sending must not use up the time of the shutdown steps after HTTP.
func TestShutdownWithAStalledClient(t *testing.T) {
	const budget = 4 * time.Second
	for _, test := range []struct {
		name, request string
		limit         time.Duration
	}{
		{"download", "GET /stream HTTP/1.1\r\nHost: test\r\n\r\n", budget / 2},
		{"request body", "PUT /part HTTP/1.1\r\nHost: test\r\nContent-Length: 100\r\n\r\nstart", budget * 7 / 8},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			requests, endRequests := context.WithCancelCause(context.Background())
			streams, endStreams := context.WithCancelCause(requests)
			started := make(chan struct{})
			application := &App{endStreams: endStreams, endRequests: endRequests, http: &http.Server{
				BaseContext: func(net.Listener) context.Context { return requests },
				Handler: endStreamsWith(streams, streamRoutes{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(started)
					if r.Method == http.MethodPut {
						_, _ = io.Copy(io.Discard, r.Body)
						return
					}
					for chunk := strings.Repeat("x", 1<<20); ; {
						if _, err := io.WriteString(w, chunk); err != nil {
							return
						}
					}
				})),
			}}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = application.http.Serve(listener) }()
			client, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			if _, err := io.WriteString(client, test.request); err != nil {
				t.Fatal(err)
			}
			<-started
			time.Sleep(200 * time.Millisecond) // fills the socket buffers

			ctx, cancel := context.WithTimeout(context.Background(), budget)
			defer cancel()
			begin := time.Now()
			err = application.Shutdown(ctx)
			if elapsed := time.Since(begin); err != nil || ctx.Err() != nil || elapsed > test.limit {
				t.Fatalf("Shutdown() = %v after %v, context %v; want nil within %v and a live context", err, elapsed, ctx.Err(), test.limit)
			}
		})
	}
}

type readerFunc func()

func (r readerFunc) Read([]byte) (int, error) { r(); return 0, io.EOF }

func TestShutdownLeavesAStuckImageDecoder(t *testing.T) {
	service, err := images.New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	begun, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	go func() {
		_ = service.Transform(context.Background(), io.Discard, process.Source{Open: func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(readerFunc(func() { close(begun); <-release })), nil
		}}, 1, 1, 85)
	}()
	<-begun
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := (&App{images: service}).Shutdown(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("Shutdown() = %v, context %v; want the decoder named and time left for the other steps", err, ctx.Err())
	}
}

type slowDeadlineWriter struct {
	http.ResponseWriter
	returned atomic.Bool
	late     chan bool
}

func (w *slowDeadlineWriter) SetWriteDeadline(time.Time) error {
	time.Sleep(20 * time.Millisecond)
	w.late <- w.returned.Load()
	return nil
}

// net/http forbids the use of a response writer after its handler has returned.
func TestStreamEndLeavesTheWriterAfterTheHandler(t *testing.T) {
	streams, end := context.WithCancel(context.Background())
	handler := endStreamsWith(streams, streamRoutes{})(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		end()
		<-r.Context().Done()
	}))
	w := &slowDeadlineWriter{ResponseWriter: httptest.NewRecorder(), late: make(chan bool, 1)}
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/stream", nil))
	w.returned.Store(true)
	if <-w.late {
		t.Fatal("the deadline was set after the handler had returned")
	}
}
