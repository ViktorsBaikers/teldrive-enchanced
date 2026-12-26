package api

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/authn"
	userevents "github.com/tgdrive/teldrive/v2/internal/events"
)

type switchAuthenticator struct{ err atomic.Pointer[error] }

func (a *switchAuthenticator) AuthenticateBearer(context.Context, string) (Identity, error) {
	return a.AuthenticateAPIKey(context.Background(), "")
}

func (a *switchAuthenticator) AuthenticateAPIKey(context.Context, string) (Identity, error) {
	if err := a.err.Load(); err != nil {
		return Identity{}, *err
	}
	return Identity{UserID: 1001}, nil
}

func (a *switchAuthenticator) CheckUserEnabled(_ context.Context, userID int64) error {
	if userID != 1001 {
		return authn.ErrInvalidCredential
	}
	_, err := a.AuthenticateAPIKey(context.Background(), "")
	return err
}

// singleUseTickets accepts a ticket once, like one that runs out while its stream is open.
type singleUseTickets struct{ used atomic.Bool }

func (s *singleUseTickets) AuthenticateTicket(context.Context, string) (int64, error) {
	if s.used.Swap(true) {
		return 0, userevents.ErrInvalidTicket
	}
	return 1001, nil
}

// serveEventRows answers the event queries of an account without events, or fails them while down is set.
func serveEventRows(conn net.Conn, down *atomic.Bool) {
	defer conn.Close()
	backend := pgproto3.NewBackend(conn, conn)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	for backend.Flush() == nil {
		message, err := backend.Receive()
		if err != nil {
			return
		}
		query, ok := message.(*pgproto3.Query)
		switch {
		case !ok:
			return
		case down.Load():
			backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "53200", Message: "out of memory"})
		case strings.Contains(query.String, "cursor_exists"):
			backend.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
				{Name: []byte("cursor_exists"), DataTypeOID: 16}, {Name: []byte("oldest_id"), DataTypeOID: 20},
				{Name: []byte("newest_id"), DataTypeOID: 20}, {Name: []byte("latest_id"), DataTypeOID: 20},
				{Name: []byte("last_event_id"), DataTypeOID: 20},
			}})
			backend.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("f"), []byte("0"), []byte("0"), []byte("0"), []byte("50")}})
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		default:
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")})
		}
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	}
}

type pipeListener struct {
	conns chan net.Conn
	done  chan struct{}
}

func (l pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l pipeListener) Close() error   { close(l.done); return nil }
func (l pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

// Released rclone clients stop listening for good after ten closed streams.
func TestLegacyEventStreamEndsOnlyWithARejectedCredential(t *testing.T) {
	for _, test := range []struct{ header, lastEventID string }{{"X-Api-Key", ""}, {"Authorization", ""}, {"X-Api-Key", "10"}, {"ticket", ""}} {
		t.Run(test.header+test.lastEventID, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var down atomic.Bool
				config, err := pgxpool.ParseConfig("postgres://u@db.invalid/d?sslmode=disable&default_query_exec_mode=simple_protocol")
				if err != nil {
					t.Fatal(err)
				}
				config.ConnConfig.LookupFunc = func(context.Context, string) ([]string, error) { return []string{"127.0.0.1"}, nil }
				config.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
					client, server := net.Pipe()
					go serveEventRows(server, &down)
					return client, nil
				}
				config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
				pool, err := pgxpool.NewWithConfig(t.Context(), config)
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				service, err := userevents.NewService(pool, nil, userevents.Config{})
				if err != nil {
					t.Fatal(err)
				}
				// The service without Start reports Done at once, so its listener runs against the same fake.
				if err := service.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = service.Close(context.Background()) }()

				authenticator := &switchAuthenticator{}
				handler, err := NewServer(NewHandler(nil, nil, nil, nil, nil, 0, service), NewSecurity(authenticator, &singleUseTickets{}))
				if err != nil {
					t.Fatal(err)
				}
				listener := pipeListener{make(chan net.Conn), make(chan struct{})}
				server := &http.Server{Handler: handler, ReadTimeout: time.Hour, WriteTimeout: time.Hour}
				go func() { _ = server.Serve(listener) }()
				defer server.Close()
				transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
					client, server := net.Pipe()
					listener.conns <- server
					return client, nil
				}}
				defer transport.CloseIdleConnections()

				request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://teldrive.invalid/v1/events", nil)
				if err != nil {
					t.Fatal(err)
				}
				if test.header == "ticket" {
					request.URL.RawQuery = "ticket=credential"
				} else {
					request.Header.Set(test.header, "Bearer credential")
				}
				if test.lastEventID != "" {
					request.Header.Set("Last-Event-ID", test.lastEventID)
				}
				response, err := transport.RoundTrip(request)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if response.StatusCode != http.StatusOK {
					body, _ := io.ReadAll(response.Body)
					t.Fatalf("status = %d, body = %s", response.StatusCode, body)
				}
				var beats, resyncs atomic.Int64
				ended := make(chan time.Time, 1)
				go func() {
					for lines := bufio.NewScanner(response.Body); lines.Scan(); {
						if lines.Text() == ": keep-alive" {
							beats.Add(1)
						}
						if lines.Text() == "event: sync.required" {
							resyncs.Add(1)
						}
					}
					ended <- time.Now()
				}()
				alive := func(stage string, period time.Duration) {
					t.Helper()
					beats.Store(0)
					select {
					case <-ended:
						t.Fatalf("%s: stream closed", stage)
					case <-time.After(period):
					}
					if got, want := beats.Load(), int64(period/service.Heartbeat())-1; got < want {
						t.Fatalf("%s: %d heartbeats, want at least %d", stage, got, want)
					}
				}
				alive("valid credential", 3*time.Hour)
				if want := int64(len(test.lastEventID) / 2); resyncs.Load() != want {
					t.Fatalf("%d sync.required, want %d", resyncs.Load(), want)
				}
				unavailable := error(context.DeadlineExceeded)
				down.Store(true)
				authenticator.err.Store(&unavailable)
				alive("database down", 10*time.Minute)
				down.Store(false)
				authenticator.err.Store(nil)
				alive("database back", 10*time.Minute)

				revoked, start := error(authn.ErrInvalidCredential), time.Now()
				authenticator.err.Store(&revoked)
				if end := <-ended; end.Sub(start) > 30*time.Second {
					t.Fatalf("stream ended %s after the credential was revoked", end.Sub(start))
				}
			})
		})
	}
}
