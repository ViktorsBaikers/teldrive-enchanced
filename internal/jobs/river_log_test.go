package jobs

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

type logBuffer struct {
	mu  sync.Mutex
	log bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.log.Write(p)
}

// lines returns the lines that debug adds, and the others.
func (b *logBuffer) lines() (debug, visible string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for line := range strings.Lines(b.log.String()) {
		if strings.Contains(line, "level=DEBUG") {
			debug += line
		} else {
			visible += line
		}
	}
	return debug, visible
}

func captureLog(t *testing.T, level slog.Level) *logBuffer {
	log := &logBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: level})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return log
}

// dyingDatabase is a PostgreSQL server that answers the two queries a River client starts with, a ping
// and the version, and is gone then.
func dyingDatabase(t *testing.T) (port int) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		server := pgproto3.NewBackend(conn, conn)
		if _, err := server.ReceiveStartupMessage(); err != nil {
			return
		}
		server.Send(&pgproto3.AuthenticationOk{})
		server.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
		server.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
		for range 2 {
			server.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if server.Flush() != nil {
				return
			}
			if _, err := server.Receive(); err != nil {
				return
			}
			server.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
				{Name: []byte("product"), DataTypeOID: pgtype.TextOID},
				{Name: []byte("version_num"), DataTypeOID: pgtype.Int4OID},
				{Name: []byte("yb_listen_notify_enabled"), DataTypeOID: pgtype.BoolOID},
			}})
			server.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("PostgreSQL"), []byte("180000"), []byte("f")}})
			server.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		}
		_ = listener.Close()
		server.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		_ = server.Flush()
	}()
	return listener.Addr().(*net.TCPAddr).Port
}

// River itself runs here.
func TestRiverLogsAnOutageWithoutHostAndUser(t *testing.T) {
	for _, level := range []slog.Level{slog.LevelInfo, slog.LevelDebug} {
		t.Run(level.String(), func(t *testing.T) {
			log := captureLog(t, level)
			pool, err := pgxpool.New(t.Context(), fmt.Sprintf("host=127.0.0.1 port=%d user=owner dbname=drive sslmode=disable default_query_exec_mode=simple_protocol", dyingDatabase(t)))
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			storage := struct{ telegramstore.Storage }{}
			runtime, err := NewRuntime(pool, storage, lifecycle.NewService(pool, storage))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := runtime.client.Start(ctx); err == nil {
				t.Fatal("River started without a database")
			}
			debug, visible := log.lines()
			if !strings.Contains(visible, "error_kind=database_connect_failed") {
				t.Errorf("log does not name the outage:\n%s", visible)
			}
			for _, secret := range []string{"owner", "drive", "127.0.0.1"} {
				if strings.Contains(visible, secret) {
					t.Errorf("log names %q above debug:\n%s", secret, visible)
				}
			}
			if strings.Contains(debug, "user=owner") != (level == slog.LevelDebug) {
				t.Errorf("full text at debug, with level %s:\n%s", level, debug)
			}
		})
	}
}

func TestRiverLogReducesItsErrors(t *testing.T) {
	refused := fmt.Errorf("renew: %w", &pgconn.PgError{Severity: "FATAL", Code: "57P01", Message: `closed for user "owner"`})
	for name, test := range map[string]struct {
		attr slog.Attr
		want string
	}{
		"error":              {slog.Any("err", refused), "error_kind=database_connection_lost error_types=\"*fmt.wrapError > *pgconn.PgError\" sqlstate=57P01"},
		"text of an error":   {slog.String("error", refused.Error()), "error_kind=database_connection_lost sqlstate=57P01"},
		"text of a timeout":  {slog.String("err", `user "owner": context deadline exceeded`), "error_kind=deadline_exceeded"},
		"text of a panic":    {slog.String("panic_val", `user "owner"`), "error_kind=upstream"},
		"error, unusual key": {slog.Any("cause", refused), "sqlstate=57P01"},
	} {
		t.Run(name, func(t *testing.T) {
			var log bytes.Buffer
			slog.New(riverLog{slog.NewTextHandler(&log, nil)}).With("client_id", "one").Error("Producer: Error fetching jobs", test.attr, "queue", "cleanup")
			if got := log.String(); !strings.Contains(got, test.want) || !strings.Contains(got, "client_id=one") || !strings.Contains(got, "queue=cleanup") || strings.Contains(got, "owner") {
				t.Errorf("log = %s", got)
			}
		})
	}
}

func TestFailedJobMakesOneLineThatNamesTheJob(t *testing.T) {
	ctx := context.Background()
	job := &rivertype.JobRow{ID: 4711, Kind: PurgeSweepKind, Queue: SweepQueue, Attempt: 1, MaxAttempts: 3}
	final := *job
	final.Attempt = 3
	failure := fmt.Errorf("purge: %w", &pgconn.PgError{Code: "28P01", Message: `password authentication failed for user "owner"`})
	for name, test := range map[string]struct {
		fail func(jobFailures, *slog.Logger)
		want []string
	}{
		"will be retried": {
			func(h jobFailures, river *slog.Logger) {
				river.Info("JobExecutor: Job errored; retrying", "error", failure.Error(), "job_id", job.ID, "job_kind", job.Kind)
				h.HandleError(ctx, job, failure)
			},
			[]string{"level=WARN", "msg=job.failed", "attempt=1", "sqlstate=28P01"},
		},
		"last attempt": {
			func(h jobFailures, river *slog.Logger) {
				river.Info("JobExecutor: Job errored", "error", failure.Error(), "job_id", job.ID, "job_kind", job.Kind)
				h.HandleError(ctx, &final, failure)
			},
			[]string{"level=ERROR", "msg=job.failed", "attempt=3", "sqlstate=28P01"},
		},
		"panic": {
			func(h jobFailures, river *slog.Logger) {
				river.Error("JobExecutor: panic recovery; possible bug with Worker", "job_id", job.ID, "kind", job.Kind, "panic_val", "owner")
				river.Info("JobExecutor: Job panicked", "error", "owner", "job_id", job.ID, "job_kind", job.Kind)
				h.HandlePanic(ctx, job, "owner", "trace")
			},
			[]string{"level=ERROR", "msg=job.panicked", "attempt=1", "error_types=string"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			log := captureLog(t, slog.LevelDebug)
			test.fail(jobFailures{slog.Default()}, slog.New(riverLog{slog.Default().Handler()}))
			debug, visible := log.lines()
			for _, want := range append(test.want, "job_id=4711", "job_kind="+PurgeSweepKind, "queue="+SweepQueue, "max_attempts=3") {
				if !strings.Contains(visible, want) {
					t.Errorf("log lacks %s: %s", want, visible)
				}
			}
			if strings.Count(visible, "\n") != 1 || strings.Contains(visible, "owner") {
				t.Errorf("log above debug = %s", visible)
			}
			if !strings.Contains(debug, "owner") {
				t.Errorf("debug lacks the full text: %s", debug)
			}
		})
	}
}
