//go:build integration

package api

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestDBUnavailableClassificationPostgres(t *testing.T) {
	db := testpostgres.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	pid := conn.PgConn().PID()
	killed := make(chan error, 1)
	go func() {
		for {
			var terminated bool
			err := db.Pool.QueryRow(ctx, "SELECT COALESCE((SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = $1 AND wait_event = 'PgSleep'), false)", pid).Scan(&terminated)
			if err != nil || terminated {
				killed <- err
				return
			}
		}
	}()
	_, terminated := conn.Exec(ctx, "SELECT pg_sleep(20)")
	if err := <-killed; err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if !errors.As(terminated, &pgErr) || pgErr.Code != "57P01" {
		t.Fatalf("terminated error = %v, want SQLSTATE 57P01", terminated)
	}
	assertDatabaseLog(t, terminated, "database_connection_lost", "57P01")

	for _, tc := range []struct {
		name, sqlstate string
		change         func(*pgx.ConnConfig)
	}{
		{"wrong_password", "28P01", func(config *pgx.ConnConfig) { config.Password = "planted_password" }},
		{"missing_database", "3D000", func(config *pgx.ConnConfig) { config.Database = "planted_db" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, err := pgx.ParseConfig(db.URL)
			if err != nil {
				t.Fatal(err)
			}
			tc.change(config)
			_, refused := pgx.ConnectConfig(ctx, config)
			var connectErr *pgconn.ConnectError
			if !errors.As(refused, &connectErr) {
				t.Fatalf("refused error = %v, want a ConnectError", refused)
			}
			assertDatabaseLog(t, refused, "database_connect_failed", tc.sqlstate, config.User, config.Password, config.Database, config.Host)
		})
	}
}
