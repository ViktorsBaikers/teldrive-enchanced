//go:build integration

package migrations_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/db/migrations"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestRecentFilesIndexSupportsDriveWideRecentQuery(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()

	if _, err := db.Pool.Exec(ctx, "DROP INDEX files_recent_updated_idx"); err != nil {
		t.Fatal(err)
	}
	migration, err := migrations.Files.ReadFile("000017_files_recent_updated_idx.sql")
	if err != nil {
		t.Fatal(err)
	}
	up := strings.Split(strings.Split(string(migration), "-- +goose Up")[1], "-- +goose Down")[0]
	if _, err := db.Pool.Exec(ctx, strings.ReplaceAll(up, "/* TEMPLATE: schema */", "")); err != nil {
		t.Fatal(err)
	}

	var definition string
	if err := db.Pool.QueryRow(ctx, `
SELECT indexdef FROM pg_indexes WHERE indexname = 'files_recent_updated_idx'`).
		Scan(&definition); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"(user_id, status, kind, updated_at DESC, id)",
		"WHERE (status = 'active'::file_status)",
	} {
		if !strings.Contains(definition, want) {
			t.Fatalf("recent files index definition = %q, missing %q", definition, want)
		}
	}

	if _, err := db.Pool.Exec(ctx, "INSERT INTO users(user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	for first := 1; first < 20000; first += 500 { // a transaction may write 512 events in five seconds
		if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (user_id, name, kind, mime_type, size, status, mod_time, updated_at)
SELECT 1001, 'recent-' || g, 'file', 'text/plain', 1, 'active', now(),
       now() - make_interval(mins => g)
FROM generate_series($1::int, $1::int + 499) AS g`, first); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Pool.Exec(ctx, "ANALYZE files"); err != nil {
		t.Fatal(err)
	}

	assertRecentQueryUsesIndex(t, db.Pool)

	// The fork replaces the index of 000017 with one that serves the same listing.
	migration, err = migrations.Files.ReadFile("900032_recent_files_index.sql")
	if err != nil {
		t.Fatal(err)
	}
	up = strings.Split(strings.Split(string(migration), "-- +goose Up")[1], "-- +goose Down")[0]
	if _, err := db.Pool.Exec(ctx, strings.ReplaceAll(up, "/* TEMPLATE: schema */", "")); err != nil {
		t.Fatal(err)
	}
	assertRecentQueryUsesIndex(t, db.Pool)
}

func assertRecentQueryUsesIndex(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	var plan strings.Builder
	rows, err := pool.Query(context.Background(), `
EXPLAIN SELECT id FROM files
WHERE user_id = 1001 AND status = 'active' AND kind = 'file'
  AND updated_at >= now() - interval '30 days'
ORDER BY updated_at DESC, id DESC
LIMIT 100`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan.String(), "files_recent_updated_idx") {
		t.Fatalf("recent files query did not use files_recent_updated_idx:\n%s", plan.String())
	}
}
