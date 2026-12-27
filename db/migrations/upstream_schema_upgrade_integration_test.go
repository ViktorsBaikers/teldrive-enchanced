//go:build integration

package migrations_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/tgdrive/teldrive/v2/db/migrations"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

// upstreamSchema applies only upstream's migrations (through upTo) to a fresh schema.
func upstreamSchema(t *testing.T, ctx context.Context, sqlDB *sql.DB, schema string, upTo int64) {
	t.Helper()
	if _, err := sqlDB.ExecContext(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	if _, err := schemaProvider(t, sqlDB, schema, int(upTo)).UpTo(ctx, upTo); err != nil {
		t.Fatal(err)
	}
}

// schemaProvider renders embedded migrations through version last for schema.
func schemaProvider(t *testing.T, sqlDB *sql.DB, schema string, last int) *goose.Provider {
	t.Helper()
	files := fstest.MapFS{}
	entries, err := fs.ReadDir(migrations.Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".sql") || entry.Name() >= fmt.Sprintf("%06d", last+1) {
			continue
		}
		b, err := migrations.Files.ReadFile(entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		files[entry.Name()] = &fstest.MapFile{Data: []byte(strings.ReplaceAll(string(b), "/* TEMPLATE: schema */", pgx.Identifier{schema}.Sanitize()+"."))}
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, files, goose.WithTableName(schema+".migrations"))
	if err != nil {
		t.Fatal(err)
	}
	return provider
}

func appliedVersion(t *testing.T, ctx context.Context, sqlDB *sql.DB, schema string) int64 {
	t.Helper()
	var version int64
	if err := sqlDB.QueryRowContext(ctx, "SELECT max(version_id) FROM "+pgx.Identifier{schema, "migrations"}.Sanitize()+" WHERE is_applied").Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}

func TestUpstreamSchema16UpgradesToForkHead(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	sqlDB := stdlib.OpenDBFromPool(db.Pool)
	defer sqlDB.Close()
	const schema = "upstream16"
	upstreamSchema(t, ctx, sqlDB, schema, 16)
	if v := appliedVersion(t, ctx, sqlDB, schema); v != 16 {
		t.Fatalf("upstream version = %d, want 16", v)
	}
	if _, err := sqlDB.ExecContext(ctx, `
INSERT INTO upstream16.users(user_id) VALUES (1001);
INSERT INTO upstream16.files(id,user_id,name,kind,size,encryption,status,mod_time) VALUES
 ('00000000-0000-0000-0000-0000000000f1',1001,'published','file',4,false,'active',now()),
 ('00000000-0000-0000-0000-0000000000d1',1001,'folder','folder',0,false,'active',now());
INSERT INTO upstream16.upload_completion_receipts(upload_id,file_id,parent_id,part_size,expires_at) VALUES
 ('00000000-0000-0000-0000-0000000000c1','00000000-0000-0000-0000-0000000000f1',NULL,4,'2099-01-01Z');
INSERT INTO upstream16.upload_sessions(id,user_id,parent_id,name,expected_size,mod_time,part_size,state,expires_at) VALUES
 ('00000000-0000-0000-0000-0000000000a1',1001,NULL,'rootless',4,now(),4,'open',now()+interval '1 day'),
 ('00000000-0000-0000-0000-0000000000a2',1001,'00000000-0000-0000-0000-0000000000d1','placed',4,now(),4,'open',now()+interval '1 day');
`); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(ctx, sqlDB, schema); err != nil {
		t.Fatal(err)
	}
	if v := appliedVersion(t, ctx, sqlDB, schema); v != 900034 {
		t.Fatalf("upgraded version = %d, want 900034", v)
	}
	var receipts int
	if err := sqlDB.QueryRowContext(ctx, `SELECT count(*) FROM upstream16.upload_completion_receipts
WHERE upload_id='00000000-0000-0000-0000-0000000000c1' AND file_id='00000000-0000-0000-0000-0000000000f1'
  AND parent_id IS NULL AND part_size=4 AND expires_at='2099-01-01Z'`).Scan(&receipts); err != nil || receipts != 1 {
		t.Fatalf("completion receipt after upgrade: %d %v", receipts, err)
	}
	var rootless, placed sql.NullString
	if err := sqlDB.QueryRowContext(ctx, `SELECT
 (SELECT terminal_failure_code FROM upstream16.upload_sessions WHERE id='00000000-0000-0000-0000-0000000000a1'),
 (SELECT terminal_failure_code FROM upstream16.upload_sessions WHERE id='00000000-0000-0000-0000-0000000000a2')`).Scan(&rootless, &placed); err != nil {
		t.Fatal(err)
	}
	if rootless.String != "upload_destination_unknown" || placed.Valid {
		t.Fatalf("terminal codes rootless=%v placed=%v", rootless, placed)
	}
	// Expired upload attempts without sessions: only the receipt distinguishes
	// the completed upload from an abandoned one, and only the stored attempt is bound.
	if _, err := sqlDB.ExecContext(ctx, `
INSERT INTO upstream16.remote_write_receipts(id,row_kind,user_id,channel_id,message_id,origin_kind,upload_id,part_no,lease_token,state,lease_expires_at) VALUES
 ('00000000-0000-0000-0000-0000000000e1','message_attempt',1001,9001,101,'upload','00000000-0000-0000-0000-0000000000c1',1,'00000000-0000-0000-0000-0000000000b1','bound',now()-interval '1 day'),
 ('00000000-0000-0000-0000-0000000000e2','message_attempt',1001,9001,102,'upload','00000000-0000-0000-0000-0000000000c2',1,'00000000-0000-0000-0000-0000000000b2','observed',now()-interval '1 day'),
 ('00000000-0000-0000-0000-0000000000e3','message_attempt',1001,9001,103,'upload','00000000-0000-0000-0000-0000000000c1',1,'00000000-0000-0000-0000-0000000000b3','observed',now()-interval '1 day');
`); err != nil {
		t.Fatal(err)
	}
	var completed, abandoned, superseded bool
	if err := sqlDB.QueryRowContext(ctx, `SELECT
 (SELECT origin_eligible FROM upstream16.lifecycle_receipt_status WHERE id='00000000-0000-0000-0000-0000000000e1'),
 (SELECT origin_eligible FROM upstream16.lifecycle_receipt_status WHERE id='00000000-0000-0000-0000-0000000000e2'),
 (SELECT origin_eligible FROM upstream16.lifecycle_receipt_status WHERE id='00000000-0000-0000-0000-0000000000e3')`).Scan(&completed, &abandoned, &superseded); err != nil {
		t.Fatal(err)
	}
	if completed || !abandoned || !superseded {
		t.Fatalf("origin_eligible completed=%v abandoned=%v superseded=%v, want false/true/true", completed, abandoned, superseded)
	}
}

// An original server of any version from 2.0.12 (000014) on may have made the database.
func TestEveryUpstreamSchemaReachesTheForkHead(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	sqlDB := stdlib.OpenDBFromPool(db.Pool)
	defer sqlDB.Close()
	var want string
	for _, last := range []int64{14, 16, 17, 18} {
		schema := fmt.Sprintf("from%d", last)
		upstreamSchema(t, ctx, sqlDB, schema, last)
		for range 2 {
			if err := migrations.Up(ctx, sqlDB, schema); err != nil {
				t.Fatalf("from %d: %v", last, err)
			}
		}
		var got string
		if err := sqlDB.QueryRowContext(ctx, `SELECT
 (SELECT string_agg(version_id::text, ',' ORDER BY version_id) FROM `+schema+`.migrations WHERE is_applied) || E'\n' ||
 (SELECT string_agg(replace(indexdef, $1 || '.', ''), E'\n' ORDER BY indexname) FROM pg_indexes WHERE schemaname = $1)`, schema).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got, "files_recent_updated_idx") || strings.Contains(got, "file_parts_channel_idx") {
			t.Fatalf("from %d: indexes\n%s", last, got)
		}
		if want == "" {
			want = got
		}
		if got != want {
			t.Fatalf("from %d:\n%s\nwant\n%s", last, got, want)
		}
	}
}

func TestUpRefusesPreMergeForkNumbering(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	sqlDB := stdlib.OpenDBFromPool(db.Pool)
	defer sqlDB.Close()
	const schema = "oldfork"
	// Old fork numbering registered its lifecycle/ordered-event migrations as 15/16,
	// so upstream's 15/16 objects are absent while fork objects exist.
	upstreamSchema(t, ctx, sqlDB, schema, 14)
	if _, err := sqlDB.ExecContext(ctx, `
CREATE TABLE oldfork.remote_write_receipts (id UUID PRIMARY KEY);
INSERT INTO oldfork.migrations(version_id,is_applied) VALUES (15,true),(16,true);
`); err != nil {
		t.Fatal(err)
	}
	err := migrations.Up(ctx, sqlDB, schema)
	if !errors.Is(err, migrations.ErrPreMergeForkNumbering) {
		t.Fatalf("Up on pre-merge fork numbering = %v", err)
	}
	if v := appliedVersion(t, ctx, sqlDB, schema); v != 16 {
		t.Fatalf("refused Up changed version to %d", v)
	}
	var receipts bool
	if err := sqlDB.QueryRowContext(ctx, "SELECT to_regclass('oldfork.upload_completion_receipts') IS NOT NULL").Scan(&receipts); err != nil || receipts {
		t.Fatalf("refused Up applied upstream objects: %v %v", receipts, err)
	}
}

func TestUpRefusesPreReleaseForkNumbering(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	sqlDB := stdlib.OpenDBFromPool(db.Pool)
	defer sqlDB.Close()
	const schema = "interim"
	// An interim build registered the fork migrations as 17-20 after upstream 16.
	upstreamSchema(t, ctx, sqlDB, schema, 16)
	if _, err := sqlDB.ExecContext(ctx, `
CREATE TABLE interim.remote_write_receipts (id UUID PRIMARY KEY);
INSERT INTO interim.migrations(version_id,is_applied) VALUES (17,true),(18,true),(19,true),(20,true);
`); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(ctx, sqlDB, schema); !errors.Is(err, migrations.ErrPreReleaseForkNumbering) {
		t.Fatalf("Up on pre-release fork numbering = %v", err)
	}
	if err := migrations.Down(ctx, sqlDB, schema); !errors.Is(err, migrations.ErrPreReleaseForkNumbering) {
		t.Fatalf("Down on pre-release fork numbering = %v", err)
	}
	var rows int
	if err := sqlDB.QueryRowContext(ctx, "SELECT count(*) FROM interim.migrations WHERE version_id >= 17").Scan(&rows); err != nil || rows != 4 {
		t.Fatalf("refused migration changed versions: %d %v", rows, err)
	}
}

// A future upstream migration numbered below the fork range must still apply on a
// database already at the fork head, and roll back first.
func TestFutureUpstreamMigrationAppliesAfterForkHead(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	sqlDB := stdlib.OpenDBFromPool(db.Pool)
	defer sqlDB.Close()
	const schema = "outoforder"
	if _, err := sqlDB.ExecContext(ctx, "CREATE SCHEMA outoforder"); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(ctx, sqlDB, schema); err != nil {
		t.Fatal(err)
	}
	provider, err := migrations.ProviderWith(sqlDB, schema, fstest.MapFS{"000019_future_upstream.sql": {Data: []byte(`-- +goose Up
CREATE TABLE /* TEMPLATE: schema */future_upstream (id int);
-- +goose Down
DROP TABLE /* TEMPLATE: schema */future_upstream;
`)}})
	if err != nil {
		t.Fatal(err)
	}
	results, err := provider.Up(ctx)
	if err != nil || len(results) != 1 || results[0].Source.Version != 19 {
		t.Fatalf("Up with future upstream migration = %v %v", results, err)
	}
	if current, err := provider.GetDBVersion(ctx); err != nil || current != 900034 {
		t.Fatalf("current version = %d %v, want max 900034", current, err)
	}
	var order string
	if err := sqlDB.QueryRowContext(ctx, `SELECT string_agg(version_id::text, ',' ORDER BY id DESC)
FROM (SELECT * FROM outoforder.migrations ORDER BY id DESC LIMIT 21) m`).Scan(&order); err != nil || order != "19,900034,900033,900032,900031,900030,900029,900028,900027,900026,900025,900024,900023,900022,900021,900020,900019,900018,900017,18,17" {
		t.Fatalf("applied order = %q %v", order, err)
	}
	var created bool
	if err := sqlDB.QueryRowContext(ctx, "SELECT to_regclass('outoforder.future_upstream') IS NOT NULL").Scan(&created); err != nil || !created {
		t.Fatalf("future upstream table: %v %v", created, err)
	}
	if res, err := provider.Down(ctx); err != nil || res.Source.Version != 19 {
		t.Fatalf("Down = %v %v, want version 19", res, err)
	}
	if err := sqlDB.QueryRowContext(ctx, "SELECT to_regclass('outoforder.future_upstream') IS NOT NULL").Scan(&created); err != nil || created {
		t.Fatalf("Down left future upstream table: %v %v", created, err)
	}
	for version := int64(900034); version > 900020; version-- {
		if res, err := provider.Down(ctx); err != nil || res.Source.Version != version {
			t.Fatalf("Down = %v %v, want version %d", res, err, version)
		}
	}
	if _, err := provider.Down(ctx); err == nil || !strings.Contains(err.Error(), "900020_rollup_and_cleanup_indexes is forward-only") {
		t.Fatalf("next Down = %v, want 900020 forward-only refusal", err)
	}
	if err := migrations.Up(ctx, sqlDB, schema); err != nil {
		t.Fatalf("production Up after future rollback = %v", err)
	}
}

// legacyRows digests the version-16 catalog rows that a 900017 Down/re-up must keep.
func legacyRows(t *testing.T, ctx context.Context, sqlDB *sql.DB, schema string) string {
	t.Helper()
	var digest string
	q := `SELECT concat_ws('|',
 (SELECT string_agg(to_jsonb(r)::text, ',' ORDER BY r.user_id) FROM %[1]s.users r),
 (SELECT string_agg(to_jsonb(r)::text, ',' ORDER BY r.id) FROM %[1]s.files r),
 (SELECT string_agg((to_jsonb(r)-'terminal_failure_code')::text, ',' ORDER BY r.id) FROM %[1]s.upload_sessions r),
 (SELECT string_agg(to_jsonb(r)::text, ',' ORDER BY r.upload_id) FROM %[1]s.upload_completion_receipts r))`
	if err := sqlDB.QueryRowContext(ctx, fmt.Sprintf(q, pgx.Identifier{schema}.Sanitize())).Scan(&digest); err != nil {
		t.Fatal(err)
	}
	return digest
}

func TestLifecycleDownGuardAtFirstForkMigration(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	sqlDB := stdlib.OpenDBFromPool(db.Pool)
	defer sqlDB.Close()
	for _, tc := range []struct {
		schema   string
		evidence bool
	}{{"down17_evidence", true}, {"down17_empty", false}} {
		t.Run(tc.schema, func(t *testing.T) {
			s := pgx.Identifier{tc.schema}.Sanitize()
			upstreamSchema(t, ctx, sqlDB, tc.schema, 16)
			if _, err := sqlDB.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO %[1]s.users(user_id) VALUES (1001);
INSERT INTO %[1]s.files(id,user_id,name,kind,size,encryption,status,mod_time) VALUES
 ('00000000-0000-0000-0000-0000000000f1',1001,'published','file',4,false,'active','2026-01-01Z'),
 ('00000000-0000-0000-0000-0000000000d1',1001,'folder','folder',0,false,'active','2026-01-01Z');
INSERT INTO %[1]s.upload_completion_receipts(upload_id,file_id,parent_id,part_size,expires_at) VALUES
 ('00000000-0000-0000-0000-0000000000c1','00000000-0000-0000-0000-0000000000f1',NULL,4,'2099-01-01Z');
INSERT INTO %[1]s.upload_sessions(id,user_id,parent_id,name,expected_size,mod_time,part_size,state,expires_at) VALUES
 ('00000000-0000-0000-0000-0000000000a2',1001,'00000000-0000-0000-0000-0000000000d1','placed',4,'2026-01-01Z',4,'open','2099-01-01Z');
`, s)); err != nil {
				t.Fatal(err)
			}
			legacy := legacyRows(t, ctx, sqlDB, tc.schema)
			provider := schemaProvider(t, sqlDB, tc.schema, 900017)
			if _, err := provider.UpTo(ctx, 900017); err != nil {
				t.Fatal(err)
			}
			if tc.evidence {
				if _, err := sqlDB.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s.remote_write_receipts(id,row_kind,user_id,channel_id,message_id,origin_kind,upload_id,part_no,lease_token,state,lease_expires_at)
VALUES ('00000000-0000-0000-0000-0000000000e1','message_attempt',1001,9001,101,'upload','00000000-0000-0000-0000-0000000000a2',1,'00000000-0000-0000-0000-0000000000b1','observed','2026-01-01Z')`, s)); err != nil {
					t.Fatal(err)
				}
			}
			_, err := provider.Down(ctx)
			if tc.evidence {
				if err == nil || !strings.Contains(err.Error(), "lifecycle evidence requires forward recovery") {
					t.Fatalf("Down with lifecycle evidence = %v", err)
				}
				var receipts int
				if err := sqlDB.QueryRowContext(ctx, "SELECT count(*) FROM "+s+".remote_write_receipts").Scan(&receipts); err != nil || receipts != 1 {
					t.Fatalf("refused Down changed evidence: %d %v", receipts, err)
				}
				if v := appliedVersion(t, ctx, sqlDB, tc.schema); v != 900017 {
					t.Fatalf("refused Down changed version to %d", v)
				}
				if got := legacyRows(t, ctx, sqlDB, tc.schema); got != legacy {
					t.Fatal("refused Down changed legacy rows")
				}
				return
			}
			if err != nil {
				t.Fatalf("empty-evidence Down = %v", err)
			}
			if v := appliedVersion(t, ctx, sqlDB, tc.schema); v != 18 {
				t.Fatalf("empty-evidence Down reached %d, want 18", v)
			}
			var fork bool
			if err := sqlDB.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", tc.schema+".remote_write_receipts").Scan(&fork); err != nil || fork {
				t.Fatalf("Down left 900017 objects: %v %v", fork, err)
			}
			if got := legacyRows(t, ctx, sqlDB, tc.schema); got != legacy {
				t.Fatal("empty-evidence Down changed legacy rows")
			}
			if _, err := provider.UpTo(ctx, 900017); err != nil {
				t.Fatal(err)
			}
			if v := appliedVersion(t, ctx, sqlDB, tc.schema); v != 900017 {
				t.Fatalf("re-up reached %d, want 900017", v)
			}
			if got := legacyRows(t, ctx, sqlDB, tc.schema); got != legacy {
				t.Fatal("Down/re-up changed legacy rows")
			}
		})
	}
}
