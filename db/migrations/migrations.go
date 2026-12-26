package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/pressly/goose/v3"
)

const schemaTemplateMarker = "/* TEMPLATE: schema */"

var schemaNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ErrPreMergeForkNumbering reports a schema migrated by the fork before it was
// renumbered after upstream 000015/000016; goose would skip upstream's versions.
var ErrPreMergeForkNumbering = errors.New("schema was migrated with the pre-merge fork migration numbering")

// ErrPreReleaseForkNumbering reports a schema migrated by an interim build that
// registered the fork migrations as 17-20 instead of 900017-900020.
var ErrPreReleaseForkNumbering = errors.New("schema was migrated by a pre-release build with fork migrations numbered 17-20")

// forkVersionBase separates the version ranges: versions below it are
// upstream-owned and keep upstream's numbers; fork migrations use 9000xx.
// Out-of-order mode lets a later upstream migration (below this base) apply on a
// database already at a fork version.
const forkVersionBase = 900000

// Files contains every versioned TelDrive SQL migration.
//
//go:embed *.sql
var Files embed.FS

// Up renders the configured schema into every migration and applies all pending
// versions with explicit object qualification.
func Up(ctx context.Context, db *sql.DB, schema string) error {
	provider, err := newProvider(db, schema)
	if err != nil {
		return err
	}
	var version int
	if err := db.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		return fmt.Errorf("read PostgreSQL version: %w", err)
	}
	if err := checkServerVersion(version); err != nil {
		return err
	}
	if err := refusePreMergeForkNumbering(ctx, db, strings.TrimSpace(schema)); err != nil {
		return err
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	return nil
}

// Versions returns the numbers of all embedded migrations in ascending order.
func Versions() ([]int64, error) {
	entries, err := fs.ReadDir(Files, ".")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations: %w", err)
	}
	versions := make([]int64, 0, len(entries))
	for _, entry := range entries {
		version, err := goose.NumericComponent(entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read the number of migration %s: %w", entry.Name(), err)
		}
		versions = append(versions, version)
	}
	slices.Sort(versions)
	return versions, nil
}

// checkServerVersion refuses servers without transaction_timeout. The migrations would
// succeed there, cannot be undone, and every later write would fail.
func checkServerVersion(version int) error {
	if version < 170000 {
		return fmt.Errorf("PostgreSQL 17 or later is required, the server has version %d.%d", version/10000, version%10000)
	}
	return nil
}

// Down rolls back exactly the most recently applied application migration.
// River and RiverPro migrations are managed separately and are not rolled back.
func Down(ctx context.Context, db *sql.DB, schema string) error {
	provider, err := newProvider(db, schema)
	if err != nil {
		return err
	}
	if err := refusePreMergeForkNumbering(ctx, db, strings.TrimSpace(schema)); err != nil {
		return err
	}
	if _, err := provider.Down(ctx); err != nil {
		return fmt.Errorf("roll back migration: %w", err)
	}
	return nil
}

func newProvider(db *sql.DB, schema string) (*goose.Provider, error) {
	schema = strings.TrimSpace(schema)
	rendered, err := renderedFiles(schema)
	if err != nil {
		return nil, err
	}
	return openProvider(db, schema, rendered)
}

func openProvider(db *sql.DB, schema string, files fs.FS) (*goose.Provider, error) {
	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		files,
		goose.WithTableName(schema+".migrations"),
		goose.WithAllowOutofOrder(true),
	)
	if err != nil {
		return nil, fmt.Errorf("create migration provider: %w", err)
	}
	return provider, nil
}

func renderedFiles(schema string) (fstest.MapFS, error) {
	schema = strings.TrimSpace(schema)
	if !schemaNamePattern.MatchString(schema) {
		return nil, fmt.Errorf("invalid database schema %q", schema)
	}
	prefix := pgx.Identifier{schema}.Sanitize() + "."
	result := fstest.MapFS{}
	entries, err := fs.ReadDir(Files, ".")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		data, err := Files.ReadFile(entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		result[entry.Name()] = &fstest.MapFile{
			Data: []byte(strings.ReplaceAll(string(data), schemaTemplateMarker, prefix)),
		}
	}
	return result, nil
}

// Fork table remote_write_receipts is created after upstream's
// upload_completion_receipts in the merged order, so only the old numbering can
// leave the first without the second. Fork objects with 17-20 applied but not
// 900017 come from an interim build; out-of-order mode would re-run the fork
// migrations over them instead of failing.
func refusePreMergeForkNumbering(ctx context.Context, db *sql.DB, schema string) error {
	var fork, upstream, versions bool
	table := pgx.Identifier{schema, "migrations"}.Sanitize()
	if err := db.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL, to_regclass($2) IS NOT NULL, to_regclass($3) IS NOT NULL",
		pgx.Identifier{schema, "remote_write_receipts"}.Sanitize(),
		pgx.Identifier{schema, "upload_completion_receipts"}.Sanitize(), table).Scan(&fork, &upstream, &versions); err != nil {
		return fmt.Errorf("inspect migration numbering: %w", err)
	}
	if fork && !upstream {
		return fmt.Errorf("%w: schema %q has remote_write_receipts but no upload_completion_receipts; refusing to migrate, reconcile versions manually", ErrPreMergeForkNumbering, schema)
	}
	if !fork || !versions {
		return nil
	}
	var interim bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+table+" WHERE is_applied AND version_id BETWEEN 17 AND 20) AND NOT EXISTS (SELECT 1 FROM "+table+" WHERE is_applied AND version_id = $1)",
		forkVersionBase+17).Scan(&interim); err != nil {
		return fmt.Errorf("inspect migration numbering: %w", err)
	}
	if interim {
		return fmt.Errorf("%w: schema %q was migrated by a pre-release build of the fork; refusing to migrate, restore a backup taken before that build or reconcile versions manually", ErrPreReleaseForkNumbering, schema)
	}
	return nil
}
