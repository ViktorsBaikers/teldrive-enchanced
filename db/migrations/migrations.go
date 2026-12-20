package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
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
	if err := refusePreMergeForkNumbering(ctx, db, strings.TrimSpace(schema)); err != nil {
		return err
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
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
	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		rendered,
		goose.WithTableName(schema+".migrations"),
	)
	if err != nil {
		return nil, fmt.Errorf("create migration provider: %w", err)
	}
	return provider, nil
}

func renderedFiles(schema string) (fs.FS, error) {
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
// leave the first without the second.
func refusePreMergeForkNumbering(ctx context.Context, db *sql.DB, schema string) error {
	var fork, upstream bool
	if err := db.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL, to_regclass($2) IS NOT NULL",
		pgx.Identifier{schema, "remote_write_receipts"}.Sanitize(),
		pgx.Identifier{schema, "upload_completion_receipts"}.Sanitize()).Scan(&fork, &upstream); err != nil {
		return fmt.Errorf("inspect migration numbering: %w", err)
	}
	if fork && !upstream {
		return fmt.Errorf("%w: schema %q has remote_write_receipts but no upload_completion_receipts; refusing to migrate, reconcile versions manually", ErrPreMergeForkNumbering, schema)
	}
	return nil
}
