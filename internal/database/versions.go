package database

import (
	"context"
	"fmt"

	"github.com/divyam234/riverpro/driver/riverpropgxv5"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river/rivermigrate"

	"github.com/tgdrive/teldrive/v2/db/migrations"
)

const (
	applicationLine = "teldrive"
	riverLinePrefix = "river:"
)

// KnownVersions returns the versions of every migration line that Migrate applies, ascending.
func KnownVersions() (map[string][]int64, error) {
	application, err := migrations.Versions()
	if err != nil {
		return nil, err
	}
	known := map[string][]int64{applicationLine: application}
	for _, line := range riverLines {
		migrator, err := rivermigrate.New(riverpropgxv5.New(nil), &rivermigrate.Config{Line: line})
		if err != nil {
			return nil, fmt.Errorf("read River migration line %q: %w", line, err)
		}
		var versions []int64
		for _, migration := range migrator.AllVersions() {
			versions = append(versions, int64(migration.Version))
		}
		known[riverLinePrefix+line] = versions
	}
	return known, nil
}

// AppliedVersions returns the versions of every migration line that the schema has, ascending.
func AppliedVersions(ctx context.Context, conn *pgx.Conn, schema string) (map[string][]int64, error) {
	rows, err := conn.Query(ctx, `
SELECT $1::text, version_id FROM `+pgx.Identifier{schema, "migrations"}.Sanitize()+` WHERE is_applied AND version_id > 0
UNION
SELECT $2::text || line, version FROM `+pgx.Identifier{schema, "river_migration"}.Sanitize()+`
ORDER BY 1, 2`, applicationLine, riverLinePrefix)
	if err != nil {
		return nil, fmt.Errorf("read applied migrations: %w", err)
	}
	applied := map[string][]int64{}
	var line string
	var version int64
	if _, err := pgx.ForEachRow(rows, []any{&line, &version}, func() error {
		applied[line] = append(applied[line], version)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read applied migrations: %w", err)
	}
	return applied, nil
}
