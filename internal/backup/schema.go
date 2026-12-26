package backup

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// expectedSchema lists the tables and columns that all migrations of this version make, one table a
// line. A migration that changes them has to change this file; the integration test prints it.
//
//go:embed schema.txt
var expectedSchema string

// ErrSchema says that a database is not what the migrations make, so its copy could not be restored.
var ErrSchema = errors.New("the tables of the database are not those of this TelDrive version")

// copiedOnly names the rows that are left out of a copy.
//
// Jobs that wait or run would start by themselves in a restored database, with orders from the time
// of the copy: a purge would delete messages in Telegram that are in use again. The sweeps find real
// work anew. The other tables describe processes that run now, and mean nothing in another database.
var copiedOnly = map[string]string{
	"river_job":          "state IN ('cancelled', 'completed', 'discarded')",
	"river_leader":       "false",
	"river_notification": "false",
	"river_producer":     "false",
}

func parseSchema(text string) []Table {
	var tables []Table
	for line := range strings.Lines(text) {
		if fields := strings.Fields(line); len(fields) > 1 {
			tables = append(tables, Table{Name: fields[0], Columns: fields[1:], Only: copiedOnly[fields[0]]})
		}
	}
	return tables
}

func formatSchema(tables []Table) string {
	var text strings.Builder
	for _, table := range tables {
		fmt.Fprintln(&text, table.Name, strings.Join(table.Columns, " "))
	}
	return text.String()
}

// checkSchema accepts more tables than expected, but neither a missing one nor other columns. It
// returns the names of the additional tables.
func checkSchema(tables, expected []Table) ([]string, error) {
	columns := make(map[string][]string, len(tables))
	for _, table := range tables {
		columns[table.Name] = slices.Sorted(slices.Values(table.Columns))
	}
	for _, table := range expected {
		found, ok := columns[table.Name]
		if !ok {
			return nil, fmt.Errorf("%w: table %s is missing", ErrSchema, table.Name)
		}
		if !slices.Equal(found, slices.Sorted(slices.Values(table.Columns))) {
			return nil, fmt.Errorf("%w: table %s has other columns", ErrSchema, table.Name)
		}
		delete(columns, table.Name)
	}
	return slices.Sorted(maps.Keys(columns)), nil
}

func readSchema(ctx context.Context, tx pgx.Tx, schema string) ([]Table, error) {
	rows, err := tx.Query(ctx, `
SELECT c.relname::text, array_agg(a.attname::text ORDER BY a.attnum)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND NOT c.relispartition
GROUP BY c.relname ORDER BY c.relname COLLATE "C"`, schema)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	tables, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Table, error) {
		var table Table
		err := row.Scan(&table.Name, &table.Columns)
		table.Only = copiedOnly[table.Name]
		return table, err
	})
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	return tables, nil
}

func readSequences(ctx context.Context, tx pgx.Tx, schema string) ([]Sequence, error) {
	rows, err := tx.Query(ctx, `
SELECT c.relname::text FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind = 'S' ORDER BY c.relname COLLATE "C"`, schema)
	if err != nil {
		return nil, fmt.Errorf("list sequences: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list sequences: %w", err)
	}
	sequences := make([]Sequence, len(names))
	for i, name := range names {
		sequences[i].Name = name
		if err := tx.QueryRow(ctx, "SELECT last_value, is_called FROM "+pgx.Identifier{schema, name}.Sanitize()).
			Scan(&sequences[i].LastValue, &sequences[i].IsCalled); err != nil {
			return nil, fmt.Errorf("read sequence %s: %w", name, err)
		}
	}
	return sequences, nil
}

func (t Table) columnList() string {
	quoted := make([]string, len(t.Columns))
	for i, column := range t.Columns {
		quoted[i] = pgx.Identifier{column}.Sanitize()
	}
	return strings.Join(quoted, ", ")
}
