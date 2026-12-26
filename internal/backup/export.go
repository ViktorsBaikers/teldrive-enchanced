package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"filippo.io/age"
	"github.com/jackc/pgx/v5"

	"github.com/tgdrive/teldrive/v2/internal/database"
)

// ErrMigrations says that a database and this TelDrive do not have the same migrations.
var ErrMigrations = errors.New("the migrations of the database are not those of this TelDrive version")

// copySettings make the text of a value the same on every server, and nothing a copy needs time for
// may end it. With row_security off a policy fails instead of hiding rows.
const copySettings = `
SET LOCAL search_path = pg_catalog;
SET LOCAL client_encoding = 'UTF8';
SET LOCAL datestyle = 'ISO, YMD';
SET LOCAL intervalstyle = 'postgres';
SET LOCAL timezone = 'UTC';
SET LOCAL bytea_output = 'hex';
SET LOCAL extra_float_digits = 3;
SET LOCAL row_security = off;
SET LOCAL lock_timeout = '1min';
SET LOCAL statement_timeout = 0;
SET LOCAL transaction_timeout = 0;
SET LOCAL idle_in_transaction_session_timeout = 0`

// export writes all tables of the schema as they are at one moment. TelDrive goes on working.
func export(ctx context.Context, conn *pgx.Conn, schema, version string, keys Keys, recipient age.Recipient, dst io.Writer) (manifest Manifest, err error) {
	known, err := database.KnownVersions()
	if err != nil {
		return Manifest{}, err
	}
	applied, err := database.AppliedVersions(ctx, conn, schema)
	if err != nil {
		return Manifest{}, err
	}
	if err := sameVersions(applied, known); err != nil {
		return Manifest{}, err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Manifest{}, fmt.Errorf("begin the copy: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, copySettings, pgx.QueryExecModeSimpleProtocol); err != nil {
		return Manifest{}, fmt.Errorf("prepare the copy: %w", err)
	}
	tables, err := readSchema(ctx, tx, schema)
	if err != nil {
		return Manifest{}, err
	}
	if _, err := checkSchema(tables, parseSchema(expectedSchema)); err != nil {
		return Manifest{}, err
	}
	// The snapshot does not protect against a table that is emptied or changed as a whole.
	for _, table := range tables {
		if _, err := tx.Exec(ctx, "LOCK TABLE "+pgx.Identifier{schema, table.Name}.Sanitize()+" IN ACCESS SHARE MODE"); err != nil {
			return Manifest{}, fmt.Errorf("lock table %s: %w", table.Name, err)
		}
	}
	header := Header{Format: formatVersion, CreatedAt: time.Now().UTC(), Version: version, Schema: schema, Migrations: applied, Tables: tables}
	if err := tx.QueryRow(ctx, "SELECT current_setting('server_version')").Scan(&header.PostgreSQL); err != nil {
		return Manifest{}, fmt.Errorf("read PostgreSQL version: %w", err)
	}
	container, err := newContainerWriter(dst, recipient, header, keys)
	if err != nil {
		return Manifest{}, err
	}
	for _, table := range tables {
		if err := container.table(table.Name, func(dst io.Writer) (int64, error) {
			return copyOut(ctx, tx, schema, table, dst)
		}); err != nil {
			return Manifest{}, err
		}
	}
	// Read after the rows: a sequence may be ahead of them, never behind.
	sequences, err := readSequences(ctx, tx, schema)
	if err != nil {
		return Manifest{}, err
	}
	return container.close(sequences)
}

func copyOut(ctx context.Context, tx pgx.Tx, schema string, table Table, dst io.Writer) (int64, error) {
	where := ""
	if table.Only != "" {
		where = " WHERE " + table.Only
	}
	tag, err := tx.Conn().PgConn().CopyTo(ctx, dst, "COPY (SELECT "+table.columnList()+" FROM "+
		pgx.Identifier{schema, table.Name}.Sanitize()+where+") TO STDOUT")
	if err != nil {
		return 0, fmt.Errorf("copy table %s: %w", table.Name, err)
	}
	return tag.RowsAffected(), nil
}

func sameVersions(got, want map[string][]int64) error {
	if maps.EqualFunc(got, want, slices.Equal) {
		return nil
	}
	return ErrMigrations
}
