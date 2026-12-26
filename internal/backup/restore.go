package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/database"
)

var (
	ErrNotEmpty = errors.New("the database is not empty")
	ErrInUse    = errors.New("other programs are connected to the database")
)

// Restored tells what a restore did.
type Restored struct {
	Header   Header
	Manifest Manifest
	// Unknown lists tables of the copy that TelDrive does not have. Their rows stay in the copy only.
	Unknown []string
}

// Restore writes a copy into an empty database and compares every table with the copy before it
// becomes visible. It reads src twice, so that a damaged file or a wrong password changes nothing.
// useKeys gets the keys of the copy before the first change and can stop the restore.
//
// Afterwards the background workers stay off in this database until ReleaseWorkers.
func Restore(ctx context.Context, cfg database.Config, src io.ReadSeeker, password string, useKeys func(Keys) error) (Restored, error) {
	if cfg.URL == "" {
		return Restored{}, errors.New("database URL is required")
	}
	var keys Keys
	header, manifest, err := readContainer(src, password, visitor{start: func(header Header, fromCopy Keys) error {
		keys = fromCopy
		known, err := database.KnownVersions()
		if err != nil {
			return err
		}
		if err := sameVersions(header.Migrations, known); err != nil {
			return fmt.Errorf("%w: the copy was made by TelDrive %s, restore it with that version", err, header.Version)
		}
		return nil
	}})
	if err != nil {
		return Restored{}, err
	}
	result := Restored{Header: header, Manifest: manifest}
	if cfg.Schema == "" {
		cfg.Schema = database.DefaultSchema
	}
	connConfig, err := pgx.ParseConfig(cfg.URL)
	if err != nil {
		return Restored{}, fmt.Errorf("parse database URL: %w", err)
	}
	connConfig.RuntimeParams["application_name"] = "teldrive-restore"
	conn, err := pgx.ConnectConfig(ctx, connConfig)
	if err != nil {
		return Restored{}, fmt.Errorf("connect to the database: %w", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := checkEmpty(ctx, conn); err != nil {
		return Restored{}, err
	}
	if err := checkAlone(ctx, conn); err != nil {
		return Restored{}, err
	}
	if err := useKeys(keys); err != nil {
		return Restored{}, err
	}
	result.Unknown, err = fillDatabase(ctx, conn, cfg, src, password, header, manifest)
	if err != nil {
		return Restored{}, fmt.Errorf("the restore stopped and brought no data into the database; delete the database, create it anew and repeat: %w", err)
	}
	return result, nil
}

func fillDatabase(ctx context.Context, conn *pgx.Conn, cfg database.Config, src io.ReadSeeker, password string, header Header, manifest Manifest) (unknown []string, err error) {
	if err := database.Migrate(ctx, cfg); err != nil {
		return nil, err
	}
	applied, err := database.AppliedVersions(ctx, conn, cfg.Schema)
	if err != nil {
		return nil, err
	}
	if err := sameVersions(applied, header.Migrations); err != nil {
		return nil, err
	}
	// The hold is there before the data. A TelDrive that starts from now on keeps its workers off,
	// and one that started before is still connected, which the next check sees.
	if err := holdWorkers(ctx, conn, cfg.Schema, header.CreatedAt); err != nil {
		return nil, err
	}
	if err := checkAlone(ctx, conn); err != nil {
		return nil, err
	}
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("read the copy again: %w", err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin the restore: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, copySettings); err != nil {
		return nil, fmt.Errorf("prepare the restore: %w", err)
	}
	unknown, err = loadTables(ctx, tx, cfg.Schema, src, password, header, manifest)
	if err != nil {
		return nil, err
	}
	if err := restoreSequences(ctx, tx, cfg.Schema, manifest.Sequences); err != nil {
		return nil, err
	}
	if err := separate(ctx, tx, cfg.Schema, header.CreatedAt); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("finish the restore: %w", err)
	}
	return unknown, nil
}

// checkEmpty accepts extensions, because an image can install them, and nothing else.
func checkEmpty(ctx context.Context, conn *pgx.Conn) error {
	var found string
	err := conn.QueryRow(ctx, `
SELECT n.nspname || '.' || o.name FROM (
    SELECT oid, 'pg_class'::regclass AS catalog, relnamespace AS schema, relname::text AS name FROM pg_catalog.pg_class
    UNION ALL
    SELECT oid, 'pg_type'::regclass, typnamespace, typname::text FROM pg_catalog.pg_type
    UNION ALL
    SELECT oid, 'pg_proc'::regclass, pronamespace, proname::text FROM pg_catalog.pg_proc
) o
JOIN pg_catalog.pg_namespace n ON n.oid = o.schema
WHERE n.nspname <> 'information_schema' AND n.nspname !~ '^pg_'
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = o.catalog AND d.objid = o.oid AND d.deptype = 'e')
  -- The array and row types of an extension depend on its types and tables only.
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend i JOIN pg_catalog.pg_depend d
      ON d.classid = i.refclassid AND d.objid = i.refobjid AND d.deptype = 'e'
      WHERE i.classid = o.catalog AND i.objid = o.oid AND i.deptype = 'i')
UNION ALL
SELECT 'large object ' || oid FROM pg_catalog.pg_largeobject_metadata
LIMIT 1`).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check that the database is empty: %w", err)
	}
	return fmt.Errorf("%w, it has %s; a restore needs a new database", ErrNotEmpty, found)
}

// checkAlone waits a little, because PostgreSQL still counts connections that were just closed.
func checkAlone(ctx context.Context, conn *pgx.Conn) error {
	for deadline := time.Now().Add(5 * time.Second); ; {
		var others int
		if err := conn.QueryRow(ctx, `
SELECT count(*) FROM pg_catalog.pg_stat_activity
WHERE datname = current_database() AND usesysid IS NOT NULL AND pid <> pg_backend_pid()`).Scan(&others); err != nil {
			return fmt.Errorf("list database connections: %w", err)
		}
		if others == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w (%d); stop them, above all every TelDrive", ErrInUse, others)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

type execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func holdWorkers(ctx context.Context, db execer, schema string, copiedAt time.Time) error {
	if _, err := db.Exec(ctx, "INSERT INTO "+pgx.Identifier{schema, "restore_hold"}.Sanitize()+` (copied_at) VALUES ($1)
ON CONFLICT (singleton) DO UPDATE SET copied_at = excluded.copied_at, restored_at = now()`, copiedAt); err != nil {
		return fmt.Errorf("hold the background workers: %w", err)
	}
	return nil
}

func loadTables(ctx context.Context, tx pgx.Tx, schema string, src io.Reader, password string, header Header, manifest Manifest) ([]string, error) {
	own, err := readSchema(ctx, tx, schema)
	if err != nil {
		return nil, err
	}
	unknown, err := checkSchema(header.Tables, own)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(own))
	for i, table := range own {
		names[i] = pgx.Identifier{schema, table.Name}.Sanitize()
	}
	foreign, err := foreignKeys(ctx, tx, schema)
	if err != nil {
		return nil, err
	}
	// The rows are final: a trigger would add events to them, and refuses some. The keys between
	// tables come back after the rows, which also proves them.
	for _, name := range names {
		if _, err := tx.Exec(ctx, "ALTER TABLE "+name+" DISABLE TRIGGER USER"); err != nil {
			return nil, fmt.Errorf("prepare table %s: %w", name, err)
		}
	}
	for _, key := range foreign {
		if _, err := tx.Exec(ctx, "ALTER TABLE "+key.table+" DROP CONSTRAINT "+key.name); err != nil {
			return nil, fmt.Errorf("prepare table %s: %w", key.table, err)
		}
	}
	for _, name := range names { // the migrations have written some rows of their own
		if _, err := tx.Exec(ctx, "TRUNCATE "+name); err != nil {
			return nil, fmt.Errorf("prepare table %s: %w", name, err)
		}
	}
	_, again, err := readContainer(src, password, visitor{table: func(table Table, rows io.Reader) error {
		if slices.Contains(unknown, table.Name) {
			return nil
		}
		name := pgx.Identifier{schema, table.Name}.Sanitize()
		if _, err := tx.Conn().PgConn().CopyFrom(ctx, rows, "COPY "+name+" ("+table.columnList()+") FROM STDIN"); err != nil {
			return fmt.Errorf("restore table %s: %w", table.Name, err)
		}
		return nil
	}})
	if err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(again, manifest) {
		return nil, damaged(errors.New("the file changed during the restore"))
	}
	for _, table := range header.Tables {
		if slices.Contains(unknown, table.Name) {
			continue
		}
		sum := newRowSum()
		if _, err := copyOut(ctx, tx, schema, Table{Name: table.Name, Columns: table.Columns}, sum); err != nil {
			return nil, err
		}
		total, err := sum.total()
		if err != nil || total != manifest.Tables[table.Name] {
			return nil, errors.Join(fmt.Errorf("table %s in the database is not what the copy holds", table.Name), err)
		}
	}
	for _, key := range foreign {
		if _, err := tx.Exec(ctx, "ALTER TABLE "+key.table+" ADD CONSTRAINT "+key.name+" "+key.definition); err != nil {
			return nil, fmt.Errorf("check the references of table %s: %w", key.table, err)
		}
	}
	for _, name := range names {
		if _, err := tx.Exec(ctx, "ALTER TABLE "+name+" ENABLE TRIGGER USER"); err != nil {
			return nil, fmt.Errorf("finish table %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, "ANALYZE "+name); err != nil {
			return nil, fmt.Errorf("finish table %s: %w", name, err)
		}
	}
	return unknown, nil
}

type foreignKey struct{ table, name, definition string }

func foreignKeys(ctx context.Context, tx pgx.Tx, schema string) ([]foreignKey, error) {
	rows, err := tx.Query(ctx, `
SELECT k.conrelid::regclass::text, quote_ident(k.conname), pg_get_constraintdef(k.oid)
FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_namespace n ON n.oid = k.connamespace
WHERE n.nspname = $1 AND k.contype = 'f' AND k.conparentid = 0 ORDER BY k.oid`, schema)
	if err != nil {
		return nil, fmt.Errorf("list foreign keys: %w", err)
	}
	keys, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (key foreignKey, err error) {
		return key, row.Scan(&key.table, &key.name, &key.definition)
	})
	if err != nil {
		return nil, fmt.Errorf("list foreign keys: %w", err)
	}
	return keys, nil
}

func restoreSequences(ctx context.Context, tx pgx.Tx, schema string, copied []Sequence) error {
	own, err := readSequences(ctx, tx, schema)
	if err != nil {
		return err
	}
	for _, sequence := range own {
		i := slices.IndexFunc(copied, func(s Sequence) bool { return s.Name == sequence.Name })
		if i < 0 {
			return fmt.Errorf("%w: sequence %s is missing in the copy", ErrSchema, sequence.Name)
		}
		if _, err := tx.Exec(ctx, "SELECT setval($1::text::regclass, $2, $3)",
			pgx.Identifier{schema, sequence.Name}.Sanitize(), copied[i].LastValue, copied[i].IsCalled); err != nil {
			return fmt.Errorf("restore sequence %s: %w", sequence.Name, err)
		}
	}
	return nil
}

// separate makes the restored database one of its own. rclone must not take its state for the one
// before the restore, and it must not send copies beside those of the original, or remove them.
func separate(ctx context.Context, tx pgx.Tx, schema string, copiedAt time.Time) error {
	for _, statement := range []struct{ table, set string }{
		{"recovery_incarnations", "SET incarnation = gen_random_uuid(), updated_at = clock_timestamp()"},
		{"event_stream_allocator", "SET stream_epoch = gen_random_uuid()"},
		{"database_copy_settings", "SET enabled = false, file_id = left(gen_random_uuid()::text, 8)"},
		{"database_copy_runs", "SET state = 'failed', finished_at = now(), error_code = 'interrupted' WHERE state = 'running'"},
	} {
		if _, err := tx.Exec(ctx, "UPDATE "+pgx.Identifier{schema, statement.table}.Sanitize()+" "+statement.set); err != nil {
			return fmt.Errorf("mark the database as restored: %w", err)
		}
	}
	return holdWorkers(ctx, tx, schema, copiedAt)
}
