//go:build integration

package catalog_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

type lastStatement struct {
	sql  string
	args []any
}

func (s *lastStatement) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(data.SQL, "-- name: ") {
		s.sql, s.args = data.SQL, slices.Clone(data.Args)
	}
	return ctx
}

func (*lastStatement) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// seedTree gives the user 400 folders with ten files each; one folder and all below it is in the trash.
func seedTree(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	seedUser(t, pool, 1001)
	seedUser(t, pool, 2002)
	for _, statement := range []string{
		`INSERT INTO files (id, user_id, parent_id, name, kind, status, mod_time, deleted_at)
SELECT md5('folder' || i)::uuid, 1001, CASE WHEN i > 20 THEN md5('folder' || i % 20 + 1)::uuid END, 'folder ' || i, 'folder',
       (CASE WHEN i % 20 = 6 AND i > 20 OR i = 7 THEN 'trashed' ELSE 'active' END)::file_status, now(),
       CASE WHEN i % 20 = 6 AND i > 20 OR i = 7 THEN now() END
FROM generate_series(1, 400) i ORDER BY i`,
		`INSERT INTO files (id, user_id, parent_id, name, kind, size, status, mod_time)
SELECT gen_random_uuid(), 1001, md5('folder' || i % 400 + 1)::uuid, 'file ' || i, 'file', i, 'active', now() FROM generate_series(1, 2000) i`,
		`INSERT INTO files (id, user_id, parent_id, name, kind, size, status, mod_time)
SELECT gen_random_uuid(), 1001, md5('folder' || i % 400 + 1)::uuid, 'file ' || i, 'file', i, 'active', now() FROM generate_series(2001, 4000) i`,
		`INSERT INTO files (id, user_id, name, kind, size, status, mod_time) VALUES (gen_random_uuid(), 2002, 'foreign', 'file', 1, 'active', now())`,
	} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, sql := range []string{"SET LOCAL teldrive.event_bulk = 'on'", statement} {
			if _, err := tx.Exec(ctx, sql); err != nil {
				tx.Rollback(ctx)
				t.Fatal(err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, "VACUUM ANALYZE files"); err != nil {
		t.Fatal(err)
	}
}

// Listing one folder may not read the rows of the whole drive.
func TestFolderLookupsDoNotScanAllFiles(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedTree(t, db.Pool)
	last := &lastStatement{}
	config := db.Pool.Config()
	config.ConnConfig.Tracer = last
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	svc, queries := catalog.NewService(pool, nil), sqlcgen.New(pool)
	var folder uuid.UUID
	if err := db.Pool.QueryRow(ctx, "SELECT id FROM files WHERE name='folder 100'").Scan(&folder); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		// The listings combine so many optional filters that PostgreSQL always plans them for their values.
		generic bool
		run     func(parent *uuid.UUID) (int, error)
	}{
		{"list", false, func(parent *uuid.UUID) (int, error) {
			items, err := svc.List(ctx, catalog.ListInput{UserID: 1001, ParentID: parent, Limit: 100})
			return len(items), err
		}},
		{"list by size", false, func(parent *uuid.UUID) (int, error) {
			items, err := svc.List(ctx, catalog.ListInput{UserID: 1001, ParentID: parent, Sort: "size", Limit: 100})
			return len(items), err
		}},
		{"move", true, func(parent *uuid.UUID) (int, error) {
			items, err := queries.LockActiveDestinationEntries(ctx, sqlcgen.LockActiveDestinationEntriesParams{UserID: 1001, ParentID: dbtypes.OptionalUUID(parent)})
			return len(items), err
		}},
		{"copy", true, func(parent *uuid.UUID) (int, error) {
			items, err := queries.ListActiveDestinationEntries(ctx, sqlcgen.ListActiveDestinationEntriesParams{UserID: 1001, ParentID: dbtypes.OptionalUUID(parent)})
			return len(items), err
		}},
		{"names", true, func(parent *uuid.UUID) (int, error) {
			items, err := queries.ListActiveNames(ctx, sqlcgen.ListActiveNamesParams{UserID: 1001, ParentID: dbtypes.OptionalUUID(parent)})
			return len(items), err
		}},
	} {
		for parent, want := range map[*uuid.UUID]int{&folder: 10, nil: 19} {
			got, err := tc.run(parent)
			if err != nil || got != want {
				t.Fatalf("%s: got %d entries of %v, want %d: %v", tc.name, got, parent, want, err)
			}
			rows, err := db.Pool.Query(ctx, "EXPLAIN "+last.sql, last.args...)
			if err != nil {
				t.Fatal(err)
			}
			plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				t.Fatal(err)
			}
			if text := strings.Join(plan, "\n"); strings.Contains(text, "Seq Scan on files") {
				t.Errorf("%s of %v reads all files:\n%s", tc.name, parent, text)
			}
		}
		if !tc.generic {
			continue
		}
		conn, err := db.Pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		results, err := conn.Conn().PgConn().Exec(ctx, "EXPLAIN (GENERIC_PLAN) "+last.sql).ReadAll()
		conn.Release()
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for _, row := range results[0].Rows {
			plan.WriteString(string(row[0]) + "\n")
		}
		if strings.Contains(plan.String(), "Seq Scan on files") {
			t.Errorf("%s reads all files with a generic plan:\n%s", tc.name, plan.String())
		}
	}
}

// The listing of the whole drive does not walk the tree: it has to name the same rows as a walk.
func TestDriveListingEqualsAWalkFromTheRoot(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedTree(t, db.Pool)
	rows, err := db.Pool.Query(ctx, `
WITH RECURSIVE tree AS (
    SELECT id FROM files WHERE user_id = 1001 AND parent_id IS NULL
    UNION ALL
    SELECT child.id FROM files child JOIN tree ON child.parent_id = tree.id WHERE child.user_id = 1001
)
SELECT f.id FROM files f JOIN tree USING (id) WHERE f.status = 'active' ORDER BY f.id`)
	if err != nil {
		t.Fatal(err)
	}
	want, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		t.Fatal(err)
	}
	svc := catalog.NewService(db.Pool, nil)
	for _, scope := range []string{"drive", "recursive"} {
		var got []uuid.UUID
		in := catalog.ListInput{UserID: 1001, Scope: scope, Sort: "id", Limit: 1000}
		for {
			items, err := svc.List(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range items {
				got = append(got, uuid.UUID(item.ID.Bytes))
			}
			if len(items) < int(in.Limit) {
				break
			}
			in.AfterID, in.AfterValue = &got[len(got)-1], got[len(got)-1].String()
		}
		if len(want) < 4000 || !slices.Equal(got, want) {
			t.Fatalf("%s listed %d rows, a walk finds %d", scope, len(got), len(want))
		}
	}
}

// A cycle would be invisible from the root, so two moves that pass their checks one by one must not make one together.
func TestOppositeMovesNeverMakeACycle(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedUser(t, db.Pool, 1001)
	svc := catalog.NewService(db.Pool, nil)
	folder := func(name string, parent *uuid.UUID) uuid.UUID {
		row, err := svc.CreateFolder(ctx, catalog.CreateFolderInput{UserID: 1001, ParentID: parent, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return uuid.UUID(row.ID.Bytes)
	}
	for range 20 {
		a, b := folder("a"+uuid.NewString(), nil), folder("b"+uuid.NewString(), nil)
		belowA, belowB := folder("below", &a), folder("below", &b)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Go(func() { _, errs[0] = svc.BulkMove(ctx, 1001, []uuid.UUID{a}, &belowB, "fail") })
		wg.Go(func() { _, errs[1] = svc.BulkMove(ctx, 1001, []uuid.UUID{b}, &belowA, "rename") })
		wg.Wait()
		if (errs[0] == nil) == (errs[1] == nil) || !errors.Is(errors.Join(errs...), catalog.ErrCycle) {
			t.Fatalf("opposite moves returned %v and %v, want one success and one ErrCycle", errs[0], errs[1])
		}
	}
}
