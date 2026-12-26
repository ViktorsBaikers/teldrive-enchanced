//go:build integration

package catalog_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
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

// plan explains the last statement for its values.
func (s *lastStatement) plan(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	rows, err := pool.Query(context.Background(), "EXPLAIN "+s.sql, s.args...)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}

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
			if text := last.plan(t, db.Pool); strings.Contains(text, "Seq Scan on files") {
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

// The statistics do not know a user who came after the last ANALYZE. PostgreSQL then expects one row of the
// user in every index, and an index without the parent or the name reads all of them.
func TestLookupsOfANewUserDoNotReadAllTheirFiles(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedTree(t, db.Pool)
	seedUser(t, db.Pool, 3003)
	for _, sql := range []string{
		"ALTER TABLE files SET (autovacuum_enabled = off)",
		`INSERT INTO files (id, user_id, name, kind, status, mod_time)
SELECT md5('new' || i)::uuid, 3003, 'new ' || i, 'folder', 'active', now() FROM generate_series(1, 20) i`,
		`INSERT INTO files (id, user_id, parent_id, name, kind, size, status, mod_time)
SELECT md5('new file' || i)::uuid, 3003, md5('new' || i % 20 + 1)::uuid, 'new file ' || i, 'file', 1, 'active', now() FROM generate_series(1, 400) i`,
	} {
		if _, err := db.Pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	var folder, file uuid.UUID
	if err := db.Pool.QueryRow(ctx, "SELECT parent_id, id FROM files WHERE name = 'new file 100'").Scan(&folder, &file); err != nil {
		t.Fatal(err)
	}
	last := &lastStatement{}
	config := db.Pool.Config()
	config.ConnConfig.Tracer = last
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	svc, queries := catalog.NewService(pool, nil), sqlcgen.New(pool)
	for name, run := range map[string]func() error{
		"exact name": func() error {
			_, err := queries.GetActiveChildByParent(ctx, sqlcgen.GetActiveChildByParentParams{UserID: 3003, ParentID: dbtypes.UUID(folder), Name: "new file 100"})
			return err
		},
		"path": func() error {
			_, err := queries.ResolveActiveChild(ctx, sqlcgen.ResolveActiveChildParams{UserID: 3003, ParentID: dbtypes.UUID(folder), Name: "new file 100"})
			return err
		},
		"names": func() error {
			_, err := queries.ListActiveNames(ctx, sqlcgen.ListActiveNamesParams{UserID: 3003, ParentID: dbtypes.UUID(folder)})
			return err
		},
		"list": func() error {
			_, err := svc.List(ctx, catalog.ListInput{UserID: 3003, ParentID: &folder, Limit: 100})
			return err
		},
		"lock": func() error {
			_, err := queries.LockActiveFiles(ctx, sqlcgen.LockActiveFilesParams{UserID: 3003, FileIds: []pgtype.UUID{dbtypes.UUID(file)}})
			return err
		},
	} {
		if err := run(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if text := last.plan(t, db.Pool); strings.Contains(text, "files_recent_updated_idx") || strings.Contains(text, "Seq Scan on files") {
			t.Errorf("%s reads all files of the user:\n%s", name, text)
		}
	}
}

// With many folders in the listed one PostgreSQL must not take the walk for so large
// that it compares every file of the drive with every row of it.
func TestRecursiveListingOfAWideFolder(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedTree(t, db.Pool)
	for _, sql := range []string{
		`INSERT INTO files (id, user_id, parent_id, name, kind, status, mod_time)
SELECT md5('wide' || i)::uuid, 1001, CASE WHEN i > 0 THEN md5('wide0')::uuid END, 'wide ' || i, 'folder', 'active', now() FROM generate_series(0, 300) i ORDER BY i`,
		`INSERT INTO files (id, user_id, parent_id, name, kind, size, status, mod_time)
SELECT gen_random_uuid(), 1001, md5('wide' || i % 300 + 1)::uuid, 'in wide ' || i, 'file', 1, 'active', now() FROM generate_series(1, 500) i`,
		"VACUUM ANALYZE files",
	} {
		if _, err := db.Pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	var wide, narrow uuid.UUID
	if err := db.Pool.QueryRow(ctx, "SELECT md5('wide0')::uuid, md5('folder100')::uuid").Scan(&wide, &narrow); err != nil {
		t.Fatal(err)
	}
	last := &lastStatement{}
	config := db.Pool.Config()
	config.ConnConfig.Tracer = last
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	svc := catalog.NewService(pool, nil)
	for folder, want := range map[uuid.UUID]int{wide: 800, narrow: 10} {
		items, err := svc.List(ctx, catalog.ListInput{UserID: 1001, Scope: "recursive", ScopeFolderID: &folder, Limit: 1000})
		if err != nil || len(items) != want {
			t.Fatalf("got %d entries, want %d: %v", len(items), want, err)
		}
		if plan := last.plan(t, db.Pool); !strings.Contains(plan, "hashed SubPlan") {
			t.Errorf("the walk is not hashed:\n%s", plan)
		}
	}
}

// The bookmarks may not read the whole drive, and their price may not move a connection to the generic plan,
// which then reads the whole drive for every folder it lists.
func TestBookmarksReadOnlyTheMarkedEntries(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedTree(t, db.Pool)
	var folder uuid.UUID
	if err := db.Pool.QueryRow(ctx, "SELECT id FROM files WHERE name='folder 100'").Scan(&folder); err != nil {
		t.Fatal(err)
	}
	// Ten files, their folder, and an entry in the trash that must stay hidden.
	if _, err := db.Pool.Exec(ctx, `INSERT INTO file_bookmarks (user_id, file_id)
SELECT user_id, id FROM files WHERE id = $1 OR parent_id = $1 OR name IN ('folder 7', 'foreign')`, folder); err != nil {
		t.Fatal(err)
	}
	last := &lastStatement{}
	config := db.Pool.Config()
	config.MaxConns, config.ConnConfig.Tracer = 1, last
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	svc := catalog.NewService(pool, nil)
	for range 10 {
		items, err := svc.List(ctx, catalog.ListInput{UserID: 1001, Bookmarked: true, Limit: 100})
		if err != nil || len(items) != 11 || uuid.UUID(items[0].ID.Bytes) != folder {
			t.Fatalf("got %d bookmarks, want the folder and its ten files: %v", len(items), err)
		}
	}
	if text := last.plan(t, db.Pool); !strings.Contains(text, "Index Cond: (id = ANY") {
		t.Errorf("the bookmarks are not looked up by id:\n%s", text)
	}
	for range 10 {
		if _, err := svc.List(ctx, catalog.ListInput{UserID: 1001, ParentID: &folder, Sort: "size", Limit: 100}); err != nil {
			t.Fatal(err)
		}
	}
	var generic, custom int64
	if err := pool.QueryRow(ctx, "SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE statement = $1", last.sql).Scan(&generic, &custom); err != nil {
		t.Fatal(err)
	}
	if generic != 0 || custom != 20 {
		t.Errorf("%d generic and %d custom plans, want 0 and 20", generic, custom)
	}
}

// A large trash is expensive to list. That may not move the connection to the generic plan for every other folder.
func TestLargeTrashKeepsThePlansOfTheFolders(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedTree(t, db.Pool)
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, sql := range []string{"SET LOCAL teldrive.event_bulk = 'on'", "UPDATE files SET status = 'trashed', deleted_at = now() WHERE user_id = 1001 AND kind = 'file' AND status = 'active'"} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "VACUUM ANALYZE files"); err != nil {
		t.Fatal(err)
	}
	config := db.Pool.Config()
	config.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	svc := catalog.NewService(pool, nil)
	for _, sort := range []string{"name", "size"} {
		for _, in := range []catalog.ListInput{{Status: sqlcgen.FileStatusTrashed}, {}} {
			in.UserID, in.Sort, in.Limit = 1001, sort, 100
			want := 100
			if in.Status == "" {
				want = 19
			}
			for range 10 {
				if items, err := svc.List(ctx, in); err != nil || len(items) != want {
					t.Fatalf("%+v: got %d entries, want %d: %v", in, len(items), want, err)
				}
			}
		}
	}
	var generic, custom int64
	if err := pool.QueryRow(ctx, "SELECT sum(generic_plans)::bigint, sum(custom_plans)::bigint FROM pg_prepared_statements WHERE statement LIKE '-- name: ListFiles%'").Scan(&generic, &custom); err != nil {
		t.Fatal(err)
	}
	if generic != 0 || custom != 20 {
		t.Errorf("%d generic and %d custom plans, want 0 and 20", generic, custom)
	}
}

// The index of the trash knows no parent. The planner takes it for the children when the statistics
// see an empty trash, and then a restore reads the whole trash for each folder.
func TestRestoreCannotReadTheTrashForEachFolder(t *testing.T) {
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
	if _, err := sqlcgen.New(pool).RestoreFileSubtree(ctx, sqlcgen.RestoreFileSubtreeParams{UserID: 1001, FileID: dbtypes.UUID(uuid.New())}); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Without its rival the index would be taken for certain.
	for _, sql := range []string{"SET LOCAL enable_seqscan = off", "DROP INDEX files_list_idx"} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := tx.Query(ctx, "EXPLAIN "+last.sql, last.args...)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if text := strings.Join(lines, "\n"); strings.Contains(text, "files_trashed_scan_idx") {
		t.Errorf("the restore can read the whole trash for each folder:\n%s", text)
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
			in.AfterID, in.AfterName, in.AfterValue = &got[len(got)-1], items[len(items)-1].Name, got[len(got)-1].String()
		}
		slices.SortFunc(got, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) }) // folders come first, whatever the sort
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
