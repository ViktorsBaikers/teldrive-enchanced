//go:build integration

package catalog_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

type searchQueryProbe struct {
	sql  string
	args []any
}

func (p *searchQueryProbe) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(data.SQL, "-- name: ListFiles") {
		p.sql = data.SQL
		p.args = slices.Clone(data.Args)
	}
	return ctx
}

func (*searchQueryProbe) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestFilenameSearchWordsAndIndex(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedUser(t, db.Pool, 1001)
	seedUser(t, db.Pool, 2002)
	// The event transaction budget is five seconds; seed in bounded batches so a
	// slow CI runner cannot exhaust it while inserting the search corpus.
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO files (id, user_id, name, kind, size, encryption, status, mod_time, deleted_at)
VALUES
    (gen_random_uuid(), 1001, 'The.Terminal.List.S02.720p.10bit.WEBRip.2CH.x265.HEVC-PSA', 'file', 1, false, 'active', now(), NULL),
    (gen_random_uuid(), 1001, 'Terminal - complete collection - THE.mkv', 'file', 1, false, 'active', now(), NULL),
    (gen_random_uuid(), 1001, 'The.Other.Series.S02.720p.mkv', 'file', 1, false, 'active', now(), NULL),
    (gen_random_uuid(), 1001, 'Terminal.documentary.720p.mkv', 'file', 1, false, 'active', now(), NULL),
    (gen_random_uuid(), 1001, 'The.Terminal.deleted.mkv', 'file', 1, false, 'trashed', now(), now()),
    (gen_random_uuid(), 2002, 'The.Terminal.private.mkv', 'file', 1, false, 'active', now(), NULL)`); err != nil {
		tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for batch := range 6 {
		tx, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
			tx.Rollback(ctx)
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO files (id, user_id, name, kind, size, encryption, status, mod_time)
SELECT gen_random_uuid(), 1001, md5(i::text) || '.unrelated.mkv', 'file', 1, false, 'active', now()
FROM generate_series($1::int, $2::int) i`, batch*500+1, (batch+1)*500); err != nil {
			tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Pool.Exec(ctx, "VACUUM ANALYZE files"); err != nil {
		t.Fatal(err)
	}

	probe := &searchQueryProbe{}
	config := db.Pool.Config()
	config.ConnConfig.Tracer = probe
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	svc := catalog.NewService(pool, nil)
	for _, scope := range []string{"folder", "drive"} {
		t.Run(scope, func(t *testing.T) {
			for _, tc := range []struct {
				search, searchType string
				want               int
			}{
				{"The Terminal", "text", 2},
				{"Terminal The", "text", 2},
				{"  THE   terminal  ", "text", 2},
				{"the\tterminal", "text", 2},
				{"the\nterminal", "text", 2},
				{"the termi", "text", 2},
				{"Terminal 720p", "text", 2},
				{"The Terminal 720p", "text", 1},
				{"The Terminal nonexistent", "text", 0},
				{"The Terminal", "regex", 0},
				{`The\.Terminal`, "regex", 1},
			} {
				t.Run(tc.search+"/"+tc.searchType, func(t *testing.T) {
					items, err := svc.List(ctx, catalog.ListInput{UserID: 1001, Scope: scope, Search: tc.search, SearchType: tc.searchType, Limit: 100})
					if err != nil {
						t.Fatal(err)
					}
					if len(items) != tc.want {
						var names []string
						for _, item := range items {
							names = append(names, item.Name)
						}
						t.Fatalf("got %q, want %d matches", names, tc.want)
					}
					if tc.search != "The Terminal" || tc.searchType != "text" {
						return
					}
					rows, err := db.Pool.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+probe.sql, probe.args...)
					if err != nil {
						t.Fatal(err)
					}
					defer rows.Close()
					var plan strings.Builder
					for rows.Next() {
						var line string
						if err := rows.Scan(&line); err != nil {
							t.Fatal(err)
						}
						plan.WriteString(line + "\n")
					}
					if err := rows.Err(); err != nil {
						t.Fatal(err)
					}
					t.Log(plan.String())
					if !strings.Contains(plan.String(), "Bitmap Index Scan on files_name_search_idx") {
						t.Fatal("search did not use the filename GIN index")
					}
				})
			}
		})
	}
}

// A release name is written with dots; the files have spaces and more words. What no file has all the
// words of is found by resemblance, as before.
func TestSearchByReleaseName(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedUser(t, db.Pool, 1001)
	wanted := "The Dark River - S01E02 - Harbor [WEBDL-1080p]"
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id, user_id, name, kind, size, encryption, status, mod_time)
SELECT gen_random_uuid(), 1001, name, 'file', 1, false, 'active', now()
FROM unnest($1::text[] || ARRAY(SELECT 'The Dark Road - S01E0' || n || ' [WEBDL-1080p].mkv' FROM generate_series(1, 9) n)) name`,
		[]string{wanted + ".mkv", wanted + ".srt", "foo.bar.txt", "foo bar.md", "S01E02.mkv", ".hidden", "wait...txt",
			"S.W.A.T. - S01E02 [WEBDL-1080p].mkv", "Wolf and Tiger - S01E02 [WEBDL-1080p].mkv", "The Water Lost 1.mkv"}); err != nil {
		t.Fatal(err)
	}
	svc := catalog.NewService(db.Pool, nil)
	list := func(in catalog.ListInput) ([]string, *sqlcgen.File) {
		t.Helper()
		in.UserID = 1001
		files, err := svc.List(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		var last *sqlcgen.File
		for _, file := range files {
			names, last = append(names, file.Name), file
		}
		return names, last
	}
	for _, scope := range []string{"folder", "drive"} {
		for search, want := range map[string][]string{
			"The.Dark.River.S01E02.WEBDL-1080p": {wanted + ".mkv", wanted + ".srt"},
			"the_dark_river_s01e02_webdl-1080p": {wanted + ".mkv", wanted + ".srt"},
			"foo.bar.txt":                       {"foo bar.md", "foo.bar.txt"},
			"S.W.A.T.S01E02.WEBDL-1080p":        {"S.W.A.T. - S01E02 [WEBDL-1080p].mkv"},
			"S.W.A.T":                           {"S.W.A.T. - S01E02 [WEBDL-1080p].mkv"},
			"1.2.10":                            nil,
			".hidden":                           {".hidden"},
			"...":                               {"wait...txt"},
		} {
			if got, _ := list(catalog.ListInput{Scope: scope, Search: search, Limit: 100}); !slices.Equal(got, want) {
				t.Errorf("%s: search for %q found %q, want %q", scope, search, got, want)
			}
		}
		for search, want := range map[string]string{"S01E02.mkv": "S01E02.mkv", "The.Drak.River.S01E02.WEBDL-1080p": wanted + ".mkv"} {
			if got, _ := list(catalog.ListInput{Scope: scope, Search: search, Limit: 100}); !slices.Contains(got, want) {
				t.Errorf("%s: search for %q found %q, want also %q", scope, search, got, want)
			}
		}
		// A full last page: the next one is empty, and not the names that only resemble the search.
		in := catalog.ListInput{Scope: scope, Search: "The.Dark.River.S01E02.WEBDL-1080p", Limit: 2}
		_, last := list(in)
		id := uuid.UUID(last.ID.Bytes)
		in.AfterID, in.AfterName, in.AfterFolder = &id, last.Name, new(false)
		if got, _ := list(in); len(got) > 0 {
			t.Errorf("%s: page after the last one = %q", scope, got)
		}
		// The pages of a search by resemblance go on.
		in = catalog.ListInput{Scope: scope, Search: "The.Drak.River.S01E02.WEBDL-1080p", Limit: 2}
		all, _ := list(catalog.ListInput{Scope: scope, Search: in.Search, Limit: 100})
		_, last = list(in)
		id = uuid.UUID(last.ID.Bytes)
		in.AfterID, in.AfterName, in.AfterFolder, in.Limit = &id, last.Name, new(false), 100
		if got, _ := list(in); len(all) < 4 || !slices.Equal(got, all[2:]) {
			t.Errorf("%s: second page = %q of %q", scope, got, all)
		}
	}
}
