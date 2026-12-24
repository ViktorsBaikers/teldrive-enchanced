//go:build integration

package api_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	api "github.com/tgdrive/teldrive/v2/internal/api"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/health"
	"github.com/tgdrive/teldrive/v2/internal/shares"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

func TestGeneratedServerFileListingScopesAndGrantIsolation(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (2001), (2002)"); err != nil {
		t.Fatal(err)
	}
	ownerRoot, shared, foreignLeaf := uuid.New(), uuid.New(), uuid.New()
	userRoot, userChild, userSecond, userNestedFolder := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,parent_id,name,kind,mime_type,size,status,mod_time,updated_at,deleted_at) VALUES
($1,2001,NULL,'OwnerRoot','folder',NULL,NULL,'active',now(),now(),NULL),
($2,2001,$1,'SharedNested','folder',NULL,NULL,'active',now(),now(),NULL),
($3,2001,$2,'foreign-leaf.txt','file','text/plain',1,'active',now(),now(),NULL),
($4,2002,NULL,'UserRoot','folder',NULL,NULL,'active',now(),now(),NULL),
($5,2002,$4,'alpha.txt','file','text/plain',1,'active',now() - interval '2 minutes',now(),NULL),
($6,2002,$4,'beta.txt','file','text/plain',1,'active',now() - interval '1 minute',now(),NULL),
($7,2002,$4,'Nested','folder',NULL,NULL,'active',now(),now(),NULL)
`, ownerRoot, shared, foreignLeaf, userRoot, userChild, userSecond, userNestedFolder); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO file_access_grants (file_id,owner_id,grantee_id,permission) VALUES ($1,2001,2002,'read')`, shared); err != nil {
		t.Fatal(err)
	}
	shareService, err := shares.NewService(db.Pool, catalog.NewService(db.Pool, nil))
	if err != nil {
		t.Fatal(err)
	}
	handler := api.NewHandler(catalog.NewService(db.Pool, nil), uploads.NewService(db.Pool), nil, nil, health.NewService("test", db.Pool), 0, nil).
		ConfigureDomains(nil, nil, nil, nil, shareService, nil)
	server, err := api.NewServer(handler, api.NewSecurity(listingAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	request := func(token string, params url.Values) *httptest.ResponseRecorder {
		t.Helper()
		return performRequest(t, server, http.MethodGet, "/v1/files?"+params.Encode(), nil, map[string]string{"Authorization": "Bearer " + token})
	}
	assertStatus := func(response *httptest.ResponseRecorder, expected int) {
		t.Helper()
		if response.Code != expected {
			t.Fatalf("status = %d, want %d; body=%s", response.Code, expected, response.Body.String())
		}
	}
	type listing struct {
		Items      []map[string]json.RawMessage `json:"items"`
		NextCursor string                       `json:"nextCursor"`
	}
	decode := func(response *httptest.ResponseRecorder) listing {
		t.Helper()
		var got listing
		if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode listing: %v; body=%s", err, response.Body.String())
		}
		return got
	}
	fileNames := func(got listing) []string {
		t.Helper()
		var names []string
		for _, item := range got.Items {
			var name string
			if err := json.Unmarshal(item["name"], &name); err != nil {
				t.Fatalf("decode item name: %v", err)
			}
			names = append(names, name)
		}
		return names
	}

	// A real nested grant continues to authorize legacy folder browsing, without
	// changing the legacy response shape to expose a parent path.
	legacy := request("user-2002", url.Values{"parentId": {shared.String()}})
	assertStatus(legacy, http.StatusOK)
	legacyResult := decode(legacy)
	if len(legacyResult.Items) != 1 || string(legacyResult.Items[0]["name"]) != `"foreign-leaf.txt"` {
		t.Fatalf("legacy shared-folder items = %#v", fileNames(legacyResult))
	}
	if _, exists := legacyResult.Items[0]["parentPath"]; exists {
		t.Fatal("legacy shared-folder response unexpectedly contains parentPath")
	}

	driveParams := url.Values{"scope": {"drive"}, "limit": {"1"}, "kind": {"file"}}
	drive := request("user-2002", driveParams)
	assertStatus(drive, http.StatusOK)
	driveResult := decode(drive)
	if names := fileNames(driveResult); len(names) != 1 || names[0] != "alpha.txt" {
		t.Fatalf("drive first page = %v; granted foreign files must be excluded", names)
	}
	if path := string(driveResult.Items[0]["parentPath"]); path != `"/UserRoot"` {
		t.Fatalf("drive nested parentPath = %s, want /UserRoot", path)
	}
	if driveResult.NextCursor == "" {
		t.Fatal("drive first page omitted nextCursor")
	}
	driveParams.Set("cursor", driveResult.NextCursor)
	drivePage2 := request("user-2002", driveParams)
	assertStatus(drivePage2, http.StatusOK)
	page2 := decode(drivePage2)
	if names := fileNames(page2); len(names) != 1 || names[0] != "beta.txt" {
		t.Fatalf("drive second page = %v", names)
	}
	rootPath := request("user-2002", url.Values{"scope": {"drive"}, "search": {"UserRoot"}})
	assertStatus(rootPath, http.StatusOK)
	if path := string(decode(rootPath).Items[0]["parentPath"]); path != `"/"` {
		t.Fatalf("drive root parentPath = %s, want /", path)
	}

	recursiveParams := url.Values{"scope": {"recursive"}, "parentId": {userRoot.String()}, "limit": {"1"}, "kind": {"file"}}
	recursive := request("user-2002", recursiveParams)
	assertStatus(recursive, http.StatusOK)
	recursiveResult := decode(recursive)
	if names := fileNames(recursiveResult); len(names) != 1 || names[0] != "alpha.txt" {
		t.Fatalf("recursive listing = %v", names)
	}
	if path := string(recursiveResult.Items[0]["parentPath"]); path != `"/UserRoot"` {
		t.Fatalf("recursive parentPath = %s, want /UserRoot", path)
	}
	if recursiveResult.NextCursor == "" {
		t.Fatal("recursive first page omitted nextCursor")
	}
	recursiveParams.Set("cursor", recursiveResult.NextCursor)
	recursivePage2 := request("user-2002", recursiveParams)
	assertStatus(recursivePage2, http.StatusOK)
	if names := fileNames(decode(recursivePage2)); len(names) != 1 || names[0] != "beta.txt" {
		t.Fatalf("recursive second page = %v", names)
	}
	foreignRecursive := request("user-2002", url.Values{"scope": {"recursive"}, "parentId": {shared.String()}})
	assertStatus(foreignRecursive, http.StatusUnprocessableEntity)
	if got := foreignRecursive.Body.String(); contains(got, "OwnerRoot") || contains(got, "SharedNested") {
		t.Fatalf("foreign recursive error disclosed ancestor path: %s", got)
	}

	// Cursors are bound to every meaningful advanced-listing dimension.
	filtered := url.Values{
		"scope": {"drive"}, "limit": {"1"}, "search": {"txt"}, "kind": {"file"},
		"category": {"document"}, "updatedAfter": {time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)},
		"sort": {"name"}, "order": {"asc"},
	}
	filteredFirst := request("user-2002", filtered)
	assertStatus(filteredFirst, http.StatusOK)
	filteredResult := decode(filteredFirst)
	if filteredResult.NextCursor == "" {
		t.Fatal("filtered drive page omitted nextCursor")
	}
	mutations := []struct {
		name   string
		change func(url.Values)
	}{
		{"scope", func(v url.Values) { v.Set("scope", "recursive"); v.Set("parentId", userRoot.String()) }},
		{"text", func(v url.Values) { v.Set("search", "beta") }},
		{"kind", func(v url.Values) { v.Set("kind", "folder") }},
		{"category", func(v url.Values) { v.Set("category", "image") }},
		{"date", func(v url.Values) { v.Set("updatedAfter", time.Now().UTC().Format(time.RFC3339)) }},
		{"sort", func(v url.Values) { v.Set("sort", "updatedAt") }},
	}
	for _, mutation := range mutations {
		t.Run("cursor rejects "+mutation.name, func(t *testing.T) {
			params, err := url.ParseQuery(filtered.Encode())
			if err != nil {
				t.Fatal(err)
			}
			params.Set("cursor", filteredResult.NextCursor)
			mutation.change(params)
			assertStatus(request("user-2002", params), http.StatusUnprocessableEntity)
		})
	}
	recursiveCursorParams := url.Values{"scope": {"recursive"}, "parentId": {userRoot.String()}, "limit": {"1"}, "kind": {"file"}, "cursor": {recursiveResult.NextCursor}}
	recursiveFolderMutation := url.Values{}
	for key, values := range recursiveCursorParams {
		recursiveFolderMutation[key] = append([]string(nil), values...)
	}
	recursiveFolderMutation.Set("parentId", userNestedFolder.String())
	assertStatus(request("user-2002", recursiveFolderMutation), http.StatusUnprocessableEntity)

	legacyPaged := url.Values{"parentId": {userRoot.String()}, "limit": {"1"}, "kind": {"file"}}
	legacyFirst := request("user-2002", legacyPaged)
	assertStatus(legacyFirst, http.StatusOK)
	legacyPage := decode(legacyFirst)
	if legacyPage.NextCursor == "" {
		t.Fatal("legacy folder page omitted nextCursor")
	}
	encodedCursor, err := base64.RawURLEncoding.DecodeString(legacyPage.NextCursor)
	if err != nil {
		t.Fatalf("decode emitted folder cursor: %v", err)
	}
	var legacyCursor map[string]json.RawMessage
	if err := json.Unmarshal(encodedCursor, &legacyCursor); err != nil {
		t.Fatalf("unmarshal emitted folder cursor: %v", err)
	}
	delete(legacyCursor, "scope")
	delete(legacyCursor, "folder_id")
	delete(legacyCursor, "fingerprint")
	legacyCursorJSON, err := json.Marshal(legacyCursor)
	if err != nil {
		t.Fatalf("marshal legacy folder cursor: %v", err)
	}
	oldFolderCursor := base64.RawURLEncoding.EncodeToString(legacyCursorJSON)
	legacyPaged.Set("cursor", oldFolderCursor)
	legacyContinuation := request("user-2002", legacyPaged)
	assertStatus(legacyContinuation, http.StatusOK)
	if names := fileNames(decode(legacyContinuation)); len(names) != 1 || names[0] != "beta.txt" {
		t.Fatalf("old-format folder cursor continuation = %v", names)
	}
	legacyPaged.Del("parentId")
	legacyPaged.Set("scope", "drive")
	assertStatus(request("user-2002", legacyPaged), http.StatusUnprocessableEntity)
	legacyPaged.Set("scope", "recursive")
	legacyPaged.Set("parentId", userRoot.String())
	assertStatus(request("user-2002", legacyPaged), http.StatusUnprocessableEntity)

	for _, invalid := range []url.Values{
		{"scope": {"drive"}, "path": {"UserRoot"}},
		{"scope": {"recursive"}, "parentId": {userRoot.String()}, "path": {"UserRoot"}},
		{"scope": {"drive"}, "parentId": {userRoot.String()}},
		{"scope": {"drive"}, "status": {"trashed"}},
		{"scope": {"recursive"}, "parentId": {userRoot.String()}, "status": {"trashed"}},
	} {
		assertStatus(request("user-2002", invalid), http.StatusUnprocessableEntity)
	}
}

type listingAuthenticator struct{}

func TestFileListingPageSize(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	// The seed emits one event per row; take the bulk event lane like catalog bulk writes.
	if _, err := db.Pool.Exec(ctx, `BEGIN;
SET LOCAL teldrive.event_bulk = 'on';
INSERT INTO users (user_id) VALUES (2002);
INSERT INTO files (id,user_id,name,kind,mime_type,size,status,mod_time,updated_at)
SELECT gen_random_uuid(),2002,'file-' || lpad(n::text,4,'0'),'file','text/plain',1,'active',now(),now()
FROM generate_series(1,2001) AS n;
COMMIT`); err != nil {
		t.Fatal(err)
	}
	handler := api.NewHandler(catalog.NewService(db.Pool, nil), uploads.NewService(db.Pool), nil, nil, health.NewService("test", db.Pool), 0, nil)
	server, err := api.NewServer(handler, api.NewSecurity(listingAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"folder", "drive"} {
		t.Run(scope, func(t *testing.T) {
			request := func(limit, cursor string) *httptest.ResponseRecorder {
				params := url.Values{"scope": {scope}, "sort": {"name"}, "order": {"asc"}}
				if limit != "" {
					params.Set("limit", limit)
				}
				if cursor != "" {
					params.Set("cursor", cursor)
				}
				return performRequest(t, server, http.MethodGet, "/v1/files?"+params.Encode(), nil, map[string]string{"Authorization": "Bearer user-2002"})
			}
			type page struct {
				Items      []struct{ Name string } `json:"items"`
				NextCursor string                  `json:"nextCursor"`
			}
			decode := func(response *httptest.ResponseRecorder) page {
				t.Helper()
				if response.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
				}
				var result page
				if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
					t.Fatal(err)
				}
				return result
			}
			if got := decode(request("", "")); len(got.Items) != 200 {
				t.Fatalf("default count=%d, want 200", len(got.Items))
			}
			first := decode(request("2000", ""))
			if len(first.Items) != 2000 || first.NextCursor == "" {
				t.Fatalf("first page count=%d cursor=%q", len(first.Items), first.NextCursor)
			}
			last := decode(request("2000", first.NextCursor))
			if len(last.Items) != 1 || last.Items[0].Name != "file-2001" {
				t.Fatalf("last page=%+v", last)
			}
			for _, limit := range []string{"0", "-1", "2001"} {
				if response := request(limit, ""); response.Code < 400 || response.Code >= 500 {
					t.Fatalf("limit=%s status=%d body=%s", limit, response.Code, response.Body.String())
				}
			}
		})
	}
}

// The row that a page ended with can be renamed or gone when the next page is asked for.
// The listing goes on from its old place, and never ends as if it were complete.
func TestListingGoesOnWhenItsLastRowIsGone(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (2002)"); err != nil {
		t.Fatal(err)
	}
	catalogService := catalog.NewService(db.Pool, nil)
	shareService, err := shares.NewService(db.Pool, catalogService)
	if err != nil {
		t.Fatal(err)
	}
	handler := api.NewHandler(catalogService, uploads.NewService(db.Pool), nil, nil, health.NewService("test", db.Pool), 0, nil).
		ConfigureDomains(nil, nil, nil, nil, shareService, nil)
	server, err := api.NewServer(handler, api.NewSecurity(listingAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	all := []string{"a folder", "b folder", "c folder", "d file", "e file", "f file"}
	for _, change := range []struct {
		name, sql string
	}{
		{"gone", "DELETE FROM files WHERE name = $1"},
		{"renamed", "UPDATE files SET name = 'z ' || name WHERE name = $1"},
	} {
		for _, listing := range []string{"folder", "recursive", "drive", "share"} {
			for limit := 1; limit < len(all); limit++ {
				for _, old := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/after %d/old cursor %t", change.name, listing, limit, old), func(t *testing.T) {
						if _, err := db.Pool.Exec(ctx, "DELETE FROM files"); err != nil {
							t.Fatal(err)
						}
						parent := uuid.New()
						if _, err := db.Pool.Exec(ctx, "INSERT INTO files (id,user_id,name,kind,status,mod_time) VALUES ($1,2002,' parent','folder','active',now())", parent); err != nil {
							t.Fatal(err)
						}
						if _, err := db.Pool.Exec(ctx, `INSERT INTO files (id,user_id,parent_id,name,kind,size,status,mod_time)
SELECT gen_random_uuid(),2002,$1,name,(CASE WHEN name LIKE '%folder' THEN 'folder' ELSE 'file' END)::file_kind,1,'active',now() FROM unnest($2::text[]) name`, parent, all); err != nil {
							t.Fatal(err)
						}
						path, params := "/v1/files", url.Values{"parentId": {parent.String()}, "scope": {listing}}
						switch listing {
						case "drive":
							params = url.Values{"scope": {"drive"}, "search": {"f"}}
						case "share":
							share, err := shareService.Create(ctx, shares.CreateInput{OwnerID: 2002, FileID: parent})
							if err != nil {
								t.Fatal(err)
							}
							path, params = "/v1/public/shares/"+share.Token+"/files", url.Values{}
						}
						page := func(size int, cursor string, status int) (names []string, next string) {
							params.Set("limit", strconv.Itoa(size))
							if cursor != "" {
								params.Set("cursor", cursor)
							}
							response := performRequest(t, server, http.MethodGet, path+"?"+params.Encode(), nil, map[string]string{"Authorization": "Bearer user-2002"})
							if response.Code != status {
								t.Fatalf("status %d, want %d: %s", response.Code, status, response.Body.String())
							}
							var got struct {
								Items      []struct{ Name string }
								NextCursor string
							}
							if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
								t.Fatal(err)
							}
							for _, item := range got.Items {
								names = append(names, item.Name)
							}
							return names, got.NextCursor
						}
						first, cursor := page(limit, "", http.StatusOK)
						if !slices.Equal(first, all[:limit]) || cursor == "" {
							t.Fatalf("first page %q, cursor %q", first, cursor)
						}
						if old {
							data, err := base64.RawURLEncoding.DecodeString(cursor)
							if err != nil {
								t.Fatal(err)
							}
							var fields map[string]any
							if err := json.Unmarshal(data, &fields); err != nil {
								t.Fatal(err)
							}
							delete(fields, "folder")
							if data, err = json.Marshal(fields); err != nil {
								t.Fatal(err)
							}
							cursor = base64.RawURLEncoding.EncodeToString(data)
						}
						if _, err := db.Pool.Exec(ctx, change.sql, all[limit-1]); err != nil {
							t.Fatal(err)
						}
						if old && change.name == "gone" {
							page(1000, cursor, http.StatusUnprocessableEntity)
							return
						}
						rest, _ := page(1000, cursor, http.StatusOK)
						rest = slices.DeleteFunc(rest, func(name string) bool { return strings.HasPrefix(name, "z ") })
						if !slices.Equal(rest, all[limit:]) {
							t.Fatalf("second page %q, want %q", rest, all[limit:])
						}
					})
				}
			}
		}
	}
}

func TestListFilesExactName(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (2002)"); err != nil {
		t.Fatal(err)
	}
	parent, other := uuid.New(), uuid.New()
	odd := "50%_a\\b ?#é.mkv"
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,parent_id,name,kind,mime_type,size,status,mod_time,updated_at,deleted_at) VALUES
($1,2002,NULL,'Parent','folder',NULL,NULL,'active',now(),now(),NULL),
($2,2002,NULL,'Other','folder',NULL,NULL,'active',now(),now(),NULL),
(gen_random_uuid(),2002,$1,'Foo.txt','file','text/plain',1,'active',now(),now(),NULL),
(gen_random_uuid(),2002,$1,'foo.txt','file','text/plain',1,'active',now(),now(),NULL),
(gen_random_uuid(),2002,$1,'Foo.txt.bak','file','text/plain',1,'active',now(),now(),NULL),
(gen_random_uuid(),2002,$1,$3,'file','video/x-matroska',1,'active',now(),now(),NULL),
(gen_random_uuid(),2002,$1,'50a','file','text/plain',1,'active',now(),now(),NULL),
(gen_random_uuid(),2002,$2,'Foo.txt','file','text/plain',1,'trashed',now(),now(),now())
`, parent, other, odd); err != nil {
		t.Fatal(err)
	}
	handler := api.NewHandler(catalog.NewService(db.Pool, nil), uploads.NewService(db.Pool), nil, nil, health.NewService("test", db.Pool), 0, nil)
	server, err := api.NewServer(handler, api.NewSecurity(listingAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	type listing struct {
		Items []struct {
			Name     string `json:"name"`
			ParentID string `json:"parentId"`
		} `json:"items"`
		NextCursor string `json:"nextCursor"`
	}
	list := func(params url.Values, wantStatus int) listing {
		t.Helper()
		response := performRequest(t, server, http.MethodGet, "/v1/files?"+params.Encode(), nil, map[string]string{"Authorization": "Bearer user-2002"})
		if response.Code != wantStatus {
			t.Fatalf("params=%v status=%d, want %d; body=%s", params, response.Code, wantStatus, response.Body.String())
		}
		var got listing
		if wantStatus == http.StatusOK {
			if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
		}
		return got
	}
	for _, tc := range []struct {
		params url.Values
		want   string
	}{
		{url.Values{"parentId": {parent.String()}, "name": {"Foo.txt"}}, "Foo.txt"},
		{url.Values{"parentId": {parent.String()}, "name": {odd}, "limit": {"1"}}, odd},
		{url.Values{"path": {"/Parent"}, "name": {"Foo.txt"}, "scope": {"folder"}}, "Foo.txt"},
		{url.Values{"path": {"/"}, "name": {"Parent"}}, "Parent"},
		{url.Values{"parentId": {parent.String()}, "name": {"FOO.TXT"}}, ""},
		{url.Values{"parentId": {parent.String()}, "name": {"50%"}}, ""},
		{url.Values{"parentId": {parent.String()}, "name": {"Foo.tx_"}}, ""},
		{url.Values{"parentId": {other.String()}, "name": {"Foo.txt"}}, ""},
	} {
		got := list(tc.params, http.StatusOK)
		if got.NextCursor != "" {
			t.Fatalf("params=%v returned cursor %q", tc.params, got.NextCursor)
		}
		if tc.want == "" {
			if len(got.Items) != 0 {
				t.Fatalf("params=%v items=%+v, want none", tc.params, got.Items)
			}
			continue
		}
		if len(got.Items) != 1 || got.Items[0].Name != tc.want {
			t.Fatalf("params=%v items=%+v, want exactly %q", tc.params, got.Items, tc.want)
		}
	}
	for _, params := range []url.Values{
		{"scope": {"recursive"}, "parentId": {parent.String()}, "name": {"x"}},
		{"scope": {"drive"}, "name": {"x"}},
		{"name": {"x"}},
		{"parentId": {parent.String()}, "name": {"x"}, "bookmarked": {"true"}},
		{"parentId": {parent.String()}, "name": {"x"}, "status": {"trashed"}},
		{"parentId": {parent.String()}, "name": {"x"}, "search": {"x"}},
		{"parentId": {parent.String()}, "name": {strings.Repeat("é", 128)}},
	} {
		list(params, http.StatusUnprocessableEntity)
	}
	if got := list(url.Values{"parentId": {parent.String()}, "name": {strings.Repeat("a", 255)}}, http.StatusOK); len(got.Items) != 0 {
		t.Fatalf("255-byte name items=%+v", got.Items)
	}

	// A forced generic plan proves the index serves cached prepared statements, not only custom plans.
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, statement := range []string{
		"SET LOCAL plan_cache_mode = force_generic_plan",
		"PREPARE exact_name(bigint, uuid, text) AS SELECT * FROM files WHERE user_id = $1 AND parent_id = $2::uuid AND name = $3 AND status = 'active'",
	} {
		if _, err := tx.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	var plan strings.Builder
	rows, err := tx.Query(ctx, "EXPLAIN EXECUTE exact_name(2002, '"+parent.String()+"', 'Foo.txt')")
	if err != nil {
		t.Fatal(err)
	}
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
	if _, err := tx.Exec(ctx, "DEALLOCATE exact_name"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan.String(), "files_unique_active_child_name_idx") {
		t.Fatalf("exact name plan does not use files_unique_active_child_name_idx:\n%s", plan.String())
	}
}

func (listingAuthenticator) AuthenticateBearer(_ context.Context, token string) (api.Identity, error) {
	switch token {
	case "user-2001":
		return api.Identity{UserID: 2001, Roles: []string{"user"}}, nil
	case "user-2002":
		return api.Identity{UserID: 2002, Roles: []string{"user"}}, nil
	default:
		return api.Identity{}, api.ErrUnauthenticated
	}
}
func (a listingAuthenticator) AuthenticateAPIKey(ctx context.Context, key string) (api.Identity, error) {
	return a.AuthenticateBearer(ctx, key)
}

func contains(value, substr string) bool { return strings.Contains(value, substr) }
