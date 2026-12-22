//go:build integration

package api_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	api "github.com/tgdrive/teldrive/v2/internal/api"
	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/health"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

// cancelAfterCommit cancels the server in the cache invalidation, which follows the commit.
type cancelAfterCommit struct {
	cache.Cacher
	cancel context.CancelFunc
}

func (c cancelAfterCommit) Delete(ctx context.Context, keys ...string) error {
	c.cancel()
	return c.Cacher.Delete(ctx, keys...)
}

// A committed change is reported as done although the request was cancelled. The second round is a client that
// repeats the change because it did not see that answer.
func TestCommittedMutationAnswersSuccessAfterCancel(t *testing.T) {
	db := testpostgres.New(t)
	if _, err := db.Pool.Exec(t.Context(), "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	addFolder := func(name string) string {
		t.Helper()
		id := uuid.New()
		if _, err := db.Pool.Exec(t.Context(), "INSERT INTO files (id,user_id,name,kind,encryption,status,mod_time) VALUES ($1,1001,$2,'folder',false,'active',now())", id, name); err != nil {
			t.Fatal(err)
		}
		return id.String()
	}
	send := func(method, path, body string) (status int, answer string, canceled bool) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		memory := cache.NewMemoryCache(1 << 20)
		defer memory.Close()
		catalogService := catalog.NewService(db.Pool, cancelAfterCommit{memory, cancel})
		uploadService := uploads.NewService(db.Pool)
		bindAPIReceiptPolicy(t, db.Pool, &apiMemoryStorage{}, catalogService, uploadService)
		routes, err := api.NewServer(api.NewHandler(catalogService, uploadService, nil, nil, health.NewService("test", db.Pool), 0, nil), api.NewSecurity(apiAuthenticator{}))
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewUnstartedServer(routes)
		server.Config.BaseContext = func(net.Listener) context.Context { return ctx }
		server.Start()
		defer server.Close()
		request, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer test-token")
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", uuid.NewString())
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		data, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, string(data), ctx.Err() != nil
	}

	target := addFolder("target")
	for _, test := range []struct {
		name, method, path, body string
		first, repeated          int
	}{
		{"delete", http.MethodDelete, "/v1/files/" + addFolder("trashed"), "", http.StatusNoContent, http.StatusNotFound},
		{"rename", http.MethodPatch, "/v1/files/" + addFolder("old"), `{"name":"new"}`, http.StatusOK, http.StatusOK},
		{"move", http.MethodPost, "/v1/files/" + addFolder("moved") + "/move", `{"parentId":"` + target + `","conflictPolicy":"fail"}`, http.StatusOK, http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			if status, body, canceled := send(test.method, test.path, test.body); status != test.first || !canceled {
				t.Errorf("status = %d, body %q, canceled %v; want %d after the cancel", status, body, canceled, test.first)
			}
			if status, body, _ := send(test.method, test.path, test.body); status != test.repeated {
				t.Errorf("repeated: status = %d, body %q; want %d", status, body, test.repeated)
			}
		})
	}
}
