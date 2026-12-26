package api

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

// The table takes only an array of bookmarks.
func TestPutFileViewStateWithoutBookmarksStoresAnEmptyList(t *testing.T) {
	id := uuid.New()
	pool := onepool.New(t, map[string]any{
		"GetFileForUser": &sqlcgen.File{ID: dbtypes.UUID(id), UserID: 7},
		"UpsertFileViewState": func(query string) any {
			if !strings.Contains(query, hex.EncodeToString([]byte("[]"))) {
				t.Errorf("query = %s", query)
			}
			return &sqlcgen.FileViewState{UserID: 7, FileID: dbtypes.UUID(id), ViewerKind: "ebook", Position: []byte("{}"), Preferences: []byte("{}"), Bookmarks: []byte("[]")}
		},
	})
	h := &Handler{Catalog: catalog.NewService(pool, nil)}
	ctx := principal.WithIdentity(t.Context(), principal.Identity{UserID: 7})
	if _, err := h.PutFileViewState(ctx, &gen.FileViewStateUpdate{Kind: gen.ViewerKindEbook}, gen.PutFileViewStateParams{FileId: apiUUID(id)}); err != nil {
		t.Fatal(err)
	}
}
