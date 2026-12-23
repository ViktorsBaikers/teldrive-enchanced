//go:build integration

package jobs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/testutil/querytrace"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

// Open uploads of other clients do not concern an import. An upload that lost its destination
// stops it, because nobody knows where that file belongs.
func TestImportIsStoppedByAnUnknownDestinationOnly(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	modTime := time.Now().UTC().Truncate(time.Second)
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO upload_sessions (user_id,name,expected_size,mime_type,mod_time,encryption,conflict_policy,part_size,expires_at)
SELECT 1001, CASE WHEN value <= 20 THEN 'target.bin' ELSE 'other-' || value END, 10, 'application/octet-stream', $1, false, 'replace', 16777216, now() + interval '1 day'
FROM generate_series(1,500) AS value`, modTime); err != nil {
		t.Fatal(err)
	}
	config, err := pgxpool.ParseConfig(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	tracer := &querytrace.Counter{}
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	worker := &UploadSourceWorker{queries: sqlcgen.New(pool), uploads: uploads.NewService(pool)}
	check := func() error {
		return worker.refuseUnknownDestination(ctx, 1001, nil, "target.bin", UploadFileSource{
			Size: 10, MIMEType: "application/octet-stream", ModTime: modTime, HasModTime: true,
		}, false)
	}
	if err := check(); err != nil {
		t.Fatalf("open uploads of other clients: %v", err)
	}
	if lookups, others := tracer.Count("FindResumableUploadSessions"), tracer.Count("GetUploadSessionForUser")+tracer.Count("ListUploadPartsByUploadIDs"); lookups != 1 || others != 0 {
		t.Fatalf("queries = %d lookups and %d others, want 1 and 0", lookups, others)
	}
	var unknown uuid.UUID
	if err := db.Pool.QueryRow(ctx, `
UPDATE upload_sessions SET terminal_failure_code='upload_destination_unknown'
WHERE id=(SELECT id FROM upload_sessions WHERE name='target.bin' LIMIT 1) RETURNING id`).Scan(&unknown); err != nil {
		t.Fatal(err)
	}
	if err := check(); !errors.Is(err, uploads.ErrParentUnavailable) {
		t.Fatalf("unknown destination %s: %v, want %v", unknown, err, uploads.ErrParentUnavailable)
	}
}
