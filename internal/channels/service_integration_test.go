//go:build integration

package channels_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestResolveSelectedAndExplicitChannels(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertChannel(t, db.Pool, 2002, 9002, true)
	creator := &fakeCreator{nextID: 9100}
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 2, AutoCreate: true})

	selected, err := svc.Resolve(context.Background(), 1001, 0)
	if err != nil || selected != 9001 {
		t.Fatalf("Resolve selected = %d, %v", selected, err)
	}
	explicit, err := svc.Resolve(context.Background(), 1001, 9001)
	if err != nil || explicit != 9001 {
		t.Fatalf("Resolve explicit = %d, %v", explicit, err)
	}
	if _, err := svc.Resolve(context.Background(), 1001, 9002); !errors.Is(err, channels.ErrInvalidChannel) {
		t.Fatalf("foreign channel error = %v", err)
	}
	if creator.createCalls() != 0 {
		t.Fatalf("unexpected channel creation count %d", creator.createCalls())
	}
}

func TestConcurrentRolloverCreatesOneChannel(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &fakeCreator{nextID: 9100}
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true, NamePrefix: "rollover"})

	const callers = 12
	results := make(chan int64, callers)
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			id, err := svc.Resolve(context.Background(), 1001, 0)
			if err != nil {
				errs <- err
				return
			}
			results <- id
		})
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("Resolve() error = %v", err)
	}
	for id := range results {
		if id != 9101 {
			t.Fatalf("resolved channel = %d, want 9101", id)
		}
	}
	if creator.createCalls() != 1 {
		t.Fatalf("created %d channels, want 1", creator.createCalls())
	}

	var selectedCount int
	if err := db.Pool.QueryRow(context.Background(), "SELECT count(*) FROM channels WHERE user_id = $1 AND selected", 1001).Scan(&selectedCount); err != nil {
		t.Fatal(err)
	}
	if selectedCount != 1 {
		t.Fatalf("selected channel count = %d", selectedCount)
	}
}

// Replicas have separate in-process gates, so only the session advisory lock
// serializes their rollovers. This holds on a direct PostgreSQL connection;
// transaction-mode poolers do not keep session locks (see deployment docs).
func TestConcurrentReplicaRolloverCreatesOneChannel(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &fakeCreator{nextID: 9100, delay: 50 * time.Millisecond}
	const replicas = 4
	services := make([]*channels.Service, replicas)
	for i := range services {
		pool, err := pgxpool.New(context.Background(), db.URL)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		services[i] = channels.NewService(pool, creator, channels.Config{PartLimit: 1, AutoCreate: true, NamePrefix: "rollover"})
	}
	results := make(chan int64, replicas*3)
	errs := make(chan error, replicas*3)
	var wg sync.WaitGroup
	for _, svc := range services {
		for range 3 {
			wg.Go(func() {
				id, err := svc.Resolve(context.Background(), 1001, 0)
				if err != nil {
					errs <- err
					return
				}
				results <- id
			})
		}
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("Resolve() error = %v", err)
	}
	for id := range results {
		if id != 9101 {
			t.Fatalf("resolved channel = %d, want 9101", id)
		}
	}
	if creator.createCalls() != 1 {
		t.Fatalf("created %d channels, want 1", creator.createCalls())
	}
	var channelCount int
	if err := db.Pool.QueryRow(context.Background(), "SELECT count(*) FROM channels WHERE user_id = $1", 1001).Scan(&channelCount); err != nil {
		t.Fatal(err)
	}
	if channelCount != 2 {
		t.Fatalf("channel rows = %d, want 2", channelCount)
	}
}

func TestExplicitFullChannelDoesNotRollover(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &fakeCreator{nextID: 9100}
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})

	if _, err := svc.Resolve(context.Background(), 1001, 9001); !errors.Is(err, channels.ErrChannelFull) {
		t.Fatalf("Resolve() error = %v, want ErrChannelFull", err)
	}
	if creator.createCalls() != 0 {
		t.Fatalf("explicit resolution created %d channels", creator.createCalls())
	}
}

func TestResolveManyAllocatesAcrossChannelCapacity(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &fakeCreator{nextID: 9100}
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 2, AutoCreate: true})

	resolved, err := svc.ResolveMany(context.Background(), 1001, 5)
	if err != nil {
		t.Fatalf("ResolveMany() error = %v", err)
	}
	want := []int64{9001, 9101, 9101, 9102, 9102}
	if len(resolved) != len(want) {
		t.Fatalf("resolved channels = %#v, want %#v", resolved, want)
	}
	for index := range want {
		if resolved[index] != want[index] {
			t.Fatalf("resolved channels = %#v, want %#v", resolved, want)
		}
	}
	if creator.createCalls() != 2 {
		t.Fatalf("created %d channels, want 2", creator.createCalls())
	}
}

// A finished upload is in both part tables until its session is cleaned up, and a part that is still
// being sent has no message yet. Neither may change when the next channel starts.
func TestChannelCapacityCountsEachStoredMessageOnce(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertChannel(t, db.Pool, 2002, 9002, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	insertStoredPart(t, db.Pool, 1001, 9001, 2)
	insertStoredPart(t, db.Pool, 2002, 9002, 3)
	uploadID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO upload_sessions (id, user_id, name, expected_size, mod_time, state, expires_at, part_size, conflict_policy)
VALUES ($1, 1001, 'upload.bin', 4, now(), 'open', now() + interval '1 hour', 1048576, 'rename')`, uploadID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO upload_parts (upload_id, part_no, channel_id, message_id, plain_size, stored_size, state)
VALUES ($1, 1, 9001, 2, 1, 1, 'stored'), ($1, 2, 9001, 3, 1, 1, 'stored'), ($1, 3, 9001, NULL, 1, NULL, 'reserved')`, uploadID); err != nil {
		t.Fatal(err)
	}
	if count, err := sqlcgen.New(db.Pool).CountChannelStoredMessages(ctx, 9001); err != nil || count != 3 {
		t.Fatalf("stored messages = %d, %v, want 3", count, err)
	}
	creator := &fakeCreator{nextID: 9100}
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 4, AutoCreate: true})
	if resolved, err := svc.ResolveMany(ctx, 1001, 2); err != nil || !slices.Equal(resolved, []int64{9001, 9101}) {
		t.Fatalf("ResolveMany() = %v, %v, want one part in 9001 and one in 9101", resolved, err)
	}
}

// Near the limit a count is dear, and an open page asks every minute. An upload must count each time.
func TestUploadsBlockedKeepsTheCountForAWhile(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertChannel(t, db.Pool, 1001, 9002, false)
	insertStoredPart(t, db.Pool, 1001, 9002, 1)
	svc := channels.NewService(db.Pool, &fakeCreator{}, channels.Config{PartLimit: 1})
	memory := cache.NewMemoryCache(1 << 20)
	svc.SetCache(memory)
	if _, blocked, err := svc.UploadsBlocked(ctx, 1001); blocked != nil || err != nil {
		t.Fatalf("an empty channel: %v, %v", blocked, err)
	}
	insertStoredPart(t, db.Pool, 1001, 9001, 2)
	if _, blocked, err := svc.UploadsBlocked(ctx, 1001); blocked != nil || err != nil {
		t.Errorf("the page counted again: %v, %v", blocked, err)
	}
	if _, err := svc.Resolve(ctx, 1001, 0); !errors.Is(err, channels.ErrAutoCreateOff) {
		t.Errorf("an upload got an old count: %v", err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE channels SET selected = false; UPDATE channels SET selected = true WHERE channel_id = 9002"); err != nil {
		t.Fatal(err)
	}
	if _, blocked, err := svc.UploadsBlocked(ctx, 1001); !errors.Is(blocked, channels.ErrAutoCreateOff) || err != nil {
		t.Errorf("another channel got the count of the first: %v, %v", blocked, err)
	}
}

func TestNearlyFullTellsSinceWhen(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	for message := range int64(3) {
		insertStoredPart(t, db.Pool, 1001, 9001, message+1)
	}
	if full, err := channels.NewService(db.Pool, nil, channels.Config{PartLimit: 5}).NearlyFull(ctx, 1001); full != nil || err != nil {
		t.Fatalf("60 percent: %+v, %v", full, err)
	}
	insertStoredPart(t, db.Pool, 1001, 9001, 4)
	insertStoredPart(t, db.Pool, 1001, 9001, 5)
	if _, err := db.Pool.Exec(ctx, "UPDATE file_parts SET created_at = '2026-01-01T00:00:00Z'::timestamptz + message_id * interval '1 day'"); err != nil {
		t.Fatal(err)
	}
	full, err := channels.NewService(db.Pool, nil, channels.Config{PartLimit: 6, AutoCreate: true}).NearlyFull(ctx, 1001)
	if err != nil || full == nil || full.Channel.ChannelID != 9001 || !full.AutoCreate || full.UsedParts != 5 ||
		!full.Since.Equal(time.Date(2026, 1, 6, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("83 percent: %+v, %v", full, err)
	}
	unlimited := channels.NewService(db.Pool, nil, channels.Config{})
	if full, err := unlimited.NearlyFull(ctx, 1001); full != nil || err != nil {
		t.Errorf("without a limit: %+v, %v", full, err)
	}
	if fill, err := unlimited.Fill(ctx, 9001); err != nil || fill != (channels.Fill{UsedParts: 5}) {
		t.Errorf("Fill() = %+v, %v", fill, err)
	}
}

func TestRolloverCompensatesDatabaseFailure(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertChannel(t, db.Pool, 1001, 9999, false)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &fakeCreator{fixedID: 9999}
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})

	if _, err := svc.Resolve(context.Background(), 1001, 0); err == nil {
		t.Fatal("expected database conflict")
	}
	if creator.deleteCalls() != 0 {
		t.Fatalf("automatic deletes = %d, want 0", creator.deleteCalls())
	}
	var selected int64
	if err := db.Pool.QueryRow(context.Background(), "SELECT channel_id FROM channels WHERE user_id=1001 AND selected").Scan(&selected); err != nil || selected != 9001 {
		t.Fatalf("existing selection changed: %d, %v", selected, err)
	}
	var retained bool
	if err := db.Pool.QueryRow(context.Background(), "SELECT EXISTS(SELECT 1 FROM channels WHERE user_id=1001 AND channel_id=9999)").Scan(&retained); err != nil || !retained {
		t.Fatalf("conflicting existing registration lost: %v", err)
	}
}

func seedChannelOwner(t testing.TB, pool *pgxpool.Pool, userID int64) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT DO NOTHING", userID); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	if userID != 2002 {
		if _, err := pool.Exec(context.Background(), "INSERT INTO users (user_id) VALUES (2002) ON CONFLICT DO NOTHING"); err != nil {
			t.Fatalf("seed secondary user: %v", err)
		}
	}
}

func insertChannel(t testing.TB, pool *pgxpool.Pool, userID, channelID int64, selected bool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), "INSERT INTO channels (channel_id, user_id, name, selected) VALUES ($1, $2, $3, $4)", channelID, userID, "storage", selected); err != nil {
		t.Fatalf("insert channel: %v", err)
	}
}

func insertStoredPart(t testing.TB, pool *pgxpool.Pool, userID, channelID, messageID int64) {
	t.Helper()
	fileID := uuid.New()
	if _, err := pool.Exec(context.Background(), `
INSERT INTO files (id, user_id, name, kind, mime_type, size, encryption, status, mod_time)
VALUES ($1, $2, $1::uuid::text || '.bin', 'file', 'application/octet-stream', 1, false, 'active', now())`, fileID, userID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	if _, err := pool.Exec(context.Background(), `
INSERT INTO file_parts (file_id, part_no, channel_id, message_id, plain_size, stored_size)
VALUES ($1, 1, $2, $3, 1, 1)`, fileID, channelID, messageID); err != nil {
		t.Fatalf("insert stored part: %v", err)
	}
}

type fakeCreator struct {
	mu      sync.Mutex
	nextID  int64
	fixedID int64
	creates int
	deletes int
	delay   time.Duration
}

func (f *fakeCreator) Create(_ context.Context, _ int64, name string) (channels.RemoteChannel, error) {
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	if f.fixedID != 0 {
		return channels.RemoteChannel{ID: f.fixedID, Name: name}, nil
	}
	f.nextID++
	return channels.RemoteChannel{ID: f.nextID, Name: name}, nil
}

func (f *fakeCreator) Delete(context.Context, int64, int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes++
	return nil
}

func (f *fakeCreator) createCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.creates
}

func (f *fakeCreator) deleteCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deletes
}
