//go:build integration

package events_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tgdrive/teldrive/v2/internal/events"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestServiceDurableReplayNotificationsAndTickets(t *testing.T) {
	db := testpostgres.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001), (1002)"); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := events.Config{
		BatchSize:             10,
		MaxConnectionsPerUser: 5,
		Heartbeat:             20 * time.Millisecond,
		WriteTimeout:          time.Second,
		TicketTTL:             80 * time.Millisecond,
		CleanupInterval:       time.Hour,
		ConnectTimeout:        time.Second,
		PingInterval:          20 * time.Millisecond,
		ReconnectMin:          time.Millisecond,
		ReconnectMax:          10 * time.Millisecond,
	}
	first, err := events.NewService(db.Pool, logger, cfg)
	if err != nil {
		t.Fatalf("NewService(first) error = %v", err)
	}
	second, err := events.NewService(db.Pool, logger, cfg)
	if err != nil {
		t.Fatalf("NewService(second) error = %v", err)
	}
	if err := first.Start(ctx); err != nil {
		t.Fatalf("first.Start() error = %v", err)
	}
	if err := second.Start(ctx); err != nil {
		t.Fatalf("second.Start() error = %v", err)
	}
	defer closeService(t, first)
	defer closeService(t, second)

	firstWake, unsubscribeFirst, err := first.Subscribe(1001)
	if err != nil {
		t.Fatal(err)
	}
	defer unsubscribeFirst()
	secondWake, unsubscribeSecond, err := second.Subscribe(1001)
	if err != nil {
		t.Fatal(err)
	}
	defer unsubscribeSecond()
	otherWake, unsubscribeOther, err := first.Subscribe(1002)
	if err != nil {
		t.Fatal(err)
	}
	defer unsubscribeOther()

	var fileID string
	if err := db.Pool.QueryRow(ctx, `
		INSERT INTO files (user_id, name, kind, mod_time)
		VALUES (1001, 'first', 'folder', now())
		RETURNING id::text
	`).Scan(&fileID); err != nil {
		t.Fatalf("insert file: %v", err)
	}
	waitWake(t, firstWake, "first instance")
	waitWake(t, secondWake, "second instance")
	select {
	case <-otherWake:
		t.Fatal("event notification leaked to another user")
	case <-time.After(50 * time.Millisecond):
	}

	replayed, err := first.ListAfter(ctx, 1001, 0, nil)
	if err != nil {
		t.Fatalf("ListAfter() error = %v", err)
	}
	if len(replayed) != 1 || replayed[0].Type != "file.created" || replayed[0].ResourceID != fileID {
		t.Fatalf("replayed events = %#v", replayed)
	}
	cursor := replayed[0].ID

	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO files (user_id, name, kind, mod_time)
		VALUES (1001, 'rolled-back', 'folder', now())
	`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		t.Fatal(err)
	}
	select {
	case <-firstWake:
		t.Fatal("rolled-back mutation emitted a notification")
	case <-time.After(50 * time.Millisecond):
	}
	rows, err := first.ListAfter(ctx, 1001, cursor, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("rolled-back mutation created events: %#v", rows)
	}

	if _, err := db.Pool.Exec(ctx, "UPDATE files SET name = 'second', generation = generation + 1 WHERE id = $1", fileID); err != nil {
		t.Fatal(err)
	}
	waitWake(t, firstWake, "file update")
	rows, err = first.ListAfter(ctx, 1001, cursor, []string{"file.updated"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Type != "file.updated" {
		t.Fatalf("updated events = %#v", rows)
	}
	filtered, err := first.ListAfter(ctx, 1001, cursor, []string{"file.created"})
	if err != nil {
		t.Fatal(err)
	}
	if len(filtered) != 0 {
		t.Fatalf("event type filter returned %#v", filtered)
	}

	if _, err := db.Pool.Exec(ctx, "DELETE FROM user_events WHERE user_id = 1001"); err != nil {
		t.Fatal(err)
	}
	expired, err := first.CursorExpired(ctx, 1001, cursor)
	if err != nil {
		t.Fatal(err)
	}
	if !expired {
		t.Fatal("deleted replay cursor was not reported as expired")
	}
	if _, err := first.CursorExpired(ctx, 1001, rows[0].ID+1000); !errors.Is(err, events.ErrInvalidCursor) {
		t.Fatalf("future cursor error = %v", err)
	}

	ticket, err := first.IssueTicket(ctx, 1001)
	if err != nil {
		t.Fatalf("IssueTicket() error = %v", err)
	}
	if got, err := first.AuthenticateTicket(ctx, ticket.Value); err != nil || got != 1001 {
		t.Fatalf("AuthenticateTicket() = %d, %v", got, err)
	}
	if _, err := first.AuthenticateTicket(ctx, "invalid"); !errors.Is(err, events.ErrInvalidTicket) {
		t.Fatalf("invalid ticket error = %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if _, err := first.AuthenticateTicket(ctx, ticket.Value); !errors.Is(err, events.ErrInvalidTicket) {
		t.Fatalf("expired ticket error = %v", err)
	}

	closeService(t, first)
	var listeningChannels int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM pg_listening_channels()").Scan(&listeningChannels); err != nil {
		t.Fatalf("inspect pooled LISTEN state: %v", err)
	}
	if listeningChannels != 0 {
		t.Fatalf("pooled connection retained %d LISTEN subscriptions", listeningChannels)
	}
	if _, _, err := first.Subscribe(1001); !errors.Is(err, events.ErrServiceClosed) {
		t.Fatalf("closed service subscription error = %v", err)
	}
	if err := first.Start(ctx); !errors.Is(err, events.ErrServiceClosed) {
		t.Fatalf("closed service restart error = %v", err)
	}
	if _, err := first.IssueTicket(ctx, 1001); !errors.Is(err, events.ErrServiceClosed) {
		t.Fatalf("closed service ticket error = %v", err)
	}
}

// A client of the stream without mode=ordered drops two lists per event: that of the folder and
// that of its parent. It has to hear of each folder below and of the place an entry left.
func TestListAfterAddsWhatAClientOfPathsNeeds(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	service, err := events.NewService(db.Pool, slog.New(slog.DiscardHandler), events.Config{BatchSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{}
	insert := func(name, kind, parent string) {
		t.Helper()
		var id string
		if err := db.Pool.QueryRow(ctx, "INSERT INTO files (user_id, parent_id, name, kind, size, mod_time) VALUES (1001, nullif($1,'')::uuid, $2, $3::file_kind, CASE WHEN $3 = 'file' THEN 1 END, now()) RETURNING id::text", ids[parent], name, kind).Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids[name] = id
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	insert("top", "folder", "")
	insert("other", "folder", "")
	insert("season", "folder", "top")
	insert("deep", "folder", "season")
	insert("film", "file", "deep")
	cursor, err := service.CurrentCursor(ctx, 1001)
	if err != nil {
		t.Fatal(err)
	}
	step := func(want, sql string, args ...any) {
		t.Helper()
		if _, err := db.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
		list, err := service.ListAfter(ctx, 1001, cursor, nil)
		if err != nil || len(list) == 0 {
			t.Fatalf("ListAfter() = %v, %v", list, err)
		}
		var got []string
		for i, event := range list {
			var payload struct{ Name, ParentID, Kind string }
			if err := json.Unmarshal(event.Payload, &payload); err != nil {
				t.Fatal(err)
			}
			if (event.ID == 0) != (i < len(list)-1) || event.ResourceID != ids[payload.Name] {
				t.Errorf("event %d of %d = %+v", i, len(list), event)
			}
			for name, id := range ids {
				if id == payload.ParentID {
					payload.Name = name + "/" + payload.Name
				}
			}
			got = append(got, event.Type+" "+payload.Kind+" "+payload.Name)
		}
		cursor = list[len(list)-1].ID
		slices.Sort(got[:len(got)-1])
		if text := strings.Join(got, ","); text != want {
			t.Errorf("events %q, want %q", text, want)
		}
	}
	step("file.updated folder season/deep,file.updated folder top/season,file.updated folder other/season", "UPDATE files SET parent_id = $1 WHERE id = $2", ids["other"], ids["season"])
	ids["renamed"] = ids["season"]
	delete(ids, "season")
	step("file.updated folder renamed/deep,file.updated folder other/renamed", "UPDATE files SET name = 'renamed' WHERE id = $1", ids["renamed"])
	step("file.updated folder other/renamed", "UPDATE files SET mod_time = now() + interval '1 hour' WHERE id = $1", ids["renamed"])
	step("file.updated file deep/film", "UPDATE files SET size = 5 WHERE id = $1", ids["film"])
	tree := []string{ids["other"], ids["renamed"], ids["deep"], ids["film"]}
	step("file.trashed folder other/renamed,file.trashed folder renamed/deep,file.trashed folder other",
		"UPDATE files SET status = 'trashed', deleted_at = now() WHERE id = ANY($1::uuid[])", tree)
	if _, err := db.Pool.Exec(ctx, "DELETE FROM files WHERE id = ANY($1::uuid[])", tree); err != nil {
		t.Fatal(err)
	}
	purged := []string{"file.purged"}
	plain, err := service.ListAfter(ctx, 1001, cursor, purged)
	if err != nil {
		t.Fatal(err)
	}
	state, err := service.OrderedState(ctx, 1001)
	if err != nil {
		t.Fatal(err)
	}
	ordered, err := service.ListOrdered(ctx, state, 0, purged)
	if err != nil {
		t.Fatal(err)
	}
	if len(plain) != 3 || len(ordered) != 1 || ordered[0].ResourceID != ids["other"] {
		t.Errorf("purge: %d plain and %d ordered events, want one of each folder and one of the top one: %+v", len(plain), len(ordered), ordered)
	}
}

func waitWake(t *testing.T, wake <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-wake:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s notification", name)
	}
}

func closeService(t *testing.T, service *events.Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := service.Close(ctx); err != nil {
		t.Errorf("Close() error = %v", err)
	}
}
