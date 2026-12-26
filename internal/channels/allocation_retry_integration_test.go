//go:build integration

package channels_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

// finishingCreator fails to add the bots refusals times. during runs while a channel is being made.
type finishingCreator struct {
	fakeCreator
	refusals atomic.Int32
	during   func(channelID int64)
	bots     *telegramstore.ChannelBots
}

func (f *finishingCreator) Create(ctx context.Context, userID int64, name string) (channels.RemoteChannel, error) {
	remote, err := f.fakeCreator.Create(ctx, userID, name)
	if err != nil {
		return remote, err
	}
	return f.Finish(ctx, userID, remote.ID)
}

func (f *finishingCreator) Finish(_ context.Context, _, channelID int64) (channels.RemoteChannel, error) {
	if f.during != nil {
		f.during(channelID)
	}
	remote := channels.RemoteChannel{ID: channelID, Name: "storage", Bots: f.bots}
	if f.refusals.Add(-1) >= 0 {
		return remote, errors.New("bot refused")
	}
	return remote, nil
}

func TestWaitingUploadsGoOnWithOneUnfinishedChannel(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &finishingCreator{fakeCreator: fakeCreator{nextID: 9100}}
	creator.refusals.Store(3)
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})
	var failed atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if id, err := svc.Resolve(context.Background(), 1001, 0); err != nil {
				failed.Add(1)
			} else if id != 9101 {
				t.Errorf("Resolve() = %d, want 9101", id)
			}
		})
	}
	wg.Wait()
	if creator.createCalls() != 1 || failed.Load() != 3 {
		t.Fatalf("created %d channels with %d failed uploads, want 1 and 3", creator.createCalls(), failed.Load())
	}
}

func TestUnfinishedChannelThatTheOwnerRegisteredIsSelected(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &finishingCreator{fakeCreator: fakeCreator{nextID: 9100}}
	creator.refusals.Store(1)
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})
	if _, err := svc.Resolve(t.Context(), 1001, 0); err == nil {
		t.Fatal("Resolve() succeeded without the bots")
	}
	if _, err := svc.Sync(t.Context(), 1001, []channels.RemoteChannel{{ID: 9101, Name: "found"}}); err != nil {
		t.Fatal(err)
	}
	if id, err := svc.Resolve(t.Context(), 1001, 0); err != nil || id != 9101 || creator.createCalls() != 1 {
		t.Fatalf("Resolve() = %d, %v after %d creations, want 9101 after 1", id, err, creator.createCalls())
	}
	var selected int64
	if err := db.Pool.QueryRow(t.Context(), "SELECT channel_id FROM channels WHERE user_id=1001 AND selected").Scan(&selected); err != nil || selected != 9101 {
		t.Fatalf("selected channel = %d, %v", selected, err)
	}
}

func enabledBots(t *testing.T, pool *pgxpool.Pool) []int64 {
	t.Helper()
	rows, err := sqlcgen.New(pool).ListEnabledBots(context.Background(), 1001)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, row := range rows {
		ids = append(ids, row.BotID)
	}
	return ids
}

func insertBot(t *testing.T, pool *pgxpool.Pool, botID int64) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), "INSERT INTO bots (bot_id, user_id, token_ciphertext, enabled) VALUES ($1, 1001, 'x', true)", botID); err != nil {
		t.Fatal(err)
	}
}

// Whoever can see the new channel must not see a bot any more that is not in it.
func TestNewChannelAndItsMissingBotsAppearTogether(t *testing.T) {
	for _, admin := range []bool{false, true} {
		t.Run(fmt.Sprintf("admin=%v", admin), func(t *testing.T) {
			db := testpostgres.New(t)
			seedChannelOwner(t, db.Pool, 1001)
			insertChannel(t, db.Pool, 1001, 9001, true)
			insertStoredPart(t, db.Pool, 1001, 9001, 1)
			members := []int64{11, 14, 15, 16, 17, 18}
			for _, id := range append([]int64{12}, members...) {
				insertBot(t, db.Pool, id)
			}
			creator := &finishingCreator{
				fakeCreator: fakeCreator{nextID: 9100}, bots: &telegramstore.ChannelBots{Members: members, Refused: map[int64]error{12: errors.New("rpc error code 400: ADMINS_TOO_MUCH")}},
				during: func(int64) {
					if got := enabledBots(t, db.Pool); len(got) != 7 {
						t.Errorf("enabled bots before the channel exists = %v", got)
					}
					insertBot(t, db.Pool, 13) // enabled too late for the new channel
				},
			}
			svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})
			watched := make(chan error, 1)
			stop := make(chan struct{})
			go func() {
				for {
					var wrong bool
					err := db.Pool.QueryRow(context.Background(), "SELECT EXISTS(SELECT 1 FROM channels WHERE channel_id=9101) AND EXISTS(SELECT 1 FROM bots WHERE enabled AND bot_id IN (12, 13))").Scan(&wrong)
					if err == nil && wrong {
						err = errors.New("a bot outside the channel was enabled")
					}
					select {
					case <-stop:
						watched <- err
						return
					default:
						if err != nil {
							watched <- err
							return
						}
					}
				}
			}()
			var err error
			if admin {
				_, err = svc.Create(t.Context(), 1001, "by hand", false)
			} else {
				_, err = svc.Resolve(t.Context(), 1001, 0)
			}
			close(stop)
			if err != nil {
				t.Fatal(err)
			}
			if err := <-watched; err != nil {
				t.Fatal(err)
			}
			if got := enabledBots(t, db.Pool); !slices.Equal(got, members) {
				t.Fatalf("enabled bots = %v, want only the members %v", got, members)
			}
			bot, err := sqlcgen.New(db.Pool).GetBot(t.Context(), sqlcgen.GetBotParams{UserID: 1001, BotID: 12})
			if err != nil || !strings.Contains(bot.LastError.String, "ADMINS_TOO_MUCH") {
				t.Fatalf("refused bot = %+v, %v; want the reason", bot, err)
			}
			created := []*sqlcgen.Channel{{ChannelID: 9101}}
			if result := bots.Report(bot, created).Channels[9101]; result.Reason != bots.FailureTooManyAdmins {
				t.Fatalf("answer for the refused bot = %+v", result)
			}
			member, err := sqlcgen.New(db.Pool).GetBot(t.Context(), sqlcgen.GetBotParams{UserID: 1001, BotID: 11})
			if err != nil || bots.Report(member, created).Channels[9101].State != bots.ChannelAdministrator {
				t.Fatalf("answer for a member = %+v, %v", member, err)
			}
		})
	}
}

func TestChannelThatTheOwnerSelectsMeanwhileStaysSelected(t *testing.T) {
	for _, many := range []bool{false, true} {
		for _, full := range []bool{false, true} {
			t.Run(fmt.Sprintf("many=%v/full=%v", many, full), func(t *testing.T) {
				db := testpostgres.New(t)
				seedChannelOwner(t, db.Pool, 1001)
				insertChannel(t, db.Pool, 1001, 9001, true)
				insertStoredPart(t, db.Pool, 1001, 9001, 1)
				insertChannel(t, db.Pool, 1001, 9003, false)
				want := int64(9003)
				if full {
					insertStoredPart(t, db.Pool, 1001, 9003, 2)
					want = 9101
				}
				creator := &finishingCreator{fakeCreator: fakeCreator{nextID: 9100}}
				svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})
				creator.during = func(int64) {
					if _, err := svc.Select(context.Background(), 1001, 9003); err != nil {
						t.Error(err)
					}
				}
				var id int64
				var err error
				if many {
					var ids []int64
					if ids, err = svc.ResolveMany(t.Context(), 1001, 1); err == nil {
						id = ids[0]
					}
				} else {
					id, err = svc.Resolve(t.Context(), 1001, 0)
				}
				if err != nil || id != want || creator.createCalls() != 1 {
					t.Fatalf("channel = %d, %v after %d creations, want %d", id, err, creator.createCalls(), want)
				}
				var registered bool
				if err := db.Pool.QueryRow(t.Context(), "SELECT EXISTS(SELECT 1 FROM channels WHERE channel_id=9101)").Scan(&registered); err != nil || !registered {
					t.Fatalf("the new channel is not registered: %v", err)
				}
			})
		}
	}
}
