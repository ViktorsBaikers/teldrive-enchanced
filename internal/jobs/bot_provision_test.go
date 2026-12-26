package jobs

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

type knownBot struct{}

func (knownBot) Verify(context.Context, string) (bots.Identity, error) {
	return bots.Identity{ID: 777, Username: "bot777"}, nil
}

type invitedChannels struct {
	mu    sync.Mutex
	ids   []int64
	fails map[int64]error
}

func (i *invitedChannels) InviteBot(_ context.Context, _ int64, _ telegramstore.ChannelBot, channelIDs []int64) (map[int64]error, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	answers := make(map[int64]error, len(channelIDs))
	for _, channelID := range channelIDs {
		i.ids = append(i.ids, channelID)
		answers[channelID] = i.fails[channelID]
	}
	return answers, nil
}

func provisionWorker(t *testing.T, inviter *invitedChannels, answers map[string]any) *BotProvisionWorker {
	t.Helper()
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	token, err := cipher.Seal("bot-token", []byte("777:secret"))
	if err != nil {
		t.Fatal(err)
	}
	if bot, ok := answers["GetBot"].(*sqlcgen.Bot); ok {
		bot.TokenCiphertext = token
	}
	pool := onepool.New(t, answers)
	service, err := bots.NewService(pool, cipher, knownBot{})
	if err != nil {
		t.Fatal(err)
	}
	return NewBotProvisionWorker(pool, service, inviter)
}

func TestBotProvisionIsRepeatedForHours(t *testing.T) {
	var waits time.Duration
	job := &rivertype.JobRow{}
	for range (BotProvisionArgs{}).InsertOpts().MaxAttempts - 1 {
		waits += time.Until((&river.DefaultClientRetryPolicy{}).NextRetry(job))
		job.Errors = append(job.Errors, rivertype.AttemptError{})
	}
	if waits < 3*time.Hour || waits > 6*time.Hour {
		t.Fatalf("the attempts are spread over %s, want hours", waits)
	}
}

// The owner can only delete a bot to switch it off; an attempt hours later must respect that.
func TestLateBotProvisionLeavesADeletedBotAlone(t *testing.T) {
	inviter := &invitedChannels{}
	worker := provisionWorker(t, inviter, map[string]any{
		"ListChannels": &sqlcgen.Channel{UserID: 1001, ChannelID: 9001}, "ActivateBot": &sqlcgen.Bot{UserID: 1001, BotID: 777},
	})
	job := &river.Job[BotProvisionArgs]{JobRow: &rivertype.JobRow{}, Args: BotProvisionArgs{UserID: 1001, BotIDs: []int64{777}}}
	var ended *river.JobCancelError
	if err := worker.Work(t.Context(), job); !errors.As(err, &ended) || slices.Contains(inviter.ids, 9001) {
		t.Fatalf("Work() = %v after inviting to %v; want no further attempt and no invitation", err, inviter.ids)
	}
}

// A bot that only a new channel refused was in use for all others, even for one that is gone by now.
func TestBotIsOnWhenItIsInAllChannelsThatExist(t *testing.T) {
	queued, wait, gone, group := time.Now(), errors.New("no connection"), fmt.Errorf("%w: CHANNEL_INVALID", telegramstore.ErrInvalidChannel), telegramstore.ErrNotBroadcast
	for _, tc := range []struct {
		name    string
		known   []int64
		created time.Time
		answers map[int64]error
		attempt int
		invited []int64
		fails   bool
	}{
		{"left out", []int64{9001}, queued.Add(-time.Hour), map[int64]error{9001: wait}, goneAttempts, []int64{9002}, false},
		{"added by the owner", nil, queued.Add(-time.Hour), map[int64]error{9001: wait}, goneAttempts, []int64{9001, 9002}, true},
		{"deleted and added again", []int64{9001}, queued.Add(time.Hour), map[int64]error{9001: wait}, goneAttempts, []int64{9001, 9002}, true},
		{"one gone", nil, queued.Add(-time.Hour), map[int64]error{9001: gone}, goneAttempts, []int64{9001, 9002}, false},
		{"one missing so far", nil, queued.Add(-time.Hour), map[int64]error{9001: gone}, goneAttempts - 1, []int64{9001, 9002}, true},
		{"one gone, the other is a group", nil, queued.Add(-time.Hour), map[int64]error{9001: gone, 9002: group}, goneAttempts, []int64{9001, 9002}, true},
		{"only a group", nil, queued.Add(-time.Hour), map[int64]error{9001: group, 9002: group}, 1, []int64{9001, 9002}, false},
		{"all gone", nil, queued.Add(-time.Hour), map[int64]error{9001: gone, 9002: gone}, goneAttempts, []int64{9001, 9002}, true},
		{"one gone, one for the moment", nil, queued.Add(-time.Hour), map[int64]error{9001: gone, 9002: wait}, goneAttempts, []int64{9001, 9002}, true},
		{"new one gone, known one there", []int64{9001}, queued.Add(-time.Hour), map[int64]error{9002: gone}, goneAttempts, []int64{9002}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inviter := &invitedChannels{fails: tc.answers}
			bot := &sqlcgen.Bot{UserID: 1001, BotID: 777, CreatedAt: pgtype.Timestamptz{Time: tc.created, Valid: true}}
			worker := provisionWorker(t, inviter, map[string]any{
				"ListChannels": []any{&sqlcgen.Channel{UserID: 1001, ChannelID: 9002}, &sqlcgen.Channel{UserID: 1001, ChannelID: 9001}},
				"GetBot":       bot, "ActivateBot": bot,
			})
			job := &river.Job[BotProvisionArgs]{JobRow: &rivertype.JobRow{CreatedAt: queued, Attempt: tc.attempt}, Args: BotProvisionArgs{UserID: 1001, BotIDs: []int64{777}, Known: tc.known}}
			err := worker.Work(t.Context(), job)
			slices.Sort(inviter.ids)
			if (err != nil) != tc.fails || !slices.Equal(inviter.ids, tc.invited) {
				t.Fatalf("Work() = %v after inviting to %v, want %v", err, inviter.ids, tc.invited)
			}
		})
	}
}
