package telegramstore

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

// slowChunk is the wait for one chunk from which the log tells of it: a player has stood still.
const slowChunk = 10 * time.Second

type chunkTriesKey struct{}

// chunkTries are the requests to Telegram for one chunk, for the log, and whether its reader
// waits for it. A nil one notes nothing.
type chunkTries struct {
	started time.Time
	next    <-chan struct{} // closed when the reader has got all chunks before this one

	mu       sync.Mutex
	accounts []int64
	count    int
	answers  []chunkAnswer
}

// chunkAnswer counts the requests over one route which ended alike after about the same time.
type chunkAnswer struct {
	route string
	took  time.Duration
	says  string // the name of an error of Telegram
	count int
}

func noteTries(ctx context.Context, next <-chan struct{}) (context.Context, *chunkTries) {
	tries := &chunkTries{started: time.Now(), next: next}
	return context.WithValue(ctx, chunkTriesKey{}, tries), tries
}

func triesOf(ctx context.Context) *chunkTries {
	tries, _ := ctx.Value(chunkTriesKey{}).(*chunkTries)
	return tries
}

// timeAnswer runs send, one request over a route, and notes how long it took.
func timeAnswer(ctx context.Context, route string, send func() error) error {
	tries, started := triesOf(ctx), time.Now()
	err := send()
	if tries == nil {
		return err
	}
	took := time.Since(started)
	if took >= time.Second {
		took = took.Round(time.Second)
	} else {
		took = took.Round(100 * time.Millisecond)
	}
	answer := chunkAnswer{route: route, took: took, says: "ok"}
	if refused, ok := tgerr.As(err); ok {
		answer.says = refused.Type
	} else if err != nil {
		answer.says = "unanswered"
	}
	tries.mu.Lock()
	defer tries.mu.Unlock()
	tries.count++
	same := slices.IndexFunc(tries.answers, func(other chunkAnswer) bool {
		other.count = 0
		return other == answer
	})
	if same < 0 {
		tries.answers = append(tries.answers, answer)
		same = len(tries.answers) - 1
	}
	tries.answers[same].count++
	return err
}

func (t *chunkTries) account(id int64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !slices.Contains(t.accounts, id) {
		t.accounts = append(t.accounts, id)
	}
}

// awaited is closed when the reader waits for the chunk, and nil if that is not known.
func (t *chunkTries) awaited() <-chan struct{} {
	if t == nil {
		return nil
	}
	return t.next
}

func (t *chunkTries) waited() time.Duration { return time.Since(t.started) }

func (t *chunkTries) attrs() []slog.Attr {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var answers strings.Builder
	for i, answer := range t.answers {
		if i > 0 {
			answers.WriteString(", ")
		}
		fmt.Fprintf(&answers, "%s %s %s x%d", answer.route, answer.says, answer.took, answer.count)
	}
	return []slog.Attr{
		slog.Duration("waited", t.waited().Round(100*time.Millisecond)), slog.Int("tries", t.count),
		slog.String("answers", answers.String()), slog.Int("bots", max(1, len(t.accounts))),
	}
}

// log tells of a chunk that a reader waited long for. err is nil if it arrived.
func (t *chunkTries) log(ctx context.Context, message int64, plan telegramReadPlan, err error) {
	attrs := append([]slog.Attr{slog.Int64("message_id", message), slog.Int64("part_offset", plan.offset)}, t.attrs()...)
	if id := middleware.GetReqID(ctx); id != "" {
		attrs = append(attrs, slog.String("request_id", id))
	}
	if err != nil {
		attrs = append(attrs, logging.ErrorAttrs(err)...)
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "telegram.download_chunk_slow", attrs...)
}
