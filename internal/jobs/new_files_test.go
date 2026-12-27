package jobs

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// countingTelegram takes limit requests within the time per, and refuses the others for 31 seconds. A
// channel shows all messages but the gone ones, or nothing at all.
type countingTelegram struct {
	telegramstore.DocumentMessageLister
	limit    int
	per      time.Duration
	sent     []time.Time
	largest  int
	refused  int
	asked    map[int64]int
	gone     []int64
	silent   []int64 // no answer about these
	other    bool    // the listing has only messages without a document
	empty    int64   // the listing has only this message, and its document has no content
	dark     bool
	answered func()
	denied   func(user int64) error
	last     time.Time
	opens    time.Time // the end of the last flood wait
	hasty    int       // requests that came before lookupInterval or the flood wait was over
	patient  int       // requests that would wait out a flood
}

var floodWaitMark = strings.TrimPrefix(fmt.Sprint(telegramstore.WithoutFloodWait(context.Background())), "context.Background")

func (c *countingTelegram) take(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	if !c.last.IsZero() && now.Sub(c.last) < lookupInterval || now.Before(c.opens) {
		c.hasty++
	}
	if !strings.Contains(fmt.Sprint(ctx), floodWaitMark) {
		c.patient++
	}
	c.last = now
	if n := len(c.sent) - c.limit; c.limit == 0 || n >= 0 && time.Since(c.sent[n]) < c.per {
		c.refused++
		c.opens = now.Add(31 * time.Second)
		return fmt.Errorf("run: %w", &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 31})
	}
	c.sent = append(c.sent, time.Now())
	return nil
}

func (c *countingTelegram) DocumentsExist(ctx context.Context, user, _ int64, ids []int64) (map[int64]bool, error) {
	if c.denied != nil {
		if err := c.denied(user); err != nil {
			c.refused++
			return nil, err
		}
	}
	c.largest = max(c.largest, len(ids))
	if err := c.take(ctx); err != nil {
		return nil, err
	}
	exist := make(map[int64]bool)
	for _, id := range ids {
		if slices.Contains(c.silent, id) {
			continue
		}
		exist[id] = !c.dark && !slices.Contains(c.gone, id)
		c.asked[id]++
	}
	if c.answered != nil {
		c.answered()
	}
	return exist, nil
}

func (c *countingTelegram) ListDocumentMessages(ctx context.Context, _ telegramstore.ListDocumentMessagesRequest) (telegramstore.DocumentMessagePage, error) {
	page := telegramstore.DocumentMessagePage{Exhausted: true}
	if page.Other = c.other && !c.dark; !c.dark && !c.other {
		page.Messages = []telegramstore.DocumentMessage{{ID: cmp.Or(c.empty, 1<<30), Empty: c.empty != 0}}
	}
	return page, c.take(ctx)
}

func captureWarnings(t *testing.T) *bytes.Buffer {
	log := &bytes.Buffer{}
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(before) })
	return log
}

func newFilesFixture(t *testing.T, parts int64, limit int, per time.Duration) (*memoryCatalog, *countingTelegram, *NewFilesCheckWorker, *bytes.Buffer) {
	log := captureWarnings(t)
	catalog := &memoryCatalog{channels: []*sqlcgen.Channel{{ChannelID: 1, UserID: 7}}}
	for id := range parts {
		catalog.add(1, 2*time.Hour+time.Duration(id/7)*time.Second, id+1)
	}
	telegram := &countingTelegram{limit: limit, per: per, asked: make(map[int64]int)}
	t.Cleanup(func() {
		if telegram.hasty != 0 || telegram.patient != 0 {
			t.Errorf("%d requests came too early, %d would wait out a flood", telegram.hasty, telegram.patient)
		}
	})
	return catalog, telegram, &NewFilesCheckWorker{queries: sqlcgen.New(catalog), lister: telegram}, log
}

// overJSON is what the next process reads of an output.
func overJSON(t *testing.T, output NewFilesCheckOutput) (read NewFilesCheckOutput) {
	t.Helper()
	raw, err := json.Marshal(output)
	if err == nil {
		err = json.Unmarshal(raw, &read)
	}
	if err != nil {
		t.Fatal(err)
	}
	return read
}

func TestNewFilesCheckGetsThroughThirtyThousandMessages(t *testing.T) {
	for name, test := range map[string]struct {
		limit   int
		per     time.Duration
		rounds  int
		refused bool
		killed  int // after so many answers the process ends without a word
	}{
		"in its pace":             {limit: 7, per: time.Minute, rounds: 3},
		"refused all the time":    {limit: 40, per: 10 * time.Minute, rounds: 8, refused: true},
		"restarted in the middle": {limit: 7, per: time.Minute, rounds: 4, killed: 50},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				catalog, telegram, worker, log := newFilesFixture(t, 30000, test.limit, test.per)
				telegram.gone = []int64{17123}
				var last NewFilesCheckOutput
				rounds, answers := 0, 0
				for ; rounds == 0 || len(last.Unfinished) > 0; rounds++ {
					if rounds > test.rounds {
						t.Fatalf("not through after %d rounds: %+v", rounds, last.Unfinished["7/1"])
					}
					saved := last
					ctx, cancel := context.WithCancel(t.Context())
					telegram.answered = func() {
						if answers++; answers == test.killed {
							cancel()
						}
					}
					started := time.Now()
					output, err := worker.check(ctx, overJSON(t, last), func(output NewFilesCheckOutput) { saved = overJSON(t, output) })
					if ctx.Err() != nil {
						output, err = saved, nil
					}
					cancel()
					if err != nil || time.Since(started) > newFilesRound+lostPartsWait {
						t.Fatalf("round of %v: %v", time.Since(started), err)
					}
					last = output
					time.Sleep(started.Add(30 * time.Minute).Sub(time.Now()))
				}
				if rounds > test.rounds || telegram.refused > rounds || (telegram.refused > 0) != test.refused || telegram.largest > 100 {
					t.Errorf("%d rounds, %d requests, %d refused, the largest for %d messages", rounds, len(telegram.sent), telegram.refused, telegram.largest)
				}
				for id := range int64(30000) {
					// The missing one is confirmed; nothing else is asked for twice.
					want := 1
					if id+1 == telegram.gone[0] {
						want = 2
					}
					if telegram.asked[id+1] != want {
						t.Fatalf("message %d asked for %d times, want %d", id+1, telegram.asked[id+1], want)
					}
				}
				if lost := catalog.lost(1); !slices.Equal(lost, telegram.gone) || strings.Count(log.String(), "new_files.part_missing") != 1 || strings.Contains(log.String(), "channel_not_read") {
					t.Errorf("marked %v, log %s", lost, log)
				}
			})
		})
	}
}

func TestNewFilesCheckMarksNothingInAChannelThatGoesDark(t *testing.T) {
	for name, darkAfter := range map[string]int{"from the start": 0, "in the middle": 40} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				catalog, telegram, worker, log := newFilesFixture(t, 8000, 7, time.Minute)
				since := time.Now().Add(-10 * time.Hour)
				telegram.dark = darkAfter == 0
				answers := 0
				telegram.answered = func() { answers++; telegram.dark = answers >= darkAfter }
				output, err := worker.check(t.Context(), NewFilesCheckOutput{Until: since}, unsaved)
				if err != nil || !output.Unfinished["7/1"].Since.Equal(since) || output.Unfinished["7/1"].Checked != darkAfter*100 || len(output.Unfinished["7/1"].Absent) != 0 {
					t.Errorf("the next check does not go on after the last good answer: %+v, %v", output, err)
				}
				if len(telegram.sent) != darkAfter+2 {
					t.Errorf("%d requests to a channel that shows nothing", len(telegram.sent))
				}
				telegram.answered, telegram.dark = nil, true
				time.Sleep(30 * time.Minute)
				if output, err = worker.check(t.Context(), overJSON(t, output), unsaved); err != nil || !output.Unfinished["7/1"].Since.Equal(since) {
					t.Errorf("second check: %+v, %v", output, err)
				}
				if lost := catalog.lost(1); len(lost) != 0 || strings.Count(log.String(), "new_files.channel_not_read") != 1 {
					t.Errorf("marked %v, log %s", lost, log)
				}
				telegram.dark = false
				time.Sleep(30 * time.Minute)
				if output, err = worker.check(t.Context(), overJSON(t, output), unsaved); err != nil || len(output.Unfinished) != 0 || output.Checked != 8000-darkAfter*100 {
					t.Errorf("readable again: %+v, %v", output, err)
				}
			})
		})
	}
}

func TestNewFilesCheckTellsOnceThatItStaysBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, telegram, worker, log := newFilesFixture(t, 300, 0, 0)
		var last NewFilesCheckOutput
		for round := range 100 {
			if want := round > 48; strings.Count(log.String(), "new_files.channel_not_read") != map[bool]int{true: 1}[want] {
				t.Fatalf("after %v: log %s", time.Duration(round)*30*time.Minute, log)
			}
			var err error
			if last, err = worker.check(t.Context(), overJSON(t, last), unsaved); err != nil || len(last.Unfinished) != 1 {
				t.Fatalf("%+v, %v", last, err)
			}
			time.Sleep(30 * time.Minute)
		}
		if telegram.refused != 100 {
			t.Errorf("%d requests in 100 rounds, want one in each", telegram.refused)
		}
	})
}

type manyLostParts struct {
	lostPartsDB
	messages []int64
	marked   int
	lost     int
}

type oneLostChannel struct {
	lostPartRows
	messages []int64
}

func (r *oneLostChannel) Scan(dest ...any) error {
	*dest[0].(*int64), *dest[1].(*int64), *dest[2].(*[]int64) = 7, 1, r.messages
	return nil
}

func (db *manyLostParts) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &oneLostChannel{lostPartRows: lostPartRows{count: 1}, messages: db.messages}, nil
}

func (db *manyLostParts) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	db.marked += len(args[2].([]int64))
	if args[0].(bool) {
		db.lost += len(args[2].([]int64))
	}
	return pgconn.CommandTag{}, nil
}

func TestLostPartsAreAskedForInPieces(t *testing.T) {
	for name, test := range map[string]struct {
		limit, requests int
		fails           bool
	}{
		"in its pace":   {8, 15, false},
		"refused":       {5, 15, false},
		"never allowed": {0, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db := &manyLostParts{}
				for id := range int64(1500) {
					db.messages = append(db.messages, id+1)
				}
				telegram := &countingTelegram{limit: test.limit, per: time.Minute, asked: make(map[int64]int)}
				started := time.Now()
				err := recheckLostParts(t.Context(), sqlcgen.New(db), telegram)
				if (err != nil) != test.fails || time.Since(started) > lostPartsPatience+5*time.Minute {
					t.Errorf("recheck = %v after %v", err, time.Since(started))
				}
				if len(telegram.sent) != test.requests || telegram.largest != 100 || telegram.hasty != 0 || telegram.patient != 0 || db.marked != test.requests*100 {
					t.Errorf("%d requests, %d too early, %d patient, the largest for %d messages, %d parts marked", len(telegram.sent), telegram.hasty, telegram.patient, telegram.largest, db.marked)
				}
			})
		})
	}
}

func TestConfirmingRepeatsOnlyTheRefusedRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		telegram := &countingTelegram{limit: 5, per: time.Minute, asked: make(map[int64]int)}
		var absent []int64
		for id := range int64(1000) {
			absent = append(absent, id+1)
		}
		seen := make(map[int64]struct{})
		_, err := confirmLost(t.Context(), &repeatingLister{DocumentMessageLister: telegram}, &sqlcgen.Channel{ChannelID: 1, UserID: 7}, seen, nil, absent)
		if err != nil || len(seen) != 1000 || len(telegram.sent) != 10 || telegram.refused == 0 || telegram.hasty != 0 {
			t.Errorf("confirmLost() = %v: %d seen, %d requests, %d refused, %d too early", err, len(seen), len(telegram.sent), telegram.refused, telegram.hasty)
		}
	})
}

// Two users can have the same channel, each with files of their own.
func TestNewFilesCheckKeepsTheUsersOfAChannelApart(t *testing.T) {
	for name, fails := range map[string]bool{"both finish": false, "the first one stops halfway": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				catalog, telegram, worker, _ := newFilesFixture(t, 200, 7, time.Minute)
				catalog.channels = append(catalog.channels, &sqlcgen.Channel{ChannelID: 1, UserID: 8})
				for id := range int64(200) {
					catalog.addFor(8, 1, 2*time.Hour+time.Duration(id/7)*time.Second, 1001+id)
					catalog.addFor(8, 1, 20*time.Hour, 2001+id) // asked for by the check before
				}
				telegram.denied = func(user int64) error {
					if fails && user == 7 && len(telegram.sent) == 1 {
						return errors.New("connection lost")
					}
					return nil
				}
				output := NewFilesCheckOutput{Until: time.Now().Add(-10 * time.Hour)}
				for range 3 {
					var err error
					if output, err = worker.check(t.Context(), overJSON(t, output), unsaved); err != nil {
						t.Fatal(err)
					}
					time.Sleep(30 * time.Minute)
				}
				for _, part := range catalog.parts {
					if want := map[bool]int{true: 1}[part.message <= 2000]; telegram.asked[part.message] != want {
						t.Fatalf("message %d asked for %d times, want %d", part.message, telegram.asked[part.message], want)
					}
				}
			})
		})
	}
}

// Message 50 is there, but Telegram denies it once. The channel shows nothing any more after some answers,
// and everything again two rounds later.
func TestNewFilesCheckMarksNothingWhenTheChannelGoesDarkAfterAnAnswer(t *testing.T) {
	for name, test := range map[string]struct {
		parts   int64
		answers int
		stops   bool
	}{
		"between two rounds, 900 parts":             {900, 5, true},
		"between two rounds, 1,500 parts":           {1500, 5, true},
		"between two rounds, before the confirming": {300, 3, true},
		"within a round":                            {900, 5, false},
		"within a round, before the confirming":     {300, 3, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				catalog, telegram, worker, _ := newFilesFixture(t, test.parts, 7, time.Minute)
				telegram.gone = []int64{50}
				answers := 0
				telegram.answered = func() {
					if answers++; answers == test.answers {
						telegram.dark, telegram.gone = true, nil
					}
				}
				telegram.denied = func(int64) error {
					if test.stops && answers == test.answers {
						answers++
						return &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 31}
					}
					return nil
				}
				output := NewFilesCheckOutput{Until: time.Now().Add(-10 * time.Hour)}
				for round := range 5 {
					var err error
					if output, err = worker.check(t.Context(), overJSON(t, output), unsaved); err != nil {
						t.Fatal(err)
					}
					if lost := catalog.lost(1); len(lost) != 0 {
						t.Fatalf("round %d marked %d messages that are there", round, len(lost))
					}
					telegram.dark = telegram.dark && round < 3
					time.Sleep(30 * time.Minute)
				}
				for id := range test.parts {
					if telegram.asked[id+1] == 0 {
						t.Fatalf("never asked for message %d", id+1)
					}
				}
			})
		})
	}
}

func TestNewFilesCheckGoesOnWithOtherUsersAfterARefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog, telegram, worker, _ := newFilesFixture(t, 1, 7, time.Minute)
		catalog.channels = append(catalog.channels, &sqlcgen.Channel{ChannelID: 2, UserID: 7}, &sqlcgen.Channel{ChannelID: 3, UserID: 8})
		catalog.add(2, 2*time.Hour, 2)
		catalog.add(3, 2*time.Hour, 3)
		telegram.denied = func(user int64) error {
			if user == 7 {
				return &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 31}
			}
			return nil
		}
		if _, err := worker.check(t.Context(), NewFilesCheckOutput{}, unsaved); err != nil || telegram.refused != 1 || telegram.asked[3] != 1 {
			t.Errorf("check() = %v: %d requests refused, the other user asked %d times", err, telegram.refused, telegram.asked[3])
		}
	})
}

func TestNewFilesCheckLeavesAGreatLossToTheLibraryCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog, telegram, worker, log := newFilesFixture(t, 3000, 7, time.Minute)
		for id := range int64(1500) {
			telegram.gone = append(telegram.gone, id+1)
		}
		var output NewFilesCheckOutput
		for range 3 {
			var err error
			if output, err = worker.check(t.Context(), overJSON(t, output), unsaved); err != nil || len(output.Unfinished) != 0 {
				t.Fatalf("%+v, %v", output, err)
			}
			time.Sleep(30 * time.Minute)
		}
		for id, times := range telegram.asked {
			if times != 1 {
				t.Fatalf("message %d asked for %d times", id, times)
			}
		}
		if lost := catalog.lost(1); len(lost) != 0 || strings.Count(log.String(), "new_files.channel_not_read") != 1 {
			t.Errorf("marked %d, log %s", len(lost), log)
		}
	})
}

func TestNewFilesCheckIsNotLateWhileTheChannelCannotBeRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog, _, worker, log := newFilesFixture(t, 1, 0, 0)
		catalog.channels[0].Health = sqlcgen.ChannelHealthDegraded
		var output NewFilesCheckOutput
		for _, pause := range []time.Duration{30 * time.Hour, 30 * time.Minute} {
			output, _ = worker.check(t.Context(), overJSON(t, output), unsaved)
			time.Sleep(pause)
		}
		catalog.channels[0].Health = sqlcgen.ChannelHealthHealthy
		if output, _ = worker.check(t.Context(), overJSON(t, output), unsaved); len(output.Unfinished) != 1 || log.Len() != 0 {
			t.Errorf("%+v, log %s", output, log)
		}
	})
}

func TestLatestOutputOfTheNewFilesCheck(t *testing.T) {
	now := time.Now()
	job := func(output string) *rivertype.JobRow {
		return &rivertype.JobRow{Metadata: []byte(`{"output":` + output + `}`)}
	}
	until := func(age time.Duration) string { return `"until":"` + now.Add(-age).Format(time.RFC3339Nano) + `"` }
	last := latestNewFilesOutput(t.Context(), []*rivertype.JobRow{
		{Metadata: []byte(`{}`)},                       // the job that asks
		job(`{` + until(-10*time.Hour) + `}`),          // the clock was ahead
		job(`{` + until(time.Minute) + `,"behind":7}`), // cannot be read
		job(`{` + until(2*time.Hour) + `}`),
		job(`{` + until(time.Hour) + `,"behind":{"1":"2026-01-01T00:00:00Z"}}`), // a repeated one
	})
	if !last.Until.Equal(now.Add(-time.Hour)) || len(last.Behind) != 1 {
		t.Errorf("latest output = %+v", last)
	}
}

func TestNewFilesCheckTakesNoAnswerForNoLossAndAnyMessageForASignOfLife(t *testing.T) {
	for _, empty := range []int64{0, 1} {
		synctest.Test(t, func(t *testing.T) {
			catalog, telegram, worker, _ := newFilesFixture(t, 2, 7, time.Minute)
			telegram.gone, telegram.silent, telegram.other, telegram.empty = []int64{1}, []int64{2}, empty == 0, empty
			if output, err := worker.check(t.Context(), NewFilesCheckOutput{}, unsaved); err != nil || !slices.Equal(catalog.lost(1), telegram.gone) {
				t.Errorf("marked %v, want only the message that Telegram denies: %+v, %v", catalog.lost(1), output, err)
			}
		})
	}
}

// fadingTelegram has all messages from 1 to size, and leaves those up to withheld out of its listing. It
// shows nothing any more after pages requests for the listing.
type fadingTelegram struct {
	telegramstore.DocumentMessageLister
	size, withheld int64
	pages          int
	silent         bool
}

func (f *fadingTelegram) ListDocumentMessages(_ context.Context, in telegramstore.ListDocumentMessagesRequest) (telegramstore.DocumentMessagePage, error) {
	if f.pages--; f.pages < 0 {
		return telegramstore.DocumentMessagePage{Exhausted: true}, nil
	}
	from := f.size
	if in.BeforeID > 0 {
		from = in.BeforeID - 1
	}
	page := telegramstore.DocumentMessagePage{BeforeID: max(1, from-99)}
	page.Exhausted = page.BeforeID == 1
	for id := from; id >= page.BeforeID; id-- {
		if id > f.withheld {
			page.Messages = append(page.Messages, telegramstore.DocumentMessage{ID: id, CreatedAt: time.Now()})
		}
	}
	return page, nil
}

func (f *fadingTelegram) DocumentsExist(_ context.Context, _, _ int64, ids []int64) (map[int64]bool, error) {
	exist := make(map[int64]bool)
	for _, id := range ids {
		if !f.silent {
			exist[id] = f.pages > 0
		}
	}
	return exist, nil
}

func TestLibraryCheckMarksNothingInAChannelThatGoesDark(t *testing.T) {
	for name, test := range map[string]struct {
		telegram fadingTelegram
		health   sqlcgen.ChannelHealth
		reason   string
	}{
		"in the middle of the listing": {fadingTelegram{size: 1500, pages: 6}, sqlcgen.ChannelHealthDegraded, "shows no message"},
		"before the confirming":        {fadingTelegram{size: 140, withheld: 40, pages: 2}, sqlcgen.ChannelHealthDegraded, "shows no message"},
		"most of a large channel":      {fadingTelegram{size: 3000, pages: 6}, sqlcgen.ChannelHealthDegraded, "a large share"},
		"no answer":                    {fadingTelegram{size: 140, withheld: 40, pages: 9, silent: true}, "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := captureWarnings(t)
				catalog := &memoryCatalog{channels: []*sqlcgen.Channel{{ChannelID: 1, UserID: 7}}}
				for id := range test.telegram.size {
					catalog.add(1, 0, id+1)
				}
				worker := NewLibraryCheckWorker(nil, &test.telegram)
				worker.queries = sqlcgen.New(catalog)
				err := worker.Work(t.Context(), &river.Job[LibraryCheckArgs]{Args: LibraryCheckArgs{UserID: 7}})
				if lost := catalog.lost(1); err != nil || len(lost) != 0 || catalog.channels[0].Health != test.health {
					t.Errorf("marked %d messages that are there, health %q, %v", len(lost), catalog.channels[0].Health, err)
				}
				if got := log.String(); strings.Contains(got, "channel_not_readable") != (test.reason != "") || !strings.Contains(got, test.reason) {
					t.Errorf("log = %s", got)
				}
			})
		})
	}
}

func TestLostPartsStayLostButNotByAChannelThatShowsNothing(t *testing.T) {
	for name, test := range map[string]struct {
		darkAfter, lost, requests int
		err                       error
	}{
		"readable":               {darkAfter: 99, lost: 180, requests: 4},
		"shows nothing":          {darkAfter: 0, lost: 0, requests: 2, err: errChannelShowsNothing},
		"goes dark in the check": {darkAfter: 1, lost: 100, requests: 4, err: errChannelShowsNothing},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db, telegram := &manyLostParts{}, &countingTelegram{limit: 7, per: time.Minute, asked: make(map[int64]int)}
				for id := range int64(180) {
					db.messages = append(db.messages, id+1)
				}
				telegram.gone = db.messages
				answers := 0
				telegram.answered = func() { answers++; telegram.dark = answers > test.darkAfter }
				err := recheckLostParts(t.Context(), sqlcgen.New(db), telegram)
				if !errors.Is(err, test.err) || db.lost != test.lost || db.marked != test.lost || len(telegram.sent) != test.requests || telegram.hasty != 0 || telegram.patient != 0 {
					t.Errorf("recheck = %v: %d marked as lost, %d marks changed, %d requests, %d too early, %d patient", err, db.lost, db.marked, len(telegram.sent), telegram.hasty, telegram.patient)
				}
			})
		})
	}
}
