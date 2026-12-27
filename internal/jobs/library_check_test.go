package jobs

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

type catalogPart struct {
	user, channel, message int64
	file                   pgtype.UUID
	created                time.Time
	lost                   bool
}

// memoryCatalog answers the queries of the checks from memory.
type memoryCatalog struct {
	sqlcgen.DBTX
	channels []*sqlcgen.Channel
	parts    []*catalogPart
}

type memoryRows struct {
	pgx.Rows
	rows [][]any
	next int
}

func (r *memoryRows) Next() bool { r.next++; return r.next <= len(r.rows) }
func (r *memoryRows) Scan(dest ...any) error {
	for i, value := range r.rows[r.next-1] {
		reflect.ValueOf(dest[i]).Elem().Set(reflect.ValueOf(value))
	}
	return nil
}
func (*memoryRows) Close()     {}
func (*memoryRows) Err() error { return nil }

func channelRow(c *sqlcgen.Channel) []any {
	return []any{c.ChannelID, c.UserID, c.Name, c.Selected, c.Health, c.LastCheckedAt, c.CreatedAt, c.UpdatedAt}
}

func (m *memoryCatalog) Query(_ context.Context, query string, args ...any) (pgx.Rows, error) {
	result := &memoryRows{}
	switch {
	case strings.Contains(query, "ListChannelsForOrphanCleanup"):
		for _, channel := range m.channels {
			result.rows = append(result.rows, channelRow(channel))
		}
	case strings.Contains(query, "ListChannelReferencedParts"):
		for _, part := range m.parts {
			if part.channel == args[0] && part.user == args[1] {
				result.rows = append(result.rows, []any{part.message, part.file, "private name", pgtype.Int8{}, part.lost})
			}
		}
	case strings.Contains(query, "ListNewFileParts"):
		until, since, after := args[0].(pgtype.Timestamptz).Time, args[2].(pgtype.Timestamptz).Time, args[4].(int64)
		for _, part := range m.parts {
			for _, age := range []time.Duration{7 * 24 * time.Hour, 24 * time.Hour, time.Hour} {
				due := part.created.Add(age)
				if due.After(until) {
					continue
				}
				if part.user == args[1] && part.channel == args[3] && !part.lost && (due.After(since) || due.Equal(since) && part.message > after) {
					result.rows = append(result.rows, []any{part.message, part.file, pgtype.Timestamptz{Time: part.created, Valid: true}, pgtype.Timestamptz{Time: due, Valid: true}})
				}
				break
			}
		}
		slices.SortFunc(result.rows, func(a, b []any) int {
			return cmp.Or(a[3].(pgtype.Timestamptz).Time.Compare(b[3].(pgtype.Timestamptz).Time), cmp.Compare(a[0].(int64), b[0].(int64)))
		})
	default:
		return nil, errors.New("unexpected query: " + query)
	}
	return result, nil
}

func (m *memoryCatalog) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	if strings.Contains(query, "UpdateChannelHealth") {
		for _, channel := range m.channels {
			if channel.ChannelID == args[2] {
				channel.Health = args[0].(sqlcgen.ChannelHealth)
				return &memoryRows{next: 1, rows: [][]any{channelRow(channel)}}
			}
		}
	}
	return &memoryRows{next: 1, rows: [][]any{{int64(len(m.parts))}}}
}

func (m *memoryCatalog) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	if !strings.Contains(query, "SetPartsLost") {
		return pgconn.CommandTag{}, errors.New("unexpected statement: " + query)
	}
	for _, part := range m.parts {
		if part.channel == args[1] && slices.Contains(args[2].([]int64), part.message) {
			part.lost = args[0].(bool)
		}
	}
	return pgconn.CommandTag{}, nil
}

func (m *memoryCatalog) lost(channel int64) (messages []int64) {
	for _, part := range m.parts {
		if part.channel == channel && part.lost {
			messages = append(messages, part.message)
		}
	}
	return messages
}

// add gives the messages to the first user of the channel.
func (m *memoryCatalog) add(channel int64, age time.Duration, messages ...int64) {
	owner := slices.IndexFunc(m.channels, func(c *sqlcgen.Channel) bool { return c.ChannelID == channel })
	m.addFor(m.channels[owner].UserID, channel, age, messages...)
}

func (m *memoryCatalog) addFor(user, channel int64, age time.Duration, messages ...int64) {
	for _, message := range messages {
		m.parts = append(m.parts, &catalogPart{user: user, channel: channel, message: message, file: pgtype.UUID{Bytes: uuid.New(), Valid: true}, created: time.Now().Add(-age)})
	}
}

// watchedTelegram can delete, as the real storage can, and fails the test when it is told to. Every
// other call but the two of a lister ends in a nil pointer.
type watchedTelegram struct {
	telegramstore.Storage
	t       *testing.T
	there   map[int64][]int64
	denied  map[int64][]int64 // listed, but not found when asked for
	empty   []int64           // listed with a document that has no content
	failure map[int64]error
	listed  []int64
	asked   map[int64][]int64
}

func (s *watchedTelegram) DeleteMessages(_ context.Context, _, channel int64, ids []int64) error {
	s.t.Errorf("a check deleted %v in channel %d", ids, channel)
	return nil
}

func (s *watchedTelegram) ListDocumentMessages(_ context.Context, in telegramstore.ListDocumentMessagesRequest) (telegramstore.DocumentMessagePage, error) {
	s.listed = append(s.listed, in.ChannelID)
	page := telegramstore.DocumentMessagePage{Exhausted: true}
	for _, id := range s.there[in.ChannelID] {
		page.Messages = append(page.Messages, telegramstore.DocumentMessage{ID: id, CreatedAt: time.Unix(0, 0), Empty: slices.Contains(s.empty, id)})
	}
	return page, s.failure[in.ChannelID]
}

func (s *watchedTelegram) DocumentsExist(_ context.Context, _, channel int64, ids []int64) (map[int64]bool, error) {
	if s.asked == nil {
		s.asked = make(map[int64][]int64)
	}
	s.asked[channel] = append(s.asked[channel], ids...)
	exist := make(map[int64]bool)
	for _, id := range ids {
		exist[id] = slices.Contains(s.there[channel], id) && !slices.Contains(s.denied[channel], id) && !slices.Contains(s.empty, id)
	}
	return exist, s.failure[channel]
}

func TestLibraryCheckMarksAndNeverDeletes(t *testing.T) {
	catalog := &memoryCatalog{channels: []*sqlcgen.Channel{{ChannelID: 1, UserID: 7}, {ChannelID: 2, UserID: 7}, {ChannelID: 3, UserID: 8}, {ChannelID: 4, UserID: 7}}}
	catalog.add(1, 0, 10, 11, 12, 13)
	catalog.parts[1].lost = true // there again
	for message := range int64(1200) {
		catalog.add(2, 0, message+1)
	}
	catalog.add(3, 0, 30)
	catalog.add(4, 0, 40)
	telegram := &watchedTelegram{t: t, there: map[int64][]int64{1: {10, 11, 13, 99}, 2: {1}}, empty: []int64{13}, failure: map[int64]error{4: telegramstore.ErrInvalidRequest}}
	worker := NewLibraryCheckWorker(nil, telegram)
	worker.queries = sqlcgen.New(catalog)

	err := worker.Work(t.Context(), &river.Job[LibraryCheckArgs]{Args: LibraryCheckArgs{UserID: 7}})
	if !errors.Is(err, telegramstore.ErrInvalidRequest) {
		t.Errorf("Work() = %v, want the error of the channel that did not answer", err)
	}
	if got := catalog.lost(1); !slices.Equal(got, []int64{12, 13}) {
		t.Errorf("lost parts of the readable channel = %v, want [12 13]", got)
	}
	if lost := append(catalog.lost(2), catalog.lost(4)...); len(lost) != 0 || catalog.channels[1].Health != sqlcgen.ChannelHealthDegraded {
		t.Errorf("channels that cannot be read: marked %v, health %q", lost, catalog.channels[1].Health)
	}
	if want := []int64{1, 1, 2, 4}; !slices.Equal(telegram.listed, want) {
		t.Errorf("listed the channels %v, want those of the user, and the one with a loss again: %v", telegram.listed, want)
	}
}

func TestLibraryCheckIsNotRepeatedAfterARefusal(t *testing.T) {
	refused, broken := &tgerr.Error{Code: 400, Type: "CHANNEL_INVALID"}, errors.New("connection lost")
	for name, test := range map[string]struct {
		failure map[int64]error
		ends    bool
	}{
		"refused":                  {map[int64]error{2: refused}, true},
		"gone":                     {map[int64]error{2: telegramstore.ErrInvalidChannel}, true},
		"refused and signed out":   {map[int64]error{2: refused, 3: telegramstore.ErrSignedOut}, true},
		"refused and broken":       {map[int64]error{2: refused, 3: broken}, false},
		"flood wait":               {map[int64]error{2: &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 5}}, false},
		"session used elsewhere":   {map[int64]error{2: &tgerr.Error{Code: 406, Type: "AUTH_KEY_DUPLICATED"}}, false},
		"refused by a wrapped one": {map[int64]error{2: fmt.Errorf("run: %w", refused)}, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				catalog := &memoryCatalog{channels: []*sqlcgen.Channel{{ChannelID: 1, UserID: 7}, {ChannelID: 2, UserID: 7}, {ChannelID: 3, UserID: 7}}}
				telegram := &watchedTelegram{t: t, failure: test.failure}
				worker := NewLibraryCheckWorker(nil, telegram)
				worker.queries = sqlcgen.New(catalog)
				err := worker.Work(t.Context(), &river.Job[LibraryCheckArgs]{Args: LibraryCheckArgs{UserID: 7}})
				if _, ends := errors.AsType[*river.JobCancelError](err); err == nil || ends != test.ends {
					t.Errorf("Work() = %v, ends for good: %t, want %t", err, ends, test.ends)
				}
				sweep := channelSweep{OrphanCleanupOutput: &OrphanCleanupOutput{}, queries: worker.queries, lister: &repeatingLister{DocumentMessageLister: telegram}}
				if _, ends := errors.AsType[*river.JobCancelError](sweep.run(t.Context(), catalog.channels)); ends {
					t.Error("the orphan clean-up is not repeated any more")
				}
			})
		})
	}
}

func unsaved(NewFilesCheckOutput) {}

func TestNewFilesCheckBelievesTheListing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog := &memoryCatalog{channels: []*sqlcgen.Channel{{ChannelID: 1, UserID: 7}}}
		catalog.add(1, 70*time.Minute, 10, 11)
		telegram := &watchedTelegram{t: t, there: map[int64][]int64{1: {10}}, denied: map[int64][]int64{1: {10}}}
		output, err := (&NewFilesCheckWorker{queries: sqlcgen.New(catalog), lister: telegram}).
			check(t.Context(), NewFilesCheckOutput{Until: time.Now().Add(-30 * time.Minute)}, unsaved)
		if err != nil || output.Lost != 1 || !slices.Equal(catalog.lost(1), []int64{11}) {
			t.Errorf("marked %v, want only the message that is not listed: %+v, %v", catalog.lost(1), output, err)
		}
	})
}

func TestNewFilesAreAskedForWithoutAGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const day = 24 * time.Hour
		now := time.Now()
		ages := []time.Duration{70 * time.Minute, 3 * time.Hour, 12 * time.Hour, day + 10*time.Minute, 3 * day, 7*day + 10*time.Minute, 14 * day, 16 * day}
		for name, test := range map[string]struct {
			last NewFilesCheckOutput
			want []int64 // messages are numbered like ages
		}{
			"half an hour ago":           {NewFilesCheckOutput{Until: now.Add(-30 * time.Minute)}, []int64{1, 4, 6}},
			"server was off ten hours":   {NewFilesCheckOutput{Until: now.Add(-10 * time.Hour)}, []int64{1, 2, 4, 6}},
			"no earlier check":           {NewFilesCheckOutput{}, []int64{1, 2, 3, 4, 5, 6, 7}},
			"server was off for a month": {NewFilesCheckOutput{Until: now.Add(-30 * day)}, []int64{1, 2, 3, 4, 5, 6, 7}},
			"channel was not readable": {NewFilesCheckOutput{Until: now.Add(-30 * time.Minute), Behind: map[int64]time.Time{1: now.Add(-10 * time.Hour)}},
				[]int64{1, 2, 4, 6}},
		} {
			catalog, telegram := &memoryCatalog{channels: []*sqlcgen.Channel{{ChannelID: 1, UserID: 7}}}, &watchedTelegram{t: t, there: map[int64][]int64{}}
			for i, age := range ages {
				catalog.add(1, age, int64(i+1))
				telegram.there[1] = append(telegram.there[1], int64(i+1))
			}
			output, err := (&NewFilesCheckWorker{queries: sqlcgen.New(catalog), lister: telegram}).check(t.Context(), test.last, unsaved)
			slices.Sort(telegram.asked[1])
			if err != nil || !slices.Equal(telegram.asked[1], test.want) || output.Checked != len(test.want) || len(output.Unfinished) != 0 || output.Until.Before(now) {
				t.Errorf("%s: asked for %v, want %v; %+v, %v", name, telegram.asked[1], test.want, output, err)
			}
		}
	})
}

func TestNewFilesCheckMarksOnlyWhatAReadableChannelLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		before := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
		t.Cleanup(func() { slog.SetDefault(before) })
		catalog := &memoryCatalog{channels: []*sqlcgen.Channel{
			{ChannelID: 1, UserID: 7}, {ChannelID: 2, UserID: 7}, {ChannelID: 3, UserID: 7}, {ChannelID: 4, UserID: 7, Health: sqlcgen.ChannelHealthDegraded},
		}}
		for channel := range int64(4) {
			catalog.add(channel+1, 70*time.Minute, 10, 11)
		}
		telegram := &watchedTelegram{t: t, there: map[int64][]int64{1: {10}}, failure: map[int64]error{2: errors.New("connection lost")}}
		worker := &NewFilesCheckWorker{queries: sqlcgen.New(catalog), lister: telegram}
		last := NewFilesCheckOutput{Until: time.Now().Add(-30 * time.Minute)}
		output, err := worker.check(t.Context(), last, unsaved)
		if err != nil || output.Lost != 1 || !slices.Equal(catalog.lost(1), []int64{11}) || !slices.Equal(telegram.asked[1], []int64{10, 11, 11}) {
			t.Errorf("marked %v after asking for %v; %+v, %v", catalog.lost(1), telegram.asked[1], output, err)
		}
		for _, channel := range []int64{2, 3, 4} { // no answer, an answer that shows nothing, known as unreadable
			if lost := catalog.lost(channel); len(lost) != 0 || !output.Unfinished[newFilesKey(catalog.channels[channel-1])].Since.Equal(last.Until) {
				t.Errorf("channel %d: marked %v, next check starts at %+v", channel, lost, output.Unfinished)
			}
		}
		if lines := log.String(); strings.Count(lines, "new_files.part_missing") != 1 || strings.Count(lines, "new_files.channel_not_read") != 2 ||
			!strings.Contains(lines, "age=1h10m0s") || strings.Contains(lines, "private name") {
			t.Errorf("log: %s", lines)
		}

		log.Reset()
		telegram.failure, telegram.there[2] = nil, []int64{10, 11}
		if output, err = worker.check(t.Context(), output, unsaved); err != nil || len(output.Unfinished) != 2 || log.Len() != 0 {
			t.Errorf("second check: %+v, %v, log %s", output, err, log.String())
		}
	})
}
