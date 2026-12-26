package logging

import (
	"cmp"
	"context"
	"log/slog"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/principal"
)

const (
	journalFaults = 1000
	// A shorter flood wait is normal work: nobody notices it.
	journalFloodWait = 60
)

// Fault stands for all warnings and errors with the same cause. Its fields are the only attributes
// of a log line that leave the log; the last line fills those that are not part of the cause.
type Fault struct {
	FaultCause
	Error       bool // at least one line had the level error
	Count       int64
	First, Last time.Time
	Until       time.Time // end of the last flood wait

	RequestID, FileID, UploadID string
	JobID, ChannelID, BotID     int64
	User, Account               int64 // 0 is unknown; Account is a Telegram account, also of a bot
}

// FaultCause holds names from closed sets.
type FaultCause struct {
	Event, Code, Operation, Kind, TelegramError, Reason, SQLState string
	Status                                                        int64
}

type faultKey struct {
	FaultCause
	user, account int64
}

// Journal keeps the warnings and errors of this process in memory, one entry for each cause.
type Journal struct {
	since  time.Time
	mu     sync.Mutex
	faults map[faultKey]*Fault
}

// WithJournal returns a logger that also fills the journal, whatever its own level is.
func WithJournal(logger *slog.Logger) (*slog.Logger, *Journal) {
	journal := &Journal{since: time.Now(), faults: make(map[faultKey]*Fault)}
	return slog.New(journalHandler{next: logger.Handler(), journal: journal}), journal
}

// Since is the time from which the journal knows the lines.
func (j *Journal) Since() time.Time { return j.since }

// List returns the newest faults first, those of all users for a nil visible.
func (j *Journal) List(visible func(user, account int64) bool) []Fault {
	merged := make(map[FaultCause]Fault)
	j.mu.Lock()
	for key, fault := range j.faults {
		if visible != nil && !visible(key.user, key.account) {
			continue
		}
		sum := *fault
		if other, ok := merged[key.FaultCause]; ok {
			newer, older := sum, other
			if older.Last.After(newer.Last) {
				newer, older = older, newer
			}
			newer.Count += older.Count
			newer.Error = newer.Error || older.Error
			if older.First.Before(newer.First) {
				newer.First = older.First
			}
			if older.Until.After(newer.Until) {
				newer.Until = older.Until
			}
			sum = newer
		}
		merged[key.FaultCause] = sum
	}
	j.mu.Unlock()
	faults := make([]Fault, 0, len(merged))
	for _, fault := range merged {
		faults = append(faults, fault)
	}
	slices.SortFunc(faults, func(a, b Fault) int {
		return cmp.Or(b.Last.Compare(a.Last), cmp.Compare(a.Event, b.Event), cmp.Compare(a.Code, b.Code))
	})
	return faults
}

func (j *Journal) add(fault Fault) {
	key := faultKey{fault.FaultCause, fault.User, fault.Account}
	j.mu.Lock()
	defer j.mu.Unlock()
	if known, ok := j.faults[key]; ok {
		fault.Count += known.Count
		fault.Error = fault.Error || known.Error
		fault.First = known.First
		*known = fault
		return
	}
	if len(j.faults) >= journalFaults {
		oldest := key
		var last time.Time
		for other, candidate := range j.faults {
			if last.IsZero() || candidate.Last.Before(last) {
				oldest, last = other, candidate.Last
			}
		}
		delete(j.faults, oldest)
	}
	j.faults[key] = &fault
}

type journalHandler struct {
	next    slog.Handler
	journal *Journal
	attrs   []slog.Attr
	grouped bool
}

func (h journalHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn || h.next.Enabled(ctx, level)
}

func (h journalHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Level >= slog.LevelWarn {
		if fault, ok := h.fault(ctx, record); ok {
			h.journal.add(fault)
		}
	}
	if !h.next.Enabled(ctx, record.Level) {
		return nil
	}
	return h.next.Handle(ctx, record)
}

func (h journalHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.next = h.next.WithAttrs(attrs)
	if !h.grouped {
		h.attrs = append(slices.Clip(h.attrs), attrs...)
	}
	return h
}

func (h journalHandler) WithGroup(name string) slog.Handler {
	h.next = h.next.WithGroup(name)
	h.grouped = h.grouped || name != ""
	return h
}

// toldElsewhere are the events of which the database or another line says more.
var toldElsewhere = map[string]bool{
	"job.failed": true, "job.panicked": true, // tasks
	"telegram.bot_disabled":               true, // bots
	"api.lost_content_not_recorded":       true, // api.content_unavailable came before it
	"orphan_cleanup.channel_not_readable": true, // health of the channel
	"channel.created":                     true, // nothing is wrong
	"database_copy.failed":                true, // copies of the database
	"jobs.workers_held":                   true, // the same
}

// refusals are the answers to a client that are the owner's business. Any other answer below 500
// tells the client about its own request.
var refusals = map[string]bool{
	"channel_full": true, "channel_not_selected": true, "channel_unavailable": true, "channel_bots_refused": true,
	"hash_mismatch": true,
}

var (
	eventName  = regexp.MustCompile(`^[a-z0-9_]{1,40}(\.[a-z0-9_]{1,40}){1,3}$`)
	plainEvent = map[string]string{
		"channel allocation retained":               "channels.allocation_retained",
		"event listener disconnected; reconnecting": "events.listener_disconnected",
		"event listener reconnect failed":           "events.listener_disconnected",
		"queue immediate purge sweep":               "jobs.purge_not_queued",
	}
	faultName = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
	sqlState  = regexp.MustCompile(`^[0-9A-Z]{5}$`)
)

// OtherEvent stands for a message that is not the name of an event. Its text can hold anything.
const OtherEvent = "server.other"

func (h journalHandler) fault(ctx context.Context, record slog.Record) (Fault, bool) {
	fault := Fault{Error: record.Level >= slog.LevelError, Count: 1, First: record.Time, Last: record.Time}
	fault.Event = record.Message
	if !eventName.MatchString(fault.Event) {
		fault.Event = cmp.Or(plainEvent[fault.Event], OtherEvent)
	}
	told := toldElsewhere[fault.Event]
	for _, attr := range h.attrs {
		fault.take(attr)
	}
	interrupted := false // the client left, or the server stopped
	if !h.grouped {
		record.Attrs(func(attr slog.Attr) bool {
			fault.take(attr)
			interrupted = interrupted || attr.Key == "completion" && record.Level < slog.LevelError
			return true
		})
	}
	if told {
		return Fault{}, false
	}
	if interrupted && fault.Status >= 500 {
		return Fault{}, false
	}
	if fault.Status > 0 && fault.Status < 500 && !refusals[fault.Code] {
		return Fault{}, false
	}
	if fault.Event == "telegram.flood_wait" && fault.Until.Before(record.Time.Add(journalFloodWait*time.Second)) {
		return Fault{}, false
	}
	if fault.User == 0 {
		identity, _ := principal.FromContext(ctx)
		fault.User = identity.UserID
	}
	return fault, true
}

// take is the allow-list: an attribute without a case never leaves the log.
func (f *Fault) take(attr slog.Attr) {
	switch attr.Key {
	case "code":
		setName(&f.Code, attr.Value)
	case "operation":
		setName(&f.Operation, attr.Value)
	case "job_kind", "rpc_type", "reason": // of the last, only a name: the step of an upload that failed
		setName(&f.Kind, attr.Value)
	case "telegram_error":
		setName(&f.TelegramError, attr.Value)
	case "error_reason":
		setName(&f.Reason, attr.Value)
	case "error_kind":
		if f.Reason == "" {
			setName(&f.Reason, attr.Value)
		}
	case "sqlstate":
		if attr.Value.Kind() == slog.KindString && sqlState.MatchString(attr.Value.String()) {
			f.SQLState = attr.Value.String()
		}
	case "request_id":
		setName(&f.RequestID, attr.Value)
	case "file_id":
		setUUID(&f.FileID, attr.Value)
	case "upload_id":
		setUUID(&f.UploadID, attr.Value)
	case "status":
		setNumber(&f.Status, attr.Value)
	case "job_id":
		setNumber(&f.JobID, attr.Value)
	case "channel_id":
		setNumber(&f.ChannelID, attr.Value)
	case "user_id":
		setNumber(&f.User, attr.Value)
	case "bot_id":
		setNumber(&f.BotID, attr.Value)
		setNumber(&f.Account, attr.Value)
	case "account_id", "client_id":
		setNumber(&f.Account, attr.Value)
	case "wait_seconds":
		var seconds int64
		setNumber(&seconds, attr.Value)
		f.Until = f.Last.Add(time.Duration(seconds) * time.Second)
	}
}

func setName(target *string, value slog.Value) {
	if value.Kind() == slog.KindString && faultName.MatchString(value.String()) {
		*target = value.String()
	}
}

func setUUID(target *string, value slog.Value) {
	switch id := value.Any().(type) {
	case uuid.UUID:
		*target = id.String()
	case string:
		if parsed, err := uuid.Parse(id); err == nil {
			*target = parsed.String()
		}
	}
}

func setNumber(target *int64, value slog.Value) {
	if value.Kind() == slog.KindInt64 {
		*target = value.Int64()
	}
}
