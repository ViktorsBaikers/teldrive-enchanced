package api

import (
	"cmp"
	"context"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
)

const (
	streamRateSeconds = 5
	// A shorter wait is part of every read.
	streamWaitNotice = 2 * time.Second
)

// contentStreams knows the content requests that are open, by the owner of the file.
type contentStreams struct {
	mu   sync.Mutex
	open map[*contentStream]struct{}
}

type contentStream struct {
	streams   *contentStreams
	owner     int64
	file      uuid.UUID
	parent    pgtype.UUID
	name      string
	size      int64
	program   string
	offset    int64
	startedAt time.Time

	mu           sync.Mutex
	moved        int64
	waitingSince time.Time // zero while the client takes what was read
	seconds      [streamRateSeconds]struct{ at, bytes int64 }
}

type streamState struct {
	position, rate int64
	waitingSince   time.Time
}

func (s *contentStreams) start(ctx context.Context, owner int64, fileID uuid.UUID, file *sqlcgen.File, offset int64) *contentStream {
	now := time.Now()
	stream := &contentStream{
		streams: s, owner: owner, file: fileID, parent: file.ParentID, name: file.Name, size: file.Size.Int64,
		offset: offset, startedAt: now, waitingSince: now,
	}
	if notes := requestNotes(ctx); notes != nil {
		stream.program = shortProgram(notes.UserAgent)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open == nil {
		s.open = make(map[*contentStream]struct{})
	}
	s.open[stream] = struct{}{}
	return stream
}

func (s *contentStream) end() {
	s.streams.mu.Lock()
	defer s.streams.mu.Unlock()
	delete(s.streams.open, s)
}

func (s *contentStreams) of(owner int64) []*contentStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	var found []*contentStream
	for stream := range s.open {
		if stream.owner == owner {
			found = append(found, stream)
		}
	}
	slices.SortFunc(found, func(a, b *contentStream) int {
		return cmp.Or(a.startedAt.Compare(b.startedAt), strings.Compare(a.name, b.name))
	})
	return found
}

func (s *contentStream) reading(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.waitingSince.IsZero() {
		s.waitingSince = now
	}
}

func (s *contentStream) read(n int, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waitingSince = time.Time{}
	s.moved += int64(n)
	second := &s.seconds[now.Unix()%streamRateSeconds]
	if second.at != now.Unix() {
		second.at, second.bytes = now.Unix(), 0
	}
	second.bytes += int64(n)
}

func (s *contentStream) state(now time.Time) streamState {
	s.mu.Lock()
	defer s.mu.Unlock()
	first := now.Unix() - streamRateSeconds + 1
	var bytes int64
	for _, second := range s.seconds {
		if second.at >= first {
			bytes += second.bytes
		}
	}
	since := time.Unix(first, 0)
	if s.startedAt.After(since) {
		since = s.startedAt
	}
	state := streamState{
		position: s.offset + s.moved,
		rate:     int64(float64(bytes) / max(now.Sub(since), time.Second).Seconds()),
	}
	if !s.waitingSince.IsZero() && now.Sub(s.waitingSince) >= streamWaitNotice {
		state.waitingSince = s.waitingSince
	}
	return state
}

type watchedReader struct {
	io.Reader
	stream *contentStream
}

func (r watchedReader) Read(p []byte) (int, error) {
	r.stream.reading(time.Now())
	n, err := r.Reader.Read(p)
	r.stream.read(n, time.Now())
	return n, err
}

// browserTokens are in the order in which they are looked for: most browsers name others too.
var browserTokens = []struct{ token, name string }{
	{"Edg/", "Edge"}, {"OPR/", "Opera"}, {"Firefox/", "Firefox"}, {"Chrome/", "Chrome"}, {"Version/", "Safari"},
}

// shortProgram is the name and version of a browser, or the first word of another User-Agent.
func shortProgram(agent string) string {
	agent = strings.TrimSpace(strings.ToValidUTF8(agent, ""))
	if strings.HasPrefix(agent, "Mozilla/") {
		for _, browser := range browserTokens {
			if _, version, ok := strings.Cut(agent, browser.token); ok {
				major, _, _ := strings.Cut(version, ".")
				if major, _, _ = strings.Cut(major, " "); len(major) > 5 {
					major = ""
				}
				return strings.TrimSpace(browser.name + " " + major)
			}
		}
	}
	name, _, _ := strings.Cut(agent, " ")
	if letters := []rune(name); len(letters) > 60 {
		name = string(letters[:60])
	}
	return strings.TrimSuffix(name, "/") // rclone without a version
}
