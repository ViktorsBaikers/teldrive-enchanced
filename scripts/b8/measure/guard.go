package main

import (
	"context"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The last teardownTime of the run (half of a short run) is reserved. These are
// the shares of its steps; the rest is spare for removing local files.
const (
	teardownTime = 20 * time.Second
	unmountShare = 0.35
	deleteShare  = 0.30
	countShare   = 0.25
	writeShare   = 0.05
)

// The flood guard asks every floodPoll and stops the run when its last good
// answer is floodBlind old, so a flood wait is never unseen for longer.
const (
	floodPoll  = 250 * time.Millisecond
	floodBlind = time.Second
)

// clock is the one deadline of a run. work ends first and leaves the reserve for
// the teardown. live also covers requests of the teardown and ends at once on an
// alarm of the guard. final only ends at the deadline.
type clock struct {
	work, live, final context.Context
	stopLive          context.CancelCauseFunc
	reserve           time.Duration
	hard              time.Time
}

func startClock(parent context.Context, l limits) (clock, context.CancelCauseFunc, context.CancelFunc) {
	c := clock{hard: l.started.Add(l.maxTime), reserve: min(teardownTime, l.maxTime/2)}
	var cancelFinal, cancelWork context.CancelFunc
	c.final, cancelFinal = context.WithDeadlineCause(context.WithoutCancel(parent), c.hard, errTimeLimit)
	c.live, c.stopLive = context.WithCancelCause(c.final)
	c.work, cancelWork = context.WithDeadlineCause(c.live, c.hard.Add(-c.reserve), errTimeLimit)
	work, stopWork := context.WithCancelCause(c.work)
	c.work = work
	disarm := context.AfterFunc(parent, func() { stopWork(context.Canceled) })
	return c, stopWork, func() { disarm(); stopWork(nil); cancelWork(); c.stopLive(nil); cancelFinal() }
}

func (c clock) step(ctx context.Context, share float64) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, c.share(share))
}

func (c clock) share(share float64) time.Duration {
	return time.Duration(share * float64(c.reserve))
}

// watch stops the run at the first flood wait or rejected precise limit after
// mark, whoever caused it.
func (m *meter) watch(ctx context.Context, mark snapshot, stop context.CancelCauseFunc) {
	for good := time.Now(); ; {
		select {
		case <-ctx.Done():
			return
		case <-time.After(floodPoll):
		}
		started := time.Now()
		scrapeCtx, cancel := context.WithDeadline(ctx, good.Add(floodBlind))
		now, err := m.scrape(scrapeCtx)
		cancel()
		if err != nil {
			if time.Since(good) >= floodBlind {
				stop(errNoCounters)
			}
			continue
		}
		if _, err := delta(mark, now); err != nil {
			stop(errNoCounters)
		} else if alarm := m.alarm(mark, now); alarm != nil {
			stop(alarm)
		}
		good = started
	}
}

// track remembers an uploaded object until untrack reports it deleted.
func (b *budget) track(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.left = append(b.left, id)
}

func (b *budget) untrack(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.left = slices.DeleteFunc(b.left, func(other string) bool { return other == id })
}

func (b *budget) takeLeft() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	left := b.left
	b.left = nil
	return left
}

var (
	// ASCII only: rclone decodes some full-width characters to dots and slashes.
	auditRead  = regexp.MustCompile(`^__teldrive_audit_[A-Za-z0-9]+/[ -~]+$`)
	auditWrite = regexp.MustCompile(`^__teldrive_audit_[A-Za-z0-9]+(/[A-Za-z0-9_-]+)+\.bin$`)
)

// allowed is the only gate for rclone commands: writes and deletes stay below
// __teldrive_audit_<random>/, in the exact spelling, so nothing needs cleaning.
func (s *session) allowed(args []string) error {
	audit := func(name string) bool {
		rest, ok := strings.CutPrefix(name, s.remote)
		return ok && auditWrite.MatchString(rest)
	}
	local := func(name string) bool {
		rest, ok := strings.CutPrefix(name, s.dir+"/")
		return ok && labelText.MatchString(rest)
	}
	// loadTarget has checked the path of every target.
	readable := func(name string) bool {
		rest, ok := strings.CutPrefix(name, s.remote)
		return ok && (s.libraryReads || auditRead.MatchString(rest))
	}
	ok := false
	switch {
	case len(args) == 0:
	case args[0] == "mount":
		ok = slices.Contains(args, "--read-only")
	case args[0] == "copyto" && len(args) == 3:
		ok = local(args[1]) && audit(args[2]) || readable(args[1]) && local(args[2])
	case args[0] == "deletefile" && len(args) == 2:
		ok = audit(args[1])
	}
	if !ok {
		return reason("remote_path_not_allowed")
	}
	return nil
}

type ctxReader struct {
	ctx context.Context
	in  io.Reader
}

func (r ctxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.in.Read(p)
}

// layerError books a failed attempt under the layer of the window that failed.
type layerError struct {
	layer string
	error
}

func (e layerError) Unwrap() error { return e.error }

// plannedRequests is what one load attempt asks for when the transfers end
// before the fixed reads do: a read of the mount or an rclone command is one
// request. Readers go on while a transfer runs, so the real number can be higher.
func plannedRequests() int64 {
	const commands = 5 // mount, upload, download, check, delete
	return int64(loadReaders*loadMinReads) + commands
}
