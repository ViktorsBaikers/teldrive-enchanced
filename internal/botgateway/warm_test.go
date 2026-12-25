package botgateway

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func TestWarmClientRunsOneWorkAfterTheOther(t *testing.T) {
	const upload, read = telegramstore.OperationUpload, telegramstore.OperationDownload
	server, runner, bot := startLoginServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	failure := errors.New("failed")
	// run returns the client of the work, and checks that the client works.
	run := func(ctx context.Context, operation telegramstore.Operation, connections int, fn func(context.Context) error) (client *tg.Client, err error) {
		err = runner.runOnBot(ctx, 1001, operation, bot(), connections, false, func(ctx context.Context, api *tg.Client) error {
			if client != nil {
				t.Error("the work ran twice")
			}
			client = api
			if id, _ := telegramstore.ClientID(ctx); id != lostBotID {
				t.Errorf("client ID %d", id)
			}
			if _, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}}); err != nil {
				return err
			}
			return fn(ctx)
		})
		return client, err
	}
	nothing := func(context.Context) error { return nil }
	must := func(operation telegramstore.Operation, connections int) *tg.Client {
		t.Helper()
		ctx, cancel := context.WithCancel(ctx) // a caller cancels its context when the work is done
		defer cancel()
		client, err := run(ctx, operation, connections, nothing)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	clients := func(want int) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			runner.load.mu.Lock()
			got := runner.load.clients[lostBotID]
			runner.load.mu.Unlock()
			if got == want {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("%d clients, want %d", got, want)
				return
			}
		}
	}

	first := must(upload, 2)
	if must(upload, 2) != first {
		t.Error("the second upload got another client")
	}
	clients(1)
	if must(read, 2) != first {
		t.Error("the read did not take the idle client over")
	}
	clients(0)

	second := must(upload, 2)
	if second == first {
		t.Error("a client that has read was kept")
	}
	if must(upload, 3) == second {
		t.Error("an upload got a client with fewer connections than it needs")
	}
	clients(1)

	// Two uploads of a bot at a time have a client each. Only one that is alone stays.
	var other *tg.Client
	joined, err := run(ctx, upload, 3, func(ctx context.Context) (err error) {
		other, err = run(ctx, upload, 3, nothing)
		clients(1)
		return err
	})
	if err != nil || joined == other {
		t.Errorf("two uploads at a time: same client %t, %v", joined == other, err)
	}
	clients(1)

	if _, err := run(ctx, upload, 2, func(context.Context) error { return failure }); !errors.Is(err, failure) {
		t.Errorf("error %v, want that of the work", err)
	}
	clients(0)

	func() {
		defer func() {
			if cause, _ := recover().(string); !strings.HasPrefix(cause, "broken") {
				t.Errorf("panic %q, want that of the work", cause)
			}
		}()
		_, _ = run(ctx, upload, 2, func(context.Context) error { panic("broken") })
	}()
	clients(0)

	canceled, stop := context.WithCancelCause(ctx)
	if _, err := run(canceled, upload, 2, func(ctx context.Context) error {
		stop(failure)
		<-ctx.Done()
		return ctx.Err()
	}); !errors.Is(err, failure) && !errors.Is(err, context.Canceled) {
		t.Errorf("error %v, want that of the cancellation", err)
	}
	clients(0)

	// The idle client ends: the next upload gets a new one and runs once.
	idle := must(upload, 2)
	runner.load.mu.Lock()
	runner.load.idle[lostBotID].cancel(nil)
	runner.load.mu.Unlock()
	if must(upload, 2) == idle {
		t.Error("the upload ran on the ended client")
	}

	// The login is lost while the client is idle: the next work logs in again.
	server.loseKeys(tgerr.New(406, "AUTH_KEY_DUPLICATED"), tg.UsersGetUsersRequestTypeID)
	logins := server.count()
	must(upload, 2)
	if server.count() != logins+1 {
		t.Errorf("%d logins, want one more than %d", server.count(), logins)
	}
	runner.load.mu.Lock()
	runner.load.idle[lostBotID].cancel(nil)
	runner.load.mu.Unlock()
	clients(0)
}

func TestWarmClientWorksWithTheValuesOfItsCaller(t *testing.T) {
	_, runner, bot := startLoginServer(t)
	type key string
	var client *tg.Client
	for _, caller := range []struct {
		operation telegramstore.Operation
		key       key
	}{{telegramstore.OperationUpload, "first"}, {telegramstore.OperationUpload, "second"}, {telegramstore.OperationDownload, "third"}} {
		ctx, cancel := context.WithTimeoutCause(context.WithValue(telegramstore.WithClientID(t.Context(), 7), caller.key, true), 20*time.Second, errors.New("too late"))
		err := runner.runOnBot(ctx, 1001, caller.operation, bot(), 2, false, func(ctx context.Context, api *tg.Client) error {
			if client != nil && client != api {
				t.Errorf("the %s caller got another client", caller.key)
			}
			client = api
			for _, key := range []key{"first", "second", "third"} {
				if got := ctx.Value(key) != nil; got != (key == caller.key) {
					t.Errorf("the work of the %s caller has the value of the %s: %t", caller.key, key, got)
				}
			}
			if id, _ := telegramstore.ClientID(ctx); id != lostBotID {
				t.Errorf("client ID %d", id)
			}
			if caller.operation == telegramstore.OperationUpload {
				return nil
			}
			cancel()
			derived, stop := context.WithCancel(ctx)
			defer stop()
			<-derived.Done()
			return context.Cause(derived)
		})
		if caller.operation == telegramstore.OperationUpload && err != nil || caller.operation == telegramstore.OperationDownload && !errors.Is(err, context.Canceled) {
			t.Errorf("the %s caller got %v", caller.key, err)
		}
		cancel()
	}
}

func TestIdleClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		load := &botLoad{}
		var client *warmClient
		silent, answer := false, time.Duration(0)
		api := tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
			if silent {
				<-ctx.Done()
				return ctx.Err()
			}
			time.Sleep(answer)
			return nil
		}))
		start := time.Now()
		serve := func() <-chan error {
			clientCtx, cancel := context.WithCancelCause(t.Context())
			client = &warmClient{userID: 1001, connections: 8, cancel: cancel, works: make(chan *warmWork, 1)}
			ended, client := make(chan error, 1), client
			go func() { ended <- client.serve(clientCtx, api, load, 101) }()
			return ended
		}
		upload := func() *warmWork {
			work := &warmWork{caller: t.Context(), upload: true, release: func() bool { return true }, succeeded: make(chan struct{}), fn: func(ctx context.Context, _ *tg.Client) error {
				if ctx.Err() != nil {
					t.Error("the work ran on a client that was ending")
				}
				return nil
			}}
			client.works <- work
			synctest.Wait()
			return work
		}
		ended := serve()
		upload()
		time.Sleep(warmIdle - time.Second)
		if load.takeIdle(101, 1001, 8) != client {
			t.Fatal("the client is not idle")
		}
		time.Sleep(2 * time.Second) // its time ends while the next work is on its way
		upload()
		if err := <-ended; err != nil || time.Since(start) != 2*warmIdle+time.Second {
			t.Errorf("the client ended after %s with %v", time.Since(start), err)
		}
		if load.takeIdle(101, 1001, 8) != nil {
			t.Error("the ended client is still offered")
		}

		ended = serve()
		upload()
		if load.takeIdle(101, 1002, 8) != nil {
			t.Error("another user got the client")
		}
		if err := <-ended; !errors.Is(err, context.Canceled) {
			t.Errorf("the client of another user ended with %v", err)
		}

		ended = serve()
		upload()
		silent, start = true, time.Now()
		work := upload()
		if err := <-ended; !errors.Is(err, context.Canceled) || time.Since(start) != warmCheck {
			t.Errorf("the client without an answer ended after %s with %v", time.Since(start), err)
		}
		if work.started {
			t.Error("the work ran on connections without an answer")
		}

		silent = false
		ended = serve() // the idle client loses its connection or its login
		upload()
		client.cancel(nil)
		<-ended
		if load.takeIdle(101, 1001, 8) != nil {
			t.Error("the client that ended while it was idle is still offered")
		}

		ended = serve()
		upload()
		offered := client
		unused := serve() // its caller goes before the first work
		client.cancel(nil)
		<-unused
		if load.takeIdle(101, 1001, 8) != offered {
			t.Error("a client that was never offered took away the offer of another one")
		}
		offered.cancel(nil)
		<-ended

		answer = warmCheck // the answer comes in the moment the time is over
		for range 50 {
			ended = serve()
			upload()
			upload()
			<-ended
		}
	})
}

// The context of a caller can end after its upload succeeded and before the caller
// has gone on. By then the next upload may have the client.
func TestCanceledCallerLeavesTheClientToTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		load := &botLoad{}
		clientCtx, cancel := context.WithCancelCause(t.Context())
		client := &warmClient{userID: 1001, connections: 8, cancel: cancel, works: make(chan *warmWork, 1)}
		api := tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error { return ctx.Err() }))
		ended := make(chan error, 1)
		go func() { ended <- client.serve(clientCtx, api, load, 101) }()
		upload := func(fn func(context.Context, context.CancelFunc) error) (succeeded chan struct{}, stop context.CancelFunc) {
			ctx, stop := context.WithCancel(t.Context())
			succeeded = make(chan struct{})
			client.works <- &warmWork{caller: ctx, upload: true, release: context.AfterFunc(ctx, func() { client.cancel(context.Cause(ctx)) }), succeeded: succeeded,
				fn: func(ctx context.Context, _ *tg.Client) error { return fn(ctx, stop) }}
			synctest.Wait()
			return succeeded, stop
		}

		first, stop := upload(func(context.Context, context.CancelFunc) error { return nil })
		<-first
		if load.takeIdle(101, 1001, 8) != client {
			t.Fatal("the client is not idle")
		}
		stop()
		synctest.Wait()
		second, _ := upload(func(ctx context.Context, stop context.CancelFunc) error {
			err := ctx.Err()
			stop() // its own caller goes while the last answer comes
			return err
		})
		select {
		case <-second:
		default:
			t.Fatalf("the next upload failed with %v", <-ended)
		}
		<-ended
		if load.takeIdle(101, 1001, 8) != nil {
			t.Error("the client that its caller has canceled is offered")
		}
	})
}

// A bot may send about 20 messages a minute to one chat.
func TestUploadsPreferRestedClients(t *testing.T) {
	now := time.Now()
	rested, tired := &warmClient{idleSince: now.Add(-warmRest)}, &warmClient{idleSince: now.Add(time.Hour)}
	bots := []*sqlcgen.Bot{{BotID: 101}, {BotID: 102}, {BotID: 103}, {BotID: 104}}
	load := botLoad{
		clients: map[int64]int{101: 1, 102: 1, 104: 1}, connections: map[int64]int{},
		idle: map[int64]*warmClient{102: tired, 104: rested},
	}
	for _, want := range []int64{104, 103, 102, 101} {
		if got := load.acquire(bots, 0, 8, true).BotID; got != want {
			t.Fatalf("bot %d, want %d", got, want)
		}
	}
}
