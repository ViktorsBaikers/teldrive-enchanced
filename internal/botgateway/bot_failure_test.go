package botgateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

type countingExecs struct {
	sqlcgen.DBTX
	count int
}

func (d *countingExecs) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	d.count++
	return pgconn.CommandTag{}, nil
}

// One failed part of an import cancels the parts that other bots send.
func TestUploadCancelledByTheCallerIsNoBotFailure(t *testing.T) {
	leaseLost, broken := errors.New("lease lost"), tgerr.New(500, "INTERNAL")
	wait := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	for _, test := range []struct {
		name   string
		cancel error // nil: the caller does not cancel
		fn     func(context.Context) error
		marked int
	}{
		{"cancelled", context.Canceled, wait, 0},
		{"cancelled with a cause", leaseLost, wait, 0},
		{"cancelled before the bot was connected", leaseLost, nil, 0},
		{"failed", nil, func(context.Context) error { return broken }, 1},
		{"failed and then cancelled", context.Canceled, func(ctx context.Context) error { <-ctx.Done(); return broken }, 1},
		{"the client of the caller has gone", nil, func(context.Context) error {
			return fmt.Errorf("%w: %w", telegramstore.ErrUploadSource, io.ErrUnexpectedEOF)
		}, 0},
		{"own connection cancelled", nil, func(context.Context) error { return context.Canceled }, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			if test.cancel != nil {
				cancel(test.cancel)
			}
			execs := &countingExecs{}
			runner := &UploadAwareRunner{queries: sqlcgen.New(execs)}
			runner.runBotFunc = func(ctx context.Context, _ int64, _ *sqlcgen.Bot, _ int, fn func(context.Context, *tg.Client) error) error {
				if test.fn == nil {
					return context.Cause(ctx)
				}
				// Like telegramstore.RunClientOperation, which adds the cause of a cancelled context.
				return errors.Join(context.Cause(ctx), fn(ctx, nil))
			}
			_, err := runner.runOnBotRecorded(ctx, 1001, telegramstore.OperationUpload, &sqlcgen.Bot{BotID: 101}, 1, true, func(ctx context.Context, _ *tg.Client) error {
				return test.fn(ctx)
			})
			if err == nil || execs.count != test.marked {
				t.Fatalf("err = %v, bot marked %d times, want %d", err, execs.count, test.marked)
			}
		})
	}
}
