package logging

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestErrorAttrsNameTheFailureWithoutItsText(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, refused := pgconn.Connect(ctx, "host=127.0.0.1 port=1 user=owner dbname=drive sslmode=disable")
	if refused == nil {
		t.Fatal("connected to a closed port")
	}
	for name, test := range map[string]struct {
		err    error
		want   []string
		secret []string
	}{
		"database does not answer": {refused, []string{"error_kind=database_connect_failed", "ConnectError"}, []string{"owner", "drive", "127.0.0.1"}},
		"database refuses": {
			fmt.Errorf("renew: %w", &pgconn.PgError{Code: "28P01", Message: `password authentication failed for user "owner"`}),
			[]string{"error_kind=upstream", "sqlstate=28P01"}, []string{"owner"},
		},
		"Telegram":   {fmt.Errorf("message 4711: %w", tgerr.New(420, "FLOOD_WAIT_30")), []string{"telegram_error=FLOOD_WAIT"}, []string{"4711"}},
		"own reason": {fmt.Errorf("message 4711: %w", Reason("no answer")), []string{`error_reason="no answer"`}, []string{"4711"}},
	} {
		t.Run(name, func(t *testing.T) {
			var log bytes.Buffer
			slog.New(slog.NewTextHandler(&log, nil)).LogAttrs(ctx, slog.LevelWarn, "failed", ErrorAttrs(test.err)...)
			for _, want := range test.want {
				if !strings.Contains(log.String(), want) {
					t.Errorf("log lacks %s: %s", want, &log)
				}
			}
			for _, secret := range test.secret {
				if strings.Contains(log.String(), secret) {
					t.Errorf("log names %s: %s", secret, &log)
				}
			}
		})
	}
}
