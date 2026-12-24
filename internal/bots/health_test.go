package bots

import (
	"context"
	"fmt"
	"testing"

	"github.com/gotd/td/tgerr"
)

func TestOnlyARejectedTokenStopsABot(t *testing.T) {
	for _, test := range []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("verify Telegram bot: %w", &tgerr.Error{Code: 400, Type: "ACCESS_TOKEN_EXPIRED"}), true},
		{&tgerr.Error{Code: 401, Type: "USER_DEACTIVATED_BAN"}, true},
		{&tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 30}, false},
		{&tgerr.Error{Code: 500, Type: "INTERNAL"}, false},
		{&tgerr.Error{Code: 401, Type: "AUTH_KEY_UNREGISTERED"}, false},
		{context.DeadlineExceeded, false},
		{ErrNotBot, false},
	} {
		if got := TokenRejected(test.err); got != test.want {
			t.Errorf("TokenRejected(%v) = %t", test.err, got)
		}
	}
}
