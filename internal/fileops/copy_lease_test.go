package fileops

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
)

func TestKeepRenewedHoldsTheLeaseOfASlowPart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		renewals := 0
		var answer error
		renew := func(context.Context) error { renewals++; return answer }
		for _, tt := range []struct {
			answer error
			want   int
		}{{nil, 9}, {errors.New("the database is away"), 9}, {lifecycle.ErrCopyDestinationUnavailable, 1}} {
			renewals, answer = 0, tt.answer
			stop := keepRenewed(t.Context(), copyLeaseTTL/3, renew)
			time.Sleep(3*copyLeaseTTL + time.Second)
			stop()
			time.Sleep(copyLeaseTTL)
			if renewals != tt.want {
				t.Errorf("%v: %d renewals, want %d", tt.answer, renewals, tt.want)
			}
		}
	})
}
