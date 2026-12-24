package catalog

import (
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestOnlyALargeStepIsBlamedOnItsSize(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    string
		entries int
		waited  time.Duration
		want    bool
	}{
		{"transaction timeout", "25P04", largeStep, 0, true},
		{"budget exhausted", "57014", largeStep, 0, true},
		{"small folder", "25P04", largeStep - 1, 0, false},
		{"waited for another change", "25P04", largeStep, ownerWait, false},
		{"other failure", "40P01", largeStep, 0, false},
	} {
		cause := &pgconn.PgError{Code: tc.code}
		err := error(cause)
		blameSize(&err, ErrTrashTooLarge, tc.entries, tc.waited)
		if got := errors.Is(err, ErrTrashTooLarge); got != tc.want || !errors.Is(err, cause) {
			t.Errorf("%s: %v, too large = %v, want %v", tc.name, err, got, tc.want)
		}
	}
}
