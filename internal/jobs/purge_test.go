package jobs

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
)

// Messages that another worker is deleting bring the sweep back; anything else beside them is a failure with its cause.
func TestPurgeSweepWaitsOnlyForDeletesInFlight(t *testing.T) {
	inFlight := &lifecycle.DeleteInFlightError{Err: errors.New("physical purge is incomplete")}
	refused := errors.Join(errors.New("physical purge is incomplete"), logging.Reason("pending=1 in_flight=0"))
	for name, test := range map[string]struct {
		batches []error
		wait    time.Duration
		failed  int
	}{
		"nothing left":             {batches: []error{nil}},
		"in flight":                {batches: []error{nil, errors.Join(inFlight), errors.Join(inFlight, inFlight)}, wait: inFlightPause},
		"in flight and refused":    {batches: []error{errors.Join(inFlight, refused)}, failed: 1},
		"in flight before refused": {batches: []error{inFlight, refused}, failed: 1},
	} {
		t.Run(name, func(t *testing.T) {
			var failures purgeSweepFailure
			for _, err := range test.batches {
				failures.add(err)
			}
			var output PurgeSweepOutput
			err := failures.finish(&output)
			snooze, snoozed := errors.AsType[*rivertype.JobSnoozeError](err)
			if snoozed != (test.wait > 0) || snoozed && snooze.Duration != test.wait || output.Rerun != snoozed || output.FailedBatches != test.failed || (err != nil) != (snoozed || test.failed > 0) {
				t.Fatalf("finish() = %v, output %+v", err, output)
			}
			if test.failed > 0 {
				var log bytes.Buffer
				jobFailures{slog.New(slog.NewTextHandler(&log, nil))}.HandleError(t.Context(), &rivertype.JobRow{}, err)
				if !strings.Contains(log.String(), `error_reason="pending=1 in_flight=0"`) {
					t.Fatalf("log = %s", log.String())
				}
			}
		})
	}
}
