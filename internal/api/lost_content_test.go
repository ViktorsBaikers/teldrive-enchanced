package api

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestLostContentIsLoggedOncePerFileAndInterval(t *testing.T) {
	var lost lostContent
	start := time.Now()
	film := uuid.New()
	for _, step := range []struct {
		at       time.Duration
		repeated int
		due      bool
	}{{0, 0, true}, {time.Second, 0, false}, {lostContentInterval - 1, 0, false}, {lostContentInterval, 2, true}, {lostContentInterval + 1, 0, false}} {
		if repeated, due := lost.count(start.Add(step.at), film); repeated != step.repeated || due != step.due {
			t.Errorf("after %v: repeated %d, due %t, want %d, %t", step.at, repeated, due, step.repeated, step.due)
		}
	}
	for i := range 2 * lostContentFiles {
		if _, due := lost.count(start.Add(lostContentInterval+time.Duration(i)), uuid.New()); !due {
			t.Fatal("another file got no line")
		}
	}
	if len(lost.files) != lostContentFiles {
		t.Errorf("%d files kept, want %d", len(lost.files), lostContentFiles)
	}
	if _, due := lost.count(start.Add(lostContentInterval+2), film); !due {
		t.Error("the oldest file was not the one to go")
	}
}
