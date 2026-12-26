package botgateway

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestSilentMainConnectionIsUsedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		session := newMainConnection(t.Context(), nil).session.Load()
		session.avoid()
		time.Sleep(mainSilentPause / 2)
		session.avoid() // the pause starts again
		time.Sleep(mainSilentPause - time.Second)
		if !session.avoided() {
			t.Error("used again too soon")
		}
		time.Sleep(2 * time.Second)
		if session.avoided() {
			t.Error("a connection that is still up stays unused")
		}
	})
}
