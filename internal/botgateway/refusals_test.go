package botgateway

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestRefusalsTellABotFromTheNetwork(t *testing.T) {
	const step = 10 * time.Millisecond
	for _, test := range []struct {
		name string
		fn   func(b *botRefusals)
		want bool // of bot 1
	}{
		{"never refused", func(b *botRefusals) { b.connected(2, time.Now()) }, false},
		{"refused twice, no other bot connected", func(b *botRefusals) { b.refused(1); time.Sleep(step); b.refused(1) }, false},
		{"another bot connected only before", func(b *botRefusals) { b.connected(2, time.Now()); time.Sleep(step); b.refused(1) }, false},
		{"another bot began before the refusal and connected after it", func(b *botRefusals) {
			began := time.Now()
			time.Sleep(step)
			b.refused(1)
			time.Sleep(step)
			b.connected(2, began)
		}, false},
		{"another bot began and connected after the refusal", func(b *botRefusals) { b.refused(1); time.Sleep(step); b.connected(2, time.Now()) }, true},
		{"it has connected since", func(b *botRefusals) {
			b.refused(1)
			time.Sleep(step)
			b.connected(2, time.Now())
			b.connected(1, time.Now())
		}, false},
		{"its pause is over", func(b *botRefusals) {
			b.refused(1)
			time.Sleep(step)
			b.connected(2, time.Now())
			time.Sleep(30 * time.Second)
		}, true},
		{"its turn comes every two minutes", func(b *botRefusals) {
			b.refused(1)
			time.Sleep(step)
			b.connected(2, time.Now())
			time.Sleep(2 * time.Minute)
		}, true},
		{"it has connected between two losses of the network", func(b *botRefusals) {
			b.refused(1)
			b.refused(2)
			time.Sleep(step)
			b.connected(2, time.Now())
			b.connected(1, time.Now())
			time.Sleep(refusalMemory / 2)
			b.refused(2)
		}, false},
		{"long ago", func(b *botRefusals) {
			b.refused(1)
			time.Sleep(step)
			b.connected(2, time.Now())
			time.Sleep(refusalMemory)
		}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var refusals botRefusals
				test.fn(&refusals)
				time.Sleep(step)
				if got := refusals.suspect(1); got != test.want {
					t.Fatalf("suspect() = %v, want %v", got, test.want)
				}
			})
		})
	}
}
