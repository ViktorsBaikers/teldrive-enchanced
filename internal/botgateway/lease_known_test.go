package botgateway

import (
	"slices"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
)

func TestWithoutLookup(t *testing.T) {
	const none = 0
	for name, test := range map[string]struct {
		known, busy, flooded, limited, used []int64
		want                                []int64
	}{
		"nobody knows it":                       {want: []int64{101, 102, 103, 104}},
		"one knows it":                          {known: []int64{103}, want: []int64{103}},
		"all that know it are busy":             {known: []int64{103}, busy: []int64{103}, want: []int64{101, 102, 104}},
		"busy, and lookups are limited":         {known: []int64{103}, busy: []int64{103}, limited: []int64{101}, want: []int64{103}},
		"waits for getFile":                     {known: []int64{103}, flooded: []int64{103}, want: []int64{101, 102, 104}},
		"waits for getFile, lookups limited":    {known: []int64{103}, flooded: []int64{103}, limited: []int64{101}, want: []int64{103}},
		"nobody knows it, lookups limited":      {limited: []int64{101, 102}, want: []int64{103, 104}},
		"nobody knows it, all lookups limited":  {limited: []int64{101, 102, 103, 104}, want: []int64{101, 102, 103, 104}},
		"further one that knows it":             {known: []int64{101, 103}, used: []int64{101}, want: []int64{103}},
		"further one, lookups limited":          {known: []int64{101}, used: []int64{101}, limited: []int64{102}, want: []int64{none}},
		"further one after a refused lookup":    {used: []int64{101}, limited: []int64{101}, want: []int64{102, 103, 104}},
		"further one, all others wait for file": {used: []int64{101}, flooded: []int64{102, 103, 104}, want: []int64{none}},
	} {
		t.Run(name, func(t *testing.T) {
			in := func(ids []int64) func(int64) bool {
				return func(id int64) bool { return slices.Contains(ids, id) }
			}
			runner := &UploadAwareRunner{lookupFlooded: in(test.limited)}
			runner.load.connections = map[int64]int{}
			for _, id := range test.busy {
				runner.load.connections[id] = 4
			}
			var bots, ready []*sqlcgen.Bot
			for _, id := range []int64{101, 102, 103, 104} {
				if slices.Contains(test.used, id) {
					continue
				}
				bots = append(bots, &sqlcgen.Bot{BotID: id})
				if !slices.Contains(test.flooded, id) {
					ready = append(ready, bots[len(bots)-1])
				}
			}
			var got []int64
			for _, bot := range runner.withoutLookup(bots, ready, test.used, in(test.known)) {
				got = append(got, bot.BotID)
			}
			if got == nil {
				got = []int64{none}
			}
			if !slices.Equal(got, test.want) {
				t.Fatalf("bots = %v, want %v", got, test.want)
			}
		})
	}
}
