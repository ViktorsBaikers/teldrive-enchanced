package botgateway

import (
	"sync"
	"time"
)

// refusalMemory is how long a refused connection counts. With many bots and few uploads
// it takes minutes until it is the turn of a broken bot again.
const refusalMemory = time.Hour

// botRefusals tells a bot that cannot connect from a network that is gone. While the
// network is gone every bot is refused, and right after it another bot connects although
// nothing is wrong with the refused one. So a bot is at fault only if it is refused again
// in an attempt that began after another bot had connected.
type botRefusals struct {
	mu   sync.Mutex
	last map[int64]time.Time // of the bots that have not connected since
	up   time.Time           // the latest start of a client that then connected
}

// suspect reports whether another bot has connected since the last refusal of the bot.
func (b *botRefusals) suspect(botID int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	last, refused := b.last[botID]
	return refused && time.Since(last) < refusalMemory && b.up.After(last)
}

func (b *botRefusals) refused(botID int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.last == nil {
		b.last = make(map[int64]time.Time)
	}
	b.last[botID] = time.Now()
}

// connected notes that a client of the bot that began to connect at began has connected.
func (b *botRefusals) connected(botID int64, began time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.last, botID)
	if began.After(b.up) {
		b.up = began
	}
}
