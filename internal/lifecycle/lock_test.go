package lifecycle

import (
	"errors"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/testutil/fakedb"
)

func TestDeletionFenceIsOneQueryForAllMessages(t *testing.T) {
	for _, fenced := range []bool{false, true} {
		var channels, ids []int64
		db := &fakedb.Tx{Answer: func(name string, args []any) any {
			if name != "HasPhysicalDeletionFence" {
				return nil
			}
			channels, ids = args[0].([]int64), args[1].([]int64)
			return []*struct{ Fenced bool }{{fenced}}
		}}
		messages := make([]PhysicalMessage, 1000)
		for i := range messages {
			messages[i] = PhysicalMessage{ChannelID: 9001 + int64(i%2), MessageID: int64(i + 1)}
		}
		err := RequireBindableMessagesTx(t.Context(), db, messages)
		if errors.Is(err, ErrDeletionFenced) != fenced || (err != nil && !fenced) {
			t.Fatalf("fenced=%t: %v", fenced, err)
		}
		if got := db.Count("HasPhysicalDeletionFence"); got != 1 || len(ids) != len(messages) {
			t.Fatalf("%d fence queries for %d messages", got, len(ids))
		}
		for i, message := range messages {
			if channels[i] != message.ChannelID || ids[i] != message.MessageID {
				t.Fatalf("message %d was asked as %d/%d", i, channels[i], ids[i])
			}
		}
	}
}
