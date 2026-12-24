package jobs

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func mustTestFileUUID(id string) pgtype.UUID {
	return dbtypes.UUID(uuid.MustParse(id))
}

func TestOrphanCleanupOutputJSONShape(t *testing.T) {
	t.Parallel()
	cutoff := time.Date(2026, 9, 19, 12, 0, 0, 0, time.UTC)
	completed := cutoff.Add(time.Minute)
	raw, err := json.Marshal(OrphanCleanupOutput{Channels: 2, Scanned: 150, Deleted: 3, Cutoff: cutoff, CompletedAt: completed})
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	for _, key := range []string{"channels", "scanned", "deleted", "cutoff", "completedAt", "brokenFiles", "brokenTotal", "brokenTruncated"} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("output JSON = %s, missing key %q", raw, key)
		}
	}
	if decoded["channels"] != 2.0 || decoded["scanned"] != 150.0 || decoded["deleted"] != 3.0 {
		t.Fatalf("output counters = %s, want channels/scanned/deleted 2/150/3", raw)
	}
}

func TestFindBrokenFiles(t *testing.T) {
	t.Parallel()
	rows := []*sqlcgen.ListChannelReferencedPartsRow{
		{MessageID: 10, FileID: mustTestFileUUID("11111111-1111-1111-1111-111111111111"), FileName: "b.bin", FileSize: pgtype.Int8{Int64: 20, Valid: true}},
		{MessageID: 11, FileID: mustTestFileUUID("11111111-1111-1111-1111-111111111111"), FileName: "b.bin", FileSize: pgtype.Int8{Int64: 20, Valid: true}},
		{MessageID: 12, FileID: mustTestFileUUID("22222222-2222-2222-2222-222222222222"), FileName: "a.bin", FileSize: pgtype.Int8{Int64: 10, Valid: true}},
		{MessageID: 13, FileID: mustTestFileUUID("22222222-2222-2222-2222-222222222222"), FileName: "a.bin", FileSize: pgtype.Int8{Int64: 10, Valid: true}},
	}
	seen := map[int64]struct{}{10: {}, 12: {}}
	broken := findBrokenFiles(seen, rows, 9001)
	if len(broken) != 2 {
		t.Fatalf("findBrokenFiles() len = %d, want 2", len(broken))
	}
	if broken[0].Name != "a.bin" || broken[1].Name != "b.bin" {
		t.Fatalf("broken files not sorted by name: %+v", broken)
	}
	if len(broken[0].MissingMessageIDs) != 1 || broken[0].MissingMessageIDs[0] != 13 {
		t.Fatalf("a.bin missing = %v, want [13]", broken[0].MissingMessageIDs)
	}
	if broken[0].FileID != "22222222-2222-2222-2222-222222222222" || broken[0].Size != 10 || broken[0].ChannelID != 9001 {
		t.Fatalf("a.bin entry = %+v", broken[0])
	}
	if got := findBrokenFiles(map[int64]struct{}{10: {}, 11: {}, 12: {}, 13: {}}, rows, 9001); len(got) != 0 {
		t.Fatalf("len = %d, want 0", len(got))
	}
}

func TestReferencedBeforeAndAfterTheListing(t *testing.T) {
	t.Parallel()
	row := func(file string, message int64) *sqlcgen.ListChannelReferencedPartsRow {
		return &sqlcgen.ListChannelReferencedPartsRow{MessageID: message, FileID: mustTestFileUUID(file), FileName: file}
	}
	const kept, completed, purged = "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222", "33333333-3333-3333-3333-333333333333"
	before := []*sqlcgen.ListChannelReferencedPartsRow{row(kept, 10), row(purged, 11)}
	after := []*sqlcgen.ListChannelReferencedPartsRow{row(kept, 10), row(completed, 11), row(completed, 12)}
	broken := findBrokenFiles(nil, referencedThroughout(referencedParts(before), after), 9001)
	if len(broken) != 1 || broken[0].FileID != kept || !slices.Equal(broken[0].MissingMessageIDs, []int64{10}) {
		t.Fatalf("broken = %+v, want only %s", broken, kept)
	}
}

func TestLimitBrokenFilesSize(t *testing.T) {
	t.Parallel()
	output := OrphanCleanupOutput{
		Channels: 1, Scanned: 4, Deleted: 0,
		BrokenFiles: []BrokenFile{{FileID: "22222222-2222-2222-2222-222222222222", Name: "a.bin", Size: 10, ChannelID: 9001, MissingMessageIDs: []int64{13}}},
		BrokenTotal: 1,
	}
	if got := limitBrokenFilesSize(output, 1<<20); got.BrokenTruncated || len(got.BrokenFiles) != 1 {
		t.Fatalf("under budget: truncated = %v, len = %d, want false/1", got.BrokenTruncated, len(got.BrokenFiles))
	}
	if got := limitBrokenFilesSize(output, 10); !got.BrokenTruncated || len(got.BrokenFiles) != 0 || got.BrokenTotal != 1 {
		t.Fatalf("over budget: truncated = %v, len = %d, total = %d, want true/0/1", got.BrokenTruncated, len(got.BrokenFiles), got.BrokenTotal)
	}
	empty := OrphanCleanupOutput{BrokenFiles: []BrokenFile{}, BrokenTotal: 0}
	if got := limitBrokenFilesSize(empty, 10); got.BrokenTruncated {
		t.Fatalf("empty list must never truncate")
	}
}

func TestChangedParts(t *testing.T) {
	t.Parallel()
	file := mustTestFileUUID("11111111-1111-1111-1111-111111111111")
	// 1 is there, 2 is gone, 3 was marked and is still gone, 4 was marked and is there again,
	// 5 is there and got its mark from a read during the listing.
	before := referencedParts([]*sqlcgen.ListChannelReferencedPartsRow{
		{MessageID: 1, FileID: file}, {MessageID: 2, FileID: file}, {MessageID: 3, FileID: file, Lost: true}, {MessageID: 4, FileID: file, Lost: true}, {MessageID: 5, FileID: file},
	})
	after := []*sqlcgen.ListChannelReferencedPartsRow{
		{MessageID: 1, FileID: file}, {MessageID: 2, FileID: file}, {MessageID: 3, FileID: file, Lost: true}, {MessageID: 4, FileID: file, Lost: true}, {MessageID: 5, FileID: file, Lost: true},
	}
	lost, found := changedParts(map[int64]struct{}{1: {}, 4: {}, 5: {}}, before, after)
	if !slices.Equal(lost, []int64{2}) || !slices.Equal(found, []int64{4}) {
		t.Fatalf("changedParts() = %v, %v; want [2], [4]", lost, found)
	}
}

type answeringLister struct {
	telegramstore.DocumentMessageLister
	answer map[int64]bool
	asked  [][]int64
}

func (l *answeringLister) DocumentsExist(_ context.Context, _, _ int64, ids []int64) (map[int64]bool, error) {
	l.asked = append(l.asked, ids)
	return l.answer, nil
}

func TestConfirmLostBelievesOnlyTheAnswerAboutTheMessage(t *testing.T) {
	t.Parallel()
	file := mustTestFileUUID("11111111-1111-1111-1111-111111111111")
	// 1 was listed; the listing left out 2 to 5, of which 2 is there, 3 is gone and 4 has no answer.
	rows := []*sqlcgen.ListChannelReferencedPartsRow{{MessageID: 1, FileID: file}, {MessageID: 2, FileID: file}, {MessageID: 3, FileID: file}, {MessageID: 4, FileID: file, Lost: true}}
	seen := map[int64]struct{}{1: {}}
	lister := &answeringLister{answer: map[int64]bool{2: true, 3: false}}
	rows, err := confirmLost(t.Context(), lister, &sqlcgen.Channel{UserID: 1, ChannelID: 9}, seen, rows, absentParts(seen, rows))
	if err != nil || len(lister.asked) != 1 || !slices.Equal(lister.asked[0], []int64{2, 3, 4}) {
		t.Fatalf("asked %v, %v", lister.asked, err)
	}
	lost, found := changedParts(seen, referencedParts(rows), rows)
	broken := findBrokenFiles(seen, rows, 9)
	if !slices.Equal(lost, []int64{3}) || len(found) != 0 || len(broken) != 1 || !slices.Equal(broken[0].MissingMessageIDs, []int64{3}) {
		t.Fatalf("lost %v, found %v, broken %+v", lost, found, broken)
	}
	if _, err := confirmLost(t.Context(), lister, &sqlcgen.Channel{}, seen, rows[:1], nil); err != nil || len(lister.asked) != 1 {
		t.Fatalf("a complete channel was asked again: %v, %v", lister.asked, err)
	}
}

func TestTooManyAbsentParts(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		absent, parts int
		want          bool
	}{{0, 0, false}, {3, 3, false}, {1000, 1000, false}, {1001, 1001, true}, {1001, 10_010, false}, {1002, 10_010, true}, {42_750, 427_500, false}, {427_500, 427_500, true}} {
		if got := tooManyAbsent(test.absent, test.parts); got != test.want {
			t.Errorf("%d of %d parts absent: %t, want %t", test.absent, test.parts, got, test.want)
		}
	}
}
