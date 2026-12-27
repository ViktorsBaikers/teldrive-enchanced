package jobs

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
)

type damagedPartsDB struct {
	lostPartsDB
	parts   int
	cleared []int32
}

func (db *damagedPartsDB) Query(_ context.Context, query string, _ ...any) (pgx.Rows, error) {
	rows := &memoryRows{}
	if strings.Contains(query, "ListDamagedParts") {
		for part := range db.parts {
			rows.rows = append(rows.rows, []any{int64(7), pgtype.UUID{Bytes: uuid.New(), Valid: true}, int32(part + 1), int64(part) * 65536})
		}
	}
	return rows, nil
}

func (db *damagedPartsDB) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	if !strings.Contains(query, "ClearPartDamaged") || args[2] != int64(args[1].(int32)-1)*65536 {
		return pgconn.CommandTag{}, errors.New("unexpected change")
	}
	db.cleared = append(db.cleared, args[1].(int32))
	return pgconn.CommandTag{}, nil
}

type blockAnswers struct {
	answer func(part int32) (bool, error)
	sent   []time.Time
	parts  []int32
}

func (b *blockAnswers) BlockReads(ctx context.Context, user int64, _ uuid.UUID, part int32, offset int64) (bool, error) {
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > lostPartsWait || user != 7 || offset != int64(part-1)*65536 {
		return false, errors.New("unexpected question")
	}
	b.sent, b.parts = append(b.sent, time.Now()), append(b.parts, part)
	return b.answer(part)
}

func TestOnlyABlockThatDecryptsTakesTheMarkBack(t *testing.T) {
	flood := &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 31}
	refusals := 0
	for name, test := range map[string]struct {
		answer  func(part int32) (bool, error)
		cleared []int32
		asked   []int32
		fails   bool
	}{
		"the second one reads":    {func(part int32) (bool, error) { return part == 2, nil }, []int32{2}, []int32{1, 2, 3}, false},
		"no connection":           {func(int32) (bool, error) { return false, errors.New("connection lost") }, nil, []int32{1, 2, 3}, true},
		"refused once":            {func(int32) (bool, error) { refusals++; return refusals > 1, map[bool]error{true: flood}[refusals == 1] }, []int32{1, 2, 3}, []int32{1, 1, 2, 3}, false},
		"refused for a long time": {func(int32) (bool, error) { return false, &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 3600} }, nil, []int32{1}, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db, blocks := &damagedPartsDB{parts: 3}, &blockAnswers{answer: test.answer}
				started := time.Now()
				err := recheckDamagedParts(t.Context(), sqlcgen.New(db), blocks)
				if (err != nil) != test.fails || !slices.Equal(db.cleared, test.cleared) || !slices.Equal(blocks.parts, test.asked) {
					t.Fatalf("recheck = %v, marks taken back %v, read %v", err, db.cleared, blocks.parts)
				}
				for _, sent := range blocks.sent {
					if sent.Sub(started) < lookupInterval {
						t.Errorf("a block was read %v after the request before it", sent.Sub(started))
					}
					started = sent
				}
			})
		})
	}
}
