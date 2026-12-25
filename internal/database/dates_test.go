package database

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestDatesFromTheDatabaseFitIntoJSON(t *testing.T) {
	local := time.Local
	t.Cleanup(func() { time.Local = local })
	time.Local = time.FixedZone("east", 14*3600+34) // old zones have seconds, which RFC 3339 cannot carry
	types := pgtype.NewMap()
	registerDateCodec(types)
	utc := func(value string) time.Time {
		parsed, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			t.Fatal(err)
		}
		return parsed
	}
	for _, test := range []struct{ stored, want time.Time }{
		{utc("9999-12-31T23:59:59Z"), utc("9999-12-31T23:59:59Z")},
		{utc("9999-12-31T23:59:59Z").Add(5 * time.Hour), utc("9999-12-31T23:59:59.999999Z")},
		{time.Date(-1, 12, 31, 19, 0, 0, 0, time.UTC), utc("0001-01-01T00:00:00Z")},
		{utc("1901-02-03T04:05:06.789012Z"), utc("1901-02-03T04:05:06.789012Z")},
		{utc("2026-12-25T10:00:00Z"), utc("2026-12-25T10:00:00Z")},
	} {
		for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
			encoded, err := types.Encode(pgtype.TimestamptzOID, format, test.stored, nil)
			if err != nil {
				t.Fatal(err)
			}
			var column pgtype.Timestamptz
			var plain time.Time
			var optional *time.Time
			for _, target := range []any{&column, &plain, &optional} {
				if err := types.Scan(pgtype.TimestamptzOID, format, encoded, target); err != nil {
					t.Fatalf("%v into %T: %v", test.stored, target, err)
				}
			}
			for _, got := range []time.Time{column.Time, plain, *optional} {
				if _, err := json.Marshal(got); err != nil || !got.Equal(test.want) || got.Location() != time.UTC {
					t.Fatalf("%v is read as %v (%v), want %v", test.stored, got, err, test.want)
				}
			}
		}
	}
	var column pgtype.Timestamptz
	if err := types.Scan(pgtype.TimestamptzOID, pgtype.TextFormatCode, []byte("infinity"), &column); err != nil || column.InfinityModifier != pgtype.Infinity {
		t.Fatalf("infinity = %+v, %v", column, err)
	}
	if err := types.Scan(pgtype.TimestamptzOID, pgtype.BinaryFormatCode, nil, &column); err != nil || column.Valid {
		t.Fatalf("NULL = %+v, %v", column, err)
	}
}
