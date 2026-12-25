package dbtypes

import (
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

func UUID(v uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: v, Valid: true}
}

func OptionalUUID(v *uuid.UUID) pgtype.UUID {
	if v == nil {
		return pgtype.UUID{}
	}
	return UUID(*v)
}

// JSON and HTTP carry the years 0 to 9999, PostgreSQL carries more. Year 0 is 1 BC and no date of a file.
var (
	firstDate = time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC)
	lastDate  = time.Date(9999, time.December, 31, 23, 59, 59, 999_999_000, time.UTC)
	ErrDate   = errors.New("a date is before the year 1 or after the year 9999")
)

// Date returns v in UTC, or the nearest date that a client can read.
func Date(v time.Time) time.Time {
	v = v.UTC()
	if v.Before(firstDate) {
		return firstDate
	}
	if v.After(lastDate) {
		return lastDate
	}
	return v
}

// CheckDate refuses a date that Date would change. An offset can move the year 9999 to 10000.
func CheckDate(v *time.Time) error {
	if v != nil && !Date(*v).Equal(*v) {
		return ErrDate
	}
	return nil
}

func Time(v time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: v, Valid: true}
}

func OptionalTime(v *time.Time) pgtype.Timestamptz {
	if v == nil {
		return pgtype.Timestamptz{}
	}
	return Time(*v)
}

func Text(v string) pgtype.Text {
	return pgtype.Text{String: v, Valid: true}
}

func OptionalText(v *string) pgtype.Text {
	if v == nil {
		return pgtype.Text{}
	}
	return Text(*v)
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`)

// LikeLiteral escapes text that a LIKE or ILIKE pattern matches as it stands.
func LikeLiteral(v string) string {
	return likeEscaper.Replace(v)
}

func Int4(v int32) pgtype.Int4 {
	return pgtype.Int4{Int32: v, Valid: true}
}

func OptionalInt4(v *int32) pgtype.Int4 {
	if v == nil {
		return pgtype.Int4{}
	}
	return Int4(*v)
}

func Int8(v int64) pgtype.Int8 {
	return pgtype.Int8{Int64: v, Valid: true}
}

func OptionalInt8(v *int64) pgtype.Int8 {
	if v == nil {
		return pgtype.Int8{}
	}
	return Int8(*v)
}

func OptionalBool(v *bool) pgtype.Bool {
	if v == nil {
		return pgtype.Bool{}
	}
	return pgtype.Bool{Bool: *v, Valid: true}
}

func GoogleUUID(v pgtype.UUID) (uuid.UUID, bool) {
	if !v.Valid {
		return uuid.Nil, false
	}
	return uuid.UUID(v.Bytes), true
}
