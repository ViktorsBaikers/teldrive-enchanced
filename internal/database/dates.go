package database

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

// dateCodec reads every timestamptz in UTC and as a date that JSON can carry. In the time zone of
// the server the last hours of the year 9999 are the year 10000, and one such date made a whole
// listing unreadable. Older versions also stored such dates.
type dateCodec struct{ pgtype.TimestamptzCodec }

func registerDates(_ context.Context, conn *pgx.Conn) error {
	registerDateCodec(conn.TypeMap())
	return nil
}

func registerDateCodec(types *pgtype.Map) {
	types.RegisterType(&pgtype.Type{Name: "timestamptz", OID: pgtype.TimestamptzOID, Codec: &dateCodec{}})
}

func (c *dateCodec) PlanScan(types *pgtype.Map, oid uint32, format int16, target any) pgtype.ScanPlan {
	if plan := c.TimestamptzCodec.PlanScan(types, oid, format, target); plan != nil {
		return datePlan{plan}
	}
	return nil
}

type datePlan struct{ pgtype.ScanPlan }

func (p datePlan) Scan(src []byte, target any) error {
	return p.ScanPlan.Scan(src, dateScanner{target.(pgtype.TimestamptzScanner)})
}

type dateScanner struct{ pgtype.TimestamptzScanner }

func (s dateScanner) ScanTimestamptz(value pgtype.Timestamptz) error {
	if value.Valid && value.InfinityModifier == pgtype.Finite {
		value.Time = dbtypes.Date(value.Time)
	}
	return s.TimestamptzScanner.ScanTimestamptz(value)
}
