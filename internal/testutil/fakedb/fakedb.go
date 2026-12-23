// Package fakedb answers sqlc queries in memory, for tests of code that gets its transaction.
package fakedb

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/testutil/querytrace"
)

// Tx answers a query with what Answer returns for its sqlc name and arguments: an error,
// a slice of pointers to structs (the rows), an int64 (the affected rows) or nil.
type Tx struct {
	pgx.Tx
	querytrace.Counter
	Answer func(name string, args []any) any
}

func (tx *Tx) ask(ctx context.Context, sql string, args []any) *rows {
	tx.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: sql})
	_, name, _ := strings.Cut(sql, "-- name: ")
	name, _, _ = strings.Cut(name, " ")
	switch answer := tx.Answer(name, args).(type) {
	case nil:
		return &rows{}
	case error:
		return &rows{err: answer}
	case int64:
		return &rows{affected: answer}
	default:
		return &rows{values: reflect.ValueOf(answer)}
	}
}

func (tx *Tx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	result := tx.ask(ctx, sql, args)
	return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", result.affected)), result.err
}

func (tx *Tx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	result := tx.ask(ctx, sql, args)
	return result, result.err
}

func (tx *Tx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return row{tx.ask(ctx, sql, args)}
}

type rows struct {
	pgx.Rows
	values   reflect.Value
	next     int
	affected int64
	err      error
}

func (*rows) Close()       {}
func (r *rows) Err() error { return r.err }

func (r *rows) Next() bool {
	r.next++
	return r.values.IsValid() && r.next <= r.values.Len()
}

func (r *rows) Scan(targets ...any) error {
	for i, value := range columns(r.values.Index(r.next - 1).Elem()) {
		reflect.ValueOf(targets[i]).Elem().Set(value)
	}
	return nil
}

// columns lists the fields of a row; an embedded table row is a column for each of its fields.
func columns(row reflect.Value) []reflect.Value {
	var values []reflect.Value
	for i := range row.NumField() {
		if field := row.Field(i); field.Kind() == reflect.Struct && strings.HasSuffix(field.Type().PkgPath(), "/sqlcgen") {
			values = append(values, columns(field)...)
		} else {
			values = append(values, field)
		}
	}
	return values
}

type row struct{ *rows }

func (r row) Scan(targets ...any) error {
	if r.err != nil {
		return r.err
	}
	if !r.Next() {
		return pgx.ErrNoRows
	}
	return r.rows.Scan(targets...)
}
