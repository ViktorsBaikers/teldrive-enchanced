// Package onepool is a pool of one connection to a fake PostgreSQL server. A caller that
// needs a second connection while it holds the first one waits there until its deadline.
package onepool

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// New answers a query by its sqlc name: with an error for an error, with one row for a
// pointer to a sqlcgen struct, and with no row for a query without an answer. A
// func(string) any gets the text of the query and returns one of these.
func New(t testing.TB, answers map[string]any) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig("postgres://test@fake/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 1
	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	config.ConnConfig.LookupFunc = func(context.Context, string) ([]string, error) { return []string{"127.0.0.1"}, nil }
	config.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go serve(server, answers)
		return client, nil
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func serve(conn net.Conn, answers map[string]any) {
	defer conn.Close()
	backend := pgproto3.NewBackend(conn, conn)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	status := byte('I')
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: status})
	for backend.Flush() == nil {
		message, err := backend.Receive()
		if err != nil {
			return
		}
		query, ok := message.(*pgproto3.Query)
		if !ok {
			return
		}
		tag := "SELECT 0"
		switch sql := strings.ToLower(query.String); {
		case strings.HasPrefix(sql, "begin"):
			status, tag = 'T', "BEGIN"
		case strings.HasPrefix(sql, "commit"):
			status, tag = 'I', "COMMIT"
		case strings.HasPrefix(sql, "rollback"):
			status, tag = 'I', "ROLLBACK"
		}
		_, name, _ := strings.Cut(query.String, "-- name: ")
		name, _, _ = strings.Cut(name, " ")
		answer := answers[name]
		if ask, ok := answer.(func(string) any); ok {
			answer = ask(query.String)
		}
		switch answer := answer.(type) {
		case nil:
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
		case error:
			backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: answer.Error()})
			if status == 'T' {
				status = 'E'
			}
		case []any:
			for i, item := range answer {
				fields, row := encode(item)
				if i == 0 {
					backend.Send(fields)
				}
				backend.Send(row)
			}
			backend.Send(&pgproto3.CommandComplete{CommandTag: fmt.Appendf(nil, "SELECT %d", len(answer))})
		default:
			fields, row := encode(answer)
			backend.Send(fields)
			backend.Send(row)
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		}
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: status})
	}
}

func encode(answer any) (*pgproto3.RowDescription, *pgproto3.DataRow) {
	fields, row := &pgproto3.RowDescription{}, &pgproto3.DataRow{}
	value := reflect.ValueOf(answer).Elem()
	for i := range value.NumField() {
		oid, text, null := uint32(pgtype.TextOID), "", false
		switch v := value.Field(i).Interface().(type) {
		case pgtype.UUID:
			oid, text, null = pgtype.UUIDOID, v.String(), !v.Valid
		case pgtype.Timestamptz:
			oid, text, null = pgtype.TimestamptzOID, v.Time.UTC().Format(time.RFC3339Nano), !v.Valid
			text = strings.Replace(strings.Replace(text, "T", " ", 1), "Z", "+00", 1)
		case pgtype.Text:
			text, null = v.String, !v.Valid
		case pgtype.Int8:
			oid, text, null = pgtype.Int8OID, fmt.Sprint(v.Int64), !v.Valid
		case pgtype.Int4:
			oid, text, null = pgtype.Int4OID, fmt.Sprint(v.Int32), !v.Valid
		case []byte:
			oid, text, null = pgtype.ByteaOID, `\x`+hex.EncodeToString(v), v == nil
		case int64, int32, int16:
			oid, text = pgtype.Int8OID, fmt.Sprint(v)
		case bool:
			oid, text = pgtype.BoolOID, fmt.Sprint(v)[:1]
		default:
			text = fmt.Sprint(v)
		}
		fields.Fields = append(fields.Fields, pgproto3.FieldDescription{Name: []byte("column"), DataTypeOID: oid, DataTypeSize: -1, TypeModifier: -1})
		if null {
			row.Values = append(row.Values, nil)
		} else {
			row.Values = append(row.Values, []byte(text))
		}
	}
	return fields, row
}
