package migrations

import (
	"database/sql"
	"strings"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/pressly/goose/v3"
)

// ProviderWith opens the production provider over the embedded migrations plus extra.
func ProviderWith(db *sql.DB, schema string, extra fstest.MapFS) (*goose.Provider, error) {
	files, err := renderedFiles(schema)
	if err != nil {
		return nil, err
	}
	for name, file := range extra {
		files[name] = &fstest.MapFile{Data: []byte(strings.ReplaceAll(string(file.Data), schemaTemplateMarker, pgx.Identifier{schema}.Sanitize()+"."))}
	}
	return openProvider(db, schema, files)
}
