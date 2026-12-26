//go:build integration

package backup

import (
	"testing"

	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func filledDatabase(t *testing.T) string {
	t.Helper()
	db := testpostgres.New(t)
	db.Pool.Close()
	fill(t, t.Context(), connect(t, db.URL))
	return db.URL
}

// emptyDatabase keeps the extensions, as a new database of an image that installs them has them.
func emptyDatabase(t *testing.T) string {
	t.Helper()
	db := testpostgres.New(t)
	if _, err := db.Pool.Exec(t.Context(), "DROP SCHEMA teldrive CASCADE"); err != nil {
		t.Fatal(err)
	}
	db.Pool.Close()
	return db.URL
}

func TestExpectedSchemaIsThatOfTheMigrations(t *testing.T) {
	checkExpectedSchema(t, testpostgres.New(t).URL)
}

func TestRestoredDatabaseIsTheCopiedOne(t *testing.T) {
	checkRoundTrip(t, filledDatabase(t), emptyDatabase(t))
}

func TestRestoreRefusals(t *testing.T) {
	checkRefusals(t, filledDatabase(t), emptyDatabase(t))
}

func TestStoppedRestoreLeavesNoRows(t *testing.T) {
	checkStopped(t, filledDatabase(t), emptyDatabase(t))
}

func TestDatabaseWithOtherTables(t *testing.T) {
	checkUnusualSource(t, filledDatabase(t), emptyDatabase(t))
}

func TestServiceCopiesToAnotherMachine(t *testing.T) {
	checkService(t, filledDatabase(t))
}

func TestStoppedServiceLeavesNoFile(t *testing.T) {
	checkClose(t, filledDatabase(t))
}
