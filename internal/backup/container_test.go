package backup

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
)

const testPassword = "correct horse battery"

func TestMain(m *testing.M) {
	chunkSize = 64 << 10
	os.Exit(m.Run())
}

func cheapRecipient(t testing.TB) age.Recipient {
	t.Helper()
	recipient, err := age.NewScryptRecipient(testPassword)
	if err != nil {
		t.Fatal(err)
	}
	recipient.SetWorkFactor(10)
	return recipient
}

var testKeys = Keys{DataKey: "data", SigningKey: "signing", ActiveEncryptionKey: 2, EncryptionKeysByNumber: map[int32]string{1: "one", 2: "two"}}

func writeTestCopy(dst io.Writer, recipient age.Recipient, tables map[string]string, names ...string) (Manifest, error) {
	header := Header{Format: formatVersion, CreatedAt: time.Unix(1_800_000_000, 0).UTC(), Version: "test", Schema: "teldrive"}
	for _, name := range names {
		header.Tables = append(header.Tables, Table{Name: name, Columns: []string{"a", "b"}})
	}
	w, err := newContainerWriter(dst, recipient, header, testKeys)
	if err != nil {
		return Manifest{}, err
	}
	for _, name := range names {
		if err := w.table(name, func(dst io.Writer) (int64, error) {
			_, err := io.WriteString(dst, tables[name])
			return int64(strings.Count(tables[name], "\n")), err
		}); err != nil {
			return Manifest{}, err
		}
	}
	return w.close([]Sequence{{Name: "s", LastValue: 7, IsCalled: true}})
}

func testCopy(t testing.TB) ([]byte, Manifest, map[string]string) {
	t.Helper()
	var big strings.Builder
	for i := 0; big.Len() < 2*chunkSize+100; i++ {
		fmt.Fprintf(&big, "%d\t%x\n", i, i*7919)
	}
	tables := map[string]string{"big": big.String(), "empty": "", "small": "1\t\\N\n2\t\\\\.\n"}
	var file bytes.Buffer
	manifest, err := writeTestCopy(&file, cheapRecipient(t), tables, "big", "empty", "small")
	if err != nil {
		t.Fatal(err)
	}
	return file.Bytes(), manifest, tables
}

func TestExpensivePasswordCheckIsRefused(t *testing.T) {
	file, _, _ := testCopy(t)
	first, rest, _ := bytes.Cut(file, []byte(" 10\n"))
	if _, _, err := Verify(bytes.NewReader(slices.Concat(first, []byte(" 19\n"), rest)), testPassword); !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "work factor too large") {
		t.Fatalf("error = %v", err)
	}
}

func TestCopyIsReadBackAsItWasWritten(t *testing.T) {
	file, written, tables := testCopy(t)
	got := map[string]string{}
	header, manifest, err := readContainer(bytes.NewReader(file), testPassword, visitor{
		start: func(_ Header, keys Keys) error {
			if !reflect.DeepEqual(keys, testKeys) {
				t.Error("keys differ")
			}
			return nil
		},
		table: func(table Table, rows io.Reader) error {
			data, err := io.ReadAll(rows)
			got[table.Name] = string(data)
			return err
		},
	})
	if err != nil || !reflect.DeepEqual(manifest, written) || header.Version != "test" {
		t.Fatalf("read copy: %v %+v", err, manifest)
	}
	if !reflect.DeepEqual(got, tables) {
		t.Fatal("rows differ")
	}
	if manifest.Tables["small"].Rows != 2 || manifest.Tables["empty"].Rows != 0 {
		t.Fatalf("row counts: %+v", manifest.Tables)
	}
	if bytes.Contains(file, []byte("signing")) {
		t.Fatal("the file shows its content")
	}
}

func TestCopyWithWrongPasswordIsRefused(t *testing.T) {
	file, _, _ := testCopy(t)
	for _, password := range []string{"", "wrong"} {
		if _, _, err := Verify(bytes.NewReader(file), password); !errors.Is(err, ErrPassword) {
			t.Fatalf("password %q: %v", password, err)
		}
	}
}

func TestDamagedCopyIsRefused(t *testing.T) {
	file, _, _ := testCopy(t)
	for _, length := range []int{0, 20, 300, len(file) / 2, len(file) - 1} {
		if _, _, err := Verify(bytes.NewReader(file[:length]), testPassword); !errors.Is(err, ErrDamaged) {
			t.Errorf("cut to %d of %d bytes: %v", length, len(file), err)
		}
	}
	for _, position := range []int{400, len(file) / 2, len(file) - 1} {
		changed := bytes.Clone(file)
		changed[position] ^= 1
		if _, _, err := Verify(bytes.NewReader(changed), testPassword); !errors.Is(err, ErrDamaged) {
			t.Errorf("changed byte %d: %v", position, err)
		}
	}
	if _, _, err := Verify(bytes.NewReader(append(bytes.Clone(file), 'x')), testPassword); !errors.Is(err, ErrDamaged) {
		t.Errorf("byte added: %v", err)
	}
}

// A copy that was cut off before it was encrypted is a valid age file.
func TestCopyThatEndedEarlyIsRefused(t *testing.T) {
	recipient := cheapRecipient(t)
	repack := func(change func([]byte) []byte) []byte {
		file, _, _ := testCopy(t)
		identity, _ := age.NewScryptIdentity(testPassword)
		decrypted, err := age.Decrypt(bytes.NewReader(file), identity)
		if err != nil {
			t.Fatal(err)
		}
		packed, err := gzip.NewReader(decrypted)
		if err != nil {
			t.Fatal(err)
		}
		archive, err := io.ReadAll(packed)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		encrypted, err := age.Encrypt(&out, recipient)
		if err != nil {
			t.Fatal(err)
		}
		again := gzip.NewWriter(encrypted)
		if _, err := again.Write(change(archive)); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(again.Close(), encrypted.Close()); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}
	for name, change := range map[string]func([]byte) []byte{
		"no manifest": func(b []byte) []byte { return b[:bytes.LastIndex(b, []byte("manifest.json"))] },
		"half":        func(b []byte) []byte { return b[:len(b)/2/512*512] },
		"missing row": func(b []byte) []byte { return bytes.Replace(b, []byte("2\t\\\\.\n"), []byte("222222"), 1) },
		"other value": func(b []byte) []byte { return bytes.Replace(b, []byte("2\t\\\\.\n"), []byte("3\t\\\\.\n"), 1) },
		"no table":    func(b []byte) []byte { return bytes.Replace(b, []byte("tables/small/"), []byte("tables/smell/"), 1) },
		"wrong count": func(b []byte) []byte { return bytes.Replace(b, []byte(`"rows": 2`), []byte(`"rows": 3`), 1) },
	} {
		if _, _, err := Verify(bytes.NewReader(repack(change)), testPassword); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, _, err := Verify(bytes.NewReader(repack(func(b []byte) []byte { return b })), testPassword); err != nil {
		t.Errorf("unchanged: %v", err)
	}
}

type failingReader struct {
	io.Reader
	err error
}

func (r failingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		err = r.err
	}
	return n, err
}

func TestBrokenSourceIsNotCalledDamage(t *testing.T) {
	file, _, _ := testCopy(t)
	broken := errors.New("network is gone")
	for _, length := range []int{0, 100, len(file) / 2, len(file)} {
		_, _, err := Verify(failingReader{bytes.NewReader(file[:length]), broken}, testPassword)
		if !errors.Is(err, broken) || errors.Is(err, ErrDamaged) {
			t.Errorf("after %d bytes: %v", length, err)
		}
	}
}

type fullDisk struct{ left int }

var errFull = errors.New("no space left on device")

func (d *fullDisk) Write(p []byte) (int, error) {
	if d.left -= len(p); d.left < 0 {
		return 0, errFull
	}
	return len(p), nil
}

func TestWriterReportsEveryFailureOfItsTarget(t *testing.T) {
	file, _, tables := testCopy(t)
	for _, room := range []int{0, 200, len(file) / 2, len(file) - 1} {
		if _, err := writeTestCopy(&fullDisk{room}, cheapRecipient(t), tables, "big", "empty", "small"); !errors.Is(err, errFull) {
			t.Errorf("room for %d of %d bytes: %v", room, len(file), err)
		}
	}
	if _, err := newContainerAndTable(t, func(io.Writer) (int64, error) { return 1, nil }); err == nil {
		t.Error("a table with fewer rows than PostgreSQL counted was accepted")
	}
}

func newContainerAndTable(t *testing.T, copyRows func(io.Writer) (int64, error)) (*containerWriter, error) {
	t.Helper()
	w, err := newContainerWriter(io.Discard, cheapRecipient(t), Header{}, Keys{})
	if err != nil {
		t.Fatal(err)
	}
	return w, w.table("t", copyRows)
}

func TestRowSumDoesNotDependOnOrderOrPieces(t *testing.T) {
	sum := func(pieces ...string) TableSum {
		s := newRowSum()
		for _, piece := range pieces {
			_, _ = s.Write([]byte(piece))
		}
		total, err := s.total()
		if err != nil {
			t.Fatal(err)
		}
		return total
	}
	want := sum("a\nb\nb\n")
	if got := sum("b", "\na\nb", "\n"); got != want {
		t.Fatalf("other order: %+v, want %+v", got, want)
	}
	for _, other := range []string{"a\nb\n", "a\na\nb\n", "ab\nb\n\n", "a\nb\nc\n"} {
		if sum(other) == want {
			t.Errorf("%q has the same sum", other)
		}
	}
	cut := newRowSum()
	_, _ = cut.Write([]byte("a\nb"))
	if _, err := cut.total(); err == nil {
		t.Error("a cut row was accepted")
	}
}
