// Package backup makes an encrypted copy of the database, sends it to another machine and restores it.
//
// A copy is an age file with a password. Inside is a gzip-compressed tar archive, so the usual
// programs open it without TelDrive:
//
//	header.json                 what was copied, and the migrations of the database
//	keys.json                   the keys of the server
//	tables/<table>/<n>.copy     the rows in the text format of COPY
//	manifest.json               rows and digest of every table, written last
package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"time"

	"filippo.io/age"
)

const (
	formatVersion = 1
	maxJSONEntry  = 16 << 20
)

// chunkSize is the most of a table in one tar entry, which needs its size first, while the size of
// a table is known only at its end. The tests make it smaller.
var chunkSize = 4 << 20

var (
	ErrPassword = errors.New("the password does not open this copy")
	ErrDamaged  = errors.New("the copy is damaged or incomplete")
)

// Header describes a copy. It comes before the data.
type Header struct {
	Format     int                `json:"format"`
	CreatedAt  time.Time          `json:"createdAt"`
	Version    string             `json:"version"`
	Schema     string             `json:"schema"`
	PostgreSQL string             `json:"postgresql"`
	Migrations map[string][]int64 `json:"migrations"`
	Tables     []Table            `json:"tables"`
}

// Table is a table with its columns in the order of the data. Only names the condition that the
// copied rows meet, if some were left out.
type Table struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Only    string   `json:"only,omitempty"`
}

// Keys are the secrets of the server without which bots, sessions and encrypted files stay closed.
type Keys struct {
	DataKey                string           `json:"dataKey"`
	SigningKey             string           `json:"signingKey"`
	ActiveEncryptionKey    int32            `json:"activeEncryptionKey"`
	EncryptionKeysByNumber map[int32]string `json:"encryptionKeys"`
}

// Manifest proves what a copy holds. It comes after the data.
type Manifest struct {
	Tables    map[string]TableSum `json:"tables"`
	Sequences []Sequence          `json:"sequences"`
}

func (m Manifest) Rows() (rows int64) {
	for _, table := range m.Tables {
		rows += table.Rows
	}
	return rows
}

type Sequence struct {
	Name      string `json:"name"`
	LastValue int64  `json:"lastValue"`
	IsCalled  bool   `json:"isCalled"`
}

type containerWriter struct {
	encrypted io.WriteCloser
	packed    *gzip.Writer
	archive   *tar.Writer
	created   time.Time
	sums      map[string]TableSum
}

// newContainerWriter takes an age recipient, which the tests make cheaper than the default.
func newContainerWriter(dst io.Writer, recipient age.Recipient, header Header, keys Keys) (*containerWriter, error) {
	encrypted, err := age.Encrypt(dst, recipient)
	if err != nil {
		return nil, fmt.Errorf("start encryption: %w", err)
	}
	packed := gzip.NewWriter(encrypted)
	w := &containerWriter{encrypted: encrypted, packed: packed, archive: tar.NewWriter(packed), created: header.CreatedAt, sums: map[string]TableSum{}}
	if err := w.json("header.json", header); err != nil {
		return nil, err
	}
	return w, w.json("keys.json", keys)
}

func (w *containerWriter) json(name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", name, err)
	}
	return w.entry(name, append(data, '\n'))
}

func (w *containerWriter) entry(name string, data []byte) error {
	if err := w.archive.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: int64(len(data)), ModTime: w.created}); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	if _, err := w.archive.Write(data); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

// table stores what copyRows writes. copyRows returns the number of rows that its source counted.
func (w *containerWriter) table(name string, copyRows func(io.Writer) (int64, error)) error {
	chunks := &chunkWriter{container: w, table: name}
	sum := newRowSum()
	rows, err := copyRows(io.MultiWriter(sum, chunks))
	if err != nil {
		return err
	}
	if err := chunks.flush(); err != nil {
		return err
	}
	total, err := sum.total()
	if err != nil {
		return fmt.Errorf("copy table %s: %w", name, err)
	}
	if total.Rows != rows {
		return fmt.Errorf("copy table %s: PostgreSQL sent %d rows, %d arrived", name, rows, total.Rows)
	}
	w.sums[name] = total
	return nil
}

func (w *containerWriter) close(sequences []Sequence) (Manifest, error) {
	manifest := Manifest{Tables: w.sums, Sequences: sequences}
	if err := w.json("manifest.json", manifest); err != nil {
		return Manifest{}, err
	}
	for _, part := range []io.Closer{w.archive, w.packed, w.encrypted} {
		if err := part.Close(); err != nil {
			return Manifest{}, fmt.Errorf("finish the copy: %w", err)
		}
	}
	return manifest, nil
}

func chunkName(table string, number int) string {
	return fmt.Sprintf("tables/%s/%06d.copy", table, number)
}

type chunkWriter struct {
	container *containerWriter
	table     string
	buffer    []byte
	number    int
}

func (w *chunkWriter) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		n := min(chunkSize-len(w.buffer), len(p))
		w.buffer = append(w.buffer, p[:n]...)
		p = p[n:]
		if len(w.buffer) == chunkSize {
			if err := w.flush(); err != nil {
				return 0, err
			}
		}
	}
	return written, nil
}

func (w *chunkWriter) flush() error {
	if len(w.buffer) == 0 && w.number > 0 {
		return nil
	}
	w.number++
	err := w.container.entry(chunkName(w.table, w.number), w.buffer)
	w.buffer = w.buffer[:0]
	return err
}

type visitor struct {
	start func(Header, Keys) error
	table func(Table, io.Reader) error
}

// readContainer reads a copy to its end and compares every table with the manifest. The visitor
// sees the rows before they are proven: it must not make them final before readContainer returns.
func readContainer(src io.Reader, password string, visit visitor) (Header, Manifest, error) {
	source := &sourceReader{Reader: src}
	header, manifest, err := readEntries(source, password, visit)
	if err != nil && source.err != nil {
		return Header{}, Manifest{}, fmt.Errorf("read the copy: %w", source.err)
	}
	if err != nil {
		return Header{}, Manifest{}, err
	}
	return header, manifest, nil
}

// sourceReader keeps a failure of the source apart from damage to the copy.
type sourceReader struct {
	io.Reader
	err error
}

func (r *sourceReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

func damaged(err error) error { return fmt.Errorf("%w: %w", ErrDamaged, err) }

func readEntries(src io.Reader, password string, visit visitor) (header Header, manifest Manifest, err error) {
	identity, err := age.NewScryptIdentity(password)
	if err != nil {
		return header, manifest, ErrPassword
	}
	// The file names the factor. A higher one than age writes takes gigabytes of memory.
	identity.SetMaxWorkFactor(18)
	// scrypt takes 256 MiB, and the writer of a copy that is read back took as much just before.
	runtime.GC()
	decrypted, err := age.Decrypt(src, identity)
	if err != nil {
		if errors.Is(err, age.ErrIncorrectIdentity) {
			return header, manifest, ErrPassword
		}
		return header, manifest, damaged(err)
	}
	packed, err := gzip.NewReader(decrypted)
	if err != nil {
		return header, manifest, damaged(err)
	}
	entries := &entryReader{archive: tar.NewReader(packed)}
	var keys Keys
	if err := entries.json("header.json", &header); err != nil {
		return header, manifest, err
	}
	if header.Format != formatVersion {
		return header, manifest, fmt.Errorf("the copy has format %d, this TelDrive reads format %d", header.Format, formatVersion)
	}
	if err := entries.json("keys.json", &keys); err != nil {
		return header, manifest, err
	}
	if visit.start != nil {
		if err := visit.start(header, keys); err != nil {
			return header, manifest, err
		}
	}
	sums := make(map[string]TableSum, len(header.Tables))
	for _, table := range header.Tables {
		sum := newRowSum()
		chunks := &chunkReader{entries: entries, table: table.Name}
		rows := io.TeeReader(chunks, sum)
		if visit.table != nil {
			if err := visit.table(table, rows); err != nil {
				if chunks.err != nil {
					return header, manifest, chunks.err
				}
				return header, manifest, err
			}
		}
		if _, err := io.Copy(io.Discard, rows); err != nil {
			return header, manifest, err
		}
		total, err := sum.total()
		if err != nil {
			return header, manifest, damaged(fmt.Errorf("table %s: %w", table.Name, err))
		}
		sums[table.Name] = total
	}
	if err := entries.json("manifest.json", &manifest); err != nil {
		return header, manifest, err
	}
	if err := entries.next(); err != io.EOF {
		return header, manifest, damaged(errors.Join(errors.New("there is data after the manifest"), err))
	}
	// Only the end of the stream proves the checksum of gzip and that age was not cut off.
	if _, err := io.Copy(io.Discard, packed); err != nil {
		return header, manifest, damaged(err)
	}
	if !reflect.DeepEqual(sums, manifest.Tables) {
		return header, manifest, damaged(errors.New("the tables do not match the manifest"))
	}
	return header, manifest, nil
}

// entryReader holds the current entry of the archive until somebody takes it.
type entryReader struct {
	archive *tar.Reader
	name    string
}

func (r *entryReader) next() error {
	if r.name != "" {
		return nil
	}
	entry, err := r.archive.Next()
	if err != nil {
		return err
	}
	r.name = entry.Name
	return nil
}

func (r *entryReader) json(name string, value any) error {
	if err := r.next(); err != nil {
		return damaged(fmt.Errorf("%s: %w", name, noEOF(err)))
	}
	if r.name != name {
		return damaged(fmt.Errorf("%s is missing", name))
	}
	r.name = ""
	data, err := io.ReadAll(io.LimitReader(r.archive, maxJSONEntry))
	if err != nil {
		return damaged(fmt.Errorf("%s: %w", name, err))
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(value); err != nil {
		return damaged(fmt.Errorf("%s cannot be read", name)) // the error of the decoder can quote a key
	}
	return nil
}

func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// chunkReader joins the chunks of one table.
type chunkReader struct {
	entries *entryReader
	table   string
	number  int
	open    bool
	err     error
}

func (r *chunkReader) Read(p []byte) (int, error) {
	for {
		if r.open {
			n, err := r.entries.archive.Read(p)
			if err != nil && err != io.EOF {
				r.err = damaged(fmt.Errorf("table %s: %w", r.table, err))
				return n, r.err
			}
			if err == io.EOF {
				r.open = false
			}
			if n > 0 {
				return n, nil
			}
			continue
		}
		if err := r.entries.next(); err != nil {
			r.err = damaged(fmt.Errorf("table %s: %w", r.table, noEOF(err)))
			return 0, r.err
		}
		if r.entries.name != chunkName(r.table, r.number+1) {
			if r.number == 0 {
				r.err = damaged(fmt.Errorf("table %s is missing", r.table))
				return 0, r.err
			}
			return 0, io.EOF
		}
		r.entries.name = ""
		r.number++
		r.open = true
	}
}

// Verify reads a copy to its end and proves that it is complete.
func Verify(src io.Reader, password string) (Header, Manifest, error) {
	return readContainer(src, password, visitor{})
}
