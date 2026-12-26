package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
)

// TableSum is the number of rows and the sum of their hashes. The sum does not depend on the order
// of the rows, which PostgreSQL does not promise.
type TableSum struct {
	Rows   int64  `json:"rows"`
	Bytes  int64  `json:"bytes"`
	Digest string `json:"digest"`
}

// rowSum reads the text format of COPY. A line break inside a value is escaped there, so every
// line is one row.
type rowSum struct {
	row   hash.Hash
	open  bool
	lanes [4]uint64
	rows  int64
	bytes int64
}

func newRowSum() *rowSum { return &rowSum{row: sha256.New()} }

func (s *rowSum) Write(p []byte) (int, error) {
	written := len(p)
	s.bytes += int64(written)
	for len(p) > 0 {
		end := bytes.IndexByte(p, '\n')
		if end < 0 {
			s.row.Write(p)
			s.open = true
			break
		}
		s.row.Write(p[:end])
		p = p[end+1:]
		var digest [sha256.Size]byte
		s.row.Sum(digest[:0])
		for i := range s.lanes {
			s.lanes[i] += binary.BigEndian.Uint64(digest[i*8:])
		}
		s.row.Reset()
		s.rows++
		s.open = false
	}
	return written, nil
}

func (s *rowSum) total() (TableSum, error) {
	if s.open {
		return TableSum{}, errors.New("the last row is cut off")
	}
	var digest []byte
	for _, lane := range s.lanes {
		digest = binary.BigEndian.AppendUint64(digest, lane)
	}
	return TableSum{Rows: s.rows, Bytes: s.bytes, Digest: hex.EncodeToString(digest)}, nil
}
