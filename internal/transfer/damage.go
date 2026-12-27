package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const (
	// damageProofTime bounds the second read of a block, for which a client waits.
	damageProofTime = 30 * time.Second
	// damageProofAge is how long the outcome of a proof stands for the next failures of its block: the
	// download cache repeats a failed read ten times.
	damageProofAge = time.Minute
)

// DamagedBlockError reports an encrypted block that Telegram gave completely twice, the second time to
// another account if one was free, and that decrypted neither time, while another block of its part does.
type DamagedBlockError struct {
	Offset     int64 // of the block in the content of the part
	start, end int64 // of the block in the file
	err        error
}

func (e *DamagedBlockError) Error() string { return "damaged in Telegram: " + e.err.Error() }
func (e *DamagedBlockError) Unwrap() error { return e.err }

// blockReader reads single blocks of an encrypted part from Telegram, with the header it reads there first.
type blockReader struct {
	session telegramstore.DownloadSession
	cipher  *contentcrypto.Cipher
	userID  int64
	part    *sqlcgen.FilePart
	header  [contentcrypto.FileHeaderSize]byte
	known   bool
}

func (b *blockReader) read(ctx context.Context, block int64) error {
	open := func(ctx context.Context, offset, limit int64) (io.ReadCloser, error) {
		return b.session.OpenRange(ctx, telegramstore.RangeRequest{
			UserID: b.userID, ChannelID: b.part.ChannelID, MessageID: b.part.MessageID, Offset: offset, Length: limit,
		})
	}
	reader, err := b.cipher.DecryptDataSeekHeader(ctx, open, block*contentcrypto.BlockDataSize, 1, &b.header, b.known)
	if err != nil {
		return err
	}
	defer reader.Close()
	b.known = true
	_, err = io.ReadFull(reader, make([]byte, 1))
	return err
}

// proveDamage returns err as a DamagedBlockError if the block is damaged in Telegram. A wrong key, a
// broken connection or a short answer leaves err as it is.
func (r *downloadReader) proveDamage(segment downloadSegment, err error) error {
	part := segment.part
	failed, ok := errors.AsType[*contentcrypto.BlockError](err)
	if !ok || !failed.Complete(part.StoredSize.Int64) {
		return err
	}
	ctx := context.WithoutCancel(r.ctx) // other readers of the block wait for the same proof
	if session, ok := r.session.(telegramstore.AccountSession); ok {
		ctx = telegramstore.WithAvoidedAccounts(ctx, session.Accounts())
	}
	proofKey := cache.Key("crypto", "damaged", part.ChannelID, part.MessageID, failed.Block)
	proven, known := r.knownProof(proofKey)
	if !known {
		select {
		case answer := <-r.proofs.DoChan(proofKey, func() (any, error) {
			// A proof that ended after the check above is remembered.
			if proven, known := r.knownProof(proofKey); known {
				return proven, nil
			}
			proven := r.failsAgain(ctx, part, failed.Block)
			if r.headers != nil {
				_ = r.headers.Set(ctx, proofKey, proven, damageProofAge)
			}
			return proven, nil
		}):
			proven = answer.Val.(bool)
		case <-r.ctx.Done():
		}
	}
	if !proven {
		return err
	}
	offset := failed.Block * contentcrypto.BlockDataSize
	return &DamagedBlockError{
		Offset: offset, start: segment.start + offset,
		end: segment.start + min(offset+contentcrypto.BlockDataSize, part.PlainSize.Int64), err: err,
	}
}

func (r *downloadReader) knownProof(proofKey string) (proven, known bool) {
	known = r.headers != nil && r.headers.Get(r.ctx, proofKey, &proven) == nil
	return proven, known
}

// failsAgain reports whether the block arrives completely and does not decrypt, while another block of its part does.
func (r *downloadReader) failsAgain(ctx context.Context, part *sqlcgen.FilePart, block int64) bool {
	ctx, cancel := context.WithTimeout(ctx, damageProofTime)
	defer cancel()
	cipher, err := r.partCipher(part.Salt.String)
	if err != nil {
		return false
	}
	session, err := r.openSession(ctx, r.userID)
	if err != nil {
		return false
	}
	defer session.Close()

	blocks := &blockReader{session: session, cipher: cipher, userID: r.userID, part: part}
	first := blocks.read(ctx, 0)
	again := first
	if block != 0 {
		again = blocks.read(ctx, block)
	}
	if same, ok := errors.AsType[*contentcrypto.BlockError](again); !ok || !same.Complete(part.StoredSize.Int64) {
		return false
	}
	last := (part.PlainSize.Int64 - 1) / contentcrypto.BlockDataSize
	return first == nil || last != block && blocks.read(ctx, last) == nil
}

// damageWithin returns err without its DamagedBlockError if that block has no byte from start to end of
// the file: readers that share a fetch of the download cache get its error for blocks that are good.
func damageWithin(err error, start, end int64) error {
	damaged, ok := errors.AsType[*DamagedBlockError](err)
	if !ok || damaged.start < end && start < damaged.end {
		return err
	}
	part, ok := errors.AsType[*StoredPartError](err)
	if !ok {
		return damaged.err
	}
	other := *part
	other.err = damaged.err
	return &other
}

// BlockReads reads the block at offset of an encrypted part from Telegram and reports whether it decrypts.
func (d *Downloader) BlockReads(ctx context.Context, userID int64, fileID uuid.UUID, partNo int32, offset int64) (bool, error) {
	file, err := d.catalog.Get(ctx, userID, fileID)
	if err != nil {
		return false, err
	}
	parts, err := d.catalog.Parts(ctx, userID, fileID)
	if err != nil {
		return false, err
	}
	if partNo < 1 || int(partNo) > len(parts) || !file.Encryption {
		return false, ErrCorruptPartLayout
	}
	part := parts[partNo-1]
	key, err := d.fileKey(ctx, userID, file)
	if err != nil {
		return false, err
	}
	cipher, err := contentcrypto.NewCipher(key, part.Salt.String)
	if err != nil {
		return false, fmt.Errorf("create part cipher: %w", err)
	}
	session, err := d.openDownloadSession(ctx, userID)
	if err != nil {
		return false, err
	}
	defer session.Close()
	err = (&blockReader{session: session, cipher: cipher, userID: userID, part: part}).read(ctx, offset/contentcrypto.BlockDataSize)
	if _, damaged := errors.AsType[*contentcrypto.BlockError](err); damaged {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read block of Telegram part %d (message %d): %w", part.PartNo, part.MessageID, err)
	}
	return true, nil
}
