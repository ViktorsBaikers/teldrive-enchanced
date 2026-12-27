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
	// damageProofAge is how long a proof stands for the next failures of its block: the download
	// cache repeats a failed read ten times.
	damageProofAge = time.Minute
)

// DamagedBlockError reports an encrypted block that Telegram gave completely twice, the second time to
// another account if one was free, and that decrypted neither time, while another block of its part does.
type DamagedBlockError struct {
	Offset int64 // of the block in the content of the part
	err    error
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
func (r *downloadReader) proveDamage(part *sqlcgen.FilePart, err error) error {
	failed, ok := errors.AsType[*contentcrypto.BlockError](err)
	if !ok || !failed.Complete(part.StoredSize.Int64) {
		return err
	}
	damaged := &DamagedBlockError{Offset: failed.Block * contentcrypto.BlockDataSize, err: err}
	proofKey, proven := cache.Key("crypto", "damaged", part.ChannelID, part.MessageID, failed.Block), false
	if r.headers != nil && r.headers.Get(r.ctx, proofKey, &proven) == nil && proven {
		return damaged
	}
	ctx, cancel := context.WithTimeout(r.ctx, damageProofTime)
	defer cancel()
	cipher, cipherErr := r.partCipher(part.Salt.String)
	if cipherErr != nil {
		return err
	}
	if session, ok := r.session.(telegramstore.AccountSession); ok {
		ctx = telegramstore.WithAvoidedAccounts(ctx, session.Accounts())
	}
	session, openErr := r.openSession(ctx, r.userID)
	if openErr != nil {
		return err
	}
	defer session.Close()

	blocks := &blockReader{session: session, cipher: cipher, userID: r.userID, part: part}
	first := blocks.read(ctx, 0)
	again := first
	if failed.Block != 0 {
		again = blocks.read(ctx, failed.Block)
	}
	if same, ok := errors.AsType[*contentcrypto.BlockError](again); !ok || !same.Complete(part.StoredSize.Int64) {
		return err
	}
	if first != nil {
		last := (part.PlainSize.Int64 - 1) / contentcrypto.BlockDataSize
		if last == failed.Block || blocks.read(ctx, last) != nil {
			return err
		}
	}
	if r.headers != nil {
		_ = r.headers.Set(ctx, proofKey, true, damageProofAge)
	}
	return damaged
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
