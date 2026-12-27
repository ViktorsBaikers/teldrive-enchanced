package contentcrypto

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
)

func v1Plain(size int) []byte {
	plain := make([]byte, size)
	for i := range plain {
		plain[i] = byte(i*7 + i/251)
	}
	return plain
}

// The sums come from the cipher of Teldrive 1, with the same key, salt and nonce.
func TestContentOfTeldriveOneHasTheSameBytes(t *testing.T) {
	nonce := bytes.Repeat([]byte{0xff}, fileNonceSize)
	nonce[fileNonceSize-1] = 7
	for size, want := range map[int]string{
		1:                       "3668598e6a4f23bbb6b2b0d404312f43993c9dc0ce7287c8d046284edde4e725",
		blockDataSize - 1:       "83ca2ab7c74b856048251c8f05deeb6c392643f6bc89ceeed40687ec475e3cf8",
		blockDataSize:           "9fd43d5266032c11d94765dad2b925c750ef5b2258c597d18e27eb6d6fa66424",
		blockDataSize + 1:       "0dd34cadd6857a45b37f9034757d3d32a9fd6a28127d30162d56e28db029b5ca",
		3*blockDataSize + 0x309: "2acc633d791014346e494db6237620ba1c7e04f01a91c3f1509ca0b8d7135403",
	} {
		cipher, err := NewCipherWithRand("v1 key", "v1 salt", bytes.NewReader(nonce))
		if err != nil {
			t.Fatal(err)
		}
		encrypted, err := cipher.EncryptData(bytes.NewReader(v1Plain(size)))
		if err != nil {
			t.Fatal(err)
		}
		stored, err := io.ReadAll(encrypted)
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprintf("%x", sha256.Sum256(stored)); got != want {
			t.Errorf("%d bytes: sum %s, want %s", size, got, want)
		}
	}
}

func TestEachBlockHasItsPlaceAndNonce(t *testing.T) {
	const blocks = 4 << 30 / blockDataSize // of the largest document of Telegram
	starts := []nonce{{}, {0xff, 0xff}, {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, {7: 0xff, 8: 0xff}}
	full := nonce{}
	for i := range full {
		full[i] = 0xff
	}
	for _, start := range append(starts, full) {
		next := start // as the encrypter counts
		for block := range int64(blocks) {
			sought := start
			sought.add(uint64(block))
			if sought != next {
				t.Fatalf("nonce %x, block %d: a seek takes %x, the encrypter took %x", start, block, sought, next)
			}
			next.increment()
		}
	}
	for block := range int64(blocks) {
		for _, within := range []int64{0, 1, blockDataSize - 1} {
			offset, _, discard, number := calculateUnderlying(block*blockDataSize+within, 1)
			if offset != EncryptedSize(block*blockDataSize) || discard != within || number != block {
				t.Fatalf("block %d + %d: offset %d, discard %d, block %d", block, within, offset, discard, number)
			}
		}
	}
}

func TestBlockErrorNamesTheBlockAndWhatArrived(t *testing.T) {
	cipher, err := NewCipher("password", "salt")
	if err != nil {
		t.Fatal(err)
	}
	encryptedReader, err := cipher.EncryptData(bytes.NewReader(v1Plain(3*blockDataSize + 1000)))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := io.ReadAll(encryptedReader)
	if err != nil {
		t.Fatal(err)
	}
	size := int64(len(stored))
	for name, tc := range map[string]struct {
		change   func([]byte) []byte
		offset   int64
		block    int64
		complete bool
	}{
		"read from the start":  {func(b []byte) []byte { b[EncryptedSize(2*blockDataSize)+9] ^= 1; return b }, 0, 2, true},
		"sought":               {func(b []byte) []byte { b[EncryptedSize(2*blockDataSize)+9] ^= 1; return b }, 2*blockDataSize + 5, 2, true},
		"read on after a seek": {func(b []byte) []byte { b[EncryptedSize(2*blockDataSize)+9] ^= 1; return b }, blockDataSize + 5, 2, true},
		"last, short block":    {func(b []byte) []byte { b[size-1] ^= 1; return b }, 3 * blockDataSize, 3, true},
		"cut last block":       {func(b []byte) []byte { return b[:size-1] }, 3 * blockDataSize, 3, false},
		"cut block":            {func(b []byte) []byte { return b[:size-2000] }, 0, 2, false},
	} {
		t.Run(name, func(t *testing.T) {
			changed := tc.change(slices.Clone(stored))
			open := func(_ context.Context, offset, limit int64) (io.ReadCloser, error) {
				end := int64(len(changed))
				if limit >= 0 {
					end = min(end, offset+limit)
				}
				return io.NopCloser(bytes.NewReader(changed[offset:end])), nil
			}
			plain, err := cipher.DecryptDataSeek(t.Context(), open, tc.offset, -1)
			if err == nil {
				_, err = io.Copy(io.Discard, plain)
			}
			block, ok := errors.AsType[*BlockError](err)
			if !ok || !errors.Is(err, ErrorAuthentication) || block.Block != tc.block || block.Complete(size) != tc.complete {
				t.Fatalf("error = %#v, want block %d, complete %t", err, tc.block, tc.complete)
			}
		})
	}
}
