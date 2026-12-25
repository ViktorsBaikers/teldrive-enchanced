package images

import (
	"bytes"
	"context"
	"encoding/binary"
	"image"
	"io"
	"runtime"
	"slices"
	"testing"

	"github.com/divyam234/gimg/process"
	"github.com/gen2brain/vpx/webp"
)

// allocated is what one thumbnail of the file takes from the heap, garbage included.
func allocated(t *testing.T, input []byte) (grey uint32, mib uint64, err error) {
	t.Helper()
	s, err := New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	source := process.Source{Key: "hostile", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(input)), nil
	}}
	var output bytes.Buffer
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err = s.Transform(t.Context(), &output, source, 32, 32, 85)
	runtime.ReadMemStats(&after)
	if err == nil {
		img, decodeErr := webp.Decode(&output, webp.Options{ToRGBA: true})
		if decodeErr != nil {
			t.Fatal(decodeErr)
		}
		grey, _, _, _ = img.At(4, 4).RGBA()
	}
	return grey >> 8, (after.TotalAlloc - before.TotalAlloc) >> 20, err
}

// The canvas of a WebP file and the frame inside it name a size each.
func TestWebPFrameIsBoundedLikeItsCanvas(t *testing.T) {
	chunk := func(kind string, body ...[]byte) []byte {
		data := slices.Concat(body...)
		data = slices.Concat([]byte(kind), binary.LittleEndian.AppendUint32(nil, uint32(len(data))), data)
		return append(data, make([]byte, len(data)&1)...)
	}
	file := func(flags byte, frame ...[]byte) []byte {
		return chunk("RIFF", []byte("WEBP"), chunk("VP8X", []byte{flags, 0, 0, 0, 99, 0, 0, 99, 0, 0}), slices.Concat(frame...))
	}
	const side = 5000
	// Five codes of one symbol each, which draw a picture of any size.
	lossless := func(side uint32) []byte {
		return chunk("VP8L", []byte{0x2f}, binary.LittleEndian.AppendUint32(nil, (side-1)|(side-1)<<14), []byte{0x88, 0x88, 8})
	}
	var encoded bytes.Buffer
	if err := webp.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 100, 100))); err != nil {
		t.Fatal(err)
	}
	lossy := encoded.Bytes()[bytes.Index(encoded.Bytes(), []byte("VP8 ")):]
	binary.LittleEndian.PutUint16(lossy[14:], side)
	binary.LittleEndian.PutUint16(lossy[16:], side)
	for _, tc := range []struct {
		name  string
		file  []byte
		shown bool
	}{
		{"ordinary", file(0, lossless(100)), true},
		{"lossy", file(0, lossy), false},
		{"lossless", file(0, lossless(side)), false},
		{"animation", file(2, chunk("ANMF", []byte{0, 0, 0, 0, 0, 0, 99, 0, 0, 99, 0, 0, 0, 0, 0, 0}, lossless(side))), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mib, err := allocated(t, tc.file)
			t.Logf("%d bytes: %d MiB, %v", len(tc.file), mib, err)
			if tc.shown != (err == nil) {
				t.Errorf("err %v; want a picture: %t", err, tc.shown)
			}
			if mib > 16 {
				t.Errorf("took %d MiB", mib)
			}
		})
	}
}
