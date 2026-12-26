//go:build !race

// The race detector needs more memory than the decoder may take.
package images

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/divyam234/gimg/process"
	"github.com/gen2brain/h265/hevc"
)

func be16(v int) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }
func be32(v int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }

func box(kind string, content ...[]byte) []byte {
	body := slices.Concat(content...)
	return slices.Concat(be32(8+len(body)), []byte(kind), body)
}

func fullBox(kind string, content ...[]byte) []byte {
	return box(kind, make([]byte, 4), slices.Concat(content...))
}

func unit(nal hevc.NALUnit) []byte {
	data := hevc.MarshalNAL(nal)
	return slices.Concat(be32(len(data)), data)
}

func codedPicture(t *testing.T, w, h int) (params []hevc.NALUnit, slice hevc.NALUnit) {
	t.Helper()
	encoder, err := hevc.NewEncoder(hevc.EncoderOptions{Width: w, Height: h})
	if err != nil {
		t.Fatal(err)
	}
	units, err := encoder.Encode(hevc.Frame{Y: make([]byte, w*h), Cb: make([]byte, w*h/4), Cr: make([]byte, w*h/4), StrideY: w, StrideC: w / 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, nal := range units {
		if nal.Type.IsVCL() {
			slice = nal
		} else {
			params = append(params, nal)
		}
	}
	return params, slice
}

func decoderConfig(units []hevc.NALUnit) []byte {
	config := append([]byte{1}, make([]byte, 15)...)
	config = append(config, 0xfd, 0xf8, 0xf8, 0, 0, 3, byte(len(units)))
	for _, nal := range units {
		data := hevc.MarshalNAL(nal)
		config = slices.Concat(config, []byte{byte(nal.Type)}, be16(1), be16(len(data)), data)
	}
	return box("hvcC", config)
}

type heicItem struct {
	kind         string
	config, data []byte
}

// heicFile shows its first item; the others are the tiles of it.
func heicFile(w, h int, items ...heicItem) []byte {
	ftyp := box("ftyp", []byte("heic\x00\x00\x00\x00heic"))
	var infe, props, owners, tiles, data []byte
	for i, item := range items {
		id := be16(i + 1)
		infe = append(infe, box("infe", []byte{2, 0, 0, 0}, id, []byte{0, 0}, []byte(item.kind), []byte{0})...)
		props = slices.Concat(props, item.config, fullBox("ispe", be32(w), be32(h)))
		if item.config == nil {
			props = append(props, box("free")...)
		}
		owners = slices.Concat(owners, id, []byte{2, byte(2*i + 1), byte(2*i + 2)})
		if i > 0 {
			tiles = append(tiles, id...)
		}
		data = append(data, item.data...)
	}
	meta := func(start int) []byte {
		var places []byte
		for i, item := range items {
			places = slices.Concat(places, be16(i+1), be16(0), be16(1), be32(start), be32(len(item.data)))
			start += len(item.data)
		}
		return fullBox("meta",
			fullBox("pitm", be16(1)), fullBox("iinf", be16(len(items)), infe),
			fullBox("iloc", []byte{0x44, 0}, be16(len(items)), places),
			fullBox("iref", box("dimg", be16(1), be16(len(items)-1), tiles)),
			box("iprp", box("ipco", props), fullBox("ipma", be32(len(items)), owners)))
	}
	return slices.Concat(ftyp, meta(len(ftyp)+len(meta(0))+8), box("mdat", data))
}

func bitString(data []byte) string {
	var bits strings.Builder
	for _, b := range data {
		fmt.Fprintf(&bits, "%08b", b)
	}
	return bits.String()
}

func fromBits(bits string) (data []byte) {
	bits += strings.Repeat("0", -len(bits)&7)
	for ; bits != ""; bits = bits[8:] {
		var b byte
		_, _ = fmt.Sscanf(bits[:8], "%b", &b)
		data = append(data, b)
	}
	return data
}

// namingPictures is the slice at the place poc that keeps all pictures of have in the decoder.
func namingPictures(slice hevc.NALUnit, poc int, have []int) hevc.NALUnit {
	number := func(v int) string {
		bits := fmt.Sprintf("%b", v+1)
		return strings.Repeat("0", len(bits)-1) + bits
	}
	var before, after []int
	for _, other := range slices.Sorted(slices.Values(have)) {
		if other < poc {
			before = slices.Insert(before, 0, other)
		} else {
			after = append(after, other)
		}
	}
	bits := fmt.Sprintf("11011%08b0", poc) + number(len(before)) + number(len(after))
	last := poc
	for _, other := range before {
		bits += number(last-other-1) + "0"
		last = other
	}
	last = poc
	for _, other := range after {
		bits += number(other-last-1) + "0"
		last = other
	}
	const header = 2 // bytes, with a one and zeros at the end
	old := strings.TrimRight(bitString(slice.RBSP[:header]), "0")
	bits += old[6:len(old)-1] + "1"
	return hevc.NALUnit{Type: hevc.NALTrailR, TemporalID: slice.TemporalID, RBSP: append(fromBits(bits), slice.RBSP[header:]...)}
}

// heicWithHiddenPictures is a grid of two tiles, each with 33 pictures of 24 megapixels in the configuration of its decoder.
func heicWithHiddenPictures(t *testing.T) []byte {
	const w, h = 4096, 5824
	params, slice := codedPicture(t, w, h)
	units, have := append(params, slice), []int{0}
	for i := range 32 {
		poc := 40 - i/2
		if i%2 == 1 {
			poc = 1 + i/2
		}
		units, have = append(units, namingPictures(slice, poc, have)), append(have, poc)
	}
	tile := heicItem{kind: "hvc1", config: decoderConfig(units), data: unit(slice)}
	grid := slices.Concat([]byte{0, 0, 1, 0}, be16(w), be16(h+34))
	return heicFile(w, h+34, heicItem{kind: "grid", data: grid}, tile, tile)
}

func heicWithManyPictures(t *testing.T) []byte {
	params, slice := codedPicture(t, 4096, 4096)
	return heicFile(4096, 4096, heicItem{kind: "hvc1", config: decoderConfig(params), data: bytes.Repeat(unit(slice), 100)})
}

// webpWithLargeFrame names a canvas of 100x100 and a frame of the largest size, in 56 bytes.
func webpWithLargeFrame() []byte {
	chunk := func(kind string, body ...[]byte) []byte {
		data := slices.Concat(body...)
		data = slices.Concat([]byte(kind), binary.LittleEndian.AppendUint32(nil, uint32(len(data))), data)
		return append(data, make([]byte, len(data)&1)...)
	}
	const side = 1 << 14
	// Five codes of one symbol each draw a picture of any size.
	frame := chunk("VP8L", []byte{0x2f}, binary.LittleEndian.AppendUint32(nil, (side-1)|(side-1)<<14), []byte{0x88, 0x88, 8})
	return chunk("RIFF", []byte("WEBP"), chunk("VP8X", []byte{0, 0, 0, 0, 99, 0, 0, 99, 0, 0}), frame)
}

// jpegWithManyScans says nothing in each of its scans, but the decoder looks at all 24 megapixels again.
func jpegWithManyScans() []byte {
	head := "\xff\xd8\xff\xdb\x00\x43\x00" + strings.Repeat("\x08", 64) +
		"\xff\xc2\x00\x0b\x08\x13\x20\x13\x20\x01\x01\x11\x00" +
		"\xff\xc4\x00\x14\x00\x01" + strings.Repeat("\x00", 15) + "\x00" +
		"\xff\xc4\x00\x14\x10\x01" + strings.Repeat("\x00", 15) + "\xe0"
	scan := "\xff\xda\x00\x08\x01\x01\x00\x01\x3f\x00" + strings.Repeat("\x00", 24)
	return []byte(head + strings.Repeat(scan, 200_000) + "\xff\xd9")
}

func TestHostilePicturesCannotTakeTheServer(t *testing.T) {
	s, err := New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.patience = time.Minute // on a slow machine too, the memory ends the decoder
	for _, tc := range []struct {
		name  string
		file  []byte
		limit time.Duration
		want  string
	}{
		{"HEIC with pictures in the configuration", heicWithHiddenPictures(t), time.Minute, "exit status 2"},
		{"HEIC with many pictures in an item", heicWithManyPictures(t), time.Minute, "exit status 2"},
		{"WebP with a large frame", webpWithLargeFrame(), time.Minute, "exit status 2"},
		{"JPEG with many scans", jpegWithManyScans(), time.Second, "deadline exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), tc.limit)
			defer cancel()
			begin := time.Now()
			err := s.Transform(ctx, io.Discard, process.Source{Key: tc.name, Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(tc.file)), nil
			}}, 32, 32, 85)
			if err == nil || !strings.Contains(err.Error(), tc.want) || time.Since(begin) > tc.limit+5*time.Second {
				t.Errorf("Transform() = %v after %v, want %q", err, time.Since(begin), tc.want)
			}
			waitForDecoders(s)
			var children syscall.Rusage // the largest until now
			if err := syscall.Getrusage(syscall.RUSAGE_CHILDREN, &children); err != nil {
				t.Fatal(err)
			}
			t.Logf("%d KiB: %v after %v, at most %d MiB", len(tc.file)>>10, err, time.Since(begin).Round(time.Millisecond), children.Maxrss>>10)
			if children.Maxrss > (decoderMemory+100<<20)>>10 {
				t.Errorf("a decoder took %d MiB", children.Maxrss>>10)
			}
		})
	}
}

func TestAPanicOfTheSourceIsAnError(t *testing.T) {
	log := logged(t)
	s, err := New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Transform(t.Context(), io.Discard, process.Source{Open: func(context.Context) (io.ReadCloser, error) { panic("broken") }}, 40, 40, 85)
	if err == nil || !strings.Contains(err.Error(), "broken") || !strings.Contains(log.String(), "images.decoder_failed") {
		t.Fatalf("Transform() = %v, log:\n%s", err, log)
	}
	if pid, err := syscall.Wait4(-1, nil, syscall.WNOHANG, nil); err != syscall.ECHILD {
		t.Fatalf("the decoder is still there: %d, %v", pid, err)
	}
}
