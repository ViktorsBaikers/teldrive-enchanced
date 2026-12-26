package images

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	gimg "github.com/divyam234/gimg"
	"github.com/divyam234/gimg/process"
	"github.com/gen2brain/jpegn"
	"github.com/gen2brain/vpx/webp"
)

// A picture is decoded in a process of its own: a file can be built to make a decoder take any
// memory, run for minutes or crash, and nothing but the end of its process stops it.
const (
	decoderArgument = "__decode-image"
	decoderMemory   = 1 << 30
	decoderTime     = time.Minute // for a decoder that outlives the server; a request ends earlier
	decoderRefused  = 3           // exit status: the message is about the picture
	maxOutputBytes  = 4*MaxDimension*MaxDimension + 1<<10
	maxMessageBytes = 4 << 10
	maxSourcePixels = 25_000_000
)

// The decoder begins here, before the packages of the server are set up, in every program that has
// this package, tests too.
func init() {
	if len(os.Args) == 5 && os.Args[1] == decoderArgument {
		runDecoder(os.Args[2:])
	}
}

func runDecoder(args []string) {
	time.AfterFunc(decoderTime, func() { panic("the decoder ran too long") })
	signal.Ignore(os.Interrupt, syscall.SIGTERM) // a stop of the service reaches it too; the server ends it
	limitMemory()
	var values [3]int
	for i := range values {
		values[i], _ = strconv.Atoi(args[i])
	}
	input := bufio.NewReader(os.Stdin)
	if start, _ := input.Peek(2); string(start) == "\xff\xd8" {
		endDecoder(previewJPEG(os.Stdout, input, values[0], values[1], values[2]))
	}
	p, err := process.New(process.Config{
		Concurrency: 1, Workers: 2, MaxInputBytes: MaxInputBytes,
		MaxSourcePixels: maxSourcePixels, MaxOutputPixels: MaxDimension * MaxDimension,
	})
	if err == nil {
		_, err = p.Transform(context.Background(), os.Stdout, input, process.Options{
			Width: values[0], Height: values[1], Mode: process.Fit, Filter: gimg.Lanczos3,
			Encode: process.EncodeOptions{Format: process.WebP, Quality: values[2], WebPMethod: 4},
		})
	}
	endDecoder(err)
}

func endDecoder(err error) {
	if err != nil {
		fmt.Fprint(os.Stderr, err)
		os.Exit(decoderRefused)
	}
	os.Exit(0)
}

// previewJPEG decodes at a half, a quarter or an eighth of the size, which saves a third of the time.
// It keeps at least twice the pixels of the preview: JPEGShrink of gimg goes down to the preview itself,
// and photos lose a tenth of their sharpness.
func previewJPEG(w io.Writer, r io.Reader, width, height, quality int) error {
	data, err := io.ReadAll(io.LimitReader(r, MaxInputBytes+1))
	if err != nil {
		return err
	}
	if len(data) > MaxInputBytes {
		return errors.New("the picture has too many bytes")
	}
	data = reverseEXIF(data)
	source, err := jpegn.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return err
	}
	if source.Width < 1 || source.Height < 1 || int64(source.Width)*int64(source.Height) > maxSourcePixels {
		return errors.New("the picture has too many pixels")
	}
	size := fit(source.Width, source.Height, width, height)
	// Only the decoder knows whether the camera was held upright, so there must be enough for both.
	turned := fit(source.Height, source.Width, width, height)
	part := 8
	for part > 1 && (source.Width/part < 2*max(size.X, turned.Y) || source.Height/part < 2*max(size.Y, turned.X)) {
		part /= 2
	}
	decoded, err := jpegn.Decode(bytes.NewReader(data), &jpegn.Options{ToRGBA: true, AutoRotate: true, ScaleDenom: part})
	if err != nil {
		return err
	}
	preview, ok := decoded.(*image.RGBA)
	if !ok {
		return fmt.Errorf("unexpected picture %T", decoded)
	}
	if (preview.Rect.Dx() > preview.Rect.Dy()) != (source.Width > source.Height) {
		size = turned
	}
	if preview.Rect.Size() != size {
		preview = image.NewRGBA(image.Rectangle{Max: size})
		if err := gimg.New(2).Resize(preview, decoded.(*image.RGBA), gimg.Lanczos3); err != nil {
			return err
		}
	}
	return webp.Encode(w, preview, webp.EncodeOptions{Quality: quality, Method: 4, Threads: 2})
}

// reverseEXIF puts the EXIF blocks of a JPEG in front, the last one first: of several directions
// the first counts, but jpegn takes the last.
func reverseEXIF(data []byte) []byte {
	var blocks, rest [][]byte
	at := 2
	for at+4 <= len(data) && data[at] == 0xff && data[at+1] >= 0xc0 && data[at+1] < 0xff && data[at+1] != 0xda {
		end := at + 2 + int(binary.BigEndian.Uint16(data[at+2:]))
		if end < at+4 || end > len(data) {
			break
		}
		if segment := data[at:end]; segment[1] == 0xe1 && bytes.HasPrefix(segment[4:], []byte("Exif\x00\x00")) {
			blocks = append(blocks, segment)
		} else {
			rest = append(rest, segment)
		}
		at = end
	}
	if len(blocks) < 2 {
		return data
	}
	slices.Reverse(blocks)
	return slices.Concat(data[:2], slices.Concat(blocks...), slices.Concat(rest...), data[at:])
}

// fit gives the size of a preview within width and height, never larger than the picture.
func fit(w, h, width, height int) image.Point {
	n, d := width, w
	if height*w < width*h {
		n, d = height, h
	}
	if n >= d {
		return image.Pt(w, h)
	}
	return image.Pt(max(1, (2*w*n+d)/(2*d)), max(1, (2*h*n+d)/(2*d)))
}

// decode returns after the end of the process, which ctx ends at once. The key of source ends with the ID of the file.
func (s *Service) decode(ctx context.Context, source process.Source, width, height, quality int) (picture []byte, size image.Config, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	cmd := exec.CommandContext(ctx, s.program, decoderArgument, strconv.Itoa(width), strconv.Itoa(height), strconv.Itoa(quality))
	cmd.Env = []string{"GOMAXPROCS=2"} // nothing else: the environment of the server has its keys
	cmd.WaitDelay = time.Second        // a process left behind may hold the output open
	cmd.SysProcAttr = decoderAttributes()
	output, messages := &limitedBuffer{left: maxOutputBytes}, &limitedBuffer{left: maxMessageBytes}
	cmd.Stdout, cmd.Stderr = output, messages
	stdin, err := cmd.StdinPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, size, context.Cause(ctx)
		}
		if !s.refused.Swap(true) {
			slog.ErrorContext(ctx, "images.decoder_not_started", "error", err, "consequence", "no new previews of pictures; everything else goes on")
		}
		return nil, size, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	s.refused.Store(false)
	defer func() {
		if cmd.ProcessState == nil { // a panic of the source
			cancel(nil)
			_ = cmd.Wait()
		}
	}()
	reader, sourceErr := source.Open(ctx)
	if sourceErr == nil {
		_, err = io.Copy(stdin, reader)
		sourceErr = reader.Close()
	}
	if sourceErr != nil {
		cancel(sourceErr) // the decoder must not take a part for the whole
	}
	_ = stdin.Close()
	defer time.AfterFunc(s.patience, func() { cancel(context.DeadlineExceeded) }).Stop()
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return nil, size, context.Cause(ctx)
	}
	if exit, ok := errors.AsType[*exec.ExitError](waitErr); ok && exit.ExitCode() == decoderRefused {
		return nil, size, errors.New(string(messages.data))
	}
	if err = errors.Join(waitErr, err); err == nil {
		size, err = webp.DecodeConfig(bytes.NewReader(output.data))
		if err == nil && (output.left < 0 || size.Width > width || size.Height > height) {
			err = errors.New("the preview is too large")
		}
	}
	if err != nil {
		slog.WarnContext(ctx, "images.decoder_failed", "file_id", path.Base(source.Key), "error", err, "output", strings.ToValidUTF8(string(messages.data), ""))
		return nil, size, fmt.Errorf("image decoder failed: %w", err)
	}
	return output.data, size, nil
}

// limitedBuffer keeps the beginning. With left below zero it has dropped the rest.
type limitedBuffer struct {
	data []byte
	left int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.data = append(b.data, p[:max(0, min(len(p), b.left))]...)
	b.left -= len(p)
	return len(p), nil
}
