package images

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"

	gimg "github.com/divyam234/gimg"
	"github.com/divyam234/gimg/process"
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
	p, err := process.New(process.Config{
		Concurrency: 1, Workers: 2, MaxInputBytes: MaxInputBytes,
		MaxSourcePixels: maxSourcePixels, MaxOutputPixels: MaxDimension * MaxDimension,
	})
	if err == nil {
		_, err = p.Transform(context.Background(), os.Stdout, os.Stdin, process.Options{
			Width: values[0], Height: values[1], Mode: process.Fit, Filter: gimg.Lanczos3,
			Encode: process.EncodeOptions{Format: process.WebP, Quality: values[2], WebPMethod: 4},
		})
	}
	if err != nil {
		fmt.Fprint(os.Stderr, err)
		os.Exit(decoderRefused)
	}
	os.Exit(0)
}

// decode returns after the end of the process, which ctx ends at once. The key of source ends with the ID of the file.
func (s *Service) decode(ctx context.Context, source process.Source, width, height, quality int) (picture []byte, size image.Config, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	cmd := exec.CommandContext(ctx, s.program, decoderArgument, strconv.Itoa(width), strconv.Itoa(height), strconv.Itoa(quality))
	cmd.Env = []string{} // nil would hand over the keys of the server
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
	reader, sourceErr := source.Open(ctx)
	if sourceErr == nil {
		_, err = io.Copy(stdin, reader)
		sourceErr = reader.Close()
	}
	if sourceErr != nil {
		cancel(sourceErr) // the decoder must not take a part for the whole
	}
	_ = stdin.Close()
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
