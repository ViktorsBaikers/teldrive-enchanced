package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/divyam234/gimg/process"
	"github.com/gen2brain/vpx/webp"
	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/images"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

func TestResizeDimensions(t *testing.T) {
	for _, params := range []gen.DownloadFileParams{
		{}, {Q: gen.NewOptInt32(80)}, {W: gen.NewOptInt32(0)}, {H: gen.NewOptInt32(2049)},
		{W: gen.NewOptInt32(20), Q: gen.NewOptInt32(101)},
		{W: gen.NewOptInt32(20), Range: gen.NewOptString("bytes=0-")},
		{W: gen.NewOptInt32(20), Download: gen.NewOptFileContentRequestOptionsDownload("1")},
	} {
		if _, _, _, err := resizeDimensions(params); err == nil {
			t.Fatalf("accepted %+v", params)
		}
	}
	width, height, quality, err := resizeDimensions(gen.DownloadFileParams{W: gen.NewOptInt32(400)})
	if err != nil || width != 400 || height != 2048 || quality != 85 {
		t.Fatalf("%d %d %d %v", width, height, quality, err)
	}
}

func TestResizeImageHeadersValidationAndOriginal(t *testing.T) {
	var input bytes.Buffer
	if err := png.Encode(&input, image.NewRGBA(image.Rect(0, 0, 80, 40))); err != nil {
		t.Fatal(err)
	}
	file, parts := streamTestFile(int64(input.Len()))
	file.Name = "photo.png"
	file.Generation = 1
	storage := &streamTestStorage{data: input.Bytes()}
	service, err := images.New(t.TempDir(), 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	handler := &RawHandler{handler: &Handler{Images: service, Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil)}}
	id := uuid.UUID(file.ID.Bytes)
	params := gen.DownloadFileParams{W: gen.NewOptInt32(40)}
	resized := httptest.NewRecorder()
	if err := handler.resizeImage(context.Background(), resized, id, file, params); err != nil {
		t.Fatal(err)
	}
	config, err := webp.DecodeConfig(bytes.NewReader(resized.Body.Bytes()))
	if err != nil || config.Width != 40 || config.Height != 20 {
		t.Fatalf("config=%+v err=%v", config, err)
	}
	if resized.Header().Get("Content-Type") != "image/webp" || resized.Header().Get("Accept-Ranges") != "none" || resized.Header().Get("Cache-Control") != "private, no-cache" {
		t.Fatalf("headers=%v", resized.Header())
	}
	params.IfNoneMatch = gen.NewOptETag(gen.ETag(resized.Header().Get("ETag")))
	notModified := httptest.NewRecorder()
	if err := handler.resizeImage(context.Background(), notModified, id, file, params); err != nil || notModified.Code != 304 || notModified.Body.Len() != 0 {
		t.Fatalf("304: %d %v", notModified.Code, err)
	}
	params.Q = gen.NewOptInt32(60)
	differentQuality := httptest.NewRecorder()
	if err := handler.resizeImage(context.Background(), differentQuality, id, file, params); err != nil || differentQuality.Code != 200 || differentQuality.Header().Get("ETag") == resized.Header().Get("ETag") {
		t.Fatalf("quality: %d %v", differentQuality.Code, err)
	}
	file.Generation++
	changed := httptest.NewRecorder()
	if err := handler.resizeImage(context.Background(), changed, id, file, params); err != nil || changed.Code != 200 {
		t.Fatalf("changed: %d %v", changed.Code, err)
	}
	original := httptest.NewRecorder()
	if err := handler.streamFile(context.Background(), original, file.UserID, id, file, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false); err != nil || !bytes.Equal(original.Body.Bytes(), input.Bytes()) {
		t.Fatalf("original altered: %v", err)
	}
	file.Size.Int64 = images.MaxInputBytes + 1
	err = handler.resizeImage(context.Background(), httptest.NewRecorder(), id, file, params)
	var p *Problem
	if !errors.As(err, &p) || p.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized: %v", err)
	}
}

func TestResizeImageLeavesPicturesOfTheOldDecoder(t *testing.T) {
	encode := func(c color.Color) []byte {
		img := image.NewRGBA(image.Rect(0, 0, 80, 40))
		draw.Draw(img, img.Bounds(), image.NewUniform(c), image.Point{}, draw.Src)
		var out bytes.Buffer
		if err := png.Encode(&out, img); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}
	white, black := encode(color.White), encode(color.Black)
	file, parts := streamTestFile(int64(len(white)))
	service, err := images.New(t.TempDir(), 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	downloader := transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{data: white}, nil)
	handler := &RawHandler{handler: &Handler{Images: service, Downloader: downloader}}
	id := uuid.UUID(file.ID.Bytes)
	version, err := downloader.ContentVersion(t.Context(), file)
	if err != nil {
		t.Fatal(err)
	}
	// The decoder of version 1 made some photographs black. Both copies are named as it named them.
	old := process.Source{Key: fmt.Sprintf("%d/%s", file.UserID, id), Version: version, Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(black)), nil
	}}
	if err := service.Transform(t.Context(), io.Discard, old, 40, 40, 85); err != nil {
		t.Fatal(err)
	}
	etag := fmt.Sprintf(`"%x"`, sha256.Sum256(fmt.Appendf(nil, "webp-v1/%d/%s/%s/%d/%d/%d", file.UserID, id, version, 40, 40, 85)))
	response := httptest.NewRecorder()
	if err := handler.resizeImage(t.Context(), response, id, file, gen.DownloadFileParams{
		W: gen.NewOptInt32(40), H: gen.NewOptInt32(40), IfNoneMatch: gen.NewOptETag(gen.ETag(etag)),
	}); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || response.Header().Get("ETag") == etag {
		t.Errorf("status %d with ETag %s; the browser keeps its old picture", response.Code, response.Header().Get("ETag"))
	}
	response = httptest.NewRecorder()
	if err := handler.resizeImage(t.Context(), response, id, file, gen.DownloadFileParams{W: gen.NewOptInt32(40), H: gen.NewOptInt32(40)}); err != nil {
		t.Fatal(err)
	}
	img, err := webp.Decode(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if r, _, _, _ := img.At(5, 5).RGBA(); r>>8 < 128 {
		t.Errorf("red is %d; the disk cache gave the old picture", r>>8)
	}
}

func TestImageBusySendsRetryAfter(t *testing.T) {
	service, err := images.New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	const slots = 32
	opened, release, done := make(chan struct{}, slots), make(chan struct{}), make(chan struct{}, slots)
	blocked := process.Source{Open: func(context.Context) (io.ReadCloser, error) {
		opened <- struct{}{}
		<-release
		return nil, io.EOF
	}}
	for range slots {
		go func() {
			_ = service.Transform(context.Background(), io.Discard, blocked, 1, 1, 85)
			done <- struct{}{}
		}()
	}
	for range slots {
		<-opened
	}
	defer func() {
		close(release)
		for range slots {
			<-done
		}
	}()
	file, parts := streamTestFile(1)
	handler := &RawHandler{handler: &Handler{Images: service, Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{data: []byte{0}}, nil)}}
	response := httptest.NewRecorder()
	err = handler.resizeImage(context.Background(), response, uuid.UUID(file.ID.Bytes), file, gen.DownloadFileParams{W: gen.NewOptInt32(40)})
	ErrorHandler(context.Background(), response, httptest.NewRequest(http.MethodGet, "/", nil), err)
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "1" {
		t.Fatalf("status %d Retry-After %q err %v; want 429 with Retry-After 1", response.Code, response.Header().Get("Retry-After"), err)
	}
}

func TestResizeImageMapsUpstreamCancel(t *testing.T) {
	service, err := images.New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	file, parts := streamTestFile(1)
	for name, storage := range map[string]telegramstore.Storage{
		"open":       &failingSessionStorage{err: context.Canceled},
		"first read": &failingReadStorage{err: context.Canceled},
	} {
		handler := &RawHandler{handler: &Handler{Images: service, Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil)}}
		response := httptest.NewRecorder()
		err = handler.resizeImage(context.Background(), response, uuid.UUID(file.ID.Bytes), file, gen.DownloadFileParams{W: gen.NewOptInt32(40)})
		ErrorHandler(context.Background(), response, httptest.NewRequest(http.MethodGet, "/", nil), err)
		if response.Code != http.StatusBadGateway {
			t.Errorf("%s: status %d, body %q; want 502", name, response.Code, response.Body)
		}
	}
}

func TestResizeImageMapsAReadErrorForEveryWaitingRequest(t *testing.T) {
	file, parts := streamTestFile(1)
	synctest.Test(t, func(t *testing.T) {
		service, err := images.New(t.TempDir(), 1<<20, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		defer service.Close()
		opened := 0
		storage := &failingReadStorage{err: errors.New("engine was closed"), before: func() { opened++; time.Sleep(time.Second) }}
		handler := &RawHandler{handler: &Handler{Images: service, Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil)}}
		statuses := make([]int, 3)
		for i := range statuses {
			go func() {
				response := httptest.NewRecorder()
				err := handler.resizeImage(t.Context(), response, uuid.UUID(file.ID.Bytes), file, gen.DownloadFileParams{W: gen.NewOptInt32(40)})
				ErrorHandler(t.Context(), response, httptest.NewRequest(http.MethodGet, "/", nil), err)
				statuses[i] = response.Code
			}()
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if want := []int{502, 502, 502}; !slices.Equal(statuses, want) || opened != 1 {
			t.Fatalf("statuses = %v after %d reads, want %v after one", statuses, opened, want)
		}
	})
}

type failingReadStorage struct {
	streamTestStorage
	err    error
	before func()
}

func (s *failingReadStorage) OpenRange(context.Context, telegramstore.RangeRequest) (io.ReadCloser, error) {
	if s.before != nil {
		s.before()
	}
	return io.NopCloser(failingReader{s.err}), nil
}
