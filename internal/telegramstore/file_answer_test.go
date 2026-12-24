package telegramstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgtest"
	"github.com/gotd/td/tgtest/cluster"
	"golang.org/x/sync/errgroup"
)

// answerFile gives output the answer as a connection does.
func answerFile(output bin.Decoder, file *tg.UploadFile) {
	file.Type = &tg.StorageFileMp4{}
	var answer bin.Buffer
	if err := errors.Join((&tg.UploadFileBox{File: file}).Encode(&answer), output.Decode(&answer)); err != nil {
		panic(err)
	}
}

func TestFileAnswerIsWhatGotdDecodes(t *testing.T) {
	answers := map[string]tg.UploadFileClass{
		"redirect": &tg.UploadFileCDNRedirect{DCID: 4, FileToken: []byte("token"), EncryptionKey: []byte("key"), EncryptionIv: []byte("iv")},
	}
	for _, size := range []int{0, 1, 253, 254, 255, 256, 257, 4096, 1 << 20} {
		content := make([]byte, size)
		for i := range content {
			content[i] = byte(i * 7)
		}
		answers[fmt.Sprintf("file of %d bytes", size)] = &tg.UploadFile{Type: &tg.StorageFileMp4{}, Mtime: 7, Bytes: content}
	}
	for name, answer := range answers {
		t.Run(name, func(t *testing.T) {
			var encoded bin.Buffer
			if err := (&tg.UploadFileBox{File: answer}).Encode(&encoded); err != nil {
				t.Fatal(err)
			}
			whole := encoded.Buf
			for _, buf := range [][]byte{whole, append(bytes.Clone(whole), "next"...), whole[:len(whole)-1], whole[:len(whole)/2], whole[:9], whole[:3], nil} {
				var want tg.UploadFileBox
				var got fileAnswer
				wantBuf, gotBuf := bin.Buffer{Buf: bytes.Clone(buf)}, bin.Buffer{Buf: bytes.Clone(buf)}
				wantErr, err := want.Decode(&wantBuf), got.Decode(&gotBuf)
				if (err == nil) != (wantErr == nil) {
					t.Fatalf("%d of %d bytes: %v, gotd: %v", len(buf), len(whole), err, wantErr)
				}
				if err != nil {
					continue
				}
				if !reflect.DeepEqual(got.File, want.File) || !bytes.Equal(gotBuf.Buf, wantBuf.Buf) {
					t.Fatalf("%d of %d bytes: another answer than gotd", len(buf), len(whole))
				}
			}
		})
	}
}

func TestFileAnswerDoesNotCopyTheBytes(t *testing.T) {
	var encoded bin.Buffer
	if err := (&tg.UploadFileBox{File: &tg.UploadFile{Type: &tg.StorageFileMp4{}, Bytes: make([]byte, 1<<20)}}).Encode(&encoded); err != nil {
		t.Fatal(err)
	}
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			if err := new(fileAnswer).Decode(&bin.Buffer{Buf: encoded.Buf}); err != nil {
				b.Fatal(err)
			}
		}
	})
	if got := result.AllocedBytesPerOp(); got > 1024 {
		t.Fatalf("decoding a chunk allocates %d bytes", got)
	}
}

// A gotd that uses the buffer of an answer again would change the bytes of earlier answers.
func TestFileAnswersKeepTheirBytes(t *testing.T) {
	const size, count = 256 << 10, 64
	chunk := func(offset int64) []byte {
		return bytes.Repeat([]byte{byte(offset/size) + 1}, size)
	}
	dc := cluster.NewCluster(cluster.Options{})
	dc.Dispatch(2, "server").
		HandleFunc(tg.UsersGetUsersRequestTypeID, func(server *tgtest.Server, req *tgtest.Request) error {
			return server.SendVector(req, &tg.User{ID: 1, Self: true})
		}).
		HandleFunc(tg.UploadGetFileRequestTypeID, func(server *tgtest.Server, req *tgtest.Request) error {
			var request tg.UploadGetFileRequest
			if err := request.Decode(req.Buf); err != nil {
				return err
			}
			answer := &tg.UploadFileBox{File: &tg.UploadFile{Type: &tg.StorageFileMp4{}, Bytes: chunk(request.Offset)}}
			if request.Offset/size%8 == 7 {
				return server.SendGZIP(req, answer)
			}
			return server.SendResult(req, answer)
		})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	serving := make(chan error, 1)
	go func() { serving <- dc.Up(ctx) }()
	<-dc.Ready()
	client := telegram.NewClient(1, "hash", telegram.Options{
		NoUpdates: true, PublicKeys: dc.Keys(), Resolver: dc.Resolver(), DCList: dc.List(), SessionStorage: &session.StorageMemory{},
	})
	err := client.Run(ctx, func(ctx context.Context) error {
		connections, err := client.Pool(4)
		if err != nil {
			return err
		}
		pool := newCancelSafePool(connections, 4, newRedialPacer(nil))
		api, answers := tg.NewClient(pool), make([][]byte, count)
		requests, ctx := errgroup.WithContext(ctx)
		for i := range answers {
			requests.Go(func() error {
				file, err := api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Offset: int64(i) * size, Limit: size})
				if err == nil {
					answers[i] = file.(*tg.UploadFile).Bytes
				}
				return err
			})
		}
		if err := errors.Join(requests.Wait(), pool.Close()); err != nil {
			return err
		}
		for i, answer := range answers {
			if !bytes.Equal(answer, chunk(int64(i)*size)) {
				t.Errorf("answer %d has other bytes than were sent", i)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	<-serving
}
