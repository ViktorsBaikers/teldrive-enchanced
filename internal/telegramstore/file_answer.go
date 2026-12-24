package telegramstore

import (
	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// fileAnswer is a tg.UploadFileBox that keeps the bytes of a file in the buffer they came in.
// gotd copies them out of it and does not use it again.
type fileAnswer tg.UploadFileBox

func (a *fileAnswer) Decode(b *bin.Buffer) error {
	head := bin.Buffer{Buf: b.Buf}
	if head.ConsumeID(tg.UploadFileTypeID) == nil {
		kind, err := tg.DecodeStorageFileType(&head)
		if err != nil {
			return err
		}
		mtime, err := head.Int()
		if err != nil {
			return err
		}
		// 254 and three bytes of length: a string of more than 253 bytes.
		if raw := head.Buf; len(raw) >= 4 && raw[0] == 254 {
			end := 4 + int(raw[1]) + int(raw[2])<<8 + int(raw[3])<<16
			if padded := (end + 3) &^ 3; padded <= len(raw) {
				a.File = &tg.UploadFile{Type: kind, Mtime: mtime, Bytes: raw[4:end:end]}
				b.Buf = raw[padded:]
				return nil
			}
		}
	}
	return (*tg.UploadFileBox)(a).Decode(b)
}
