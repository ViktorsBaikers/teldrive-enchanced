package catalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

func TestServiceRejectsInvalidInputsBeforeDatabaseAccess(t *testing.T) {
	t.Parallel()
	svc := NewService(nil, nil)
	ctx := context.Background()
	id := uuid.New()
	late := time.Date(9999, 12, 31, 23, 59, 59, 0, time.FixedZone("west", -5*3600))

	tests := []struct {
		name string
		call func() error
		want error
	}{
		{name: "create owner", call: func() error { _, err := svc.CreateFolder(ctx, CreateFolderInput{Name: "x"}); return err }, want: ErrInvalidOwner},
		{name: "create date", call: func() error {
			_, err := svc.CreateFolder(ctx, CreateFolderInput{UserID: 1, Name: "x", ModTime: late})
			return err
		}, want: dbtypes.ErrDate},
		{name: "update date", call: func() error {
			_, err := svc.Update(ctx, UpdateInput{UserID: 1, FileID: id, ModTime: &late})
			return err
		}, want: dbtypes.ErrDate},
		{name: "get owner", call: func() error { _, err := svc.Get(ctx, 0, id); return err }, want: ErrInvalidOwner},
		{name: "list owner", call: func() error { _, err := svc.List(ctx, ListInput{}); return err }, want: ErrInvalidOwner},
		{name: "list after an entry without a name", call: func() error { _, err := svc.List(ctx, ListInput{UserID: 1, AfterID: &id}); return err }, want: ErrInvalidParent},
		{name: "rename owner", call: func() error { _, err := svc.Rename(ctx, 0, id, nil, "x"); return err }, want: ErrInvalidOwner},
		{name: "move owner", call: func() error { _, err := svc.Move(ctx, 0, id, nil, nil); return err }, want: ErrInvalidOwner},
		{name: "trash owner", call: func() error { _, err := svc.Trash(ctx, 0, id); return err }, want: ErrInvalidOwner},
		{name: "restore owner", call: func() error { _, err := svc.Restore(ctx, 0, id); return err }, want: ErrInvalidOwner},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestReleaseWords(t *testing.T) {
	t.Parallel()
	for search, want := range map[string]string{
		"The.Dark.River.S01E02.WEBDL-1080p": "The Dark River S01E02 WEBDL-1080p",
		" The_Dark_River_.1950. ":           "The Dark River 1950",
		"Тёмная.река.1950":                  "Тёмная река 1950",
		"Film_of_1950.mkv":                  "Film of 1950 mkv",
		"S.W.A.T.S01E02.WEBDL-1080p":        "S.W.A.T S01E02 WEBDL-1080p",
		"Film.1950.DDP5.1.H.264-GRP":        "Film 1950 DDP5 1 H 264-GRP",
		"foo.bar.txt":                       "",
		"S.W.A.T":                           "",
		"M.A.S.H":                           "",
		"1.2.10":                            "",
		"S01E02.en.srt":                     "",
		"река.и.мы":                         "",
		"The Dark.River.1950":               "",
		"S01E02.mkv":                        "",
		"river":                             "",
		".hidden":                           "",
		"...":                               "",
		"":                                  "",
	} {
		if got := releaseWords(ListInput{Search: search}); got != want {
			t.Errorf("words of %q = %q, want %q", search, got, want)
		}
	}
	if got := releaseWords(ListInput{Search: "a.b.c", SearchType: "regex"}); got != "" {
		t.Errorf("words of a regular expression = %q", got)
	}
}
