package catalog

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestServiceRejectsInvalidInputsBeforeDatabaseAccess(t *testing.T) {
	t.Parallel()
	svc := NewService(nil, nil)
	ctx := context.Background()
	id := uuid.New()

	tests := []struct {
		name string
		call func() error
		want error
	}{
		{name: "create owner", call: func() error { _, err := svc.CreateFolder(ctx, CreateFolderInput{Name: "x"}); return err }, want: ErrInvalidOwner},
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
		"foo.bar.txt":                       "foo bar txt",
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
