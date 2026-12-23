package jobs

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestValidateLocalImportSourceRequiresConfiguredRoot(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "movie.bin")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateLocalImportSource(file, nil); err == nil {
		t.Fatal("expected local imports to be disabled without roots")
	}
	if err := validateLocalImportSource(file, []string{root}); err != nil {
		t.Fatalf("allowed file rejected: %v", err)
	}
}

func TestValidateLocalImportSourceRejectsOutsideAndSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateLocalImportSource(outsideFile, []string{root}); err == nil {
		t.Fatal("expected outside path to be rejected")
	}

	link := filepath.Join(root, "escape")
	if err := os.Symlink(outsideFile, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if err := validateLocalImportSource(link, []string{root}); err == nil {
		t.Fatal("expected symlink escape to be rejected")
	}
}

func TestLocalImportReadsTheFileThatPassedTheFilter(t *testing.T) {
	root := t.TempDir()
	for name, content := range map[string]string{"private": "excluded", "private ": "selected"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	files, err := expandLocalSource(UploadSource{Type: "local", Path: root, Exclude: []string{"private"}}, uploadFilter{})
	if err != nil || len(files) != 1 {
		t.Fatalf("expandLocalSource() = %v, %v; want one file", files, err)
	}
	reader, err := NewUploadSourceWorker(nil, nil, nil, nil, nil, 0, false, []string{root}).openSource(context.Background(), &files[0])
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if content, err := io.ReadAll(reader); err != nil || string(content) != "selected" {
		t.Fatalf("content = %q, %v; want the selected file", content, err)
	}
}
