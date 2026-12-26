package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/tgdrive/teldrive/v2/internal/backup"
	"github.com/tgdrive/teldrive/v2/internal/config"
)

func TestRestoredKeysLoadAsConfiguration(t *testing.T) {
	keys := backup.Keys{
		DataKey: "data\"key=", SigningKey: "0123456789abcdef0123456789abcdef", ActiveEncryptionKey: 2,
		EncryptionKeysByNumber: map[int32]string{1: "first", 2: `sec\ond`},
	}
	path := filepath.Join(t.TempDir(), "keys.toml")
	for range 2 { // the second time is a repeated restore
		if err := writeKeys(path, keys); err != nil {
			t.Fatal(err)
		}
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, %v", info.Mode(), err)
	}
	loader := config.NewLoader()
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	loader.RegisterFlags(flags)
	if err := flags.Parse([]string{"--config", path}); err != nil {
		t.Fatal(err)
	}
	cfg, err := loader.LoadUnchecked(flags)
	if err != nil {
		t.Fatal(err)
	}
	if got := backup.KeysOf(cfg); !reflect.DeepEqual(got, keys) {
		t.Fatalf("keys = %+v", got)
	}
	keys.DataKey = "other"
	if err := writeKeys(path, keys); err == nil {
		t.Fatal("another file was replaced")
	}
}

func TestMissingKeysAreNamedAndNotShown(t *testing.T) {
	copied := backup.Keys{DataKey: "secret-data", SigningKey: "secret-sign", EncryptionKeysByNumber: map[int32]string{1: "secret-one", 2: "secret-two"}}
	configured := copied
	configured.EncryptionKeysByNumber = map[int32]string{1: "secret-one", 2: "secret-two", 3: "newer"}
	if err := checkKeys(configured, copied); err != nil {
		t.Fatal(err)
	}
	configured.DataKey, configured.EncryptionKeysByNumber = "", map[int32]string{1: "secret-one"}
	err := checkKeys(configured, copied)
	if err == nil || strings.Contains(err.Error(), "secret") ||
		!strings.Contains(err.Error(), "security.data-key, encryption.keys 2") {
		t.Fatalf("error = %v", err)
	}
}

func TestRestoreNeedsAPassword(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	copied := filepath.Join(t.TempDir(), "copy")
	if err := os.WriteFile(copied, []byte("no copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	password := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(password, []byte("a password\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := readPassword(nil, password); err != nil || got != "a password" {
		t.Fatalf("password = %q, %v", got, err)
	}
	root := newRootCommand()
	root.SetArgs([]string{"restore", copied, "--password-file", password, "--database-url", "postgres://127.0.0.1:1/none"})
	if err := root.Execute(); err == nil || !strings.Contains(err.Error(), backup.ErrDamaged.Error()) {
		t.Fatalf("error = %v", err)
	}
}
