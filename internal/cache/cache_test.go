package cache

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryCacheStoresEntryLargerThanFreeCacheLimit(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	c := NewMemoryCache(5 * 1024 * 1024)

	want := bytes.Repeat([]byte("x"), 64*1024)
	if err := c.Set(ctx, "large", want, time.Minute); err != nil {
		t.Fatalf("Set: %v", err)
	}
	var got []byte
	if err := c.Get(ctx, "large", &got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("cached value mismatch: got %d bytes, want %d", len(got), len(want))
	}
}

func TestMemoryCacheDeleteAndTTL(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	c := NewMemoryCache(512 * 1024)

	if err := c.Set(ctx, "delete", "value", time.Minute); err != nil {
		t.Fatalf("Set(delete): %v", err)
	}
	if err := c.Delete(ctx, "delete"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	var value string
	if err := c.Get(ctx, "delete", &value); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after delete = %v, want ErrNotFound", err)
	}

	if err := c.Set(ctx, "ttl", "value", 5*time.Millisecond); err != nil {
		t.Fatalf("Set(ttl): %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := c.Get(ctx, "ttl", &value); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after TTL = %v, want ErrNotFound", err)
	}
}

func TestMemoryCacheKeepsWhatWasUsedLast(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	const size = 1 << 20
	c := NewMemoryCache(size)
	value := bytes.Repeat([]byte("x"), 1000)
	var got []byte
	// Used often, but long ago: a scan of the library.
	for i := range 2 * size / len(value) {
		for range 3 {
			if c.Get(ctx, Key("scan", i), &got) != nil {
				_ = c.Set(ctx, Key("scan", i), value, time.Hour)
			}
		}
	}
	for i := range 100 {
		if err := c.Set(ctx, Key("film", i), value, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	// Written before all that comes now, but in use.
	for i := range 2 * size / len(value) {
		if err := c.Set(ctx, Key("later scan", i), value, time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, Key("film", i%100), &got); err != nil {
			t.Fatalf("entry %d of the film after %d later entries: %v", i%100, i+1, err)
		}
	}
	for i := range 100 {
		if err := c.Get(ctx, Key("film", i), &got); err != nil {
			t.Fatalf("entry %d of the film that plays now: %v", i, err)
		}
	}
	if err := c.Get(ctx, Key("scan", 0), &got); !errors.Is(err, ErrNotFound) {
		t.Fatalf("oldest entry: %v, want ErrNotFound", err)
	}
	if err := c.Set(ctx, "too large", make([]byte, size), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, Key("film", 0), &got); err != nil {
		t.Fatalf("a value larger than the cache emptied it: %v", err)
	}
	if err := c.Get(ctx, "too large", &got); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a value larger than the cache: %v, want ErrNotFound", err)
	}
}
