package cache

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

var ErrNotFound = errors.New("cache: not found")

// Cacher is the global in-memory cache contract restored from v1.8.3.
type Cacher interface {
	Get(ctx context.Context, key string, value any) error
	Set(ctx context.Context, key string, value any, expiration time.Duration) error
	Delete(ctx context.Context, keys ...string) error
}

// entryOverhead is about what the list and the map need for an entry.
const entryOverhead = 192

type entry struct {
	key     string
	data    []byte
	expires time.Time // zero: never
}

func (e *entry) cost() int { return len(e.key) + len(e.data) + entryOverhead }

// MemoryCache drops the entries that were not used for the longest time. A cache that prefers
// what is used often refuses the parts of a new film after a scan of the library.
type MemoryCache struct {
	mu      sync.Mutex
	size    int
	used    int
	order   *list.List // of *entry, the last used in front
	entries map[string]*list.Element
}

// NewMemoryCache creates a memory cache of at most size bytes.
func NewMemoryCache(size int) *MemoryCache {
	return &MemoryCache{size: size, order: list.New(), entries: make(map[string]*list.Element)}
}

func (m *MemoryCache) Get(_ context.Context, key string, value any) error {
	data, ok := m.data(key)
	if !ok {
		return ErrNotFound
	}
	return msgpack.Unmarshal(data, value)
}

func (m *MemoryCache) data(key string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	element, ok := m.entries[key]
	if !ok {
		return nil, false
	}
	found := element.Value.(*entry)
	if !found.expires.IsZero() && !time.Now().Before(found.expires) {
		m.remove(element)
		return nil, false
	}
	m.order.MoveToFront(element)
	return found.data, true
}

func (m *MemoryCache) Set(_ context.Context, key string, value any, expiration time.Duration) error {
	data, err := msgpack.Marshal(value)
	if err != nil {
		return err
	}
	added := &entry{key: key, data: data}
	if expiration > 0 {
		added.expires = time.Now().Add(expiration)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.entries[key]; ok {
		m.remove(old)
	}
	if added.cost() > m.size {
		return nil
	}
	m.entries[key] = m.order.PushFront(added)
	m.used += added.cost()
	for m.used > m.size {
		m.remove(m.order.Back())
	}
	return nil
}

func (m *MemoryCache) remove(element *list.Element) {
	removed := m.order.Remove(element).(*entry)
	delete(m.entries, removed.key)
	m.used -= removed.cost()
}

func (m *MemoryCache) Delete(_ context.Context, keys ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range keys {
		if element, ok := m.entries[key]; ok {
			m.remove(element)
		}
	}
	return nil
}

// Fetch is generic read-through helper: try cache, on miss call fn and cache result.
func Fetch[T any](ctx context.Context, c Cacher, key string, expiration time.Duration, fn func() (T, error)) (T, error) {
	var zero, value T
	err := c.Get(ctx, key, &value)
	if err == nil {
		return value, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return zero, err
	}
	value, err = fn()
	if err != nil {
		return zero, err
	}
	_ = c.Set(ctx, key, &value, expiration)
	return value, nil
}

// Key builds a colon-joined cache key from arbitrary args, sorted for maps.
func Key(args ...any) string {
	parts := make([]string, len(args))
	for i, arg := range args {
		parts[i] = formatValue(arg)
	}
	return strings.Join(parts, ":")
}

func formatValue(v any) string {
	if v == nil {
		return "nil"
	}
	val := reflect.ValueOf(v)
	switch val.Kind() {
	case reflect.Pointer:
		if val.IsNil() {
			return "nil"
		}
		return formatValue(val.Elem().Interface())
	case reflect.Array, reflect.Slice:
		parts := make([]string, val.Len())
		for i := range val.Len() {
			parts[i] = formatValue(val.Index(i).Interface())
		}
		return fmt.Sprintf("[%s]", strings.Join(parts, ","))
	case reflect.Map:
		parts := make([]string, 0, val.Len())
		for _, k := range val.MapKeys() {
			parts = append(parts, fmt.Sprintf("%s=%s", formatValue(k.Interface()), formatValue(val.MapIndex(k).Interface())))
		}
		slices.Sort(parts)
		return fmt.Sprintf("{%s}", strings.Join(parts, ","))
	case reflect.Struct:
		return fmt.Sprintf("%+v", v)
	default:
		return fmt.Sprintf("%v", v)
	}
}
