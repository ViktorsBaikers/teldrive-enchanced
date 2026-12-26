package telegramstore

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/transport"
)

func TestProxyResolverIPv4Only(t *testing.T) {
	for _, kind := range []string{"primary", "media", "cdn"} {
		t.Run(kind, func(t *testing.T) {
			var mu sync.Mutex
			var targets []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				targets = append(targets, r.Method+" "+r.Host)
				mu.Unlock()
				http.Error(w, "test proxy refuses upstream connections", http.StatusBadGateway)
			}))
			defer server.Close()

			resolver, err := resolverFromConfig(FactoryConfig{
				Proxy:       server.URL,
				DialTimeout: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			var connect func(context.Context, int, dcs.List) (transport.Conn, error)
			switch kind {
			case "primary":
				connect = resolver.Primary
			case "media":
				connect = resolver.MediaOnly
			case "cdn":
				connect = resolver.CDN
			}

			list := dcs.List{Options: []tg.DCOption{
				{ID: 2, IPAddress: "149.154.167.50", Port: 443, MediaOnly: kind == "media", CDN: kind == "cdn"},
				{ID: 2, IPAddress: "2001:b28:f23f:f005::a", Port: 443, Ipv6: true, MediaOnly: kind == "media", CDN: kind == "cdn"},
			}}
			original := slices.Clone(list.Options)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if conn, err := connect(ctx, 2, list); err == nil {
				_ = conn.Close()
				t.Fatal("connection succeeded despite proxy refusing the tunnel")
			}
			mu.Lock()
			got := slices.Clone(targets)
			mu.Unlock()
			if !reflect.DeepEqual(got, []string{"CONNECT 149.154.167.50:443"}) {
				t.Fatalf("proxy requests = %v, want only IPv4 CONNECT", got)
			}
			if !reflect.DeepEqual(list.Options, original) {
				t.Fatalf("resolver mutated shared DC options: %v", list.Options)
			}

			list.Options = original[1:]
			_, err = connect(ctx, 2, list)
			if err == nil || !strings.Contains(err.Error(), "no addresses for DC 2") {
				t.Fatalf("IPv6-only DC error = %v, want no addresses for DC 2", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if !reflect.DeepEqual(targets, got) {
				t.Fatalf("IPv6-only DC contacted proxy: %v", targets)
			}
		})
	}
}

// connectproxy reads the answer to CONNECT without a limit, and a client that
// closes waits for its dials.
func TestProxyThatHoldsConnect(t *testing.T) {
	held := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-held }))
	defer server.Close()
	defer close(held)
	list := dcs.List{Options: []tg.DCOption{{ID: 2, IPAddress: "149.154.167.50", Port: 443, MediaOnly: true}}}
	for name, limit := range map[string]time.Duration{"cancelled": time.Minute, "dial timeout": 200 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			resolver, err := resolverFromConfig(FactoryConfig{Proxy: server.URL, DialTimeout: limit})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if limit == time.Minute {
				time.AfterFunc(200*time.Millisecond, cancel)
			}
			done := make(chan error, 1)
			go func() { _, err := resolver.MediaOnly(ctx, 2, list); done <- err }()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("connected through a proxy that does not answer")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the dial goes on")
			}
		})
	}
}

// The caller of a dial learns when the link takes bytes, also in the middle of a write.
func TestDialTellsOfSentBytes(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	resolver, err := resolverFromConfig(FactoryConfig{DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().(*net.TCPAddr)
	var told atomic.Int32
	ctx := context.WithValue(t.Context(), bytesSentKey{}, func() { told.Add(1) })
	conn, err := resolver.MediaOnly(ctx, 2, dcs.List{Options: []tg.DCOption{{ID: 2, IPAddress: "127.0.0.1", Port: address.Port, MediaOnly: true}}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	received := make([]byte, 4+4+40) // protocol tag, length
	if err := conn.Send(t.Context(), &bin.Buffer{Buf: make([]byte, 40)}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(server, received); err != nil || told.Load() != 0 {
		t.Fatalf("told %d times of a ping, err = %v", told.Load(), err)
	}
	part := make([]byte, 32<<10+100) // its last piece is small
	if err := conn.Send(t.Context(), &bin.Buffer{Buf: part}); err != nil || told.Swap(0) != 2 {
		t.Fatalf("not told of both pieces, err = %v", err)
	}
	if _, err := io.ReadFull(server, make([]byte, 4+len(part))); err != nil {
		t.Fatal(err)
	}
	content := bytes.Repeat([]byte{1, 2, 3, 4}, 4<<20) // more than the buffers of the system take
	sent := make(chan error, 1)
	go func() { sent <- conn.Send(t.Context(), &bin.Buffer{Buf: content}) }()
	for told.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-sent:
		t.Fatalf("the write ended before the server read: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	received = make([]byte, 4+len(content))
	if _, err := io.ReadFull(server, received); err != nil || !bytes.Equal(received[4:], content) {
		t.Fatalf("the bytes are right: %t, err = %v", bytes.Equal(received[4:], content), err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
}
