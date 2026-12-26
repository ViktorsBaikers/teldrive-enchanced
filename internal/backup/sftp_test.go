package backup

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

// testServer is an SSH server in this process. Its files are in dir, or in memory with memory set.
type testServer struct {
	dir     string
	memory  *sftp.Handlers
	host    ed25519.PrivateKey
	allowed atomic.Pointer[ssh.PublicKey]
	// after counts the bytes that arrive on a connection before trouble begins.
	after   int64
	trouble func(net.Conn)
	port    int
}

func (s *testServer) allow(key ssh.PublicKey) { s.allowed.Store(&key) }

func newKey(t testing.TB) ed25519.PrivateKey {
	t.Helper()
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func startServer(t *testing.T, server *testServer) (*testServer, target) {
	t.Helper()
	client := newKey(t)
	signer, err := ssh.NewSignerFromKey(client)
	if err != nil {
		t.Fatal(err)
	}
	server.host, server.dir = newKey(t), t.TempDir()
	server.allow(signer.PublicKey())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var connections sync.WaitGroup
	t.Cleanup(func() { _ = listener.Close(); connections.Wait() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Go(func() { server.serve(conn) })
		}
	}()
	server.port = listener.Addr().(*net.TCPAddr).Port
	folder := server.dir
	if server.memory != nil {
		folder = "/"
	}
	return server, target{host: "127.0.0.1", port: server.port, username: "copy", folder: folder, key: client}
}

type troubledConn struct {
	net.Conn
	left    atomic.Int64
	trouble func(net.Conn)
}

func (c *troubledConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.trouble != nil && c.left.Add(-int64(n)) < 0 {
		c.trouble(c.Conn)
	}
	return n, err
}

func (s *testServer) serve(raw net.Conn) {
	defer raw.Close()
	conn := &troubledConn{Conn: raw, trouble: s.trouble}
	conn.left.Store(s.after)
	config := &ssh.ServerConfig{PublicKeyCallback: func(_ ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
		if !bytes.Equal(key.Marshal(), (*s.allowed.Load()).Marshal()) {
			return nil, errors.New("unknown key")
		}
		return nil, nil
	}}
	signer, err := ssh.NewSignerFromKey(s.host)
	if err != nil {
		return
	}
	config.AddHostKey(signer)
	_, channels, requests, err := ssh.NewServerConn(conn, config)
	if err != nil {
		return
	}
	go ssh.DiscardRequests(requests)
	for offered := range channels {
		channel, requests, err := offered.Accept()
		if err != nil {
			return
		}
		go func() {
			for request := range requests {
				_ = request.Reply(request.Type == "subsystem", nil)
			}
		}()
		if s.memory != nil {
			server := sftp.NewRequestServer(channel, *s.memory)
			_ = server.Serve()
		} else if server, err := sftp.NewServer(channel); err == nil {
			_ = server.Serve()
		}
		_ = channel.Close()
	}
}

func dialTest(t *testing.T, to target) *remote {
	t.Helper()
	r, err := to.dial(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.close)
	return r
}

func (s *testServer) names(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names
}

func sendTestCopy(ctx context.Context, t *testing.T, r *remote, name string) (int64, error) {
	t.Helper()
	recipient := cheapRecipient(t)
	noise := make([]byte, 3<<20) // does not compress, so that the file has several transfers
	_, _ = rand.NewChaCha8([32]byte{}).Read(noise)
	size, _, err := r.send(ctx, name, func(dst io.Writer) (Manifest, error) {
		return writeTestCopy(dst, recipient, map[string]string{"t": fmt.Sprintf("%x\n", noise)}, "t")
	}, func(src io.Reader) (Manifest, error) {
		_, manifest, err := Verify(src, testPassword)
		return manifest, err
	})
	return size, err
}

func TestCopyArrivesAndIsProven(t *testing.T) {
	server, to := startServer(t, &testServer{})
	r := dialTest(t, to)
	name := copyName("0123abcd", time.Now())
	size, err := sendTestCopy(t.Context(), t, r, name)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(server.dir, name))
	if err != nil || int64(len(data)) != size {
		t.Fatalf("stored %d of %d bytes: %v", len(data), size, err)
	}
	if _, _, err := Verify(bytes.NewReader(data), testPassword); err != nil {
		t.Fatal(err)
	}
	if names := server.names(t); len(names) != 1 {
		t.Fatalf("files left: %v", names)
	}
	if _, err := sendTestCopy(t.Context(), t, r, name); err == nil {
		t.Fatal("an existing copy was replaced")
	}
	if again, err := os.ReadFile(filepath.Join(server.dir, name)); err != nil || !bytes.Equal(again, data) {
		t.Fatal("an existing copy was changed")
	}
}

func TestHostKeyIsPinned(t *testing.T) {
	_, to := startServer(t, &testServer{})
	to.hostKey = dialTest(t, to).hostKey
	dialTest(t, to)
	_, other := startServer(t, &testServer{})
	to.port = other.port
	if _, err := to.dial(t.Context()); !errors.Is(err, ErrHostKeyChanged) {
		t.Fatalf("changed host key: %v", err)
	}
}

func TestDialExplainsRefusals(t *testing.T) {
	server, to := startServer(t, &testServer{})
	other := to
	other.key = newKey(t)
	if _, err := other.dial(t.Context()); !errors.Is(err, ErrLogin) {
		t.Errorf("unknown key: %v", err)
	}
	missing := to
	missing.folder = filepath.Join(server.dir, "missing")
	if err := dialTest(t, missing).probe("0123abcd"); !errors.Is(err, ErrFolder) {
		t.Errorf("missing folder: %v", err)
	}
	if _, err := os.Stat(missing.folder); !os.IsNotExist(err) {
		t.Error("the missing folder was created")
	}
	closed := to
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed.port = listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	if _, err := closed.dial(t.Context()); !errors.Is(err, ErrUnreachable) {
		t.Errorf("closed port: %v", err)
	}
	if err := dialTest(t, to).probe("0123abcd"); err != nil {
		t.Errorf("probe: %v", err)
	}
	if names := server.names(t); len(names) != 0 {
		t.Errorf("probe left %v", names)
	}
}

func TestCutConnectionLeavesNoCopy(t *testing.T) {
	for name, trouble := range map[string]func(net.Conn){
		"closed": func(c net.Conn) { _ = c.Close() },
		"silent": func(net.Conn) { time.Sleep(3 * time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			old := idleTimeout
			idleTimeout = time.Second
			t.Cleanup(func() { idleTimeout = old })
			server, to := startServer(t, &testServer{after: 2 << 20, trouble: trouble})
			r := dialTest(t, to)
			if _, err := sendTestCopy(t.Context(), t, r, copyName("0123abcd", time.Now())); !errors.Is(err, ErrConnectionLost) {
				t.Fatalf("error = %v", err)
			}
			for _, name := range server.names(t) {
				if !strings.HasSuffix(name, tempSuffix) {
					t.Errorf("an incomplete file has the name of a copy: %s", name)
				}
			}
		})
	}
}

type faultyWriter struct {
	sftp.FileWriter
	fault func(io.WriterAt) io.WriterAt
}

func (w faultyWriter) Filewrite(request *sftp.Request) (io.WriterAt, error) {
	file, err := w.FileWriter.Filewrite(request)
	if err != nil {
		return nil, err
	}
	return w.fault(file), nil
}

// smallDisk answers like OpenSSH, whose errors do not say that the disk is full.
type smallDisk struct{ sftp.FileCmder }

func (smallDisk) StatVFS(*sftp.Request) (*sftp.StatVFS, error) {
	return &sftp.StatVFS{Bsize: 4096, Frsize: 4096, Blocks: 1 << 30, Bfree: 1 << 20, Bavail: 3}, nil
}

type writerAt func([]byte, int64) (int, error)

func (w writerAt) WriteAt(p []byte, off int64) (int, error) { return w(p, off) }

func TestBadStorageLeavesNoCopy(t *testing.T) {
	for name, test := range map[string]struct {
		want  error
		fault func(io.WriterAt) io.WriterAt
	}{
		"full disk": {ErrDiskFull, func(file io.WriterAt) io.WriterAt {
			return writerAt(func(p []byte, off int64) (int, error) {
				if off > 2<<20 {
					return 0, errors.New("write: no space left on device")
				}
				return file.WriteAt(p, off)
			})
		}},
		"full disk without a reason": {ErrDiskFull, func(file io.WriterAt) io.WriterAt {
			return writerAt(func(p []byte, off int64) (int, error) {
				if off > 2<<20 {
					return 0, errors.New("Failure")
				}
				return file.WriteAt(p, off)
			})
		}},
		"changed byte": {ErrDamaged, func(file io.WriterAt) io.WriterAt {
			return writerAt(func(p []byte, off int64) (int, error) {
				if off > 2<<20 {
					p = bytes.Clone(p)
					p[len(p)/2] ^= 1
				}
				return file.WriteAt(p, off)
			})
		}},
		"lost end": {ErrDamaged, func(file io.WriterAt) io.WriterAt {
			return writerAt(func(p []byte, off int64) (int, error) {
				if off > 2<<20 {
					return len(p), nil
				}
				return file.WriteAt(p, off)
			})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			handlers := sftp.InMemHandler()
			handlers.FilePut = faultyWriter{handlers.FilePut, test.fault}
			if name == "full disk without a reason" {
				handlers.FileCmd = smallDisk{handlers.FileCmd}
			}
			_, to := startServer(t, &testServer{memory: &handlers})
			r := dialTest(t, to)
			if _, err := sendTestCopy(t.Context(), t, r, copyName("0123abcd", time.Now())); !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			if entries, err := r.files.ReadDir("/"); err != nil || len(entries) != 0 {
				t.Fatalf("files left: %v %v", entries, err)
			}
		})
	}
}

func TestCancelledCopyRemovesItsFile(t *testing.T) {
	server, to := startServer(t, &testServer{})
	ctx, cancel := context.WithCancel(t.Context())
	r, err := to.dial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	_, _, err = r.send(ctx, copyName("0123abcd", time.Now()), func(dst io.Writer) (Manifest, error) {
		if _, err := dst.Write(make([]byte, 3*transferSize)); err != nil {
			t.Error(err)
		}
		if names := server.names(t); len(names) != 1 {
			t.Errorf("files during the copy: %v", names)
		}
		cancel()
		_, err := dst.Write(make([]byte, 3*transferSize))
		return Manifest{}, err
	}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	if names := server.names(t); len(names) != 0 {
		t.Fatalf("files left: %v", names)
	}
}

func (s *testServer) put(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(s.dir, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStaleFilesAreRemovedAndCopiesStay(t *testing.T) {
	server, to := startServer(t, &testServer{})
	at := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
	stale := []string{
		copyName("0123abcd", at) + tempSuffix, copyName("0123abcd", at.AddDate(1, 0, 0)) + tempSuffix,
		"teldrive-0123abcd-test-0123456789abcdef.part", "teldrive-0123abcd-test-0123456789abcdef",
	}
	keep := []string{"photo.jpg.part", copyName("ffffffff", at) + tempSuffix, "teldrive-0123abcd-test-x.part"}
	for day := range 20 {
		keep = append(keep, copyName("0123abcd", at.AddDate(0, 0, day)))
	}
	server.put(t, slices.Concat(stale, keep)...)
	r := dialTest(t, to)
	names, err := r.list(t.Context(), stalePattern("0123abcd"))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.remove(names); err != nil {
		t.Fatal(err)
	}
	slices.Sort(keep)
	if got := server.names(t); !slices.Equal(got, keep) {
		t.Fatalf("files left:\n%v\nwant\n%v", got, keep)
	}
}

func TestEndlessFolderIsRefused(t *testing.T) {
	old := listingLimit
	listingLimit = 64 << 10
	t.Cleanup(func() { listingLimit = old })
	server, to := startServer(t, &testServer{})
	for i := range 2000 {
		server.put(t, fmt.Sprintf("%0100d", i))
	}
	r := dialTest(t, to)
	if _, err := r.list(t.Context(), stalePattern("0123abcd")); !errors.Is(err, ErrFolder) {
		t.Fatalf("error = %v", err)
	}
	listingLimit = old
	server.put(t, copyName("0123abcd", time.Now())+tempSuffix)
	if names, err := r.list(t.Context(), stalePattern("0123abcd")); err != nil || len(names) != 1 {
		t.Fatalf("the next listing: %v %v", names, err)
	}
}

func TestPruneKeepsCorrectCopiesBesideFutureNames(t *testing.T) {
	server, to := startServer(t, &testServer{})
	start := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
	var past, future []string
	for day := range 14 {
		past = append(past, copyName("0123abcd", start.AddDate(0, 0, day)))
		future = append(future, copyName("0123abcd", start.AddDate(5, 0, day)))
	}
	server.put(t, slices.Concat(past, future)...)
	if err := dialTest(t, to).prune(t.Context(), "0123abcd", past[13], future[3]); err != nil {
		t.Fatal(err)
	}
	if got, want := server.names(t), slices.Concat(past, future[3:4]); !slices.Equal(got, want) {
		t.Fatalf("files left:\n%v\nwant\n%v", got, want)
	}
}

func TestPruneRemovesOnlyOwnOldCopies(t *testing.T) {
	server, to := startServer(t, &testServer{})
	start := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
	var own []string
	for day := range 20 {
		own = append(own, copyName("0123abcd", start.AddDate(0, 0, day)))
	}
	foreign := []string{
		"photo.jpg", "teldrive-0123abcd-20200101T000000Z.tar.gz", "x" + own[0], own[0] + ".bak", own[0] + tempSuffix + tempSuffix,
		copyName("ffffffff", start), strings.Replace(own[0], "T", "t", 1), "teldrive-0123abcd-2020.tar.gz.age",
	}
	stale := copyName("0123abcd", start.AddDate(-1, 0, 0)) + tempSuffix
	for _, name := range slices.Concat(own, foreign, []string{stale}) {
		if err := os.WriteFile(filepath.Join(server.dir, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	directory := copyName("0123abcd", start.AddDate(-2, 0, 0))
	if err := os.Mkdir(filepath.Join(server.dir, directory), 0o700); err != nil {
		t.Fatal(err)
	}
	r := dialTest(t, to)
	if err := r.prune(t.Context(), "0123abcd", own[19], own[18]); err != nil {
		t.Fatal(err)
	}
	want := slices.Concat(own[6:], foreign, []string{stale, directory})
	slices.Sort(want)
	if got := server.names(t); !slices.Equal(got, want) {
		t.Fatalf("files left:\n%v\nwant\n%v", got, want)
	}
	// With the clock set back the new copy has the oldest name.
	if err := os.WriteFile(filepath.Join(server.dir, own[0]), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.prune(t.Context(), "0123abcd", own[0], own[19]); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(server.names(t), own[0]) || slices.Contains(server.names(t), own[6]) {
		t.Fatal("the new copy was removed in place of the oldest")
	}
}
