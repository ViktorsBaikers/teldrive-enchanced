package backup

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

var (
	ErrUnreachable    = errors.New("the other machine cannot be reached")
	ErrLogin          = errors.New("the other machine does not accept the key of TelDrive")
	ErrHostKeyUnknown = errors.New("the host key of the other machine has not been seen yet, test the connection first")
	ErrHostKeyChanged = errors.New("the host key of the other machine is not the one that was stored")
	ErrFolder         = errors.New("the folder cannot be used")
	ErrDiskFull       = errors.New("the disk of the other machine is full")
	ErrConnectionLost = errors.New("the connection to the other machine was lost")
)

const (
	KeptCopies   = 14
	copySuffix   = ".tar.gz.age"
	tempSuffix   = ".part"
	stampLayout  = "20060102T150405Z"
	dialTimeout  = 15 * time.Second
	cleanupTime  = 10 * time.Second
	transferSize = 1 << 20 // more than one packet, so that a slow line carries several at once
	fullBelow    = 16 << 20
)

// idleTimeout ends a connection that no longer moves. The tests make it shorter.
var idleTimeout = 2 * time.Minute

// listingLimit is how many bytes the other machine may send as the list of the folder, which is
// kept in memory. It is enough for some 100,000 files.
var listingLimit int64 = 16 << 20

type target struct {
	host     string
	port     int
	username string
	folder   string
	key      ed25519.PrivateKey
	hostKey  string // in the form of authorized_keys; empty accepts any key once
}

type changedHostKeyError struct{ shown string }

func (e *changedHostKeyError) Error() string {
	return ErrHostKeyChanged.Error() + ": it shows " + e.shown
}
func (e *changedHostKeyError) Unwrap() error { return ErrHostKeyChanged }

type remote struct {
	files   *sftp.Client
	conn    *idleConn
	folder  string
	hostKey string
	lost    chan struct{}
	close   func()
}

// idleConn gives every read and write new time, so only silence ends the connection.
type idleConn struct {
	net.Conn
	listing atomic.Pointer[listing]
}

type listing struct {
	left atomic.Int64
	stop func()
}

func (c *idleConn) Read(p []byte) (int, error) {
	_ = c.SetDeadline(time.Now().Add(idleTimeout))
	n, err := c.Conn.Read(p)
	if l := c.listing.Load(); l != nil && l.left.Add(-int64(n)) < 0 {
		l.stop()
	}
	return n, err
}

func (c *idleConn) Write(p []byte) (int, error) {
	_ = c.SetDeadline(time.Now().Add(idleTimeout))
	return c.Conn.Write(p)
}

func (t target) dial(ctx context.Context) (*remote, error) {
	signer, err := ssh.NewSignerFromKey(t.key)
	if err != nil {
		return nil, fmt.Errorf("use the SSH key: %w", err)
	}
	config := &ssh.ClientConfig{User: t.username, Auth: []ssh.AuthMethod{ssh.PublicKeys(signer)}}
	if t.hostKey != "" {
		pinned, _, _, _, err := ssh.ParseAuthorizedKey([]byte(t.hostKey))
		if err != nil {
			return nil, fmt.Errorf("read the stored host key: %w", err)
		}
		// A server has keys of several types. Ask for the known one.
		config.HostKeyAlgorithms = []string{pinned.Type()}
		if pinned.Type() == ssh.KeyAlgoRSA {
			config.HostKeyAlgorithms = []string{ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256}
		}
	}
	result := &remote{folder: t.folder, lost: make(chan struct{})}
	var refused error
	config.HostKeyCallback = func(_ string, _ net.Addr, key ssh.PublicKey) error {
		result.hostKey = strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key)))
		if t.hostKey != "" && result.hostKey != t.hostKey {
			refused = &changedHostKeyError{shown: key.Type() + " " + ssh.FingerprintSHA256(key)}
			return refused
		}
		return nil
	}
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	address := net.JoinHostPort(t.host, strconv.Itoa(t.port))
	conn, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", address)
	if err != nil {
		return nil, unreachable(ctx, err)
	}
	stop := context.AfterFunc(dialCtx, func() { _ = conn.Close() })
	result.conn = &idleConn{Conn: conn}
	session, channels, requests, err := ssh.NewClientConn(result.conn, address, config)
	if err != nil {
		stop()
		_ = conn.Close()
		switch {
		case refused != nil:
			return nil, refused
		case strings.Contains(err.Error(), "unable to authenticate"):
			return nil, fmt.Errorf("%w: %w", ErrLogin, err)
		case t.hostKey != "" && strings.Contains(err.Error(), "no common algorithm for host key"):
			return nil, fmt.Errorf("%w: it no longer has a key of this type", ErrHostKeyChanged)
		}
		return nil, unreachable(ctx, err)
	}
	client := ssh.NewClient(session, channels, requests)
	files, err := sftp.NewClient(client, sftp.UseConcurrentWrites(true))
	if err != nil || !stop() {
		_ = client.Close()
		return nil, unreachable(ctx, fmt.Errorf("start SFTP: %w", err))
	}
	go func() {
		_ = client.Wait()
		close(result.lost)
	}()
	// A cancelled copy still removes its unfinished file, but does not wait for a silent machine.
	stopCancel := context.AfterFunc(ctx, func() { time.AfterFunc(cleanupTime, func() { _ = client.Close() }) })
	result.files = files
	result.close = func() {
		stopCancel()
		_ = client.Close()
		<-result.lost
	}
	return result, nil
}

func unreachable(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%w: %w", ErrUnreachable, err)
}

func (r *remote) path(name string) string { return path.Join(r.folder, name) }

// explain adds the reason that the error of a file operation does not tell.
func (r *remote) explain(err error) error {
	if err == nil {
		return nil
	}
	select {
	case <-r.lost:
		return fmt.Errorf("%w: %w", ErrConnectionLost, err)
	default:
	}
	if errors.Is(err, sftp.ErrSSHFxConnectionLost) {
		return fmt.Errorf("%w: %w", ErrConnectionLost, err)
	}
	var status *sftp.StatusError
	if errors.As(err, &status) {
		// OpenSSH says only "Failure" when the disk is full.
		if space, spaceErr := r.freeBytes(); strings.Contains(strings.ToLower(status.Error()), "no space left") || spaceErr == nil && space < fullBelow {
			return fmt.Errorf("%w: %w", ErrDiskFull, err)
		}
	}
	return err
}

func (r *remote) freeBytes() (uint64, error) {
	space, err := r.files.StatVFS(r.folder)
	if err != nil {
		return 0, err
	}
	return space.Bavail * space.Frsize, nil
}

func (r *remote) checkFolder() error {
	info, err := r.files.Stat(r.folder)
	if err != nil {
		// It is not made here: a missing folder can be a disk that is not mounted.
		return r.explain(fmt.Errorf("%w: %w", ErrFolder, err))
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: it is a file", ErrFolder)
	}
	return nil
}

// send writes a file under a temporary name, reads it back, and only then gives it its name. So no
// unproven copy ever has the name of a good one. It returns the size of the file.
func (r *remote) send(ctx context.Context, name string, write func(io.Writer) (Manifest, error), read func(io.Reader) (Manifest, error)) (size int64, manifest Manifest, err error) {
	if err := r.checkFolder(); err != nil {
		return 0, Manifest{}, err
	}
	temp := r.path(name + tempSuffix)
	file, err := r.files.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return 0, Manifest{}, r.explain(fmt.Errorf("%w: %w", ErrFolder, err))
	}
	defer func() {
		if err != nil {
			_ = file.Close()
			_ = r.files.Remove(temp)
		}
	}()
	counted := &countingWriter{Writer: file, ctx: ctx}
	buffered := bufio.NewWriterSize(counted, transferSize)
	manifest, err = write(buffered)
	if err == nil {
		err = buffered.Flush()
	}
	if err == nil {
		var status *sftp.StatusError
		if err = file.Sync(); errors.As(err, &status) && status.FxCode() == sftp.ErrSSHFxOpUnsupported {
			err = nil
		}
	}
	if err == nil {
		err = file.Close()
	}
	if counted.err != nil {
		return 0, Manifest{}, fmt.Errorf("write to the other machine: %w", r.explain(counted.err))
	}
	if err != nil {
		return 0, Manifest{}, r.explain(err)
	}
	if err := r.checkSize(temp, counted.size); err != nil {
		return 0, Manifest{}, err
	}
	stored, err := r.files.Open(temp)
	if err != nil {
		return 0, Manifest{}, r.explain(fmt.Errorf("read the copy back: %w", err))
	}
	defer stored.Close()
	again, err := read(bufio.NewReaderSize(contextReader{ctx, stored}, transferSize))
	if err != nil {
		return 0, Manifest{}, r.explain(fmt.Errorf("read the copy back: %w", err))
	}
	if !reflect.DeepEqual(again, manifest) {
		return 0, Manifest{}, damaged(errors.New("the file on the other machine is not the one that was sent"))
	}
	if err := ctx.Err(); err != nil {
		return 0, Manifest{}, err
	}
	// Unlike PosixRename this does not replace a file.
	if err := r.files.Rename(temp, r.path(name)); err != nil {
		return 0, Manifest{}, r.explain(fmt.Errorf("give the copy its name: %w", err))
	}
	if err := r.checkSize(r.path(name), counted.size); err != nil {
		return 0, Manifest{}, err
	}
	return counted.size, manifest, nil
}

func (r *remote) checkSize(name string, want int64) error {
	info, err := r.files.Stat(name)
	if err != nil {
		return r.explain(fmt.Errorf("check the size of the copy: %w", err))
	}
	if info.Size() != want {
		return damaged(fmt.Errorf("%d bytes were sent, the other machine has %d", want, info.Size()))
	}
	return nil
}

type countingWriter struct {
	io.Writer
	ctx  context.Context
	size int64
	err  error
}

func (w *countingWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := w.Writer.Write(p)
	w.size += int64(n)
	if err != nil {
		w.err = err
	}
	return n, err
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func copyName(fileID string, at time.Time) string {
	return "teldrive-" + fileID + "-" + at.UTC().Format(stampLayout) + copySuffix
}

func copyPattern(fileID string) *regexp.Regexp {
	return regexp.MustCompile(`^teldrive-` + regexp.QuoteMeta(fileID) + `-\d{8}T\d{6}Z\.tar\.gz\.age$`)
}

// stalePattern matches what a copy or a test leaves when its connection is cut.
func stalePattern(fileID string) *regexp.Regexp {
	return regexp.MustCompile(`^teldrive-` + regexp.QuoteMeta(fileID) + `-(\d{8}T\d{6}Z\.tar\.gz\.age\.part|test-[0-9a-f]{16}(\.part)?)$`)
}

func (r *remote) list(ctx context.Context, pattern *regexp.Regexp) ([]string, error) {
	limited, stop := context.WithCancel(ctx)
	defer stop()
	limit := &listing{stop: stop}
	limit.left.Store(listingLimit)
	r.conn.listing.Store(limit)
	entries, err := r.files.ReadDirContext(limited, r.folder)
	r.conn.listing.Store(nil)
	if err != nil {
		if limit.left.Load() < 0 {
			return nil, fmt.Errorf("%w: it has too many files, use one for the copies alone", ErrFolder)
		}
		return nil, r.explain(fmt.Errorf("%w: list its files: %w", ErrFolder, err))
	}
	var names []string
	for _, entry := range entries {
		if entry.Mode().IsRegular() && pattern.MatchString(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

func (r *remote) remove(names []string) error {
	for _, name := range names {
		if err := r.files.Remove(r.path(name)); err != nil {
			return r.explain(fmt.Errorf("remove the old file %s: %w", name, err))
		}
	}
	return nil
}

// prune keeps the newest copies of this installation and removes its older ones. It touches no other
// file, and never the copy that was just made or the last good one before it. A name later than that
// of the new copy comes from a clock that was wrong: its age is not known, so it goes first.
func (r *remote) prune(ctx context.Context, fileID, made, lastGood string) error {
	names, err := r.list(ctx, copyPattern(fileID))
	if err != nil {
		return err
	}
	names = slices.DeleteFunc(names, func(name string) bool { return name == made })
	slices.SortFunc(names, func(a, b string) int {
		if later := a > made; later != (b > made) {
			if later {
				return -1
			}
			return 1
		}
		return strings.Compare(a, b)
	})
	surplus := names[:max(0, len(names)-(KeptCopies-1))]
	return r.remove(slices.DeleteFunc(surplus, func(name string) bool { return name == lastGood }))
}

// probe does with a small file all that a copy needs.
func (r *remote) probe(fileID string) error {
	if err := r.checkFolder(); err != nil {
		return err
	}
	var random [8]byte
	_, _ = rand.Read(random[:])
	name := r.path("teldrive-" + fileID + "-test-" + hex.EncodeToString(random[:]))
	current := name + tempSuffix
	file, err := r.files.OpenFile(current, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return r.explain(fmt.Errorf("%w: %w", ErrFolder, err))
	}
	defer func() { _ = r.files.Remove(current) }()
	_, err = file.Write(random[:])
	if err = errors.Join(err, file.Close()); err != nil {
		return r.explain(fmt.Errorf("write a test file: %w", err))
	}
	if err := r.files.Rename(current, name); err != nil {
		return r.explain(fmt.Errorf("rename a test file: %w", err))
	}
	current = name
	stored, err := r.files.Open(name)
	if err != nil {
		return r.explain(fmt.Errorf("read a test file: %w", err))
	}
	data, err := io.ReadAll(io.LimitReader(stored, 64))
	_ = stored.Close()
	if err != nil {
		return r.explain(fmt.Errorf("read a test file: %w", err))
	}
	if string(data) != string(random[:]) {
		return fmt.Errorf("%w: a test file came back changed", ErrFolder)
	}
	if err := r.files.Remove(name); err != nil {
		return r.explain(fmt.Errorf("remove a test file: %w", err))
	}
	return nil
}
