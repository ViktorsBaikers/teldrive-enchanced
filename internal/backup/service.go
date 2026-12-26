package backup

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"filippo.io/age"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/ssh"

	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
)

const (
	passwordPurpose   = "database-copy-password"
	privateKeyPurpose = "database-copy-ssh-key"

	minPasswordLength = 12
	shownRuns         = 14
	retryAfter        = time.Hour
	maxCopyTime       = 12 * time.Hour
)

var (
	ErrInvalidSettings = errors.New("the settings of the database copy are not valid")
	ErrNotConfigured   = errors.New("the database copy is not set up completely")
	ErrRunning         = errors.New("a database copy is running already")
	ErrNotTested       = errors.New("the settings of the database copy have not been tested yet")

	hostPattern = regexp.MustCompile(`^[A-Za-z0-9._:%-]{1,253}$`)
)

// errorCodes are the names under which a run keeps its failure. The page translates them.
var errorCodes = []struct {
	err  error
	code string
}{
	{context.Canceled, "canceled"},
	{context.DeadlineExceeded, "too_slow"},
	{ErrHostKeyChanged, "host_key_changed"},
	{ErrHostKeyUnknown, "host_key_unknown"},
	{ErrLogin, "login_refused"},
	{ErrUnreachable, "unreachable"},
	{ErrDiskFull, "disk_full"},
	{ErrConnectionLost, "connection_lost"},
	{ErrFolder, "folder_unusable"},
	{ErrDamaged, "copy_damaged"},
	{ErrSchema, "schema_differs"},
	{ErrMigrations, "schema_differs"},
	{ErrNotConfigured, "not_configured"},
}

// ErrorCode returns the name of a failure, or "failed" for one without a name.
func ErrorCode(err error) string {
	for _, known := range errorCodes {
		if errors.Is(err, known.err) {
			return known.code
		}
	}
	return "failed"
}

// Settings never carry the password or the private key.
type Settings struct {
	Enabled            bool
	MinuteOfDay        int // in UTC
	Host               string
	Port               int
	Username           string
	Folder             string
	PasswordSet        bool
	PublicKey          string
	HostKeyFingerprint string
	TestedAt           *time.Time // nil after a change of what was tested
}

// SettingsInput replaces all settings. Without a password the stored one stays.
type SettingsInput struct {
	Enabled     bool
	MinuteOfDay int
	Host        string
	Port        int
	Username    string
	Folder      string
	Password    *string
}

type Run struct {
	ID           uuid.UUID
	Scheduled    bool
	State        string // running, succeeded or failed
	StartedAt    time.Time
	FinishedAt   *time.Time
	FileName     string
	SizeBytes    *int64
	Rows         *int64
	ErrorCode    string
	ErrorMessage string
	Progress     *Progress // only of a copy that this process makes
}

type Progress struct{ SentBytes, CheckedBytes int64 }

// Hold says that this database came from a copy and that its workers are still off.
type Hold struct {
	CopiedAt   time.Time
	RestoredAt time.Time
}

type Status struct {
	Settings Settings
	Runs     []Run // newest first
	LastGood *Run
	Hold     *Hold
}

// Health is what the Problems page needs. Unlike Status it opens no secret.
type Health struct {
	Now            time.Time // of the database, which dates the runs
	Enabled        bool
	ChangedAt      time.Time
	Last, LastGood *Run
	Hold           *Hold
}

type TestResult struct {
	HostKeyFingerprint string
	Trusted            bool    // the host key is stored, and the copy can be turned on
	FreeBytes          *uint64 // not every server tells it
}

// KeysOf returns the keys that a restored database needs.
func KeysOf(cfg config.Config) Keys {
	return Keys{
		DataKey: cfg.Security.DataKey, SigningKey: cfg.Security.SigningKey,
		ActiveEncryptionKey: cfg.Encryption.ActiveKeyVersion, EncryptionKeysByNumber: cfg.Encryption.Keys,
	}
}

type Service struct {
	pool      *pgxpool.Pool
	queries   *sqlcgen.Queries
	cipher    *secureblob.Cipher
	schema    string
	version   string
	keys      Keys
	logger    *slog.Logger
	recipient func(string) (age.Recipient, error)

	mu     sync.Mutex
	base   context.Context
	cancel context.CancelFunc
	runs   sync.WaitGroup

	current atomic.Pointer[progress]
}

type progress struct {
	id            uuid.UUID
	sent, checked atomic.Int64
}

func NewService(pool *pgxpool.Pool, cipher *secureblob.Cipher, schema, version string, keys Keys, logger *slog.Logger) (*Service, error) {
	if pool == nil || cipher == nil || schema == "" {
		return nil, errors.New("database copy service is not configured")
	}
	if logger == nil {
		logger = slog.Default()
	}
	base, cancel := context.WithCancel(context.Background())
	return &Service{
		pool: pool, queries: sqlcgen.New(pool), cipher: cipher, schema: schema, version: version, keys: keys, logger: logger,
		recipient: func(password string) (age.Recipient, error) { return age.NewScryptRecipient(password) },
		base:      base, cancel: cancel,
	}, nil
}

// Close cancels a running copy and waits until it has cleaned up.
func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.runs.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("stop the database copy: %w", ctx.Err())
	}
}

// background runs work that Close waits for. It returns false after Close.
func (s *Service) background(work func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.base.Err() != nil {
		return false
	}
	s.runs.Go(work)
	return true
}

// load makes the row with a new key pair at the first call, because the page shows the public key
// before anything else is set.
func (s *Service) load(ctx context.Context) (*sqlcgen.DatabaseCopySetting, error) {
	row, err := s.queries.GetDatabaseCopySettings(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		_, key, keyErr := ed25519.GenerateKey(nil)
		if keyErr != nil {
			return row, fmt.Errorf("make the SSH key: %w", keyErr)
		}
		sealed, sealErr := s.cipher.Seal(privateKeyPurpose, key.Seed())
		if sealErr != nil {
			return row, fmt.Errorf("protect the SSH key: %w", sealErr)
		}
		if err := s.queries.CreateDatabaseCopySettings(ctx, sealed); err != nil {
			return row, fmt.Errorf("store the settings of the database copy: %w", err)
		}
		row, err = s.queries.GetDatabaseCopySettings(ctx)
	}
	if err != nil {
		return row, fmt.Errorf("read the settings of the database copy: %w", err)
	}
	return row, nil
}

func (s *Service) privateKey(row *sqlcgen.DatabaseCopySetting) (ed25519.PrivateKey, error) {
	seed, err := s.cipher.Open(privateKeyPurpose, row.PrivateKeyCiphertext)
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, errors.New("the stored SSH key cannot be opened with security.data-key")
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

func (s *Service) settings(row *sqlcgen.DatabaseCopySetting) (Settings, error) {
	key, err := s.privateKey(row)
	if err != nil {
		return Settings{}, err
	}
	public, err := ssh.NewPublicKey(key.Public())
	if err != nil {
		return Settings{}, fmt.Errorf("read the public SSH key: %w", err)
	}
	settings := Settings{
		Enabled: row.Enabled, MinuteOfDay: int(row.MinuteOfDay), Host: row.Host, Port: int(row.Port),
		Username: row.Username, Folder: row.Folder, PasswordSet: row.PasswordCiphertext != nil,
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(public))) + " teldrive",
	}
	if row.HostKey.Valid {
		settings.HostKeyFingerprint, err = fingerprint(row.HostKey.String)
	}
	if row.TestedAt.Valid {
		settings.TestedAt = &row.TestedAt.Time
	}
	return settings, err
}

func fingerprint(hostKey string) (string, error) {
	key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(hostKey))
	if err != nil {
		return "", fmt.Errorf("read the stored host key: %w", err)
	}
	return key.Type() + " " + ssh.FingerprintSHA256(key), nil
}

func (in *SettingsInput) normalize() error {
	in.Host, in.Username, in.Folder = strings.TrimSpace(in.Host), strings.TrimSpace(in.Username), strings.TrimSpace(in.Folder)
	switch {
	case in.MinuteOfDay < 0 || in.MinuteOfDay >= 24*60:
		return fmt.Errorf("%w: the time is not within a day", ErrInvalidSettings)
	case in.Port < 1 || in.Port > 65535:
		return fmt.Errorf("%w: the port is not between 1 and 65535", ErrInvalidSettings)
	case in.Host != "" && !hostPattern.MatchString(in.Host):
		return fmt.Errorf("%w: the host is a name or an address, without a scheme and port", ErrInvalidSettings)
	case len(in.Username) > 255 || strings.ContainsFunc(in.Username, isControl):
		return fmt.Errorf("%w: the user name", ErrInvalidSettings)
	case len(in.Folder) > 4096 || strings.ContainsFunc(in.Folder, isControl):
		return fmt.Errorf("%w: the folder", ErrInvalidSettings)
	case in.Password != nil && utf8.RuneCountInString(*in.Password) < minPasswordLength:
		return fmt.Errorf("%w: the password needs at least %d characters", ErrInvalidSettings, minPasswordLength)
	case in.Password != nil && (len(*in.Password) > 1024 || strings.ContainsFunc(*in.Password, isControl)):
		return fmt.Errorf("%w: the password", ErrInvalidSettings)
	}
	if in.Folder != "" {
		in.Folder = path.Clean(in.Folder)
	}
	return nil
}

func isControl(r rune) bool { return r < ' ' || r == 0x7f || r == utf8.RuneError }

// Save stores the settings. The copy can be turned on only after a good test of the same machine,
// user and folder.
func (s *Service) Save(ctx context.Context, in SettingsInput) (Settings, error) {
	if err := in.normalize(); err != nil {
		return Settings{}, err
	}
	row, err := s.load(ctx)
	if err != nil {
		return Settings{}, err
	}
	params := sqlcgen.UpdateDatabaseCopySettingsParams{
		Enabled: in.Enabled, MinuteOfDay: int16(in.MinuteOfDay), Host: in.Host, Port: int32(in.Port), Username: in.Username, Folder: in.Folder,
	}
	if in.Password != nil {
		if params.PasswordCiphertext, err = s.cipher.Seal(passwordPurpose, []byte(*in.Password)); err != nil {
			return Settings{}, fmt.Errorf("protect the password: %w", err)
		}
	}
	if in.Enabled {
		switch {
		case in.Host == "" || in.Username == "" || in.Folder == "" || in.Password == nil && row.PasswordCiphertext == nil:
			return Settings{}, ErrNotConfigured
		case !row.TestedAt.Valid || row.Host != in.Host || int(row.Port) != in.Port || row.Username != in.Username || row.Folder != in.Folder:
			return Settings{}, ErrNotTested
		}
	}
	before := row
	if row, err = s.queries.UpdateDatabaseCopySettings(ctx, params); err != nil {
		return Settings{}, fmt.Errorf("store the settings of the database copy: %w", err)
	}
	// Without values: whoever reads the log learns that it happened, not where the copies are.
	if before.Host != row.Host || before.Port != row.Port || before.Username != row.Username || before.Folder != row.Folder {
		s.logger.Info("database_copy.target_changed")
	}
	if in.Password != nil {
		s.logger.Info("database_copy.password_changed")
	}
	s.logSwitch(before.Enabled, row.Enabled)
	return s.settings(row)
}

func (s *Service) logSwitch(before, after bool) {
	switch {
	case after && !before:
		s.logger.Info("database_copy.turned_on")
	case before && !after:
		s.logger.Info("database_copy.turned_off")
	}
}

// ForgetHostKey is for a machine that was set up anew. The copy is off until the next test.
func (s *Service) ForgetHostKey(ctx context.Context) error {
	before, err := s.load(ctx)
	if err != nil {
		return err
	}
	if err := s.queries.ForgetDatabaseCopyHostKey(ctx); err != nil {
		return fmt.Errorf("forget the host key: %w", err)
	}
	s.logger.Info("database_copy.host_key_forgotten")
	s.logSwitch(before.Enabled, false)
	return nil
}

func (s *Service) target(row *sqlcgen.DatabaseCopySetting) (target, error) {
	if row.Host == "" || row.Username == "" || row.Folder == "" {
		return target{}, ErrNotConfigured
	}
	key, err := s.privateKey(row)
	if err != nil {
		return target{}, err
	}
	return target{host: row.Host, port: int(row.Port), username: row.Username, folder: row.Folder, key: key, hostKey: row.HostKey.String}, nil
}

// Test logs in and does with a small file what a copy does. A host key that is not known yet is
// stored only if trust is its fingerprint; from then on only a machine with this key gets a copy.
// The fingerprint in the result is that of the key that the machine shows, also after an error.
func (s *Service) Test(ctx context.Context, trust string) (TestResult, error) {
	row, err := s.load(ctx)
	if err != nil {
		return TestResult{}, err
	}
	to, err := s.target(row)
	if err != nil {
		return TestResult{}, err
	}
	conn, unlock, err := s.lock(ctx)
	if err != nil {
		return TestResult{}, err
	}
	defer unlock()
	var result TestResult
	other, err := to.dial(ctx)
	if err != nil {
		if changed, ok := errors.AsType[*changedHostKeyError](err); ok {
			result.HostKeyFingerprint = changed.shown
		}
		return result, err
	}
	defer other.close()
	if result.HostKeyFingerprint, err = fingerprint(other.hostKey); err != nil {
		return TestResult{}, err
	}
	if to.hostKey == "" && trust != "" && trust != result.HostKeyFingerprint {
		return result, &changedHostKeyError{shown: result.HostKeyFingerprint}
	}
	if err := other.probe(row.FileID); err != nil {
		return result, errors.Join(ctx.Err(), err)
	}
	if free, err := other.freeBytes(); err == nil {
		result.FreeBytes = &free
	}
	if to.hostKey == "" && trust == "" {
		return result, nil
	}
	stored, err := sqlcgen.New(conn).RecordDatabaseCopyTest(ctx, sqlcgen.RecordDatabaseCopyTestParams{
		HostKey: dbtypes.Text(other.hostKey), Host: row.Host, Port: row.Port, Username: row.Username, Folder: row.Folder,
	})
	if err != nil {
		return result, fmt.Errorf("record the test: %w", err)
	}
	if stored == 0 {
		return result, fmt.Errorf("%w: they changed during the test", ErrNotTested)
	}
	if to.hostKey == "" {
		s.logger.Info("database_copy.host_key_trusted")
	}
	result.Trusted = true
	return result, nil
}

// DownloadName is no name that prune knows, so a download may lie in the folder of the copies.
func DownloadName(at time.Time) string {
	return "teldrive-" + at.UTC().Format(stampLayout) + copySuffix
}

func (s *Service) password(row *sqlcgen.DatabaseCopySetting) (string, error) {
	if row.PasswordCiphertext == nil {
		return "", ErrNotConfigured
	}
	password, err := s.cipher.Open(passwordPurpose, row.PasswordCiphertext)
	if err != nil {
		return "", errors.New("the stored password cannot be opened with security.data-key")
	}
	return string(password), nil
}

// Write writes a copy with the stored password to dst, for a download. The copy is good only if no
// error comes back.
func (s *Service) Write(ctx context.Context, dst io.Writer) error {
	row, err := s.load(ctx)
	if err != nil {
		return err
	}
	password, err := s.password(row)
	if err != nil {
		return err
	}
	conn, unlock, err := s.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	_, err = s.export(ctx, conn, password, dst)
	s.logger.Info("database_copy.downloaded", "complete", err == nil)
	return err
}

func (s *Service) export(ctx context.Context, conn *pgxpool.Conn, password string, dst io.Writer) (Manifest, error) {
	recipient, err := s.recipient(password)
	if err != nil {
		return Manifest{}, fmt.Errorf("use the password: %w", err)
	}
	return export(ctx, conn.Conn(), s.schema, s.version, s.keys, recipient, dst)
}

// Start begins a copy and returns at once. Status tells how it goes.
func (s *Service) Start(ctx context.Context) (Run, error) { return s.start(ctx, false) }

func (s *Service) start(ctx context.Context, scheduled bool) (_ Run, err error) {
	row, err := s.load(ctx)
	if err != nil {
		return Run{}, err
	}
	password, err := s.password(row)
	if err != nil {
		return Run{}, err
	}
	to, err := s.target(row)
	if err != nil {
		return Run{}, err
	}
	if to.hostKey == "" {
		return Run{}, ErrHostKeyUnknown
	}
	conn, unlock, err := s.lock(ctx)
	if err != nil {
		return Run{}, err
	}
	defer func() {
		if err != nil {
			unlock()
		}
	}()
	id := uuid.New()
	stored, err := sqlcgen.New(conn).InsertDatabaseCopyRun(ctx, sqlcgen.InsertDatabaseCopyRunParams{
		ID: dbtypes.UUID(id), Scheduled: scheduled, FileName: copyName(row.FileID, time.Now()),
	})
	if err != nil {
		return Run{}, fmt.Errorf("record the database copy: %w", err)
	}
	progress := &progress{id: id}
	s.current.Store(progress)
	begun := s.background(func() {
		defer func() {
			s.current.Store(nil) // if the end was not recorded, the next lock marks the run as interrupted
			unlock()
		}()
		ctx, cancel := context.WithTimeout(s.base, maxCopyTime)
		defer cancel()
		size, rows, err := s.copy(ctx, conn, to, password, row.FileID, stored.FileName, progress)
		if err != nil {
			err = errors.Join(ctx.Err(), err)
		}
		s.finish(context.WithoutCancel(ctx), conn, stored, size, rows, err)
	})
	if !begun {
		return Run{}, fmt.Errorf("start the database copy: %w", context.Canceled)
	}
	return runFromRow(stored), nil
}

// lock admits one copy at a time for this database, also among several servers. A run that is still
// marked as running belongs to a process that ended.
func (s *Service) lock(ctx context.Context) (*pgxpool.Conn, func(), error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to the database: %w", err)
	}
	var locked bool
	name := "teldrive/database-copy/" + s.schema
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", name).Scan(&locked); err != nil {
		conn.Release()
		return nil, nil, fmt.Errorf("lock the database copy: %w", err)
	}
	if !locked {
		conn.Release()
		return nil, nil, ErrRunning
	}
	unlock := func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTime)
		defer cancel()
		if _, err := conn.Exec(ctx, "SELECT pg_advisory_unlock(hashtextextended($1, 0))", name); err != nil {
			_ = conn.Conn().Close(ctx) // the lock ends with the connection
		}
		conn.Release()
	}
	if err := sqlcgen.New(conn).InterruptDatabaseCopyRuns(ctx); err != nil {
		unlock()
		return nil, nil, fmt.Errorf("record the database copy: %w", err)
	}
	return conn, unlock, nil
}

func (s *Service) copy(ctx context.Context, conn *pgxpool.Conn, to target, password, fileID, name string, progress *progress) (size, rows int64, err error) {
	other, err := to.dial(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer other.close()
	// Before the new file, as they can be what fills the disk. Nobody else writes them: the caller has the lock.
	stale, err := other.list(ctx, stalePattern(fileID))
	if err != nil {
		return 0, 0, err
	}
	if err := other.remove(stale); err != nil {
		s.logger.Warn("database_copy.old_copies_kept", "error", err)
	}
	size, manifest, err := other.send(ctx, name, func(dst io.Writer) (Manifest, error) {
		return s.export(ctx, conn, password, io.MultiWriter(dst, counter{&progress.sent}))
	}, func(src io.Reader) (Manifest, error) {
		_, manifest, err := Verify(io.TeeReader(src, counter{&progress.checked}), password)
		return manifest, err
	})
	if err != nil {
		return 0, 0, err
	}
	last, err := sqlcgen.New(conn).GetLastGoodDatabaseCopyRun(ctx)
	if err == nil || errors.Is(err, pgx.ErrNoRows) {
		err = other.prune(ctx, fileID, name, last.FileName)
	}
	if err != nil {
		s.logger.Warn("database_copy.old_copies_kept", "error", err)
	}
	return size, manifest.Rows(), nil
}

type counter struct{ *atomic.Int64 }

func (c counter) Write(p []byte) (int, error) {
	c.Add(int64(len(p)))
	return len(p), nil
}

func (s *Service) finish(ctx context.Context, conn *pgxpool.Conn, run *sqlcgen.DatabaseCopyRun, size, rows int64, err error) {
	ctx, cancel := context.WithTimeout(ctx, cleanupTime)
	defer cancel()
	params := sqlcgen.FinishDatabaseCopyRunParams{ID: run.ID, State: "succeeded"}
	if err == nil {
		params.SizeBytes, params.RowCount = pgtype.Int8{Int64: size, Valid: true}, pgtype.Int8{Int64: rows, Valid: true}
		s.logger.Info("database_copy.succeeded", "file", run.FileName, "bytes", size, "rows", rows)
	} else {
		params.State = "failed"
		params.ErrorCode, params.ErrorMessage = dbtypes.Text(ErrorCode(err)), dbtypes.Text(ErrorText(err))
		s.logger.Error("database_copy.failed", "code", ErrorCode(err), "error", err)
	}
	queries := s.queries
	if !conn.Conn().IsClosed() {
		queries = sqlcgen.New(conn)
	}
	if err := queries.FinishDatabaseCopyRun(ctx, params); err != nil {
		s.logger.Error("database_copy.result_not_recorded", "error", err)
	}
}

// ErrorText is the detail of a failure, which can hold words of the other machine.
func ErrorText(err error) string {
	const limit = 1000
	text := err.Error()
	if len(text) > limit {
		text = text[:limit]
	}
	return strings.ToValidUTF8(strings.ReplaceAll(text, "\x00", ""), "")
}

func (s *Service) Status(ctx context.Context) (Status, error) {
	row, err := s.load(ctx)
	if err != nil {
		return Status{}, err
	}
	var status Status
	if status.Settings, err = s.settings(row); err != nil {
		return Status{}, err
	}
	if status.Runs, err = s.lastRuns(ctx, shownRuns); err != nil {
		return Status{}, err
	}
	if status.LastGood, err = s.lastGood(ctx); err != nil {
		return Status{}, err
	}
	status.Hold, err = WorkersHeld(ctx, s.pool)
	return status, err
}

func (s *Service) Health(ctx context.Context) (Health, error) {
	var health Health
	row, err := s.queries.GetDatabaseCopySettings(ctx)
	switch {
	case err == nil:
		health.Enabled, health.ChangedAt = row.Enabled, row.UpdatedAt.Time
	case !errors.Is(err, pgx.ErrNoRows):
		return Health{}, fmt.Errorf("read the settings of the database copy: %w", err)
	}
	runs, err := s.lastRuns(ctx, 1)
	if err != nil {
		return Health{}, err
	}
	if len(runs) > 0 {
		health.Last = &runs[0]
	}
	if health.LastGood, err = s.lastGood(ctx); err != nil {
		return Health{}, err
	}
	now, err := s.queries.GetDatabaseTime(ctx)
	if err != nil {
		return Health{}, fmt.Errorf("read the time of the database: %w", err)
	}
	health.Now = now.Time
	health.Hold, err = WorkersHeld(ctx, s.pool)
	return health, err
}

func (s *Service) lastRuns(ctx context.Context, limit int32) ([]Run, error) {
	current := s.current.Load() // before the rows: a copy that starts now is not one that was left
	rows, err := s.queries.ListDatabaseCopyRuns(ctx, limit)
	if err != nil {
		return nil, fmt.Errorf("list database copies: %w", err)
	}
	runs := runsFromRows(rows)
	if len(runs) == 0 || runs[0].State != "running" {
		return runs, nil
	}
	if current != nil && current.id == runs[0].ID {
		runs[0].Progress = &Progress{SentBytes: current.sent.Load(), CheckedBytes: current.checked.Load()}
		return runs, nil
	}
	// Another server makes this copy and has the lock, or the process ended and nobody has it.
	_, unlock, err := s.lock(ctx)
	if errors.Is(err, ErrRunning) {
		return runs, nil
	}
	if err != nil {
		return nil, err
	}
	unlock()
	if rows, err = s.queries.ListDatabaseCopyRuns(ctx, limit); err != nil {
		return nil, fmt.Errorf("list database copies: %w", err)
	}
	return runsFromRows(rows), nil
}

func (s *Service) lastGood(ctx context.Context) (*Run, error) {
	row, err := s.queries.GetLastGoodDatabaseCopyRun(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find the last good database copy: %w", err)
	}
	run := runFromRow(row)
	return &run, nil
}

func runsFromRows(rows []*sqlcgen.DatabaseCopyRun) []Run {
	runs := make([]Run, len(rows))
	for i, row := range rows {
		runs[i] = runFromRow(row)
	}
	return runs
}

func runFromRow(row *sqlcgen.DatabaseCopyRun) Run {
	run := Run{
		ID: uuid.UUID(row.ID.Bytes), Scheduled: row.Scheduled, State: row.State, StartedAt: row.StartedAt.Time,
		FileName: row.FileName, ErrorCode: row.ErrorCode.String, ErrorMessage: row.ErrorMessage.String,
	}
	if row.FinishedAt.Valid {
		run.FinishedAt = &row.FinishedAt.Time
	}
	if row.SizeBytes.Valid {
		run.SizeBytes = &row.SizeBytes.Int64
	}
	if row.RowCount.Valid {
		run.Rows = &row.RowCount.Int64
	}
	return run
}

// Schedule starts the daily copies until Close.
func (s *Service) Schedule() {
	s.background(func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			if err := s.startIfDue(s.base); err != nil && !errors.Is(err, ErrRunning) && s.base.Err() == nil {
				s.logger.Error("database_copy.not_started", "error", err)
			}
			select {
			case <-s.base.Done():
				return
			case <-ticker.C:
			}
		}
	})
}

func (s *Service) startIfDue(ctx context.Context) error {
	row, err := s.queries.GetDatabaseCopySettings(ctx)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !row.Enabled {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the settings of the database copy: %w", err)
	}
	var lastGood, last time.Time
	runs, err := s.queries.ListDatabaseCopyRuns(ctx, 1)
	if err != nil {
		return fmt.Errorf("list database copies: %w", err)
	}
	if len(runs) > 0 {
		last = runs[0].StartedAt.Time
	}
	good, err := s.queries.GetLastGoodDatabaseCopyRun(ctx)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("find the last good database copy: %w", err)
	}
	if err == nil {
		lastGood = good.StartedAt.Time
	}
	// The database dates the runs, so its clock tells how long ago they were.
	now, err := s.queries.GetDatabaseTime(ctx)
	if err != nil {
		return fmt.Errorf("read the time of the database: %w", err)
	}
	if !due(now.Time, int(row.MinuteOfDay), lastGood, last) {
		return nil
	}
	_, err = s.start(ctx, true)
	return err
}

// due says whether the last time of day has passed without a good copy. A server that was off
// catches up, and a failed copy is repeated every hour. A time in the future comes from a clock that
// was wrong and counts as none.
func due(now time.Time, minuteOfDay int, lastGood, last time.Time) bool {
	now = now.UTC()
	slot := time.Date(now.Year(), now.Month(), now.Day(), 0, minuteOfDay, 0, 0, time.UTC)
	if slot.After(now) {
		slot = slot.AddDate(0, 0, -1)
	}
	return (lastGood.Before(slot) || lastGood.After(now)) && (now.Sub(last) >= retryAfter || last.After(now))
}

// WorkersHeld returns nil unless this database was restored and its workers have to stay off.
func WorkersHeld(ctx context.Context, db sqlcgen.DBTX) (*Hold, error) {
	row, err := sqlcgen.New(db).GetRestoreHold(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read whether the workers are held after a restore: %w", err)
	}
	return &Hold{CopiedAt: row.CopiedAt.Time, RestoredAt: row.RestoredAt.Time}, nil
}

// ReleaseWorkers lets the workers start again with the next start of TelDrive. It returns nil if
// they were not held.
func ReleaseWorkers(ctx context.Context, db sqlcgen.DBTX) (*Hold, error) {
	row, err := sqlcgen.New(db).ReleaseRestoreHold(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("release the workers: %w", err)
	}
	return &Hold{CopiedAt: row.CopiedAt.Time, RestoredAt: row.RestoredAt.Time}, nil
}
