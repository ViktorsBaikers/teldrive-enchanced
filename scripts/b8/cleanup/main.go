// Command cleanup removes the Telegram messages that a disposable test server
// recorded for its own uploads, and guards the database of that server.
//
// It deletes only message IDs from remote_write_receipts of that database. It
// never lists the channel and has no deletion by range, by age or of unknown messages.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/spf13/pflag"

	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/database"
	"github.com/tgdrive/teldrive/v2/internal/localtelegram"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const maxMessages = 500

// batchSize is the most IDs that channels.getMessages and channels.deleteMessages take.
var batchSize = 100

//go:embed guard.sql
var guardSQL string

// manifest is written independently of the test database, from the sources.
type manifest struct {
	Files []manifestFile `json:"files"`
}

type manifestFile struct {
	Name     string `json:"name"`
	Messages int    `json:"messages"`
	Bytes    int64  `json:"bytes"` // as stored in Telegram
}

func connect(ctx context.Context, cfg config.Config) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, cfg.Database.URL)
	if err != nil {
		return nil, errors.New("cannot connect to the test database") // the cause may hold the URL
	}
	return conn, nil
}

// testTitle is the shape of every generated test channel name. No other channel is ever cleaned.
var testTitle = regexp.MustCompile(`^teldrive-test-[0-9a-f]{8}$`)

func installGuard(ctx context.Context, cfg config.Config, channelName string) error {
	conn, err := connect(ctx, cfg)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		var used bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM teldrive.users) OR EXISTS (SELECT 1 FROM teldrive.channels)
			OR EXISTS (SELECT 1 FROM teldrive.files) OR EXISTS (SELECT 1 FROM teldrive.remote_write_receipts)`).Scan(&used); err != nil {
			return fmt.Errorf("read the test database: %w", err)
		}
		if used {
			return errors.New("the guard goes only into a new empty database")
		}
		if _, err := tx.Exec(ctx, guardSQL); err != nil {
			return fmt.Errorf("install the guard: %w", err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO b8_guard.channel (name) VALUES ($1)", channelName); err != nil {
			return fmt.Errorf("store the test channel name: %w", err)
		}
		return nil
	})
}

func checkGuard(ctx context.Context, cfg config.Config) (int, error) {
	conn, err := connect(ctx, cfg)
	if err != nil {
		return 0, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	channels, _, _, err := inspectGuard(ctx, conn)
	return channels, err
}

// inspectGuard proves both triggers by an insert that each must reject.
func inspectGuard(ctx context.Context, conn *pgx.Conn) (channels int, channelID int64, name string, err error) {
	for _, probe := range []struct{ code, sql string }{
		{"B8001", "INSERT INTO teldrive.channel_deletion_intents (channel_id, intent_id, requested_by) VALUES (-1, gen_random_uuid(), 1)"},
		{"B8002", "INSERT INTO teldrive.channels (channel_id, user_id, name) VALUES (-1, 1, 'guard probe')"},
	} {
		tx, err := conn.Begin(ctx)
		if err != nil {
			return 0, 0, "", fmt.Errorf("check the guard: %w", err)
		}
		_, probeErr := tx.Exec(ctx, probe.sql)
		if err := tx.Rollback(ctx); err != nil {
			return 0, 0, "", fmt.Errorf("check the guard: %w", err)
		}
		var rejected *pgconn.PgError
		if !errors.As(probeErr, &rejected) || rejected.Code != probe.code {
			return 0, 0, "", fmt.Errorf("the guard %s is missing in this database", probe.code)
		}
	}
	err = conn.QueryRow(ctx, `SELECT g.name, count(c.channel_id), COALESCE(min(c.channel_id), 0)
		FROM b8_guard.channel g LEFT JOIN teldrive.channels c ON true GROUP BY g.name`).Scan(&name, &channels, &channelID)
	if err != nil {
		return 0, 0, "", fmt.Errorf("read the guard: %w", err)
	}
	if channels > 1 {
		return channels, 0, "", fmt.Errorf("the test database holds %d channels, only the test channel is allowed", channels)
	}
	return channels, channelID, name, nil
}

// requireServerStopped keeps the emulator state and the Telegram session to one process.
func requireServerStopped(ctx context.Context, conn *pgx.Conn) error {
	var others int
	for range 20 {
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid() AND backend_type = 'client backend'`).Scan(&others); err != nil {
			return fmt.Errorf("look for a running server: %w", err)
		}
		if others == 0 {
			return nil
		}
		time.Sleep(100 * time.Millisecond) // a closed connection may take a moment to go
	}
	return errors.New("the test server is still running, stop it first")
}

type recorded struct {
	file, document string
	size           int64
}

// recordedMessages returns what the database recorded and what a lost answer left unknown.
func recordedMessages(ctx context.Context, conn *pgx.Conn, channelID int64) (messages map[int64]recorded, userID int64, unknown int, err error) {
	rows, err := conn.Query(ctx, `SELECT r.user_id, r.channel_id, COALESCE(r.message_id, 0), r.part_no, r.origin_kind,
			COALESCE(s.name, f.name, ''), COALESCE(s.expected_size, f.size, -1), COALESCE(s.part_size, c.part_size, 0),
			COALESCE(s.encryption, f.encryption, false)
		FROM teldrive.remote_write_receipts r
		LEFT JOIN teldrive.upload_sessions s ON s.id = r.upload_id
		LEFT JOIN teldrive.upload_completion_receipts c ON c.upload_id = r.upload_id -- replaces the session of a completed upload
		LEFT JOIN teldrive.files f ON f.id = c.file_id
		WHERE r.row_kind = 'message_attempt' AND r.state <> 'deleted' ORDER BY r.message_id`)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read the recorded messages: %w", err)
	}
	defer rows.Close()
	messages = make(map[int64]recorded)
	for rows.Next() {
		var owner, channel, id, part, size, partSize int64
		var origin, name string
		var encrypted bool
		if err := rows.Scan(&owner, &channel, &id, &part, &origin, &name, &size, &partSize, &encrypted); err != nil {
			return nil, 0, 0, fmt.Errorf("read the recorded messages: %w", err)
		}
		if channel != channelID {
			return nil, 0, 0, errors.New("a message is recorded in another channel")
		}
		if userID != 0 && owner != userID {
			return nil, 0, 0, errors.New("the messages belong to more than one user")
		}
		userID = owner
		if id == 0 {
			unknown++
			continue
		}
		plain := min(partSize, size-(part-1)*partSize)
		if origin != "upload" || name == "" || plain <= 0 {
			return nil, 0, 0, errors.New("a recorded message has no upload with a known size")
		}
		m := recorded{file: name, document: fmt.Sprintf("%s.%03d", name, part), size: plain}
		if part == 1 && size <= partSize {
			m.document = name
		}
		if encrypted {
			m.size = contentcrypto.EncryptedSize(plain)
		}
		messages[id] = m
	}
	return messages, userID, unknown, rows.Err()
}

func compareManifest(messages map[int64]recorded, want manifest) (map[string]manifestFile, error) {
	have := make(map[string]manifestFile)
	for _, m := range messages {
		f := have[m.file]
		have[m.file] = manifestFile{Name: m.file, Messages: f.Messages + 1, Bytes: f.Bytes + m.size}
	}
	expected := make(map[string]manifestFile)
	for _, f := range want.Files {
		if _, twice := expected[f.Name]; twice {
			return have, errors.New("the manifest names a file twice")
		}
		expected[f.Name] = f
	}
	if !maps.Equal(have, expected) {
		return have, errors.New("the recorded messages differ from the manifest")
	}
	return have, nil
}

func cleanup(ctx context.Context, cfg config.Config, want manifest, remove bool, out io.Writer, wrap func(tg.Invoker) tg.Invoker) error {
	conn, err := connect(ctx, cfg)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := requireServerStopped(ctx, conn); err != nil {
		return err
	}
	channels, channelID, title, err := inspectGuard(ctx, conn)
	if err != nil {
		return err
	}
	if channels == 0 {
		return errors.New("the test database has no channel")
	}
	messages, userID, unknown, err := recordedMessages(ctx, conn, channelID)
	if err != nil {
		return err
	}
	files, mismatch := compareManifest(messages, want)
	var size int64
	for _, name := range slices.Sorted(maps.Keys(files)) {
		f := files[name]
		size += f.Bytes
		fmt.Fprintf(out, "%s: %d messages, %d bytes\n", name, f.Messages, f.Bytes)
	}
	fmt.Fprintf(out, "recorded: %d messages, %d bytes\n", len(messages), size)
	if unknown > 0 {
		fmt.Fprintf(out, "uploads with an unknown outcome: %d; a message may be left in the channel, it is not deleted here\n", unknown)
	}
	if mismatch != nil {
		return mismatch
	}
	if len(messages) > maxMessages {
		return fmt.Errorf("%d messages are more than the limit of %d", len(messages), maxMessages)
	}
	if len(messages) == 0 {
		return nil
	}
	runner, closeRunner, err := newRunner(ctx, cfg, wrap)
	if err != nil {
		return err
	}
	defer closeRunner()
	return runner.Run(ctx, userID, telegramstore.OperationManage, func(ctx context.Context, api *tg.Client) error {
		return removeMessages(ctx, api, channelID, title, messages, remove, out)
	})
}

func removeMessages(ctx context.Context, api *tg.Client, channelID int64, title string, messages map[int64]recorded, remove bool, out io.Writer) error {
	found, err := testChannel(ctx, api, channelID, title)
	if err != nil {
		return err
	}
	channel := found.AsInput()
	// Check everything before the first deletion.
	var present []int
	for ids := range slices.Chunk(slices.Sorted(maps.Keys(messages)), batchSize) {
		found, err := ourMessages(ctx, api, channel, ids, messages)
		if err != nil {
			return err
		}
		present = append(present, found...)
	}
	fmt.Fprintf(out, "in the channel and ours by name and size: %d messages\n", len(present))
	if !remove {
		fmt.Fprintln(out, "dry run, nothing was deleted")
		return nil
	}
	deleted := 0
	for ids := range slices.Chunk(present, batchSize) {
		if _, err := api.ChannelsDeleteMessages(ctx, &tg.ChannelsDeleteMessagesRequest{Channel: channel, ID: ids}); err != nil {
			fmt.Fprintf(out, "stopped, confirmed deletions: %d messages\n", deleted)
			return fmt.Errorf("delete messages: %w", err)
		}
		check := make([]int64, len(ids))
		for i, id := range ids {
			check[i] = int64(id)
		}
		left, err := ourMessages(ctx, api, channel, check, messages)
		if err != nil {
			return err
		}
		if len(left) != 0 {
			return fmt.Errorf("%d messages are still there after their deletion", len(left))
		}
		deleted += len(ids)
	}
	fmt.Fprintf(out, "deleted: %d messages\n", deleted)
	return nil
}

func testChannel(ctx context.Context, api *tg.Client, channelID int64, title string) (*tg.Channel, error) {
	if !testTitle.MatchString(title) {
		return nil, errors.New("the channel title is not a generated test title")
	}
	response, err := api.ChannelsGetChannels(ctx, []tg.InputChannelClass{&tg.InputChannel{ChannelID: channelID}})
	if err != nil {
		return nil, fmt.Errorf("find the test channel: %w", err)
	}
	for _, chat := range response.GetChats() {
		if channel, ok := chat.(*tg.Channel); ok && channel.ID == channelID && channel.Title == title {
			return channel, nil
		}
	}
	return nil, errors.New("the recorded channel is not the test channel")
}

// ourMessages returns the IDs that still exist. A message without our document
// name and size is an error: then the records are wrong and nothing may be deleted.
func ourMessages(ctx context.Context, api *tg.Client, channel *tg.InputChannel, ids []int64, messages map[int64]recorded) ([]int, error) {
	request := &tg.ChannelsGetMessagesRequest{Channel: channel}
	for _, id := range ids {
		request.ID = append(request.ID, &tg.InputMessageID{ID: int(id)})
	}
	response, err := api.ChannelsGetMessages(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("read messages: %w", err)
	}
	modified, ok := response.AsModified()
	if !ok {
		return nil, errors.New("read messages: unexpected answer")
	}
	var present []int
	for _, item := range modified.GetMessages() {
		if _, gone := item.(*tg.MessageEmpty); gone {
			continue
		}
		message, ok := item.(*tg.Message)
		if !ok || !isOurs(message, channel.ChannelID, messages) {
			return nil, errors.New("a recorded message is not ours, nothing more is deleted")
		}
		present = append(present, message.ID)
	}
	return present, nil
}

func isOurs(message *tg.Message, channelID int64, messages map[int64]recorded) bool {
	want, known := messages[int64(message.ID)]
	peer, inChannel := message.PeerID.(*tg.PeerChannel)
	media, hasMedia := message.Media.(*tg.MessageMediaDocument)
	if !known || !inChannel || peer.ChannelID != channelID || !hasMedia {
		return false
	}
	document, ok := media.Document.(*tg.Document)
	return ok && document.Size == want.size && slices.ContainsFunc(document.Attributes, func(a tg.DocumentAttributeClass) bool {
		name, ok := a.(*tg.DocumentAttributeFilename)
		return ok && name.FileName == want.document
	})
}

func newRunner(ctx context.Context, cfg config.Config, wrap func(tg.Invoker) tg.Invoker) (telegramstore.Runner, func(), error) {
	if cfg.Telegram.Backend == "filesystem" {
		server, err := localtelegram.Open(cfg.Telegram.LocalRoot)
		if err != nil {
			return nil, nil, err
		}
		return emulator{tg.NewClient(wrap(server))}, func() {}, nil
	}
	cipher, err := secureblob.New(cfg.Security.DataKey)
	if err != nil {
		return nil, nil, fmt.Errorf("create the session cipher: %w", err)
	}
	factory, err := newFactory(cfg)
	if err != nil {
		return nil, nil, err
	}
	pool, err := database.Open(ctx, cfg.Database)
	if err != nil {
		return nil, nil, errors.New("cannot open the test database")
	}
	provider, err := telegramstore.NewDatabaseClientProvider(pool, cipher, factory)
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	return telegramstore.ClientRunner{Provider: provider, Factory: factory}, pool.Close, nil
}

func newFactory(cfg config.Config) (*telegramstore.Factory, error) {
	// Any flood wait is longer than FloodWaitMaxWait, so the first one ends the run.
	return telegramstore.NewFactory(telegramstore.FactoryConfig{
		AppID: cfg.Telegram.AppID, AppHash: cfg.Telegram.AppHash,
		Device: telegram.DeviceConfig{
			DeviceModel: cfg.Telegram.DeviceModel, SystemVersion: cfg.Telegram.SystemVersion,
			AppVersion: cfg.Telegram.AppVersion, LangCode: cfg.Telegram.LanguageCode,
			SystemLangCode: cfg.Telegram.SystemLanguageCode, LangPack: cfg.Telegram.LanguagePack,
		},
		DialTimeout: cfg.Telegram.DialTimeout, FloodWaitMaxWait: time.Nanosecond,
	})
}

type emulator struct{ api *tg.Client }

func (e emulator) Run(ctx context.Context, _ int64, _ telegramstore.Operation, fn func(context.Context, *tg.Client) error) error {
	return fn(ctx, e.api)
}

func readManifest(name string) (m manifest, err error) {
	file, err := os.Open(name)
	if err != nil {
		return m, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&m); err != nil {
		return m, fmt.Errorf("read the manifest: %w", err)
	}
	return m, nil
}

// loadConfig takes the environment only. The usual search would find the
// configuration of a production server in the home directory.
func loadConfig() (cfg config.Config, err error) {
	empty, err := os.MkdirTemp("", "b8-cleanup-")
	if err != nil {
		return cfg, err
	}
	defer os.RemoveAll(empty)
	if err := os.Setenv("HOME", empty); err != nil {
		return cfg, err
	}
	if err := os.Chdir(empty); err != nil {
		return cfg, err
	}
	defer os.Chdir("/")
	loader, flags := config.NewLoader(), pflag.NewFlagSet("cleanup", pflag.ContinueOnError)
	loader.RegisterFlags(flags)
	return loader.Load(flags)
}

func run(ctx context.Context, args []string, out io.Writer) error {
	const usage = "usage: cleanup install-guard -channel-name NAME | check-guard | plan -manifest FILE | delete -manifest FILE" +
		" | bots-add -file TOKENS -skip N -count N | bots-login | bots-admit | bots-names -file NEW | bots-admitted | bots-check"
	if len(args) == 0 {
		return errors.New(usage)
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	channelName := flags.String("channel-name", "", "exact title of the new test channel")
	manifestFile := flags.String("manifest", "", "JSON manifest of the uploads of this session")
	file := flags.String("file", "", "0600 file with one bot token per line, or the new file for the names")
	skip := flags.Int("skip", 0, "bots with the lowest IDs that are left out")
	count := flags.Int("count", 0, "bots to take")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New(usage)
	}
	var want manifest
	if args[0] == "plan" || args[0] == "delete" {
		name, err := filepath.Abs(*manifestFile)
		if err != nil {
			return err
		}
		if want, err = readManifest(name); err != nil {
			return err
		}
	}
	if *file != "" {
		name, err := filepath.Abs(*file) // loadConfig changes the directory
		if err != nil {
			return err
		}
		*file = name
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	switch args[0] {
	case "install-guard":
		return installGuard(ctx, cfg, *channelName)
	case "check-guard":
		channels, err := checkGuard(ctx, cfg)
		if err == nil {
			fmt.Fprintf(out, "guard in place, channels: %d\n", channels)
		}
		return err
	case "bots-add", "bots-login", "bots-admit", "bots-names", "bots-admitted", "bots-check":
		return runBots(ctx, cfg, args[0], *file, *skip, *count, out)
	case "plan", "delete":
		return cleanup(ctx, cfg, want, args[0] == "delete", out, func(next tg.Invoker) tg.Invoker { return next })
	}
	return errors.New(usage)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	err := run(ctx, os.Args[1:], os.Stdout)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "cleanup:", err)
		os.Exit(1)
	}
}
