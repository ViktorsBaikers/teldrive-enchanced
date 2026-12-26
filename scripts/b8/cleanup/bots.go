package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/botgateway"
	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/database"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// The test may borrow bots of a running server. So nothing here ends a session
// or changes a token, every bot logs in once with its own new key, and the only
// rights that change are those in the test channel.

// botStep is one command on the stored bots. The test server must be stopped,
// because a bot key belongs to one process at a time.
type botStep struct {
	pool      *pgxpool.Pool
	userID    int64
	channelID int64
	title     string
	pause     time.Duration
	out       io.Writer
}

func openBotStep(ctx context.Context, cfg config.Config, out io.Writer) (*botStep, error) {
	conn, err := connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := requireServerStopped(ctx, conn); err != nil {
		return nil, err
	}
	channels, channelID, title, err := inspectGuard(ctx, conn)
	if err != nil {
		return nil, err
	}
	if channels != 1 {
		return nil, errors.New("the test database has no channel")
	}
	s := &botStep{channelID: channelID, title: title, pause: 3 * time.Second, out: out}
	users, err := conn.Query(ctx, "SELECT user_id FROM teldrive.users LIMIT 2")
	if err != nil {
		return nil, fmt.Errorf("read the user: %w", err)
	}
	ids, err := pgx.CollectRows(users, pgx.RowTo[int64])
	if err != nil || len(ids) != 1 {
		return nil, errors.New("expected one user in the test database")
	}
	s.userID = ids[0]
	if s.pool, err = database.Open(ctx, cfg.Database); err != nil {
		return nil, errors.New("cannot open the test database")
	}
	return s, nil
}

// readTokens returns count tokens after the first skip ones in the order of the
// bot ID. No error repeats a part of the file.
func readTokens(name string, skip, count int) ([]string, error) {
	info, err := os.Lstat(name)
	if err != nil {
		return nil, errors.New("the token file is missing")
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return nil, errors.New("the token file must be a regular file with the mode 0600")
	}
	body, err := os.ReadFile(name)
	if err != nil {
		return nil, errors.New("the token file is not readable")
	}
	type entry struct {
		id    int64
		token string
	}
	var all []entry
	for i, line := range strings.Split(string(body), "\n") {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		id, err := bots.TokenBotID(line)
		if err != nil {
			return nil, fmt.Errorf("line %d of the token file is not a bot token", i+1)
		}
		all = append(all, entry{id, line})
	}
	slices.SortFunc(all, func(a, b entry) int { return cmp.Compare(a.id, b.id) })
	for i := range all[min(1, len(all)):] {
		if all[i].id == all[i+1].id {
			return nil, errors.New("the token file holds a bot twice")
		}
	}
	if skip < 0 || count < 1 || len(all) < skip+count {
		return nil, fmt.Errorf("the token file holds too few bots to leave out %d and take %d", skip, count)
	}
	var tokens []string
	for _, e := range all[skip : skip+count] {
		tokens = append(tokens, e.token)
	}
	return tokens, nil
}

// add stores the tokens encrypted. It sends nothing and queues no provisioning job.
func (s *botStep) add(ctx context.Context, cipher *secureblob.Cipher, tokens []string) error {
	stored, err := s.rows(ctx)
	if err != nil {
		return err
	}
	if len(stored) != 0 {
		return fmt.Errorf("the test database already has %d bots", len(stored))
	}
	service, err := bots.NewService(s.pool, cipher, noVerifier{})
	if err != nil {
		return err
	}
	rows, err := service.InsertPending(ctx, s.userID, tokens)
	if err != nil {
		return errors.New("the bots could not be stored")
	}
	fmt.Fprintf(s.out, "bots stored: %d\n", len(rows))
	return nil
}

type noVerifier struct{}

func (noVerifier) Verify(context.Context, string) (bots.Identity, error) {
	return bots.Identity{}, bots.ErrInvalidInput
}

func (s *botStep) rows(ctx context.Context) ([]*sqlcgen.Bot, error) {
	queries := sqlcgen.New(s.pool)
	ids, err := queries.ListBotIDs(ctx, s.userID)
	if err != nil {
		return nil, fmt.Errorf("list the bots: %w", err)
	}
	var rows []*sqlcgen.Bot
	for _, id := range ids {
		row, err := queries.GetBot(ctx, sqlcgen.GetBotParams{UserID: s.userID, BotID: id})
		if err != nil {
			return nil, fmt.Errorf("read a bot: %w", err)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// each runs fn for every bot that todo selects, one after the other, and stops at the first error.
func (s *botStep) each(ctx context.Context, done string, todo func(*sqlcgen.Bot) bool, fn func(*sqlcgen.Bot) error) error {
	rows, err := s.rows(ctx)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errors.New("the test database has no bots")
	}
	sent := false
	for i, row := range rows {
		if !todo(row) {
			continue
		}
		if sent {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s.pause):
			}
		}
		sent = true
		if err := fn(row); err != nil {
			return fmt.Errorf("bot %d of %d: %w", i+1, len(rows), publicError(err))
		}
	}
	fmt.Fprintf(s.out, "bots %s: %d\n", done, len(rows))
	return nil
}

// publicError keeps the name of the Telegram error. The full text may hold an account ID.
func publicError(err error) error {
	var private botError
	if rpc, ok := tgerr.As(err); ok {
		return fmt.Errorf("rpc error code %d: %s (%d)", rpc.Code, rpc.Type, rpc.Argument)
	} else if errors.As(err, &private) {
		return private
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errors.New("the request to Telegram failed")
}

type botError string

func (e botError) Error() string { return string(e) }

// login makes one new session for each bot. The test server uses it later, so it does not log in again.
func (s *botStep) login(ctx context.Context, verify func(context.Context, *sqlcgen.Bot) (bots.Identity, error)) error {
	return s.each(ctx, "logged in", func(b *sqlcgen.Bot) bool { return !b.Username.Valid }, func(b *sqlcgen.Bot) error {
		identity, err := verify(ctx, b)
		if err != nil {
			return err
		}
		if identity.ID != b.BotID || identity.Username == "" {
			return botError("the token belongs to another bot or the bot has no name")
		}
		_, err = s.pool.Exec(ctx, "UPDATE teldrive.bots SET username = $1 WHERE bot_id = $2 AND NOT enabled", identity.Username, b.BotID)
		return err
	})
}

func pending(b *sqlcgen.Bot) bool { return !b.Enabled }

func (s *botStep) enable(ctx context.Context, b *sqlcgen.Bot) error {
	if !b.Username.Valid {
		return botError("not logged in yet")
	}
	_, err := s.pool.Exec(ctx, "UPDATE teldrive.bots SET enabled = true WHERE bot_id = $1", b.BotID)
	return err
}

// admit makes the bots administrators of the test channel, only with the right to post.
func (s *botStep) admit(ctx context.Context, runner telegramstore.Runner) error {
	return runner.Run(ctx, s.userID, telegramstore.OperationManage, func(ctx context.Context, api *tg.Client) error {
		channel, err := testChannel(ctx, api, s.channelID, s.title)
		if err != nil {
			return err
		}
		return s.each(ctx, "admitted", pending, func(b *sqlcgen.Bot) error {
			if !b.Username.Valid {
				return botError("not logged in yet")
			}
			found, err := api.ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{Username: b.Username.String})
			if err != nil {
				return err
			}
			at := slices.IndexFunc(found.Users, func(u tg.UserClass) bool {
				user, ok := u.(*tg.User)
				return ok && user.Bot && user.ID == b.BotID
			})
			if at < 0 {
				return botError("the name belongs to another account")
			}
			if _, err := api.ChannelsEditAdmin(ctx, &tg.ChannelsEditAdminRequest{
				Channel: channel.AsInput(), UserID: found.Users[at].(*tg.User).AsInput(), AdminRights: tg.ChatAdminRights{PostMessages: true},
			}); err != nil {
				return err
			}
			return s.enable(ctx, b)
		})
	})
}

// admitted takes the bots that the owner added in the app. It sends nothing; check proves the access.
func (s *botStep) admitted(ctx context.Context) error {
	return s.each(ctx, "marked as admitted", pending, func(b *sqlcgen.Bot) error { return s.enable(ctx, b) })
}

// names writes the list for the owner who adds the bots in the app.
func (s *botStep) names(ctx context.Context, name string) error {
	rows, err := s.rows(ctx)
	if err != nil {
		return err
	}
	var text strings.Builder
	for _, b := range rows {
		if pending(b) && b.Username.Valid {
			fmt.Fprintf(&text, "@%s\n", b.Username.String)
		}
	}
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errors.New("the list of names cannot be created, or it exists already")
	}
	_, err = file.WriteString(text.String())
	return errors.Join(err, file.Close())
}

// check lets the runner of the server choose the bots, as for downloads. Every
// bot must come once and must see the test channel with the right to post.
func (s *botStep) check(ctx context.Context, runner telegramstore.Runner) error {
	rows, err := s.rows(ctx)
	if err != nil {
		return err
	}
	if len(rows) == 0 || slices.ContainsFunc(rows, pending) {
		return errors.New("not all bots are admitted")
	}
	seen := make(map[int64]bool)
	return s.each(ctx, "can use the test channel", func(*sqlcgen.Bot) bool { return true }, func(*sqlcgen.Bot) error {
		return runner.Run(ctx, s.userID, telegramstore.OperationDownload, func(ctx context.Context, api *tg.Client) error {
			id, _ := telegramstore.ClientID(ctx)
			if seen[id] || !slices.ContainsFunc(rows, func(b *sqlcgen.Bot) bool { return b.BotID == id }) {
				return botError("the server would not take the next bot")
			}
			seen[id] = true
			channel, err := testChannel(ctx, api, s.channelID, s.title)
			if err != nil {
				return err
			}
			if !channel.AdminRights.PostMessages {
				return botError("no right to post in the test channel")
			}
			return nil
		})
	})
}

// noFallback refuses the user account in place of a bot.
type noFallback struct{}

func (noFallback) Run(context.Context, int64, telegramstore.Operation, func(context.Context, *tg.Client) error) error {
	return botError("no bot is available")
}

func runBots(ctx context.Context, cfg config.Config, action, file string, skip, count int, out io.Writer) error {
	var tokens []string
	var err error
	if action == "bots-add" {
		if tokens, err = readTokens(file, skip, count); err != nil {
			return err
		}
	}
	s, err := openBotStep(ctx, cfg, out)
	if err != nil {
		return err
	}
	defer s.pool.Close()
	switch action {
	case "bots-names":
		return s.names(ctx, file)
	case "bots-admitted":
		return s.admitted(ctx)
	}
	cipher, err := secureblob.New(cfg.Security.DataKey)
	if err != nil {
		return fmt.Errorf("create the cipher: %w", err)
	}
	if action == "bots-add" {
		return s.add(ctx, cipher, tokens)
	}
	if cfg.Telegram.Backend != "remote" {
		return errors.New("the emulator has no bots")
	}
	factory, err := newFactory(cfg)
	if err != nil {
		return err
	}
	if action == "bots-admit" {
		provider, err := telegramstore.NewDatabaseClientProvider(s.pool, cipher, factory)
		if err != nil {
			return err
		}
		return s.admit(ctx, telegramstore.ClientRunner{Provider: provider, Factory: factory})
	}
	runner, err := botgateway.NewUploadAwareRunner(s.pool, cipher, factory, noFallback{}, cfg.Telegram.DownloadBots)
	if err != nil {
		return err
	}
	if action == "bots-check" {
		return s.check(ctx, runner)
	}
	verifier, err := botgateway.NewSessionVerifier(factory, runner)
	if err != nil {
		return err
	}
	return s.login(ctx, verifier.VerifyHealth)
}
