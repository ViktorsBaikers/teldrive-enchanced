package channels

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

var (
	ErrInvalidOwner     = errors.New("invalid channel owner")
	ErrInvalidChannel   = errors.New("channel does not belong to user")
	ErrNoSelected       = error(logging.Reason("no selected channel"))
	ErrChannelFull      = error(logging.Reason("channel capacity reached"))
	ErrAutoCreateOff    = error(logging.Reason("automatic channel creation is disabled"))
	ErrChannelUnhealthy = error(logging.Reason("channel is unavailable"))
)

// RemoteChannel is the minimum Telegram metadata required for durable storage.
type RemoteChannel struct {
	ID   int64  `json:"channel_id"`
	Name string `json:"name"`

	Bots *telegramstore.ChannelBots `json:"-"`

	finished bool // left by an earlier attempt
}

// Creator performs Telegram-side channel lifecycle operations. Implementations
// are expected to add the configured upload bots before returning from Create,
// and to name those that Telegram refused.
// Create may return a known channel alongside a provisioning error. Callers must
// retain that identity and must never automatically delete the remote channel.
type Creator interface {
	Create(ctx context.Context, userID int64, name string) (RemoteChannel, error)
	Delete(ctx context.Context, userID, channelID int64) error
}

// Finisher is an optional capability of a Creator: it adds the bots to a channel that Create
// returned with an error. An answer without a channel ID means that the channel is gone.
type Finisher interface {
	Finish(ctx context.Context, userID, channelID int64) (RemoteChannel, error)
}

// BotProvisioner adds bots to all channels but the known ones in the background, and enables
// them after that.
type BotProvisioner interface {
	InsertLeftOutBotProvision(ctx context.Context, userID int64, botIDs, known []int64) ([]string, error)
}

// leftOut are the bots that a new channel was made without, and the channels they were in use for.
type leftOut struct{ bots, known []int64 }

type Config struct {
	PartLimit  int64
	AutoCreate bool
	NamePrefix string
}

// unfinishedKey keeps a channel that the owner named apart from those of the uploads, without name.
type unfinishedKey struct {
	userID int64
	name   string
}

// fullChannelAge is how long a page can show an old count of a channel.
const fullChannelAge = 5 * time.Minute

type allocationGate struct {
	token chan struct{}
	refs  int
}

type Service struct {
	pool    *pgxpool.Pool
	queries *sqlcgen.Queries
	creator Creator
	config  Config
	now     func() time.Time
	bots    BotProvisioner
	cache   cache.Cacher

	allocationMu    sync.Mutex
	allocationLocks map[int64]*allocationGate
	// unfinished holds by unfinishedKey a channel that exists in Telegram but is not registered
	// yet, so that the next attempt does not create one more. shortcut: in memory only, one channel
	// per restart can be left over; a failed allocation must not change the database.
	unfinished sync.Map
	// retained holds the last logged cause per user: every waiting upload fails for the same one.
	retained sync.Map
	// lastFills holds a lastFill by channel.
	lastFills sync.Map
}

type lastFill struct {
	fill     atomic.Pointer[Fill]
	counting atomic.Bool
}

func NewService(pool *pgxpool.Pool, creator Creator, cfg Config) *Service {
	if cfg.NamePrefix == "" {
		cfg.NamePrefix = "storage"
	}
	return &Service{
		pool:            pool,
		queries:         sqlcgen.New(pool),
		creator:         creator,
		config:          cfg,
		now:             time.Now,
		allocationLocks: make(map[int64]*allocationGate),
	}
}

// SetBotProvisioner names who tries the bots again that a new channel was made without.
func (s *Service) SetBotProvisioner(bots BotProvisioner) { s.bots = bots }

// SetCache lets Fill keep the number of parts for a while. Uploads count each time.
func (s *Service) SetCache(c cache.Cacher) { s.cache = c }

// Resolve returns an owned channel suitable for one more uploaded part.
// Explicit channel requests never roll over silently.
func (s *Service) Resolve(ctx context.Context, userID, requestedChannelID int64) (int64, error) {
	if userID <= 0 {
		return 0, ErrInvalidOwner
	}
	if requestedChannelID != 0 {
		channel, err := s.queries.GetChannelForUser(ctx, sqlcgen.GetChannelForUserParams{
			UserID:    userID,
			ChannelID: requestedChannelID,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrInvalidChannel
		}
		if err != nil {
			return 0, fmt.Errorf("get requested channel: %w", err)
		}
		if channel.Health == sqlcgen.ChannelHealthUnavailable {
			return 0, ErrChannelUnhealthy
		}
		full, err := s.limitReached(ctx, requestedChannelID)
		if err != nil {
			return 0, err
		}
		if full {
			return 0, ErrChannelFull
		}
		if err := s.requireWritableHint(ctx, nil, userID, requestedChannelID); err != nil {
			return 0, err
		}
		return requestedChannelID, nil
	}

	selected, err := s.queries.GetSelectedChannel(ctx, userID)
	if err == nil {
		if selected.Health != sqlcgen.ChannelHealthUnavailable {
			full, countErr := s.limitReached(ctx, selected.ChannelID)
			if countErr != nil {
				return 0, countErr
			}
			if !full {
				if err := s.requireWritableHint(ctx, nil, userID, selected.ChannelID); err != nil {
					return 0, err
				}
				return selected.ChannelID, nil
			}
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("get selected channel: %w", err)
	}

	if !s.config.AutoCreate {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNoSelected
		}
		return 0, ErrAutoCreateOff
	}
	return s.rollover(ctx, userID)
}

// ResolveMany plans channel capacity under the rollover lock, in part order.
// Returned IDs are hints; each remote write still requires a committed receipt reservation.
func (s *Service) ResolveMany(ctx context.Context, userID int64, count int) (channelIDs []int64, err error) {
	if userID <= 0 {
		return nil, ErrInvalidOwner
	}
	if count <= 0 {
		return []int64{}, nil
	}
	release, err := s.acquireAllocationLock(ctx, userID)
	if err != nil {
		return nil, err
	}
	defer release()

	channelIDs = make([]int64, 0, count)
	var missing []leftOut
	defer func() { s.provisionLater(ctx, userID, missing...) }()
	// The advisory lock must span Telegram channel creation and persistence so
	// two replicas cannot allocate duplicate channels for the same user.
	if err := s.withChannelLock(ctx, userID, func(conn *pgxpool.Conn, queries *sqlcgen.Queries) error {
		for len(channelIDs) < count {
			selected, selectedErr := queries.GetSelectedChannel(ctx, userID)
			if selectedErr != nil && !errors.Is(selectedErr, pgx.ErrNoRows) {
				return fmt.Errorf("get selected channel for allocation: %w", selectedErr)
			}
			if selectedErr == nil && selected.Health != sqlcgen.ChannelHealthUnavailable {
				used := int64(0)
				var countErr error
				if s.config.PartLimit > 0 {
					used, countErr = queries.CountChannelStoredMessages(ctx, selected.ChannelID)
					if countErr != nil {
						return fmt.Errorf("count channel parts: %w", countErr)
					}
				}
				capacity := count - len(channelIDs)
				if s.config.PartLimit > 0 {
					capacity = int(min(int64(capacity), max(s.config.PartLimit-used, 0)))
				}
				if capacity > 0 {
					if err := s.requireWritableHint(ctx, conn, userID, selected.ChannelID); err != nil {
						return err
					}
					for range capacity {
						channelIDs = append(channelIDs, selected.ChannelID)
					}
					if len(channelIDs) >= count {
						return nil
					}
				}
			}
			if !s.config.AutoCreate {
				if errors.Is(selectedErr, pgx.ErrNoRows) {
					return ErrNoSelected
				}
				return ErrAutoCreateOff
			}
			_, left, err := s.allocateChannel(ctx, conn, queries, userID, selected)
			missing = append(missing, left)
			if err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return channelIDs, nil
}

func (s *Service) allocateChannel(ctx context.Context, conn *pgxpool.Conn, queries *sqlcgen.Queries, userID int64, previous *sqlcgen.Channel) (*sqlcgen.Channel, leftOut, error) {
	remote, err := s.createRemoteChannel(ctx, conn, queries, unfinishedKey{userID: userID})
	if err != nil {
		return nil, leftOut{}, err
	}
	selected, missing, err := s.persistSelectedChannel(ctx, conn, queries, userID, previous, remote)
	if errors.Is(err, lifecycle.ErrChannelWriteUnavailable) {
		s.unfinished.Delete(unfinishedKey{userID: userID})
	}
	return selected, missing, err
}

// missingBots returns why each enabled bot is not a member of the new channel, and the number of
// enabled bots.
func missingBots(ctx context.Context, q *sqlcgen.Queries, userID int64, remote RemoteChannel) (map[int64]error, int, error) {
	if remote.Bots == nil {
		return nil, 0, nil
	}
	enabled, err := q.ListEnabledBots(ctx, userID)
	if err != nil {
		return nil, 0, fmt.Errorf("list bots for the new channel: %w", err)
	}
	reasons := make(map[int64]error)
	for _, bot := range enabled {
		if !slices.Contains(remote.Bots.Members, bot.BotID) {
			reasons[bot.BotID] = missingReason(remote, bot.BotID)
		}
	}
	return reasons, len(enabled), nil
}

// disableMissingBots switches off every bot that is not known to be a member of the new
// channel: any enabled bot may get an upload or a download of it. Caller holds the owner lock
// and registers the channel in the same transaction.
func disableMissingBots(ctx context.Context, q *sqlcgen.Queries, userID int64, remote RemoteChannel) (leftOut, error) {
	reasons, enabled, err := missingBots(ctx, q, userID, remote)
	if err != nil {
		return leftOut{}, err
	}
	if telegramstore.TooManyRefused(len(reasons), enabled) {
		return leftOut{}, telegramstore.NewBotsRefusedError(reasons, enabled)
	}
	if err := recordNewChannel(ctx, q, userID, remote, reasons); err != nil {
		return leftOut{}, err
	}
	missing := leftOut{bots: slices.Sorted(maps.Keys(reasons))}
	if len(missing.bots) == 0 {
		return missing, nil
	}
	registered, err := q.ListChannels(ctx, sqlcgen.ListChannelsParams{UserID: userID, PageSize: bots.ProvisionChannels})
	if err != nil {
		return leftOut{}, fmt.Errorf("list the channels of the bots: %w", err)
	}
	for _, channel := range registered {
		if channel.ChannelID != remote.ID { // a discovery can have registered the new one
			missing.known = append(missing.known, channel.ChannelID)
		}
	}
	for _, botID := range missing.bots {
		cause := fmt.Errorf("%w: %w", bots.ErrInvite, reasons[botID]).Error() // the text of its report
		if _, err := q.MarkBotProvisionFailure(ctx, sqlcgen.MarkBotProvisionFailureParams{
			TokenRejected: true, // the only way to switch it off here
			LastError:     dbtypes.OptionalText(&cause), UserID: userID, BotID: botID,
		}); err != nil {
			return leftOut{}, fmt.Errorf("disable a bot outside the new channel: %w", err)
		}
	}
	return missing, nil
}

// recordNewChannel keeps what Telegram answered for each bot, for the page of the bots.
func recordNewChannel(ctx context.Context, q *sqlcgen.Queries, userID int64, remote RemoteChannel, reasons map[int64]error) error {
	if remote.Bots == nil {
		return nil
	}
	now := time.Now()
	reports := make(map[int64]bots.ProvisionReport, len(remote.Bots.Members)+len(reasons))
	for _, botID := range remote.Bots.Members {
		reports[botID] = bots.NewProvisionReport(now, nil, map[int64]error{remote.ID: nil})
	}
	for botID, reason := range reasons {
		reports[botID] = bots.NewProvisionReport(now, nil, map[int64]error{remote.ID: reason})
	}
	return bots.RecordProvision(ctx, q, userID, reports)
}

func missingReason(remote RemoteChannel, botID int64) error {
	if refused := remote.Bots.Refused[botID]; refused != nil {
		return refused
	}
	return logging.Reason("enabled_while_the_channel_was_created")
}

func logMissingBots(ctx context.Context, userID int64, remote RemoteChannel, missing leftOut) {
	for _, botID := range missing.bots {
		bots.LogDisabled(ctx, userID, botID, missingReason(remote, botID), slog.Int64("channel_id", remote.ID))
	}
}

// provisionLater runs without a connection held: it needs one of its own.
func (s *Service) provisionLater(ctx context.Context, userID int64, missing ...leftOut) {
	if s.bots == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, left := range missing {
		if len(left.bots) == 0 {
			continue
		}
		if _, err := s.bots.InsertLeftOutBotProvision(ctx, userID, left.bots, left.known); err != nil {
			slog.LogAttrs(ctx, slog.LevelWarn, "channels.bot_provision_not_queued", append([]slog.Attr{
				slog.Int64("user_id", userID), slog.Any("bot_ids", left.bots),
			}, logging.ErrorAttrs(err)...)...)
		}
	}
}

// finishChannel goes on with the channel that an earlier attempt left. The owner can have
// deleted it, or selected it by hand and filled it, since then.
func (s *Service) finishChannel(ctx context.Context, queries *sqlcgen.Queries, key unfinishedKey) (RemoteChannel, error) {
	left, ok := s.unfinished.Load(key)
	finisher, can := s.creator.(Finisher)
	if !ok || !can {
		return RemoteChannel{}, nil
	}
	used, err := queries.CountChannelReferences(ctx, left.(int64))
	if err != nil {
		return RemoteChannel{ID: left.(int64)}, fmt.Errorf("count references of the unfinished channel: %w", err)
	}
	if used > 0 {
		return RemoteChannel{}, nil
	}
	remote, err := finisher.Finish(ctx, key.userID, left.(int64))
	if remote.ID == 0 {
		s.unfinished.Delete(key)
	}
	remote.finished = true
	return remote, err
}

func (s *Service) createRemoteChannel(ctx context.Context, conn *pgxpool.Conn, queries *sqlcgen.Queries, key unfinishedKey) (RemoteChannel, error) {
	if s.creator == nil {
		return RemoteChannel{}, errors.New("Telegram channel creator is not configured")
	}
	name := cmp.Or(key.name, fmt.Sprintf("%s_%s", strings.TrimSpace(s.config.NamePrefix), s.now().UTC().Format("20060102_150405")))
	remote, err := s.finishChannel(ctx, queries, key)
	if remote.ID == 0 {
		remote, err = s.creator.Create(ctx, key.userID, name)
	}
	if remote.ID != 0 {
		s.unfinished.Store(key, remote.ID)
	}
	if err != nil {
		return remote, s.retainAllocation(conn, key.userID, remote.ID, nil, fmt.Errorf("create Telegram channel: %w", err))
	}
	if remote.ID == 0 {
		return remote, errors.New("Telegram returned an empty channel id")
	}
	if strings.TrimSpace(remote.Name) == "" {
		remote.Name = name
	}
	return remote, nil
}

func (s *Service) persistSelectedChannel(ctx context.Context, conn *pgxpool.Conn, queries *sqlcgen.Queries, userID int64, previous *sqlcgen.Channel, remote RemoteChannel) (*sqlcgen.Channel, leftOut, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, nil, fmt.Errorf("begin channel allocation: %w", err))
	}
	defer tx.Rollback(ctx)
	if err := lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, tx, err)
	}
	if err := lifecycle.RequireWritableChannelsTx(ctx, tx, []int64{remote.ID}); err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, tx, err)
	}
	q := queries.WithTx(tx)
	chosen, err := s.chosenMeanwhile(ctx, q, userID, previous.ChannelID, remote.ID)
	if err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, tx, err)
	}
	if chosen != nil {
		// Without the new channel nobody has to be switched off: it stays for the next time.
		reasons, _, err := missingBots(ctx, q, userID, remote)
		if err != nil || len(reasons) > 0 {
			return chosen, leftOut{}, err
		}
	}
	missing, err := disableMissingBots(ctx, q, userID, remote)
	if err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, tx, err)
	}
	if err := q.ClearSelectedChannel(ctx, userID); err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, tx, fmt.Errorf("clear selected channel: %w", err))
	}
	_, err = registerChannel(ctx, q, userID, remote)
	if err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, tx, fmt.Errorf("create channel record: %w", err))
	}
	target := remote.ID
	if chosen != nil {
		target = chosen.ChannelID
	}
	selected, err := q.SelectChannel(ctx, sqlcgen.SelectChannelParams{UserID: userID, ChannelID: target})
	if err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, tx, fmt.Errorf("select channel record: %w", err))
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, leftOut{}, s.retainAllocation(conn, userID, remote.ID, nil, fmt.Errorf("commit channel allocation: %w", err))
	}
	s.unfinished.Delete(unfinishedKey{userID: userID})
	s.retained.Delete(userID)
	reason := "part_limit_reached"
	if previous.ChannelID == 0 {
		reason = "none_selected"
	} else if previous.Health == sqlcgen.ChannelHealthUnavailable {
		reason = "channel_unavailable"
	}
	slog.WarnContext(ctx, "channel.created", "user_id", userID, "channel_id", remote.ID, "previous_channel_id", previous.ChannelID, "reason", reason)
	logMissingBots(ctx, userID, remote, missing)
	return selected, missing, nil
}

func registerChannel(ctx context.Context, q *sqlcgen.Queries, userID int64, remote RemoteChannel) (*sqlcgen.Channel, error) {
	if remote.finished { // a discovery by the owner can have registered it since then
		row, err := q.GetChannelForUser(ctx, sqlcgen.GetChannelForUserParams{UserID: userID, ChannelID: remote.ID})
		if !errors.Is(err, pgx.ErrNoRows) {
			return row, err
		}
	}
	return q.CreateChannel(ctx, sqlcgen.CreateChannelParams{ChannelID: remote.ID, UserID: userID, Name: remote.Name})
}

// chosenMeanwhile returns the other channel that the owner selected while a new one was being
// made, if it has room: that choice stays.
func (s *Service) chosenMeanwhile(ctx context.Context, q *sqlcgen.Queries, userID, previousID, newID int64) (*sqlcgen.Channel, error) {
	selected, err := q.GetSelectedChannel(ctx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("recheck selected channel: %w", err)
	}
	if selected.ChannelID == previousID || selected.ChannelID == newID || selected.Health == sqlcgen.ChannelHealthUnavailable {
		return nil, nil
	}
	full, err := s.limitReachedWith(ctx, q, selected.ChannelID)
	if err != nil || full {
		return nil, err
	}
	return selected, nil
}

func (s *Service) withChannelLock(ctx context.Context, userID int64, fn func(*pgxpool.Conn, *sqlcgen.Queries) error) (err error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire channel allocation connection: %w", err)
	}
	defer conn.Release()
	lockID := advisoryLockID(userID)
	queries := sqlcgen.New(conn)
	if err := queries.AcquireAdvisoryLock(ctx, lockID); err != nil {
		return fmt.Errorf("acquire channel allocation lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, unlockErr := queries.ReleaseAdvisoryLock(unlockCtx, lockID); unlockErr != nil && err == nil {
			err = fmt.Errorf("release channel allocation lock: %w", unlockErr)
		}
	}()
	return fn(conn, queries)
}

func (s *Service) acquireAllocationLock(ctx context.Context, userID int64) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.allocationMu.Lock()
	gate := s.allocationLocks[userID]
	if gate == nil {
		gate = &allocationGate{token: make(chan struct{}, 1)}
		s.allocationLocks[userID] = gate
	}
	gate.refs++
	s.allocationMu.Unlock()
	select {
	case gate.token <- struct{}{}:
		return func() {
			<-gate.token
			s.allocationMu.Lock()
			gate.refs--
			if gate.refs == 0 {
				delete(s.allocationLocks, userID)
			}
			s.allocationMu.Unlock()
		}, nil
	case <-ctx.Done():
		s.allocationMu.Lock()
		gate.refs--
		if gate.refs == 0 {
			delete(s.allocationLocks, userID)
		}
		s.allocationMu.Unlock()
		return nil, ctx.Err()
	}
}

func (s *Service) limitReached(ctx context.Context, channelID int64) (bool, error) {
	return s.limitReachedWith(ctx, s.queries, channelID)
}

func (s *Service) limitReachedWith(ctx context.Context, queries *sqlcgen.Queries, channelID int64) (bool, error) {
	if s.config.PartLimit <= 0 {
		return false, nil
	}
	count, err := queries.CountChannelStoredMessages(ctx, channelID)
	if err != nil {
		return false, fmt.Errorf("count channel parts: %w", err)
	}
	return count >= s.config.PartLimit, nil
}

// UploadsBlocked returns ErrNoSelected or ErrAutoCreateOff, with the selected channel, if the next
// upload would end with it.
func (s *Service) UploadsBlocked(ctx context.Context, userID int64) (selected *sqlcgen.Channel, blocked, err error) {
	if s.config.AutoCreate {
		return nil, nil, nil
	}
	selected, err = s.queries.GetSelectedChannel(ctx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoSelected, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get selected channel: %w", err)
	}
	if selected.Health != sqlcgen.ChannelHealthUnavailable {
		if fill, err := s.Fill(ctx, selected.ChannelID); err != nil || fill.PartLimit == 0 || fill.UsedParts < fill.PartLimit {
			return selected, nil, err
		}
	}
	return selected, ErrAutoCreateOff, nil
}

// Fill is how much of a channel is in use. PartLimit 0 is no limit.
type Fill struct {
	UsedParts, PartLimit int64
	AutoCreate           bool
}

// Fill is for pages that ask often: the count of a channel can be fullChannelAge old.
func (s *Service) Fill(ctx context.Context, channelID int64) (Fill, error) {
	used, err := recently(ctx, s, "used", channelID, func() (int64, error) {
		return s.queries.CountChannelStoredMessages(ctx, channelID)
	})
	if err != nil {
		return Fill{}, fmt.Errorf("count channel parts: %w", err)
	}
	return Fill{UsedParts: used, PartLimit: max(s.config.PartLimit, 0), AutoCreate: s.config.AutoCreate}, nil
}

// SelectedFill is for a page that asks every few seconds: it does not wait for a count but starts it
// and returns the last one, or nil before the first. Without a selected channel all is nil.
func (s *Service) SelectedFill(ctx context.Context, userID int64) (*sqlcgen.Channel, *Fill, error) {
	selected, err := s.queries.GetSelectedChannel(ctx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get selected channel: %w", err)
	}
	return selected, s.lastFill(ctx, selected.ChannelID, s.Fill), nil
}

func (s *Service) lastFill(ctx context.Context, channelID int64, count func(context.Context, int64) (Fill, error)) *Fill {
	stored, _ := s.lastFills.LoadOrStore(channelID, new(lastFill))
	last := stored.(*lastFill)
	if last.counting.CompareAndSwap(false, true) {
		go func() {
			defer last.counting.Store(false)
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			fill, err := count(ctx, channelID)
			if err != nil {
				slog.DebugContext(ctx, "channels.count_failed", "channel_id", channelID, "error", err)
				return
			}
			last.fill.Store(&fill)
		}()
	}
	return last.fill.Load()
}

// NearlyFullPercent is the part of the limit from which the owner is told.
const NearlyFullPercent = 80

// NearlyFull is a selected channel that uses NearlyFullPercent of its limit, and since when.
type NearlyFull struct {
	Fill
	Channel *sqlcgen.Channel
	Since   time.Time
}

// NearlyFull returns nil while the selected channel of the user has room.
func (s *Service) NearlyFull(ctx context.Context, userID int64) (*NearlyFull, error) {
	if s.config.PartLimit <= 0 {
		return nil, nil
	}
	selected, err := s.queries.GetSelectedChannel(ctx, userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get selected channel: %w", err)
	}
	fill, err := s.Fill(ctx, selected.ChannelID)
	if err != nil {
		return nil, err
	}
	enough := nearlyFullParts(fill.PartLimit)
	if fill.UsedParts < enough {
		return nil, nil
	}
	since, err := recently(ctx, s, "nearly-full", selected.ChannelID, func() (time.Time, error) {
		at, err := s.queries.GetChannelPartTime(ctx, sqlcgen.GetChannelPartTimeParams{
			ChannelID: selected.ChannelID, Earlier: int32(min(enough-1, math.MaxInt32)),
		})
		if errors.Is(err, pgx.ErrNoRows) { // open uploads fill the rest
			return selected.UpdatedAt.Time, nil
		}
		return at.Time, err
	})
	if err != nil {
		return nil, fmt.Errorf("find when the channel became nearly full: %w", err)
	}
	return &NearlyFull{Fill: fill, Channel: selected, Since: since}, nil
}

func nearlyFullParts(limit int64) int64 {
	return limit/100*NearlyFullPercent + (limit%100*NearlyFullPercent+99)/100
}

// recently spares PostgreSQL what is dear near the limit: a count takes it 0.4 s and one of its few
// connections.
func recently[T any](ctx context.Context, s *Service, name string, channelID int64, read func() (T, error)) (T, error) {
	if s.cache == nil {
		return read()
	}
	return cache.Fetch(ctx, s.cache, cache.Key("channels", name, channelID), fullChannelAge, read)
}

// Unreadable returns the channels of which Telegram did not show the content at the last check.
func (s *Service) Unreadable(ctx context.Context, userID int64) ([]*sqlcgen.ListUnreadableChannelsRow, error) {
	rows, err := s.queries.ListUnreadableChannels(ctx, sqlcgen.ListUnreadableChannelsParams{UserID: userID, PageSize: bots.ProvisionChannels})
	if err != nil {
		return nil, fmt.Errorf("list unreadable channels: %w", err)
	}
	return rows, nil
}

func (s *Service) rollover(ctx context.Context, userID int64) (channelID int64, err error) {
	if s.creator == nil {
		return 0, errors.New("Telegram channel creator is not configured")
	}
	release, err := s.acquireAllocationLock(ctx, userID)
	if err != nil {
		return 0, err
	}
	defer release()

	var existing int64
	var missing leftOut
	defer func() { s.provisionLater(ctx, userID, missing) }()
	// Keep the advisory lock across Telegram creation to serialize replicas.
	if err := s.withChannelLock(ctx, userID, func(conn *pgxpool.Conn, queries *sqlcgen.Queries) error {
		// Another process may have completed rollover while this caller waited.
		selected, selectedErr := queries.GetSelectedChannel(ctx, userID)
		if selectedErr == nil && selected.Health != sqlcgen.ChannelHealthUnavailable {
			full, countErr := s.limitReachedWith(ctx, queries, selected.ChannelID)
			if countErr != nil {
				return countErr
			}
			if !full {
				if err := s.requireWritableHint(ctx, conn, userID, selected.ChannelID); err != nil {
					return err
				}
				existing = selected.ChannelID
			}
		} else if selectedErr != nil && !errors.Is(selectedErr, pgx.ErrNoRows) {
			return fmt.Errorf("recheck selected channel: %w", selectedErr)
		}
		if existing != 0 {
			return nil
		}
		selectedChannel, left, allocateErr := s.allocateChannel(ctx, conn, queries, userID, selected)
		missing = left
		if allocateErr != nil {
			return allocateErr
		}
		existing = selectedChannel.ChannelID
		return nil
	}); err != nil {
		return 0, err
	}
	return existing, nil
}

// AllocationFailure reports retention, never remote cleanup authority.
type AllocationFailure struct {
	UserID      int64
	ChannelID   int64
	Disposition string
	State       string
	Cause       error
	Secondary   error
}

func (e *AllocationFailure) Error() string {
	return fmt.Sprintf("channel allocation failed: owner=%d channel=%d disposition=%s state=%s", e.UserID, e.ChannelID, e.Disposition, e.State)
}

func (e *AllocationFailure) Unwrap() []error {
	if e.Secondary == nil {
		return []error{e.Cause}
	}
	return []error{e.Cause, e.Secondary}
}

func (s *Service) retainAllocation(conn *pgxpool.Conn, userID, channelID int64, tx pgx.Tx, cause error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	report := &AllocationFailure{UserID: userID, ChannelID: channelID,
		Disposition: "cleanup_not_attempted_retained", State: "unknown_retained", Cause: cause}
	defer func() {
		secondaryCode := "none"
		if report.Secondary != nil {
			secondaryCode = "allocation_reconciliation_failed"
		}
		attrs := []slog.Attr{slog.Int64("user_id", userID), slog.Int64("channel_id", channelID),
			slog.String("disposition", report.Disposition), slog.String("state", report.State),
			slog.String("primary_code", "channel_allocation_failed"), slog.String("secondary_code", secondaryCode)}
		if refused, ok := errors.AsType[*telegramstore.BotsRefusedError](cause); ok {
			attrs = append(attrs, slog.Int("refused_bots", refused.Refused), slog.Int("bots", refused.Total),
				slog.String("consequence", "no bot was switched off; the next attempt goes on with this channel"))
			if refused.AdminLimit() {
				attrs = append(attrs, slog.String("action", "the channel takes no more administrators: remove bots"))
			}
		} else if bot, ok := errors.AsType[*telegramstore.ChannelBotError](cause); ok {
			attrs = append(attrs, slog.Int64("bot_id", bot.BotID))
		}
		attrs = append(attrs, logging.ErrorAttrs(cause)...)
		level, line := slog.LevelWarn, fmt.Sprint(attrs)
		if last, logged := s.retained.Swap(userID, line); logged && last == line {
			level = slog.LevelDebug
		}
		slog.LogAttrs(ctx, level, "channel allocation retained", attrs...)
	}()
	rolledBack := errors.Is(cause, pgx.ErrTxCommitRollback)
	if tx != nil {
		if err := tx.Rollback(ctx); err != nil {
			report.Secondary = errors.Join(report.Secondary, fmt.Errorf("rollback allocation: %w", err))
		} else {
			rolledBack = true
		}
	}
	// Try a separate connection briefly so pool-level failures stay visible,
	// but never block the advisory-lock path on an exhausted pool.
	var q *sqlcgen.Queries
	if conn == nil {
		acquired, err := s.pool.Acquire(ctx)
		if err != nil {
			report.Secondary = errors.Join(report.Secondary, fmt.Errorf("read retained allocation: %w", err))
			return report
		}
		defer acquired.Release()
		q = sqlcgen.New(acquired)
	} else {
		acquireCtx, cancel := context.WithTimeout(ctx, time.Second)
		acquired, err := s.pool.Acquire(acquireCtx)
		cancel()
		if err != nil {
			report.Secondary = errors.Join(report.Secondary, fmt.Errorf("read retained allocation: %w", err))
			q = sqlcgen.New(conn)
		} else {
			defer acquired.Release()
			q = sqlcgen.New(acquired)
		}
	}
	var rowErr error
	if channelID != 0 {
		_, rowErr = q.GetChannelForUser(ctx, sqlcgen.GetChannelForUserParams{UserID: userID, ChannelID: channelID})
	}
	_, selectedErr := q.GetSelectedChannel(ctx, userID)
	if selectedErr != nil && !errors.Is(selectedErr, pgx.ErrNoRows) {
		report.Secondary = errors.Join(report.Secondary, fmt.Errorf("read retained selection: %w", selectedErr))
	}
	selectionKnown := selectedErr == nil || errors.Is(selectedErr, pgx.ErrNoRows)
	if channelID != 0 && rowErr == nil && selectionKnown {
		report.State = "committed_row_retained"
	} else if errors.Is(rowErr, pgx.ErrNoRows) && rolledBack && selectionKnown {
		report.State = "known_rollback_unpersisted_retained"
	} else if rowErr != nil && !errors.Is(rowErr, pgx.ErrNoRows) {
		report.Secondary = errors.Join(report.Secondary, fmt.Errorf("read retained channel: %w", rowErr))
	}
	return report
}

func (s *Service) requireWritableHint(ctx context.Context, conn *pgxpool.Conn, userID, channelID int64) error {
	var (
		tx  pgx.Tx
		err error
	)
	if conn != nil {
		tx, err = conn.Begin(ctx)
	} else {
		tx, err = s.pool.Begin(ctx)
	}
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return err
	}
	if err = lifecycle.RequireWritableChannelsTx(ctx, tx, []int64{channelID}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// FilterDiscoverable is read-only; discovery never grants later write authority.
func (s *Service) FilterDiscoverable(ctx context.Context, userID int64, remote []RemoteChannel) ([]RemoteChannel, error) {
	if s == nil || s.pool == nil || userID <= 0 {
		return nil, ErrInvalidOwner
	}
	ids := make([]int64, len(remote))
	for i, channel := range remote {
		if channel.ID == 0 {
			return nil, ErrInvalidChannel
		}
		ids[i] = channel.ID
	}
	closed, err := s.queries.ListClosedChannels(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("filter channel intents: %w", err)
	}
	result := make([]RemoteChannel, 0, len(remote))
	for _, channel := range remote {
		if !slices.Contains(closed, channel.ID) {
			result = append(result, channel)
		}
	}
	return result, nil
}

func advisoryLockID(userID int64) int64 {
	var input [8]byte
	binary.BigEndian.PutUint64(input[:], uint64(userID))
	digest := sha256.Sum256(append([]byte("teldrive/channel-rollover/"), input[:]...))
	return int64(binary.BigEndian.Uint64(digest[:8]))
}
