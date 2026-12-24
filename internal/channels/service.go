package channels

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

var (
	ErrInvalidOwner     = errors.New("invalid channel owner")
	ErrInvalidChannel   = errors.New("channel does not belong to user")
	ErrNoSelected       = errors.New("no selected channel")
	ErrChannelFull      = errors.New("channel capacity reached")
	ErrAutoCreateOff    = errors.New("automatic channel creation is disabled")
	ErrChannelUnhealthy = errors.New("channel is unavailable")
)

// RemoteChannel is the minimum Telegram metadata required for durable storage.
type RemoteChannel struct {
	ID   int64  `json:"channel_id"`
	Name string `json:"name"`

	finished bool // left by an earlier attempt
}

// Creator performs Telegram-side channel lifecycle operations. Implementations
// are expected to add the configured upload bots before returning from Create.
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

type Config struct {
	PartLimit  int64
	AutoCreate bool
	NamePrefix string
}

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

	allocationMu    sync.Mutex
	allocationLocks map[int64]*allocationGate
	// unfinished holds the channel of a user that exists in Telegram but is not registered yet,
	// so that the next attempt does not create one more. shortcut: in memory only, one channel
	// per restart can be left over; a failed allocation must not change the database.
	unfinished sync.Map
	// retained holds the last logged cause per user: every waiting upload fails for the same one.
	retained sync.Map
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
			if _, err := s.allocateChannel(ctx, conn, queries, userID); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return channelIDs, nil
}

func (s *Service) allocateChannel(ctx context.Context, conn *pgxpool.Conn, queries *sqlcgen.Queries, userID int64) (*sqlcgen.Channel, error) {
	remote, err := s.createRemoteChannel(ctx, conn, queries, userID)
	if err != nil {
		return nil, err
	}
	selected, err := s.persistSelectedChannel(ctx, conn, queries, userID, remote)
	if err == nil || errors.Is(err, lifecycle.ErrChannelWriteUnavailable) {
		s.unfinished.Delete(userID)
	}
	if err == nil {
		s.retained.Delete(userID)
	}
	return selected, err
}

// finishChannel goes on with the channel that an earlier attempt left. The owner can have
// deleted it, or selected it by hand and filled it, since then.
func (s *Service) finishChannel(ctx context.Context, queries *sqlcgen.Queries, userID int64) (RemoteChannel, error) {
	left, ok := s.unfinished.Load(userID)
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
	remote, err := finisher.Finish(ctx, userID, left.(int64))
	remote.finished = true
	return remote, err
}

func (s *Service) createRemoteChannel(ctx context.Context, conn *pgxpool.Conn, queries *sqlcgen.Queries, userID int64) (RemoteChannel, error) {
	if s.creator == nil {
		return RemoteChannel{}, errors.New("Telegram channel creator is not configured")
	}
	name := fmt.Sprintf("%s_%s", strings.TrimSpace(s.config.NamePrefix), s.now().UTC().Format("20060102_150405"))
	remote, err := s.finishChannel(ctx, queries, userID)
	if remote.ID == 0 {
		remote, err = s.creator.Create(ctx, userID, name)
	}
	if remote.ID != 0 {
		s.unfinished.Store(userID, remote.ID)
	}
	if err != nil {
		return remote, s.retainAllocation(conn, userID, remote.ID, nil, fmt.Errorf("create Telegram channel: %w", err))
	}
	if remote.ID == 0 {
		return remote, errors.New("Telegram returned an empty channel id")
	}
	if strings.TrimSpace(remote.Name) == "" {
		remote.Name = name
	}
	return remote, nil
}

func (s *Service) persistSelectedChannel(ctx context.Context, conn *pgxpool.Conn, queries *sqlcgen.Queries, userID int64, remote RemoteChannel) (*sqlcgen.Channel, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, s.retainAllocation(conn, userID, remote.ID, nil, fmt.Errorf("begin channel allocation: %w", err))
	}
	defer tx.Rollback(ctx)
	if err := lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, s.retainAllocation(conn, userID, remote.ID, tx, err)
	}
	if err := lifecycle.RequireWritableChannelsTx(ctx, tx, []int64{remote.ID}); err != nil {
		return nil, s.retainAllocation(conn, userID, remote.ID, tx, err)
	}
	q := queries.WithTx(tx)
	if err := q.ClearSelectedChannel(ctx, userID); err != nil {
		return nil, s.retainAllocation(conn, userID, remote.ID, tx, fmt.Errorf("clear selected channel: %w", err))
	}
	err = pgx.ErrNoRows
	if remote.finished { // a discovery by the owner can have registered it since then
		_, err = q.GetChannelForUser(ctx, sqlcgen.GetChannelForUserParams{UserID: userID, ChannelID: remote.ID})
	}
	if errors.Is(err, pgx.ErrNoRows) {
		_, err = q.CreateChannel(ctx, sqlcgen.CreateChannelParams{ChannelID: remote.ID, UserID: userID, Name: remote.Name})
	}
	if err != nil {
		return nil, s.retainAllocation(conn, userID, remote.ID, tx, fmt.Errorf("create channel record: %w", err))
	}
	selected, err := q.SelectChannel(ctx, sqlcgen.SelectChannelParams{UserID: userID, ChannelID: remote.ID})
	if err != nil {
		return nil, s.retainAllocation(conn, userID, remote.ID, tx, fmt.Errorf("select channel record: %w", err))
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, s.retainAllocation(conn, userID, remote.ID, nil, fmt.Errorf("commit channel allocation: %w", err))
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
		selectedChannel, allocateErr := s.allocateChannel(ctx, conn, queries, userID)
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
		if bot, ok := errors.AsType[*telegramstore.ChannelBotError](cause); ok {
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
