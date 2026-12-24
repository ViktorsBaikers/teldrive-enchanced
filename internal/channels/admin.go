package channels

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

var (
	ErrSelectedChannel = errors.New("selected channel cannot be deleted")
	ErrChannelInUse    = errors.New("channel still contains referenced objects")
	ErrChannelDeleting = errors.New("channel is already being deleted")
)

// channelDeletionTimeout bounds the request to Telegram, see RestartChannelDeletion.
const channelDeletionTimeout = time.Minute

const (
	remoteDeleteFailed = "remote_delete_failed"
	// finalizationFailed is recorded only after Telegram confirmed the deletion.
	finalizationFailed = "finalization_failed"
)

type ListInput struct {
	UserID         int64
	AfterCreatedAt *time.Time
	AfterChannelID *int64
	Limit          int32
}

func (s *Service) List(ctx context.Context, in ListInput) ([]*sqlcgen.Channel, error) {
	if in.UserID <= 0 {
		return nil, ErrInvalidOwner
	}
	var afterID pgtype.Int8
	if in.AfterChannelID != nil {
		afterID = dbtypes.Int8(*in.AfterChannelID)
	}
	rows, err := s.queries.ListChannels(ctx, sqlcgen.ListChannelsParams{
		UserID: in.UserID, AfterCreatedAt: dbtypes.OptionalTime(in.AfterCreatedAt),
		AfterChannelID: afterID, PageSize: in.Limit,
	})
	if err != nil {
		return nil, fmt.Errorf("list channels: %w", err)
	}
	return rows, nil
}

func (s *Service) Create(ctx context.Context, userID int64, name string, selected bool) (*sqlcgen.Channel, error) {
	if userID <= 0 || s.creator == nil {
		return nil, ErrInvalidOwner
	}
	name = strings.TrimSpace(name)
	if name == "" {
		name = fmt.Sprintf("%s_%s", strings.TrimSpace(s.config.NamePrefix), s.now().UTC().Format("20060102_150405"))
	}
	remote, err := s.creator.Create(ctx, userID, name)
	if err != nil {
		return nil, s.retainAllocation(nil, userID, remote.ID, nil, fmt.Errorf("create Telegram channel: %w", err))
	}
	if remote.ID == 0 {
		return nil, errors.New("Telegram returned an empty channel id")
	}
	if strings.TrimSpace(remote.Name) == "" {
		remote.Name = name
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, s.retainAllocation(nil, userID, remote.ID, nil, err)
	}
	defer tx.Rollback(ctx)
	if err := lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, s.retainAllocation(nil, userID, remote.ID, tx, err)
	}
	if err := lifecycle.RequireWritableChannelsTx(ctx, tx, []int64{remote.ID}); err != nil {
		return nil, s.retainAllocation(nil, userID, remote.ID, tx, err)
	}
	q := s.queries.WithTx(tx)
	missing, err := disableMissingBots(ctx, q, userID, remote)
	if err != nil {
		return nil, s.retainAllocation(nil, userID, remote.ID, tx, err)
	}
	if selected {
		if err := q.ClearSelectedChannel(ctx, userID); err != nil {
			return nil, s.retainAllocation(nil, userID, remote.ID, tx, fmt.Errorf("clear selected channel: %w", err))
		}
	}
	row, err := q.CreateChannel(ctx, sqlcgen.CreateChannelParams{ChannelID: remote.ID, UserID: userID, Name: remote.Name})
	if err != nil {
		return nil, s.retainAllocation(nil, userID, remote.ID, tx, fmt.Errorf("create channel record: %w", err))
	}
	if selected {
		row, err = q.SelectChannel(ctx, sqlcgen.SelectChannelParams{UserID: userID, ChannelID: remote.ID})
		if err != nil {
			return nil, s.retainAllocation(nil, userID, remote.ID, tx, fmt.Errorf("select created channel: %w", err))
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, s.retainAllocation(nil, userID, remote.ID, nil, fmt.Errorf("commit created channel: %w", err))
	}
	logMissingBots(ctx, userID, remote, missing)
	s.provisionLater(ctx, userID, missing)
	return row, nil
}

func (s *Service) Select(ctx context.Context, userID, channelID int64) (*sqlcgen.Channel, error) {
	if userID <= 0 || channelID == 0 {
		return nil, ErrInvalidChannel
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin channel selection: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, err
	}
	if err := lifecycle.LockChannelWritesTx(ctx, tx, []int64{channelID}); err != nil {
		return nil, err
	}
	q := s.queries.WithTx(tx)
	// The registration comes first: others must not learn that the channel is closed.
	channel, err := q.GetChannelForUser(ctx, sqlcgen.GetChannelForUserParams{UserID: userID, ChannelID: channelID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrInvalidChannel
	}
	if err != nil {
		return nil, fmt.Errorf("get channel for selection: %w", err)
	}
	if err := lifecycle.RequireWritableChannelsTx(ctx, tx, []int64{channelID}); err != nil {
		return nil, err
	}
	if channel.Health == sqlcgen.ChannelHealthUnavailable {
		return nil, ErrChannelUnhealthy
	}
	if err := q.ClearSelectedChannel(ctx, userID); err != nil {
		return nil, fmt.Errorf("clear selected channel: %w", err)
	}
	channel, err = q.SelectChannel(ctx, sqlcgen.SelectChannelParams{UserID: userID, ChannelID: channelID})
	if err != nil {
		return nil, fmt.Errorf("select channel: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit channel selection: %w", err)
	}
	return channel, nil
}

func (s *Service) Delete(ctx context.Context, userID, channelID int64) error {
	if userID <= 0 || channelID == 0 || s.creator == nil {
		return ErrInvalidChannel
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin channel deletion: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return err
	}
	if err := lifecycle.LockChannelWritesTx(ctx, tx, []int64{channelID}); err != nil {
		return err
	}
	q := s.queries.WithTx(tx)
	// The registration comes first: others must not learn that the channel is closed.
	channel, err := q.GetChannelForUser(ctx, sqlcgen.GetChannelForUserParams{UserID: userID, ChannelID: channelID})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrInvalidChannel
	}
	if err != nil {
		return fmt.Errorf("get channel for deletion: %w", err)
	}
	// An earlier Delete that failed leaves the channel closed. The same user may request
	// it again, and any user once that one has no registration left; every check below
	// applies as for the first time.
	intent, err := q.GetChannelDeletionIntent(ctx, channelID)
	closed := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read channel deletion intent: %w", err)
	}
	if closed && intent.State != "closing" {
		return lifecycle.ErrChannelWriteUnavailable
	}
	if closed && intent.RequestedBy != userID {
		_, err := q.GetChannelForUser(ctx, sqlcgen.GetChannelForUserParams{UserID: intent.RequestedBy, ChannelID: channelID})
		if err == nil {
			return lifecycle.ErrChannelWriteUnavailable
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("get channel of the deletion request: %w", err)
		}
	}
	if channel.Selected {
		return ErrSelectedChannel
	}
	protected, err := q.HasChannelDeletionProtection(ctx, channelID)
	if err != nil {
		return fmt.Errorf("check channel deletion protection: %w", err)
	}
	if protected {
		return ErrChannelInUse
	}
	intentID := dbtypes.UUID(uuid.New())
	if closed {
		intentID = intent.IntentID
		count, err := q.RestartChannelDeletion(ctx, sqlcgen.RestartChannelDeletionParams{ChannelID: channelID, IntentID: intentID})
		if err != nil {
			return fmt.Errorf("restart channel deletion: %w", err)
		}
		if count != 1 {
			return ErrChannelDeleting
		}
	} else if _, err := q.InsertChannelDeletionIntent(ctx, sqlcgen.InsertChannelDeletionIntentParams{
		ChannelID: channelID, IntentID: intentID, RequestedBy: userID,
	}); err != nil {
		return fmt.Errorf("close channel for deletion: %w", err)
	}
	// A failed COMMIT never authorizes a remote attempt, even if it committed.
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit channel closing intent: %w", err)
	}
	// Remote work starts only after the intent transaction releases its locks.
	remoteCtx, stop := context.WithTimeout(ctx, channelDeletionTimeout)
	defer stop()
	remoteErr := s.creator.Delete(remoteCtx, userID, channelID)
	missing := closed && errors.Is(remoteErr, telegramstore.ErrInvalidChannel)
	if missing {
		// The earlier request deleted the channel, or this user lost access to it. Only a
		// finalization that failed after Telegram's confirmation tells them apart.
		missing = intent.FailureCode.String != finalizationFailed
		remoteErr = nil
	}
	finalCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if remoteErr != nil {
		return s.recordDeletionFailure(channelID, intentID, remoteDeleteFailed, fmt.Errorf("delete Telegram channel: %w", remoteErr))
	}
	if err := s.finalizeChannelDeletion(finalCtx, userID, channelID, intentID, missing); err != nil {
		code := finalizationFailed
		if missing {
			code = remoteDeleteFailed
		}
		return s.recordDeletionFailure(channelID, intentID, code, err)
	}
	return nil
}

// finalizeChannelDeletion removes every registration of a channel that Telegram deleted. Of a
// channel that is only missing for this user, it leaves those of other users, and the channel
// stays closed until the last one is gone.
func (s *Service) finalizeChannelDeletion(finalCtx context.Context, userID, channelID int64, intentID pgtype.UUID, missing bool) error {
	finalTx, err := s.pool.Begin(finalCtx)
	if err != nil {
		return fmt.Errorf("begin channel deletion finalization: %w", err)
	}
	defer finalTx.Rollback(finalCtx)
	if err := lifecycle.LockOwnerTx(finalCtx, finalTx, userID); err != nil {
		return err
	}
	if err := lifecycle.LockChannelWritesTx(finalCtx, finalTx, []int64{channelID}); err != nil {
		return err
	}
	fq := s.queries.WithTx(finalTx)
	if missing {
		removed, err := fq.DeleteChannelRegistration(finalCtx, sqlcgen.DeleteChannelRegistrationParams{UserID: userID, ChannelID: channelID})
		if err != nil {
			return fmt.Errorf("remove missing channel registration: %w", err)
		}
		if removed != 1 {
			return errors.New("missing channel registration changed")
		}
		registered, err := fq.IsChannelRegistered(finalCtx, channelID)
		if err != nil {
			return fmt.Errorf("check channel registrations: %w", err)
		}
		if registered {
			// The recorded failure lets the next user request the deletion at once.
			count, err := fq.RecordChannelDeletionFailure(finalCtx, sqlcgen.RecordChannelDeletionFailureParams{ChannelID: channelID, IntentID: intentID, FailureCode: remoteDeleteFailed})
			if err != nil {
				return fmt.Errorf("record missing channel: %w", err)
			}
			if count != 1 {
				return errors.New("channel deletion intent changed")
			}
			if err := finalTx.Commit(finalCtx); err != nil {
				return fmt.Errorf("commit missing channel removal: %w", err)
			}
			return nil
		}
	}
	count, err := fq.FinalizeChannelDeletionIntent(finalCtx, sqlcgen.FinalizeChannelDeletionIntentParams{ChannelID: channelID, IntentID: intentID})
	if err != nil {
		return fmt.Errorf("finalize channel deletion intent: %w", err)
	}
	if count != 1 {
		return errors.New("channel deletion intent changed")
	}
	removed, err := fq.DeleteChannelRegistrationsForIntent(finalCtx, sqlcgen.DeleteChannelRegistrationsForIntentParams{ChannelID: channelID, IntentID: intentID})
	if err != nil {
		return fmt.Errorf("remove deleted channel registrations: %w", err)
	}
	if removed < 1 && !missing {
		return errors.New("deleted channel registration missing")
	}
	if err := finalTx.Commit(finalCtx); err != nil {
		return fmt.Errorf("commit channel deletion finalization: %w", err)
	}
	return nil
}

func (s *Service) recordDeletionFailure(channelID int64, intentID pgtype.UUID, code string, primary error) error {
	// A finalization that ran out of time has used up its own limit.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	count, err := s.queries.RecordChannelDeletionFailure(ctx, sqlcgen.RecordChannelDeletionFailureParams{
		ChannelID: channelID, IntentID: intentID, FailureCode: code,
	})
	if err != nil {
		return errors.Join(primary, fmt.Errorf("record channel deletion failure: %w", err))
	}
	if count != 1 {
		return errors.Join(primary, errors.New("channel deletion failure token changed"))
	}
	return primary
}
