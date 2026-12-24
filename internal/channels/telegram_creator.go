package channels

import (
	"context"
	"errors"

	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// TelegramCreator adapts the shared Telegram storage boundary to channel
// rollover. Bot provisioning and authentication remain inside the storage
// implementation's Runner.
type TelegramCreator struct {
	Storage telegramstore.Storage
}

func (c TelegramCreator) Create(ctx context.Context, userID int64, name string) (RemoteChannel, error) {
	if c.Storage == nil {
		return RemoteChannel{}, errors.New("Telegram storage is not configured")
	}
	channel, err := c.Storage.CreateChannel(ctx, userID, name)
	return remoteChannel(channel), err
}

func (c TelegramCreator) Finish(ctx context.Context, userID, channelID int64) (RemoteChannel, error) {
	finisher, ok := c.Storage.(telegramstore.ChannelFinisher)
	if !ok {
		return RemoteChannel{}, errors.New("Telegram storage cannot finish a channel")
	}
	channel, err := finisher.FinishChannel(ctx, userID, channelID)
	return remoteChannel(channel), err
}

func remoteChannel(channel telegramstore.Channel) RemoteChannel {
	return RemoteChannel{ID: channel.ID, Name: channel.Name, Bots: channel.Bots}
}

func (c TelegramCreator) Delete(ctx context.Context, userID, channelID int64) error {
	if c.Storage == nil {
		return errors.New("Telegram storage is not configured")
	}
	return c.Storage.DeleteChannel(ctx, userID, channelID)
}
