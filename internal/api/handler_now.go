package api

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/bots"
)

const nowUploads = 200

func (h *Handler) PutClientStatus(ctx context.Context, req *gen.ClientStatus, params gen.PutClientStatusParams) (gen.PutClientStatusRes, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	h.clients.put(userID, params.ClientId, *req, time.Now())
	return &gen.PutClientStatusNoContent{}, nil
}

// GetNow is asked every few seconds: it reads memory and a few rows, and waits for no count.
func (h *Handler) GetNow(ctx context.Context) (gen.GetNowRes, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	if h.Catalog == nil || h.Uploads == nil || h.Bots == nil || h.Channels == nil {
		return nil, mapServiceError(ErrOperationUnavailable)
	}
	uploads, err := h.Uploads.Open(ctx, userID, nowUploads)
	if err != nil {
		return nil, mapServiceError(err)
	}
	streams := h.streams.of(userID)
	folders := make([]pgtype.UUID, 0, len(streams)+len(uploads))
	for _, stream := range streams {
		folders = append(folders, stream.parent)
	}
	for _, upload := range uploads {
		folders = append(folders, upload.ParentID)
	}
	paths, err := h.Catalog.FolderPaths(ctx, userID, folders)
	if err != nil {
		return nil, mapServiceError(err)
	}
	parentPath := func(parent pgtype.UUID) gen.OptString {
		if !parent.Valid {
			return gen.NewOptString("/")
		}
		return optionalName(paths[parent])
	}

	now := time.Now()
	response := gen.Now{
		At: now, Streams: make([]gen.NowStream, 0, len(streams)), Uploads: make([]gen.NowUpload, 0, len(uploads)),
		Clients: []gen.NowClient{},
	}
	for _, stream := range streams {
		state := stream.state(now)
		item := gen.NowStream{
			FileId: apiUUID(stream.file), Name: stream.name, ParentId: optionalAPIUUID(stream.parent), ParentPath: parentPath(stream.parent),
			Size: stream.size, Position: state.position, BytesPerSecond: state.rate, StartedAt: stream.startedAt, Program: optionalName(stream.program),
		}
		if !state.waitingSince.IsZero() {
			item.WaitingSince = gen.NewOptDateTime(state.waitingSince)
		}
		response.Streams = append(response.Streams, item)
	}
	for _, upload := range uploads {
		item := gen.NowUpload{
			UploadId: gen.UUID(upload.ID.Bytes), Name: upload.Name, ParentId: optionalAPIUUID(upload.ParentID), ParentPath: parentPath(upload.ParentID),
			StoredBytes: upload.StoredBytes, StartedAt: upload.CreatedAt.Time, Active: upload.Active,
		}
		if !upload.Active {
			item.IdleSince = gen.NewOptDateTime(upload.IdleSince.Time)
		}
		if upload.ExpectedSize >= 0 {
			item.Size = gen.NewOptInt64(upload.ExpectedSize)
		}
		response.Uploads, response.UploadsTotal = append(response.Uploads, item), upload.Total
	}
	for _, client := range h.clients.of(userID, now) {
		response.Clients = append(response.Clients, gen.NowClient{ID: client.id, ReportedAt: client.at, Silent: client.silent(now), Status: client.status})
	}

	if response.Bots, err = h.nowBots(ctx, userID, now); err != nil {
		return nil, mapServiceError(err)
	}
	channel, fill, err := h.Channels.SelectedFill(ctx, userID)
	if err != nil {
		return nil, mapServiceError(err)
	}
	if channel != nil {
		item := gen.NowChannel{ID: channel.ChannelID, Name: channel.Name}
		if fill != nil {
			item.Fill = gen.NewOptChannelFill(gen.ChannelFill{UsedParts: fill.UsedParts, PartLimit: fill.PartLimit, AutoCreate: fill.AutoCreate})
		}
		response.Channel = gen.NewOptNowChannel(item)
	}
	return &response, nil
}

func (h *Handler) nowBots(ctx context.Context, userID int64, now time.Time) (gen.NowBots, error) {
	rows, err := h.Bots.List(ctx, bots.ListInput{UserID: userID, Limit: problemBots})
	if err != nil {
		return gen.NowBots{}, err
	}
	var waits map[int64]time.Time
	if h.FloodWaits != nil {
		waits = h.FloodWaits()
	}
	var count gen.NowBots
	for _, row := range rows {
		switch {
		case !row.Enabled:
			count.Disabled++
		case waits[row.BotID].After(now) || row.RetryAfter.Time.After(now):
			count.Waiting++
		default:
			count.Working++
		}
	}
	return count, nil
}
