package api

import (
	"context"
	"errors"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
)

func (h *Handler) GetStorageStats(ctx context.Context) (gen.GetStorageStatsRes, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	if h.Catalog == nil || h.Channels == nil {
		return nil, mapServiceError(ErrOperationUnavailable)
	}
	dashboard, err := h.Catalog.StorageDashboard(ctx, userID)
	if err != nil {
		return nil, mapServiceError(err)
	}

	response := gen.StorageDashboard{
		Summary: gen.StorageSummary{
			LogicalBytes:  dashboard.Summary.LogicalBytes,
			ActiveFiles:   dashboard.Summary.ActiveFiles,
			ActiveFolders: dashboard.Summary.ActiveFolders,
			TrashedFiles:  dashboard.Summary.TrashedFiles,
			TrashBytes:    dashboard.Summary.TrashBytes,
		},
		Growth:     make([]gen.StorageGrowthPoint, 0, len(dashboard.Growth)),
		Categories: make([]gen.FileCategoryStatistics, 0, len(dashboard.Categories)),
		Channels:   make([]gen.StorageChannelStatistic, 0, len(dashboard.Channels)),
		Cleanup: gen.StorageCleanupStatistics{
			TrashBytes:            dashboard.Cleanup.TrashBytes,
			StaleUploadBytes:      dashboard.Cleanup.StaleUploadBytes,
			StaleUploads:          dashboard.Cleanup.StaleUploads,
			TotalReclaimableBytes: dashboard.Cleanup.TotalReclaimableBytes,
		},
		Activity: make([]gen.StorageActivity, 0, len(dashboard.Activity)),
	}
	for _, point := range dashboard.Growth {
		response.Growth = append(response.Growth, gen.StorageGrowthPoint{
			Day: point.Day, AddedBytes: point.AddedBytes, LogicalBytes: point.LogicalBytes,
		})
	}
	for _, category := range dashboard.Categories {
		response.Categories = append(response.Categories, gen.FileCategoryStatistics{
			Category:   gen.FileCategory(category.Category),
			TotalFiles: category.TotalFiles,
			TotalSize:  category.TotalSize,
		})
	}
	for _, channel := range dashboard.Channels {
		fill, err := h.Channels.Fill(ctx, channel.ChannelID)
		if err != nil {
			return nil, mapServiceError(err)
		}
		item := gen.StorageChannelStatistic{
			ChannelId:   channel.ChannelID,
			Name:        channel.Name,
			Selected:    channel.Selected,
			Health:      channel.Health,
			PartCount:   channel.PartCount,
			StoredBytes: channel.StoredBytes,
			UsedParts:   fill.UsedParts,
			PartLimit:   fill.PartLimit,
			AutoCreate:  fill.AutoCreate,
		}
		if channel.LastCheckedAt != nil {
			item.LastCheckedAt = gen.NewOptDateTime(*channel.LastCheckedAt)
		}
		response.Channels = append(response.Channels, item)
	}
	for _, activity := range dashboard.Activity {
		item := gen.StorageActivity{
			ID:           activity.ID,
			Type:         activity.Type,
			ResourceType: activity.ResourceType,
			Label:        activity.Label,
			OccurredAt:   activity.OccurredAt,
		}
		if activity.ResourceID != "" {
			item.ResourceId = gen.NewOptString(activity.ResourceID)
		}
		response.Activity = append(response.Activity, item)
	}
	return &response, nil
}

func (h *Handler) ListBrokenFiles(ctx context.Context) (gen.ListBrokenFilesRes, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	if h.Catalog == nil {
		return nil, mapServiceError(ErrOperationUnavailable)
	}
	files, total, err := h.Catalog.BrokenFiles(ctx, userID)
	if err != nil {
		return nil, mapServiceError(err)
	}
	response := gen.BrokenFileList{Total: total, Items: make([]gen.BrokenFile, 0, len(files))}
	for _, file := range files {
		item := gen.BrokenFile{FileId: gen.UUID(file.ID), ParentPath: file.ParentPath, Name: file.Name, Size: file.Size, MissingParts: file.MissingParts}
		if file.ParentID != nil {
			item.ParentId = gen.NewOptUUID(gen.UUID(*file.ParentID))
		}
		if file.DamagedAt >= 0 {
			item.DamagedAt = gen.NewOptInt64(file.DamagedAt)
		}
		response.Items = append(response.Items, item)
	}
	return &response, nil
}

func (h *Handler) StartLibraryCheck(ctx context.Context) (gen.StartLibraryCheckRes, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	job, err := h.Jobs.InsertLibraryCheck(ctx, userID)
	if errors.Is(err, jobs.ErrRuntimeNotConfigured) {
		err = ErrOperationUnavailable
	}
	if err != nil {
		return nil, mapServiceError(err)
	}
	response := jobResponse(*job)
	return &response, nil
}
