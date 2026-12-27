package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

type StorageDashboard struct {
	Summary    StorageSummary
	Growth     []StorageGrowthPoint
	Categories []CategoryStatistic
	Channels   []StorageChannelStatistic
	Cleanup    StorageCleanupStatistics
	Activity   []StorageActivity
}

type StorageSummary struct {
	LogicalBytes  int64
	ActiveFiles   int64
	ActiveFolders int64
	TrashedFiles  int64
	TrashBytes    int64
}

type StorageGrowthPoint struct {
	Day          time.Time
	AddedBytes   int64
	LogicalBytes int64
}

type StorageChannelStatistic struct {
	ChannelID     int64
	Name          string
	Selected      bool
	Health        string
	LastCheckedAt *time.Time
	PartCount     int64
	StoredBytes   int64
}

type StorageCleanupStatistics struct {
	TrashBytes            int64
	StaleUploadBytes      int64
	StaleUploads          int64
	TotalReclaimableBytes int64
}

type StorageActivity struct {
	ID           int64
	Type         string
	ResourceType string
	ResourceID   string
	Label        string
	OccurredAt   time.Time
}

func (s *Service) StorageDashboard(ctx context.Context, userID int64) (StorageDashboard, error) {
	if userID <= 0 {
		return StorageDashboard{}, ErrInvalidOwner
	}
	totals, err := s.queries.GetStorageDashboardTotals(ctx, userID)
	if err != nil {
		return StorageDashboard{}, fmt.Errorf("get storage totals: %w", err)
	}
	cleanup, err := s.queries.GetStorageCleanupStatistics(ctx, userID)
	if err != nil {
		return StorageDashboard{}, fmt.Errorf("get storage cleanup statistics: %w", err)
	}
	growthRows, err := s.queries.ListStorageGrowth(ctx, userID)
	if err != nil {
		return StorageDashboard{}, fmt.Errorf("list storage growth: %w", err)
	}
	channelRows, err := s.queries.ListStorageChannelStatistics(ctx, userID)
	if err != nil {
		return StorageDashboard{}, fmt.Errorf("list storage channels: %w", err)
	}
	activityRows, err := s.queries.ListRecentStorageActivity(ctx, sqlcgen.ListRecentStorageActivityParams{
		UserID: userID, ActivityLimit: 8,
	})
	if err != nil {
		return StorageDashboard{}, fmt.Errorf("list storage activity: %w", err)
	}
	categories, err := s.CategoryStatistics(ctx, userID)
	if err != nil {
		return StorageDashboard{}, err
	}

	result := StorageDashboard{
		Summary: StorageSummary{
			LogicalBytes: totals.LogicalBytes,
			ActiveFiles:  totals.ActiveFiles, ActiveFolders: totals.ActiveFolders,
			TrashedFiles: totals.TrashedFiles, TrashBytes: totals.TrashBytes,
		},
		Categories: categories,
		Cleanup: StorageCleanupStatistics{
			TrashBytes: cleanup.TrashBytes, StaleUploadBytes: cleanup.StaleUploadBytes,
			StaleUploads:          cleanup.StaleUploads,
			TotalReclaimableBytes: cleanup.TrashBytes + cleanup.StaleUploadBytes,
		},
		Growth:   make([]StorageGrowthPoint, 0, len(growthRows)),
		Channels: make([]StorageChannelStatistic, 0, len(channelRows)),
		Activity: make([]StorageActivity, 0, len(activityRows)),
	}
	for _, row := range growthRows {
		result.Growth = append(result.Growth, StorageGrowthPoint{
			Day: row.Day.Time.UTC(), AddedBytes: row.AddedBytes, LogicalBytes: row.LogicalBytes,
		})
	}
	for _, row := range channelRows {
		item := StorageChannelStatistic{
			ChannelID: row.ChannelID, Name: row.Name, Selected: row.Selected, Health: row.Health,
			PartCount: row.PartCount, StoredBytes: row.StoredBytes,
		}
		if row.LastCheckedAt.Valid {
			value := row.LastCheckedAt.Time.UTC()
			item.LastCheckedAt = &value
		}
		result.Channels = append(result.Channels, item)
	}
	for _, row := range activityRows {
		item := StorageActivity{
			ID: row.ID, Type: row.EventType, ResourceType: row.ResourceType,
			OccurredAt: row.OccurredAt.Time.UTC(), Label: storageActivityLabel(row.EventType, row.Payload),
		}
		if row.ResourceID.Valid {
			item.ResourceID = row.ResourceID.String
		}
		result.Activity = append(result.Activity, item)
	}
	return result, nil
}

// maxBrokenFiles bounds the list of a lost channel; its total stays exact.
const maxBrokenFiles = 1000

type BrokenFile struct {
	ID           uuid.UUID
	ParentID     *uuid.UUID
	ParentPath   string
	Name         string
	Size         int64
	MissingParts int64
	DamagedAt    int64 // offset in the file; -1 when nothing is damaged
}

// BrokenFiles returns the first active files of the user with parts that are gone from Telegram or damaged,
// and how many there are.
func (s *Service) BrokenFiles(ctx context.Context, userID int64) ([]BrokenFile, int64, error) {
	if userID <= 0 {
		return nil, 0, ErrInvalidOwner
	}
	rows, err := s.queries.ListBrokenFiles(ctx, sqlcgen.ListBrokenFilesParams{UserID: userID, FileLimit: maxBrokenFiles})
	if err != nil {
		return nil, 0, fmt.Errorf("list broken files: %w", err)
	}
	ids := make([]uuid.UUID, len(rows))
	for i, row := range rows {
		ids[i] = row.ID.Bytes
	}
	paths, err := s.ParentPaths(ctx, userID, ids)
	if err != nil {
		return nil, 0, err
	}
	var total int64
	files := make([]BrokenFile, 0, len(rows))
	for i, row := range rows {
		total = row.Total
		file := BrokenFile{ID: ids[i], ParentPath: paths[ids[i]], Name: row.Name, Size: row.Size.Int64, MissingParts: row.MissingParts, DamagedAt: row.DamagedAt}
		if parent, ok := dbtypes.GoogleUUID(row.ParentID); ok {
			file.ParentID = &parent
		}
		files = append(files, file)
	}
	return files, total, nil
}

// LostFiles sums up the list of BrokenFiles.
func (s *Service) LostFiles(ctx context.Context, userID int64) (*sqlcgen.SummarizeLostFilesRow, error) {
	row, err := s.queries.SummarizeLostFiles(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("sum up lost files: %w", err)
	}
	return row, nil
}

// ProblemNames names those of the uploads, files, bots and channels that belong to the user.
func (s *Service) ProblemNames(ctx context.Context, userID int64, uploads, files []pgtype.UUID, bots, channels []int64) ([]*sqlcgen.ListProblemNamesRow, error) {
	rows, err := s.queries.ListProblemNames(ctx, sqlcgen.ListProblemNamesParams{
		UserID: userID, Uploads: uploads, Files: files, Bots: bots, Channels: channels,
	})
	if err != nil {
		return nil, fmt.Errorf("name what problems concern: %w", err)
	}
	return rows, nil
}

// MarkPartLost records what Telegram answered about the message of a part. Its file is on the list of
// BrokenFiles after two losses at least an hour apart.
func (s *Service) MarkPartLost(ctx context.Context, channelID, messageID int64, lost bool) error {
	if err := s.queries.SetPartsLost(ctx, sqlcgen.SetPartsLostParams{Lost: lost, ChannelID: channelID, MessageIds: []int64{messageID}}); err != nil {
		return fmt.Errorf("mark lost part: %w", err)
	}
	return nil
}

// MarkPartDamaged records the offset in the content of a part from which on it does not decrypt. Its file
// is on the list of BrokenFiles at once.
func (s *Service) MarkPartDamaged(ctx context.Context, channelID, messageID, offset int64) error {
	if err := s.queries.SetPartDamaged(ctx, sqlcgen.SetPartDamagedParams{DamagedOffset: offset, ChannelID: channelID, MessageID: messageID}); err != nil {
		return fmt.Errorf("mark damaged part: %w", err)
	}
	return nil
}

func storageActivityLabel(eventType string, payload []byte) string {
	var values map[string]any
	if json.Unmarshal(payload, &values) == nil {
		if name, ok := values["name"].(string); ok && name != "" {
			return name
		}
	}
	return eventType
}
