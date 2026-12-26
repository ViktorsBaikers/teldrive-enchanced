package telegramstore

import "context"

type attachmentDownloadKey struct{}

// WithAttachmentDownload selects all eligible bots, whatever the limit for
// download bots is. Everything else follows the normal download configuration.
func WithAttachmentDownload(ctx context.Context) context.Context {
	return context.WithValue(ctx, attachmentDownloadKey{}, true)
}

func IsAttachmentDownload(ctx context.Context) bool {
	value, _ := ctx.Value(attachmentDownloadKey{}).(bool)
	return value
}
