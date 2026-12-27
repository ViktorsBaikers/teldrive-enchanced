package telegramstore

import "context"

type attachmentDownloadKey struct{}

// WithAttachmentDownload selects all eligible bots, whatever the limit for
// download bots is. Everything else follows the normal download configuration.
func WithAttachmentDownload(ctx context.Context) context.Context {
	return context.WithValue(ctx, attachmentDownloadKey{}, true)
}

type downloadMessageKey struct{}

type downloadMessage struct{ channelID, messageID int64 }

// WithDownloadMessage names the message that a download session reads first, so that the
// session can go to an account that has looked it up already.
func WithDownloadMessage(ctx context.Context, channelID, messageID int64) context.Context {
	return context.WithValue(ctx, downloadMessageKey{}, downloadMessage{channelID, messageID})
}

type knowsDocumentKey struct{}

// WithKnowsDocument makes KnowsDocument return knows.
func WithKnowsDocument(ctx context.Context, knows func(accountID int64) bool) context.Context {
	return context.WithValue(ctx, knowsDocumentKey{}, knows)
}

// KnowsDocument returns the function that reports whether an account can read the document of
// the download without a lookup, or nil when the document is not known.
func KnowsDocument(ctx context.Context) func(accountID int64) bool {
	knows, _ := ctx.Value(knowsDocumentKey{}).(func(int64) bool)
	return knows
}

type avoidedAccountsKey struct{}

// WithAvoidedAccounts makes a download session begin with another account than these, if one is free.
func WithAvoidedAccounts(ctx context.Context, accounts []int64) context.Context {
	return context.WithValue(ctx, avoidedAccountsKey{}, accounts)
}

func AvoidedAccounts(ctx context.Context) []int64 {
	accounts, _ := ctx.Value(avoidedAccountsKey{}).([]int64)
	return accounts
}

func IsAttachmentDownload(ctx context.Context) bool {
	value, _ := ctx.Value(attachmentDownloadKey{}).(bool)
	return value
}
