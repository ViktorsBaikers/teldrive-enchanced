package jobs

import (
	"errors"
	"testing"

	"github.com/gotd/td/tgerr"
)

func TestFailureCauseReadsTheTextOfARun(t *testing.T) {
	for _, tc := range []struct {
		text         string
		reason, code string
	}{
		{provisionFailure{tgerr.New(400, "BOT_GROUPS_BLOCKED")}.Error(), "groups_blocked", "BOT_GROUPS_BLOCKED"},
		{provisionFailure{errors.New("could not connect to Telegram")}.Error(), "connection_failed", ""},
		{provisionFailure{errors.New("strange")}.Error(), "other", ""},
		{"list channels for bot provisioning: FATAL: too many clients (SQLSTATE 53300)", "database_failed", ""},
	} {
		if reason, code := (Failure{Kind: BotProvisionKind, LastError: tc.text}).Cause(); reason != tc.reason || code != tc.code {
			t.Errorf("Cause(%q) = %s %s, want %s %s", tc.text, reason, code, tc.reason, tc.code)
		}
	}
	if reason, code := (Failure{Kind: UploadSourceKind, LastError: "rpc error code 420: FLOOD_WAIT (9)"}).Cause(); reason != "" || code != "FLOOD_WAIT" {
		t.Errorf("another task: %s %s", reason, code)
	}
	if reason, code := (Failure{Kind: UploadBatchKind, SourceReason: sourceNotFound}).Cause(); reason != sourceNotFound || code != "" {
		t.Errorf("a source of an import: %s %s", reason, code)
	}
}
