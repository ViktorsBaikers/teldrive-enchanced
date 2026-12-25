package botgateway

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// Each attempt to provision a bot verifies it.
func TestSessionVerifierLogsInOnlyWithoutAValidSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	server, runner, bot := startLoginServer(t)
	verifier, err := NewSessionVerifier(runner.factory, runner)
	if err != nil {
		t.Fatal(err)
	}
	for attempt, logins := range []int{1, 1, 1, 2, 2} {
		if attempt == 3 {
			server.loseKeys(tgerr.New(401, "AUTH_KEY_UNREGISTERED"), tg.HelpGetConfigRequestTypeID, tg.UsersGetUsersRequestTypeID)
		}
		if identity, err := verifier.VerifyHealth(ctx, bot()); err != nil || identity.ID != lostBotID {
			t.Fatalf("attempt %d: %+v, %v", attempt, identity, err)
		}
		if got := server.count(); got != logins {
			t.Fatalf("%d logins after attempt %d, want %d", got, attempt, logins)
		}
	}
}

func TestSessionVerifierUsesSuppliedRunner(t *testing.T) {
	runner := &UploadAwareRunner{}
	verifier, err := NewSessionVerifier(&telegramstore.Factory{}, runner)
	if err != nil {
		t.Fatal(err)
	}
	if verifier.runner != runner {
		t.Fatal("health verifier created a separate runner")
	}
	if _, err := NewSessionVerifier(&telegramstore.Factory{}, nil); err == nil {
		t.Fatal("missing shared runner accepted")
	}
}
