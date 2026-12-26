package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/backup"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

// roleAuthenticator takes the role as the token.
type roleAuthenticator struct{}

func (roleAuthenticator) AuthenticateBearer(_ context.Context, token string) (Identity, error) {
	roles, ok := map[string][]string{"owner": {"user", "admin", "owner"}, "admin": {"user", "admin"}, "user": {"user"}}[token]
	if !ok {
		return Identity{}, authn.ErrInvalidCredential
	}
	return Identity{UserID: 1001, SessionID: uuid.New(), Roles: roles, Source: "bearer"}, nil
}

func (a roleAuthenticator) AuthenticateAPIKey(ctx context.Context, key string) (Identity, error) {
	identity, err := a.AuthenticateBearer(ctx, key)
	return Identity{UserID: identity.UserID, Roles: identity.Roles, Source: "api_key"}, err
}

type copyFixture struct {
	*httptest.Server
	row     sqlcgen.DatabaseCopySetting
	updates []string
	free    bool // nobody makes a copy
}

func newCopyFixture(t *testing.T) *copyFixture {
	t.Helper()
	cipher, err := secureblob.NewWithKey(make([]byte, 32), bytes.NewReader(bytes.Repeat([]byte{7}, 1<<10)))
	if err != nil {
		t.Fatal(err)
	}
	seal := func(purpose string, value []byte) []byte {
		sealed, err := cipher.Seal(purpose, value)
		if err != nil {
			t.Fatal(err)
		}
		return sealed
	}
	f := &copyFixture{free: true}
	f.row = sqlcgen.DatabaseCopySetting{
		MinuteOfDay: 180, Host: "nas.local", Port: 22, Username: "copy", Folder: "/copies", FileID: "0123abcd",
		PrivateKeyCiphertext: seal("database-copy-ssh-key", make([]byte, ed25519.SeedSize)),
		PasswordCiphertext:   seal("database-copy-password", []byte("the secret password")),
	}
	pool := onepool.New(t, map[string]any{
		"GetDatabaseCopySettings": func(string) any { return &f.row },
		"UpdateDatabaseCopySettings": func(query string) any {
			f.updates = append(f.updates, query)
			return &f.row
		},
		"": func(query string) any {
			if strings.Contains(query, "pg_try_advisory_lock") {
				return &struct{ Locked bool }{f.free}
			}
			return nil
		},
	})
	copies, err := backup.NewService(pool, cipher, "teldrive", "test", backup.Keys{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = copies.Close(context.Background()) })
	server, err := NewServer(&Handler{Copies: copies}, NewSecurity(roleAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	f.Server = httptest.NewServer(server)
	t.Cleanup(f.Close)
	return f
}

func (f *copyFixture) do(t *testing.T, method, path, body string, header http.Header) (int, http.Header, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, f.URL+"/v1/database-copy"+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header = header
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := f.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	text, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, response.Header, string(text)
}

func cookieOf(role string) http.Header { return http.Header{"Cookie": {accessCookieName + "=" + role}} }

const validCopySettings = `{"enabled":false,"minuteOfDay":60,"host":"nas.local","port":22,"username":"copy","folder":"/copies"}`

func TestDatabaseCopyIsForTheOwnerInABrowser(t *testing.T) {
	f := newCopyFixture(t)
	for _, operation := range []struct{ method, path, body string }{
		{http.MethodGet, "", ""},
		{http.MethodPut, "", validCopySettings},
		{http.MethodPost, "/test", "{}"},
		{http.MethodDelete, "/host-key", ""},
		{http.MethodPost, "/runs", ""},
		{http.MethodPost, "/download", ""},
	} {
		for name, refused := range map[string]struct {
			header http.Header
			status int
		}{
			"nobody":                  {http.Header{}, http.StatusUnauthorized},
			"API key of the owner":    {http.Header{"X-Api-Key": {"owner"}}, http.StatusUnauthorized},
			"token of the owner":      {http.Header{"Authorization": {"Bearer owner"}}, http.StatusUnauthorized},
			"visitor of a share":      {http.Header{"X-Share-Password": {"owner"}, "Cookie": {"teldrive_share_download=owner"}}, http.StatusUnauthorized},
			"administrator":           {cookieOf("admin"), http.StatusForbidden},
			"other user":              {cookieOf("user"), http.StatusForbidden},
			"other user with API key": {http.Header{"Cookie": {accessCookieName + "=user"}, "X-Api-Key": {"owner"}}, http.StatusForbidden},
		} {
			if status, _, body := f.do(t, operation.method, operation.path, operation.body, refused.header); status != refused.status {
				t.Errorf("%s %s by %s = %d %s, want %d", operation.method, operation.path, name, status, body, refused.status)
			}
		}
	}
	if len(f.updates) != 0 {
		t.Error("a refused request changed the settings")
	}
	for _, identity := range []Identity{
		{UserID: 1, Roles: []string{"owner"}, Source: "api_key"},
		{UserID: 1, Roles: []string{"owner"}, Source: "event_ticket", SessionID: uuid.New()},
		{UserID: 1, Roles: []string{"owner"}, Source: "bearer"},
	} {
		if _, err := (&Handler{Copies: &backup.Service{}}).ownerCopies(principal.WithIdentity(t.Context(), identity)); err == nil {
			t.Errorf("%+v is accepted", identity)
		}
	}
}

func TestDatabaseCopyShowsNoSecret(t *testing.T) {
	f := newCopyFixture(t)
	for _, request := range []struct{ method, body string }{{http.MethodGet, ""}, {http.MethodPut, validCopySettings}} {
		status, _, body := f.do(t, request.method, "", request.body, cookieOf("owner"))
		if status != http.StatusOK || !strings.Contains(body, `"passwordSet":true`) || !strings.Contains(body, `"publicKey":"ssh-ed25519 `) {
			t.Fatalf("%s = %d %s", request.method, status, body)
		}
		for _, secret := range []string{"the secret password", "rivate", "iphertext", "0123abcd"} {
			if strings.Contains(body, secret) {
				t.Errorf("%s shows %q: %s", request.method, secret, body)
			}
		}
	}
}

func TestDatabaseCopySettingsAreChecked(t *testing.T) {
	f := newCopyFixture(t)
	change := func(old, new string) string {
		if !strings.Contains(validCopySettings, old) {
			t.Fatalf("no %s", old)
		}
		return strings.Replace(validCopySettings, old, new, 1)
	}
	for name, test := range map[string]struct {
		body   string
		status int
	}{
		"time":            {change(":60", ":1440"), http.StatusBadRequest},
		"port 0":          {change(":22", ":0"), http.StatusBadRequest},
		"port too high":   {change(":22", ":65536"), http.StatusBadRequest},
		"scheme":          {change("nas.local", "sftp://nas"), http.StatusUnprocessableEntity},
		"path as host":    {change("nas.local", "/etc/passwd"), http.StatusUnprocessableEntity},
		"option as host":  {change("nas.local", "nas -o ProxyCommand=x"), http.StatusUnprocessableEntity},
		"host too long":   {change("nas.local", strings.Repeat("a", 254)), http.StatusBadRequest},
		"user too long":   {change(`"copy"`, `"`+strings.Repeat("a", 256)+`"`), http.StatusBadRequest},
		"folder too long": {change("/copies", "/"+strings.Repeat("a", 4096)), http.StatusBadRequest},
		"folder in lines": {change("/copies", `/a\nb`), http.StatusUnprocessableEntity},
		"short password":  {change(`"enabled"`, `"password":"short","enabled"`), http.StatusUnprocessableEntity},
		"long password":   {change(`"enabled"`, `"password":"`+strings.Repeat("a", 1025)+`","enabled"`), http.StatusBadRequest},
		"not tested":      {change("false", "true"), http.StatusConflict},
		"body too large":  {change("/copies", strings.Repeat("a", 1<<20)), http.StatusRequestEntityTooLarge},
	} {
		if status, _, body := f.do(t, http.MethodPut, "", test.body, cookieOf("owner")); status != test.status {
			t.Errorf("%s = %d %s, want %d", name, status, body, test.status)
		}
	}
	if len(f.updates) != 0 {
		t.Fatalf("refused settings were stored: %v", f.updates)
	}
	for _, password := range []string{"", `"password":"",`} {
		f.updates = nil
		if status, _, body := f.do(t, http.MethodPut, "", change("{", "{"+password), cookieOf("owner")); status != http.StatusOK || len(f.updates) != 1 {
			t.Fatalf("save = %d %s", status, body)
		}
		if query := strings.ToLower(strings.Join(strings.Fields(f.updates[0]), " ")); !strings.Contains(query, "coalesce( null , password_ciphertext)") && !strings.Contains(query, "coalesce(null, password_ciphertext)") {
			t.Errorf("an empty password replaces the stored one: %s", f.updates[0])
		}
	}
	f.row.TestedAt, f.row.HostKey = dbtypes.Time(time.Now()), dbtypes.Text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	if status, _, body := f.do(t, http.MethodPut, "", change("false", "true"), cookieOf("owner")); status != http.StatusOK {
		t.Errorf("turn on after a test = %d %s", status, body)
	}
}

func TestDatabaseCopyRefusesASecondWork(t *testing.T) {
	f := newCopyFixture(t)
	f.row.HostKey = dbtypes.Text("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	f.free = false
	for _, operation := range []struct{ method, path, body string }{
		{http.MethodPost, "/runs", ""}, {http.MethodPost, "/test", "{}"}, {http.MethodPost, "/download", ""},
	} {
		if status, _, body := f.do(t, operation.method, operation.path, operation.body, cookieOf("owner")); status != http.StatusConflict || !strings.Contains(body, "database_copy_running") {
			t.Errorf("%s during a copy = %d %s", operation.path, status, body)
		}
	}
}

func TestDatabaseCopyTestTellsWhyItFailed(t *testing.T) {
	f := newCopyFixture(t)
	listener := httptest.NewServer(http.NotFoundHandler()) // no SSH there
	defer listener.Close()
	_, port, _ := strings.Cut(strings.TrimPrefix(listener.URL, "http://"), ":")
	number, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	f.row.Host, f.row.Port = "127.0.0.1", int32(number)
	status, _, body := f.do(t, http.MethodPost, "/test", "{}", cookieOf("owner"))
	if status != http.StatusOK || !strings.Contains(body, `"succeeded":false`) || !strings.Contains(body, `"errorCode":"unreachable"`) {
		t.Errorf("test = %d %s", status, body)
	}
	f.row.Folder = ""
	if status, _, body := f.do(t, http.MethodPost, "/test", "{}", cookieOf("owner")); status != http.StatusConflict || !strings.Contains(body, "database_copy_not_configured") {
		t.Errorf("test without a folder = %d %s", status, body)
	}
}

func TestDatabaseCopyDownloadIsRefused(t *testing.T) {
	f := newCopyFixture(t)
	// A link of another site brings the cookie along, and over plain HTTP nothing tells where it came
	// from. The check of the origin covers only methods that change something.
	if status, _, body := f.do(t, http.MethodGet, "/download", "", cookieOf("owner")); status != http.StatusMethodNotAllowed {
		t.Errorf("download by a link = %d %s", status, body)
	}
	f.row.PasswordCiphertext = nil
	if status, header, body := f.do(t, http.MethodPost, "/download", "", cookieOf("owner")); status != http.StatusConflict || !strings.Contains(body, "database_copy_not_configured") || header.Get("Content-Disposition") != "" {
		t.Errorf("download without a password = %d %v %s", status, header, body)
	}
}

func TestDatabaseCopyDownloadIsWholeOrBreaksOff(t *testing.T) {
	var failure error
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = sendCopy(r.Context(), w, func(_ context.Context, dst io.Writer) error {
			_, _ = dst.Write(bytes.Repeat([]byte("x"), 100_000))
			return failure
		})
	}))
	defer server.Close()
	for _, failure = range []error{nil, errors.New("the database went away")} {
		response, err := server.Client().Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		if (err == nil) != (failure == nil) {
			t.Errorf("with the failure %v the browser sees %v", failure, err)
		}
		if disposition := response.Header.Get("Content-Disposition"); !strings.HasPrefix(disposition, "attachment; filename=teldrive-") || !strings.HasSuffix(disposition, ".tar.gz.age") {
			t.Errorf("Content-Disposition = %s", disposition)
		}
		if cache := response.Header.Get("Cache-Control"); cache != "no-store" {
			t.Errorf("Cache-Control = %s", cache)
		}
	}
}

func TestDatabaseCopyProblems(t *testing.T) {
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
	ago := func(hours int) time.Time { return now.Add(-time.Duration(hours) * time.Hour) }
	run := func(state string, hours int) *backup.Run {
		at := ago(hours)
		return &backup.Run{State: state, StartedAt: at, FinishedAt: &at, ErrorCode: map[string]string{"failed": "disk_full"}[state]}
	}
	for name, test := range map[string]struct {
		health backup.Health
		want   string
	}{
		"off":                         {backup.Health{}, ""},
		"off, old copy":               {backup.Health{LastGood: run("succeeded", 900), Last: run("succeeded", 900)}, ""},
		"good":                        {backup.Health{Enabled: true, LastGood: run("succeeded", 47), Last: run("succeeded", 47)}, ""},
		"overdue":                     {backup.Health{Enabled: true, LastGood: run("succeeded", 49), Last: run("succeeded", 49)}, "copy_overdue"},
		"failed today":                {backup.Health{Enabled: true, LastGood: run("succeeded", 26), Last: run("failed", 2)}, "copy_failed"},
		"failed for days":             {backup.Health{Enabled: true, LastGood: run("succeeded", 72), Last: run("failed", 1)}, "copy_failed copy_overdue"},
		"turned on just now":          {backup.Health{Enabled: true, ChangedAt: ago(1)}, ""},
		"never made a copy":           {backup.Health{Enabled: true, ChangedAt: ago(49)}, "copy_overdue"},
		"failed by hand, off":         {backup.Health{Last: run("failed", 2)}, "copy_failed"},
		"failed by hand long ago":     {backup.Health{Last: run("failed", 49)}, ""},
		"running after a good one":    {backup.Health{Enabled: true, LastGood: run("succeeded", 24), Last: &backup.Run{State: "running", StartedAt: now}}, ""},
		"good one in the future":      {backup.Health{Enabled: true, ChangedAt: ago(1), LastGood: run("succeeded", -900), Last: run("succeeded", -900)}, "copy_overdue"},
		"turned on in the future":     {backup.Health{Enabled: true, ChangedAt: ago(-900)}, "copy_overdue"},
		"failed in the future":        {backup.Health{Enabled: true, LastGood: run("succeeded", 26), Last: run("failed", -900)}, "copy_failed"},
		"failed in the future, off":   {backup.Health{Last: run("failed", -900)}, ""},
		"restored, workers still off": {backup.Health{Hold: &backup.Hold{RestoredAt: ago(1)}}, "workers_held"},
	} {
		var events []string
		for _, item := range copyProblemsOf(test.health, now) {
			events = append(events, item.Event)
			if item.LastAt.After(now) || item.Event == "copy_failed" && item.Reason.Value != "disk_full" {
				t.Errorf("%s: %+v", name, item)
			}
		}
		if got := strings.Join(events, " "); got != test.want {
			t.Errorf("%s: %q, want %q", name, got, test.want)
		}
	}
	for _, role := range []string{"admin", "user"} {
		if items, err := (&Handler{Copies: &backup.Service{}}).copyProblems(principal.WithIdentity(t.Context(), Identity{UserID: 1, Roles: []string{role}}), 1, now); err != nil || items != nil {
			t.Errorf("problems of the copy for %s: %v %v", role, items, err)
		}
	}
}
