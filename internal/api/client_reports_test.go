package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/principal"
)

func reportID(n int) gen.ClientId { return gen.ClientId(fmt.Sprintf("%032x", n)) }

func TestClientReportsKeepSixteenForAnHour(t *testing.T) {
	var reports clientReports
	start := time.Now()
	for n := range clientsPerUser {
		reports.put(1, reportID(n), gen.ClientStatus{Host: "nas"}, start.Add(time.Duration(n)*time.Second))
	}
	reports.put(1, reportID(0), gen.ClientStatus{Host: "nas"}, start.Add(20*time.Second))
	reports.put(2, reportID(1), gen.ClientStatus{Host: "other"}, start.Add(20*time.Second))
	reports.put(1, reportID(99), gen.ClientStatus{Host: "nas"}, start.Add(21*time.Second))
	kept := map[gen.ClientId]bool{}
	for _, client := range reports.of(1, start.Add(21*time.Second)) {
		kept[client.id] = true
	}
	if len(kept) != clientsPerUser || !kept[reportID(0)] || kept[reportID(1)] || !kept[reportID(99)] {
		t.Errorf("kept %v, want all but the client that was silent longest", kept)
	}
	if others := reports.of(2, start.Add(21*time.Second)); len(others) != 1 || others[0].status.Host != "other" {
		t.Errorf("clients of the other user = %+v", others)
	}

	client := reports.of(2, start)[0]
	if client.silent(client.at.Add(90*time.Second)) || !client.silent(client.at.Add(91*time.Second)) {
		t.Error("a client is silent after 90 seconds, not before")
	}
	if left := reports.of(1, start.Add(time.Hour+20*time.Second)); len(left) != 1 || left[0].id != reportID(99) {
		t.Errorf("after an hour %d clients are left, want the last", len(left))
	}
	reports.of(1, start.Add(3*time.Hour))
	if len(reports.users) != 0 {
		t.Errorf("%d users are left without a client", len(reports.users))
	}
}

func TestAClientThatStartsAgainTakesItsPlaceBack(t *testing.T) {
	var reports clientReports
	start := time.Now()
	reports.put(1, reportID(1), gen.ClientStatus{Program: "rclone v1.0.3", WaitingFiles: 2, Files: []gen.WaitingFile{{Path: "a"}, {Path: "b"}}}, start)
	again := start.Add(10 * time.Minute)
	reports.put(1, reportID(1), gen.ClientStatus{Program: "rclone v1.0.4", WaitingFiles: 1, Files: []gen.WaitingFile{{Path: "b"}}}, again)
	clients := reports.of(1, again)
	if len(clients) != 1 || clients[0].silent(again) || clients[0].status.Program != "rclone v1.0.4" || len(clients[0].status.Files) != 1 {
		t.Errorf("clients = %+v, want one with the last report", clients)
	}
}

func TestClientProblemsTellANearlyFullCacheDiskOnce(t *testing.T) {
	const gib = 1 << 30
	disk := func(host string, total, free int64) gen.ClientStatus {
		return gen.ClientStatus{Host: host, CacheTotalBytes: total, CacheFreeBytes: free}
	}
	for _, tc := range []struct {
		total, free int64
		low         bool
	}{{0, 0, false}, {100 * gib, 0, true}, {100 * gib, 20*gib - 1, true}, {100 * gib, 20 * gib, false}, {1000 * gib, 49 * gib, true}, {1000 * gib, 51 * gib, false}} {
		if got := cacheDiskLow(disk("", tc.total, tc.free)); got != tc.low {
			t.Errorf("%d GiB free of %d GiB: low = %t, want %t", tc.free/gib, tc.total/gib, got, tc.low)
		}
	}

	handler := new(Handler)
	start := time.Now()
	problems := func(userID int64, at time.Duration) []gen.Problem {
		t.Helper()
		items, err := handler.clientProblems(t.Context(), userID, start.Add(at))
		if err != nil {
			t.Fatal(err)
		}
		return items
	}
	handler.clients.put(1, reportID(1), disk("nas", 100*gib, gib), start)
	handler.clients.put(1, reportID(2), disk("desk", 100*gib, gib), start.Add(time.Minute))
	handler.clients.put(1, reportID(3), disk("roomy", 100*gib, 90*gib), start.Add(time.Minute))
	handler.clients.put(1, reportID(1), disk("nas", 100*gib, 2*gib), start.Add(time.Minute))
	items := problems(1, time.Minute)
	if len(items) != 1 || items[0].Count != 2 || items[0].Subject.Value != "desk" || !items[0].FirstAt.Equal(start) || !items[0].LastAt.Equal(start.Add(time.Minute)) {
		t.Errorf("problems = %+v, want one line since the start", items)
	}
	if other := problems(2, time.Minute); len(other) != 0 {
		t.Errorf("another user gets %+v", other)
	}
	if silent := problems(1, 3*time.Minute); len(silent) != 0 {
		t.Errorf("silent clients give %+v", silent)
	}
	handler.clients.put(1, reportID(1), disk("nas", 100*gib, 50*gib), start.Add(2*time.Minute))
	handler.clients.put(1, reportID(2), disk("desk", 0, 0), start.Add(2*time.Minute))
	if gone := problems(1, 2*time.Minute); len(gone) != 0 {
		t.Errorf("disks with room give %+v", gone)
	}
}

type keyAuthenticator struct{}

func (keyAuthenticator) AuthenticateBearer(ctx context.Context, key string) (Identity, error) {
	return keyAuthenticator{}.AuthenticateAPIKey(ctx, key)
}

func (keyAuthenticator) AuthenticateAPIKey(_ context.Context, key string) (Identity, error) {
	if key != "good" {
		return Identity{}, authn.ErrInvalidCredential
	}
	return principal.Identity{UserID: 7}, nil
}

// The body is what rclone-enchanced sends: backend/teldrive/api/types.go.
func TestPutClientStatusTakesTheReportOfRclone(t *testing.T) {
	const report = `{"program":"rclone v1.0.3","host":"nas","cacheTotalBytes":1000,"cacheFreeBytes":10,"cacheUsedBytes":900,"waitingFiles":2,"waitingBytes":30,"files":[` +
		`{"path":"secret/a.mkv","size":10,"dueInSeconds":0,"tries":0,"uploading":true},{"path":"secret/b.mkv","size":20,"dueInSeconds":60,"tries":3,"uploading":false,"held":"secret reason"}]}`
	file := `{"path":"secret/a.mkv","size":1,"dueInSeconds":1,"tries":0,"uploading":false}`
	id := strings.Repeat("0a", 16)
	var log bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for name, tc := range map[string]struct {
		id, key, body string
		status        int
	}{
		"report":         {id, "good", report, http.StatusNoContent},
		"newer rclone":   {id, "good", strings.Replace(report, "{", `{"later":{"a":[1]},`, 1), http.StatusNoContent},
		"nothing waits":  {id, "good", `{"program":"","host":"","cacheTotalBytes":0,"cacheFreeBytes":0,"cacheUsedBytes":0,"waitingFiles":0,"waitingBytes":0,"files":[]}`, http.StatusNoContent},
		"500 files":      {id, "good", strings.Replace(report, `"files":[`, `"files":[`+strings.Repeat(file+",", 498), 1), http.StatusNoContent},
		"501 files":      {id, "good", strings.Replace(report, `"files":[`, `"files":[`+strings.Repeat(file+",", 499), 1), http.StatusBadRequest},
		"negative size":  {id, "good", strings.Replace(report, `"size":20`, `"size":-20`, 1), http.StatusBadRequest},
		"negative space": {id, "good", strings.Replace(report, `"cacheFreeBytes":10`, `"cacheFreeBytes":-1`, 1), http.StatusBadRequest},
		"long path":      {id, "good", strings.Replace(report, "secret/a.mkv", strings.Repeat("a", 8193), 1), http.StatusBadRequest},
		"long host":      {id, "good", strings.Replace(report, "nas", strings.Repeat("n", 256), 1), http.StatusBadRequest},
		"too large":      {id, "good", report + strings.Repeat(" ", maxRequestBody), http.StatusRequestEntityTooLarge},
		"short ID":       {id[1:], "good", report, http.StatusBadRequest},
		"upper hex":      {strings.ToUpper(id), "good", report, http.StatusBadRequest},
		"other key":      {id, "bad", report, http.StatusUnauthorized},
		"no key":         {id, "", report, http.StatusUnauthorized},
	} {
		t.Run(name, func(t *testing.T) {
			for _, header := range []string{"X-Api-Key", "Authorization"} {
				handler := new(Handler)
				server, err := NewServer(handler, NewSecurity(keyAuthenticator{}))
				if err != nil {
					t.Fatal(err)
				}
				request := httptest.NewRequest(http.MethodPut, "/v1/clients/"+tc.id+"/status", strings.NewReader(tc.body))
				request.Header.Set("Content-Type", "application/json")
				if tc.key != "" {
					request.Header.Set(header, map[string]string{"X-Api-Key": "", "Authorization": "Bearer "}[header]+tc.key)
				}
				recorder := httptest.NewRecorder()
				server.ServeHTTP(recorder, request)
				if recorder.Code != tc.status {
					t.Fatalf("%s: %d %s, want %d", header, recorder.Code, recorder.Body, tc.status)
				}
				clients := handler.clients.of(7, time.Now())
				if tc.status != http.StatusNoContent {
					if len(clients) != 0 {
						t.Fatalf("a refused report was kept: %+v", clients)
					}
					continue
				}
				if len(clients) != 1 || clients[0].id != gen.ClientId(tc.id) {
					t.Fatalf("clients = %+v", clients)
				}
				if name == "report" {
					if kept, err := json.Marshal(&clients[0].status); err != nil || string(kept) != report {
						t.Errorf("kept %s, %v", kept, err)
					}
				}
			}
		})
	}
	if strings.Contains(log.String(), "secret") {
		t.Errorf("the log has a name of a file: %s", &log)
	}
}
