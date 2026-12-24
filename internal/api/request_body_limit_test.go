package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/knadh/koanf/parsers/yaml"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
)

type countingBody struct {
	io.Reader
	read int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += int64(n)
	return n, err
}

func TestRequestBodyLimit(t *testing.T) {
	t.Parallel()
	server, err := NewServer(NewHandler(nil, nil, nil, nil, nil, 0, nil), NewSecurity(&switchAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	const id = "123e4567-e89b-12d3-a456-426614174000"
	ids := make([]gen.UUID, 500)
	for i := range ids {
		ids[i] = apiUUID(uuid.New())
	}
	encode := func(value any) string {
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	bookmarks := strings.Repeat(`{"text":"`+strings.Repeat("x", 2000)+`"},`, 499) + `{}`
	login := `{"phoneNumber":"` + strings.Repeat("1", 8<<20) + `"}`
	for _, test := range []struct {
		name, method, path, body string
		status                   int
		read                     int64
	}{
		{"bulk move of 500 files", http.MethodPost, "/v1/files/bulk/move", encode(&gen.FileBulkMoveRequest{FileIds: ids}), http.StatusServiceUnavailable, -1},
		{"bulk trash of 500 files", http.MethodPost, "/v1/files/bulk/trash", encode(&gen.FileBulkTrashRequest{FileIds: ids}), http.StatusServiceUnavailable, -1},
		{"bulk restore of 500 files", http.MethodPost, "/v1/files/bulk/restore", encode(&gen.FileBulkRestoreRequest{FileIds: ids}), http.StatusServiceUnavailable, -1},
		{"view state with 500 bookmarks", http.MethodPut, "/v1/files/" + id + "/view-state", `{"kind":"ebook","bookmarks":[` + bookmarks + `]}`, http.StatusServiceUnavailable, -1},
		{"login without credential", http.MethodPost, "/v1/auth/telegram/start", login, http.StatusRequestEntityTooLarge, 0},
		{"bulk move", http.MethodPost, "/v1/files/bulk/move", login, http.StatusRequestEntityTooLarge, 0},
	} {
		for _, chunked := range []bool{false, true} {
			t.Run(test.name+map[bool]string{true: " chunked"}[chunked], func(t *testing.T) {
				body := &countingBody{Reader: strings.NewReader(test.body)}
				request := httptest.NewRequest(test.method, test.path, body)
				request.ContentLength = int64(len(test.body))
				limit := test.read
				if chunked {
					request.ContentLength = -1
					if limit == 0 {
						limit = 1<<20 + 1
					}
				}
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Idempotency-Key", id)
				request.Header.Set("X-Api-Key", "credential")
				response := httptest.NewRecorder()
				server.ServeHTTP(response, request)
				if response.Code != test.status {
					t.Fatalf("status = %d, body = %.200s; want %d", response.Code, response.Body, test.status)
				}
				if limit >= 0 && body.read > limit {
					t.Fatalf("read %d bytes, want at most %d", body.read, limit)
				}
				var envelope struct {
					Error struct{ Code string } `json:"error"`
				}
				if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
					t.Fatal(err)
				}
				if tooLarge := test.status == http.StatusRequestEntityTooLarge; tooLarge != (envelope.Error.Code == "request_too_large") {
					t.Fatalf("code = %q", envelope.Error.Code)
				}
			})
		}
	}
}

func TestUploadPartBodyHasNoRequestLimit(t *testing.T) {
	t.Parallel()
	server, err := NewServer(NewHandler(nil, nil, nil, nil, nil, 0, nil), NewSecurity(&switchAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	const id = "123e4567-e89b-12d3-a456-426614174000"
	for _, path := range []string{"/v1/uploads/" + id + "/parts/1", "/v1/uploads/guarded/" + id + "/parts/1", "/v1/public/shares/token/uploads/" + id + "/parts/1"} {
		request := httptest.NewRequest(http.MethodPut, path, strings.NewReader(""))
		request.ContentLength = 2 << 30
		request.Header.Set("Content-Type", "application/octet-stream")
		request.Header.Set("X-Api-Key", "credential")
		request.Header.Set("X-TelDrive-Recovery-Incarnation", id)
		response := httptest.NewRecorder()
		server.ServeHTTP(response, request)
		if response.Code == http.StatusRequestEntityTooLarge || response.Code == http.StatusNotFound {
			t.Fatalf("%s: status = %d", path, response.Code)
		}
	}
}

func TestContractDeclaresTheRequestBodyLimit(t *testing.T) {
	data, err := os.ReadFile("../../openapi/teldrive.openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	document, err := yaml.Parser().Unmarshal(data)
	if err != nil {
		t.Fatal(err)
	}
	limited := 0
	for path, item := range document["paths"].(map[string]any) {
		for method, value := range item.(map[string]any) {
			operation, _ := value.(map[string]any)
			body, _ := operation["requestBody"].(map[string]any)
			if body == nil {
				continue
			}
			_, stream := body["content"].(map[string]any)["application/octet-stream"]
			if stream {
				continue
			}
			limited++
			if _, declared := operation["responses"].(map[string]any)["413"]; !declared {
				t.Errorf("%s %s does not declare 413", method, path)
			}
		}
	}
	if limited == 0 {
		t.Fatal("no operation with a request body found")
	}
}
