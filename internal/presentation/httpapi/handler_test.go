package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jawimanagement/log-services/internal/application/management"
)

type fakeManagement struct {
	writes  int
	enabled bool
	actor   string
}

// Status returns the most recently applied preference for boundary tests.
func (f *fakeManagement) Status(context.Context) (management.Status, error) {
	return management.Status{Snapshot: management.Snapshot{Control: management.Control{Enabled: f.enabled}}}, nil
}

// SetEnabled records whether the entire request passed transport validation.
func (f *fakeManagement) SetEnabled(ctx context.Context, enabled bool, actor string) (management.Status, error) {
	f.writes++
	f.enabled = enabled
	f.actor = actor
	return f.Status(ctx)
}

// TestControlBoundary proves malformed or unauthenticated requests cannot change the service.
func TestControlBoundary(t *testing.T) {
	const actor = "01JAAAAAAAAAAAAAAAAAAAAAAA"
	for _, tc := range []struct {
		name, body, token, actor, media string
		want                            int
	}{
		{"valid", `{"enabled":true}`, "secret", actor, "application/json", 200},
		{"false", `{"enabled":false}`, "secret", actor, "application/json", 200},
		{"unauthorized", `{"enabled":true}`, "wrong", actor, "application/json", 401},
		{"null", `{"enabled":null}`, "secret", actor, "application/json", 400},
		{"duplicate", `{"enabled":true,"enabled":false}`, "secret", actor, "application/json", 400},
		{"unknown", `{"enabled":true,"other":1}`, "secret", actor, "application/json", 400},
		{"trailing", `{"enabled":true}{}`, "secret", actor, "application/json", 400},
		{"missing", `{}`, "secret", actor, "application/json", 400},
		{"oversize", `{"enabled":true}` + strings.Repeat(" ", 1024), "secret", actor, "application/json", 400},
		{"actor", `{"enabled":true}`, "secret", "invalid", "application/json", 400},
		{"media", `{"enabled":true}`, "secret", actor, "text/plain", 415},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := &fakeManagement{}
			handler := Handler(app, "secret", nil)
			request := httptest.NewRequest(http.MethodPut, "/v1/control", strings.NewReader(tc.body))
			request.Header.Set("Authorization", "Bearer "+tc.token)
			request.Header.Set("X-Actor-ID", tc.actor)
			request.Header.Set("Content-Type", tc.media)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tc.want {
				t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
			}
			if tc.want != 200 && app.writes != 0 {
				t.Fatal("invalid request mutated control")
			}
			if tc.want == 200 && (app.writes != 1 || app.actor != actor) {
				t.Fatal("verified actor was not retained")
			}
		})
	}
}
