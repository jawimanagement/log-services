package httpapi

import (
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestIntegrationBody rejects ambiguous fields and extra documents before use cases.
func TestIntegrationBody(t *testing.T) {
	for _, body := range []string{`{"password":"first","password":"second"}`, `{"unknown":true}`, `{"name":"x"}{}`, strings.Repeat(" ", 32769)} {
		request := httptest.NewRequest("POST", "/", strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Actor-ID", "01JAAAAAAAAAAAAAAAAAAAAAAA")
		response := httptest.NewRecorder()
		var input integrations.Settings
		if integrationBody(response, request, &input) {
			t.Fatal("accepted invalid body")
		}
	}
}
