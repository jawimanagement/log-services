package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	"io"
	"mime"
	"net/http"
)

// IntegrationUseCases selects only catalog, detail, verification and revision operations.
type IntegrationUseCases interface {
	Activate(context.Context, string, string) error
	Disable(context.Context, string) error
	Retry(context.Context, string) error
	Deliveries(context.Context) ([]synchronization.DeliveryView, error)
	Tables(context.Context) ([]integrations.Table, error)
	Detail(context.Context, string) (integrations.Detail, error)
	Test(context.Context, integrations.Settings) (integrations.TestResult, error)
	Save(context.Context, integrations.SaveRequest) (integrations.Detail, error)
}

// registerIntegrations attaches private configuration routes behind the common bearer guard.
func registerIntegrations(mux *http.ServeMux, app IntegrationUseCases) {
	probes := make(chan struct{}, 2)
	mux.HandleFunc("GET /v1/databases/tables", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		result, err := app.Tables(r.Context())
		integrationResponse(w, result, err)
	})
	mux.HandleFunc("GET /v1/databases/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		result, err := app.Detail(r.Context(), r.PathValue("id"))
		integrationResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/databases/test", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		select {
		case probes <- struct{}{}:
			defer func() { <-probes }()
		default:
			integrationResponse(w, nil, &integrations.Error{Status: 429, Code: "CONNECTION_TEST_BUSY", Message: "Connection tests are busy. Try again shortly"})
			return
		}
		var input integrations.Settings
		if !integrationBody(w, r, &input) {
			return
		}
		result, err := app.Test(r.Context(), input)
		integrationResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/databases", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		var input integrations.SaveRequest
		if !integrationBody(w, r, &input) {
			return
		}
		result, err := app.Save(r.Context(), input)
		integrationResponse(w, result, err)
	})
	mux.HandleFunc("GET /v1/deliveries", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		result, err := app.Deliveries(r.Context())
		integrationResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/databases/{id}/activate", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		var input struct {
			RevisionID string `json:"revision_id"`
		}
		if !integrationBody(w, r, &input) {
			return
		}
		err := app.Activate(r.Context(), r.PathValue("id"), input.RevisionID)
		integrationResponse(w, map[string]bool{"scheduled": err == nil}, err)
	})
	mux.HandleFunc("POST /v1/databases/{id}/disable", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		var input struct{}
		if !integrationBody(w, r, &input) {
			return
		}
		err := app.Disable(r.Context(), r.PathValue("id"))
		integrationResponse(w, map[string]bool{"disabled": err == nil}, err)
	})
	mux.HandleFunc("POST /v1/deliveries/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		if !integrationReady(w, app) {
			return
		}
		var input struct{}
		if !integrationBody(w, r, &input) {
			return
		}
		err := app.Retry(r.Context(), r.PathValue("id"))
		integrationResponse(w, map[string]bool{"scheduled": err == nil}, err)
	})

}

// integrationReady leaves management usable when the optional source/key configuration is absent.
func integrationReady(w http.ResponseWriter, app IntegrationUseCases) bool {
	if app == nil {
		integrationResponse(w, nil, &integrations.Error{Status: 503, Code: "INTEGRATIONS_NOT_CONFIGURED", Message: "Database integrations are not configured"})
		return false
	}
	return true
}

// integrationBody admits one bounded strict JSON document from a verified backend administrator.
func integrationBody(w http.ResponseWriter, r *http.Request, input interface{}) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || r.Header.Get("Content-Encoding") != "" {
		http.Error(w, "Unsupported content type", 415)
		return false
	}
	if !actorID.MatchString(r.Header.Get("X-Actor-ID")) {
		http.Error(w, "Verified actor required", 400)
		return false
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32768))
	if err != nil {
		http.Error(w, "Request too large", 413)
		return false
	}
	check := json.NewDecoder(bytes.NewReader(data))
	if err := uniqueJSON(check, 0); err != nil {
		http.Error(w, "Invalid or duplicate JSON fields", 400)
		return false
	}
	if _, err := check.Token(); err != io.EOF {
		http.Error(w, "Unexpected trailing JSON", 400)
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(input); err != nil {
		http.Error(w, "Invalid integration settings", 400)
		return false
	}
	return true
}

// uniqueJSON rejects ambiguous duplicate member names and excessive nesting before DTO decoding.
func uniqueJSON(decoder *json.Decoder, depth int) error {
	if depth > 8 {
		return errors.New("JSON too deep")
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		seen := map[string]bool{}
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			if !ok || seen[name] {
				return errors.New("duplicate JSON field")
			}
			seen[name] = true
			if err := uniqueJSON(decoder, depth+1); err != nil {
				return err
			}
		}
		token, err = decoder.Token()
		if err != nil || token != json.Delim('}') {
			return errors.New("invalid JSON object")
		}
	case '[':
		for decoder.More() {
			if err := uniqueJSON(decoder, depth+1); err != nil {
				return err
			}
		}
		token, err = decoder.Token()
		if err != nil || token != json.Delim(']') {
			return errors.New("invalid JSON array")
		}
	default:
		return errors.New("invalid JSON delimiter")
	}
	return nil
}

// integrationResponse preserves safe domain errors while hiding SQL and credential details.
func integrationResponse(w http.ResponseWriter, result interface{}, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		failure := &integrations.Error{Status: 503, Code: "INTEGRATION_UNAVAILABLE", Message: "Database integration operation is unavailable"}
		var safe *integrations.Error
		if errors.As(err, &safe) {
			failure = safe
		}
		w.WriteHeader(failure.Status)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": failure.Code, "message": failure.Message})
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}
