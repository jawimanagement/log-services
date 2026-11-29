package peerhttp

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// TestPeerOpenAPIFields keeps the documented required envelope aligned with the reviewed typed protocol.
func TestPeerOpenAPIFields(t *testing.T) {
	data, err := os.ReadFile("../../../docs/PEER_API.openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		OpenAPI    string `json:"openapi"`
		Components struct {
			Schemas map[string]struct {
				Required   []string                   `json:"required"`
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatal(err)
	}
	if spec.OpenAPI != "3.0.3" {
		t.Fatal("unsupported OpenAPI document")
	}
	for name, value := range map[string]any{"Group": domain.Group{}, "Change": domain.Change{}, "Entity": domain.Entity{}, "Version": domain.Version{}, "Cursor": domain.Cursor{}, "FeedPage": domain.FeedPage{}, "FeedReceipt": domain.FeedReceipt{}} {
		typeOf := reflect.TypeOf(value)
		schema := spec.Components.Schemas[name]
		if len(schema.Required) != typeOf.NumField() || len(schema.Properties) != typeOf.NumField() {
			t.Fatalf("%s protocol schema drift", name)
		}
		for i := range typeOf.NumField() {
			key := strings.Split(typeOf.Field(i).Tag.Get("json"), ",")[0]
			if _, ok := schema.Properties[key]; !ok {
				t.Fatalf("missing protocol field: %s.%s", name, key)
			}
		}
	}
}
