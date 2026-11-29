package config

import (
	"strings"
	"testing"
)

// TestManagementSettings prevents exposing the private API through a public network binding.
func TestManagementSettings(t *testing.T) {
	for _, address := range []string{"", "127.0.0.1:3010", "[::1]:3010", "localhost:3010", "0.0.0.0:3010", "192.168.1.1:3010"} {
		_, err := LoadManagement(func(key string) string {
			if key == "LOG_SERVICE_HTTP_ADDRESS" {
				return address
			}
			return strings.Repeat("a", 48)
		})
		allowed := address == "" || address == "127.0.0.1:3010" || address == "[::1]:3010" || address == "localhost:3010"
		if (err == nil) != allowed {
			t.Fatalf("address %s: %v", address, err)
		}
	}
	if _, err := LoadManagement(func(string) string { return "" }); err == nil {
		t.Fatal("missing token accepted")
	}
}
