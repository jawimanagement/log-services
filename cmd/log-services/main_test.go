package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/joho/godotenv"
)

// TestEnvironmentOverridesFile proves an orchestrator's injected settings win over local files.
func TestEnvironmentOverridesFile(t *testing.T) {
	for key, value := range map[string]string{
		"LOG_SERVICE_DB_HOST": "localhost", "LOG_SERVICE_DB_NAME": "service",
		"LOG_SERVICE_DB_USER": "worker", "LOG_SERVICE_DB_PASSWORD": "secret",
		"LOG_SERVICE_DB_PASSWORD_FILE": "", "LOG_SERVICE_DB_PORT": "bad-port",
	} {
		t.Setenv(key, value)
	}
	file := filepath.Join(t.TempDir(), "service.env")
	if err := os.WriteFile(file, []byte("LOG_SERVICE_DB_PORT=5432\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	err := run(context.Background(), []string{"-env-file", file, "migrate"}, &output, &output)
	if err == nil || !strings.Contains(err.Error(), "LOG_SERVICE_DB_PORT") {
		t.Fatalf("environment precedence lost: %v", err)
	}
}

// TestDeploymentEnvironmentPreservesDollar verifies literal credentials survive rendered environment files.
func TestDeploymentEnvironmentPreservesDollar(t *testing.T) {
	password := "literal$SECRET with # @ : and quotes"
	encoded, err := json.Marshal(password)
	if err != nil {
		t.Fatal(err)
	}
	escaped := strings.ReplaceAll(string(encoded), "$", string([]byte{'\\', '$'}))
	values, err := godotenv.Unmarshal("LOG_SERVICE_DB_PASSWORD=" + escaped + "\n")
	if err != nil {
		t.Fatal(err)
	}
	if values["LOG_SERVICE_DB_PASSWORD"] != password {
		t.Fatal("rendered password changed during environment parsing")
	}
}
