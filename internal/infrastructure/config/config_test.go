package config

import (
	"strings"
	"testing"
)

// TestLoadRequiresDedicatedSettings catches accidental use of another application's environment.
func TestLoadRequiresDedicatedSettings(t *testing.T) {
	_, err := Load(func(key string) string {
		if key == "DB_HOST" {
			return "other-database"
		}
		return ""
	})
	if err == nil || !strings.Contains(err.Error(), "LOG_SERVICE_DB_HOST") {
		t.Fatalf("expected a namespaced configuration error, got %v", err)
	}
}

// TestLoadDefaultsAndRejectsInvalidValues exercises bounded connection and migration settings.
func TestLoadDefaultsAndRejectsInvalidValues(t *testing.T) {
	values := map[string]string{"LOG_SERVICE_DB_HOST": "127.0.0.1", "LOG_SERVICE_DB_NAME": "service", "LOG_SERVICE_DB_USER": "worker", "LOG_SERVICE_DB_PASSWORD": "secret:/?#@", "LOG_SERVICE_DB_SSLMODE": "disable"}
	get := func(key string) string { return values[key] }
	cfg, err := Load(get)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.Port != 5432 || cfg.Database.MaxConnections != 3 || cfg.Database.Schema != "public" {
		t.Fatalf("unexpected defaults: port=%d pool=%d schema=%s", cfg.Database.Port, cfg.Database.MaxConnections, cfg.Database.Schema)
	}
	for key, value := range map[string]string{"LOG_SERVICE_DB_PORT": "5432oops", "LOG_SERVICE_DB_SCHEMA": "public; drop table users", "LOG_SERVICE_DB_MAX_CONNECTIONS": "0", "LOG_SERVICE_DB_SSLMODE": "prefer", "LOG_SERVICE_MIGRATION_TIMEOUT_SECONDS": "0"} {
		t.Run(key, func(t *testing.T) {
			previous := values[key]
			values[key] = value
			_, err := Load(get)
			values[key] = previous
			if err == nil {
				t.Fatal("invalid configuration accepted")
			}
			if strings.Contains(err.Error(), "secret:/?#@") {
				t.Fatal("error leaked password")
			}
		})
	}
}
