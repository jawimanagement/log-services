// Package config loads immutable process settings supplied by the operator or orchestrator.
package config

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Database holds the dedicated service connection. It must not be logged or serialized.
type Database struct {
	Host            string
	Port            uint16
	Name            string
	User            string
	Password        string
	Schema          string
	SSLMode         string
	RootCertificate string
	MaxConnections  int32
	ConnectTimeout  time.Duration
}

// Config contains startup settings, independently of the process working directory.
type Config struct {
	Database         Database
	MigrationTimeout time.Duration
}

var schemaName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Load validates a complete configuration snapshot before opening any connection.
func Load(get func(string) string) (Config, error) {
	var cfg Config
	required := map[string]*string{
		"LOG_SERVICE_DB_HOST": &cfg.Database.Host,
		"LOG_SERVICE_DB_NAME": &cfg.Database.Name,
		"LOG_SERVICE_DB_USER": &cfg.Database.User,
	}
	// Stable validation order makes startup failures predictable.
	for _, key := range []string{"LOG_SERVICE_DB_HOST", "LOG_SERVICE_DB_NAME", "LOG_SERVICE_DB_USER"} {
		value := get(key)
		if strings.TrimSpace(value) == "" {
			return cfg, fmt.Errorf("%s is required", key)
		}
		*required[key] = value
	}
	password, file := get("LOG_SERVICE_DB_PASSWORD"), get("LOG_SERVICE_DB_PASSWORD_FILE")
	if password != "" && file != "" {
		return cfg, fmt.Errorf("set only one of LOG_SERVICE_DB_PASSWORD or LOG_SERVICE_DB_PASSWORD_FILE")
	}
	if file != "" {
		data, err := os.ReadFile(file)
		if err != nil {
			return cfg, fmt.Errorf("cannot read LOG_SERVICE_DB_PASSWORD_FILE")
		}
		password = strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	}
	if password == "" {
		return cfg, fmt.Errorf("LOG_SERVICE_DB_PASSWORD or LOG_SERVICE_DB_PASSWORD_FILE is required")
	}
	cfg.Database.Password = password
	cfg.Database.Schema = get("LOG_SERVICE_DB_SCHEMA")
	if cfg.Database.Schema == "" {
		cfg.Database.Schema = "public"
	}
	if !schemaName.MatchString(cfg.Database.Schema) {
		return cfg, fmt.Errorf("LOG_SERVICE_DB_SCHEMA must be a PostgreSQL schema identifier")
	}
	cfg.Database.SSLMode = get("LOG_SERVICE_DB_SSLMODE")
	if cfg.Database.SSLMode == "" {
		cfg.Database.SSLMode = "verify-full"
	}
	if cfg.Database.SSLMode != "disable" && cfg.Database.SSLMode != "verify-full" {
		return cfg, fmt.Errorf("LOG_SERVICE_DB_SSLMODE must be disable or verify-full")
	}
	cfg.Database.RootCertificate = get("LOG_SERVICE_DB_SSLROOTCERT")
	port, err := positiveInteger(get, "LOG_SERVICE_DB_PORT", 5432, 65535)
	if err != nil {
		return cfg, err
	}
	cfg.Database.Port = uint16(port)
	poolSize, err := positiveInteger(get, "LOG_SERVICE_DB_MAX_CONNECTIONS", 3, 2147483647)
	if err != nil {
		return cfg, err
	}
	cfg.Database.MaxConnections = int32(poolSize)
	connectSeconds, err := positiveInteger(get, "LOG_SERVICE_DB_CONNECT_TIMEOUT_SECONDS", 10, 2147483647)
	if err != nil {
		return cfg, err
	}
	cfg.Database.ConnectTimeout = time.Duration(connectSeconds) * time.Second
	migrationSeconds, err := positiveInteger(get, "LOG_SERVICE_MIGRATION_TIMEOUT_SECONDS", 120, 2147483647)
	if err != nil {
		return cfg, err
	}
	cfg.MigrationTimeout = time.Duration(migrationSeconds) * time.Second
	return cfg, nil
}

// positiveInteger rejects malformed or out-of-range values without exposing other settings.
func positiveInteger(get func(string) string, key string, fallback, max int) (int, error) {
	value := get(key)
	if value == "" {
		return fallback, nil
	}
	for _, character := range value {
		if character < '0' || character > '9' {
			return 0, fmt.Errorf("%s must be a positive integer", key)
		}
	}
	number, err := strconv.Atoi(value)
	if err != nil || number < 1 || number > max {
		return 0, fmt.Errorf("%s is outside its supported range", key)
	}
	return number, nil
}
