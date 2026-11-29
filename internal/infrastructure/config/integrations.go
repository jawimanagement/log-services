package config

import (
	"strings"
)

// SourceDatabase reuses strict database validation with a separate namespace and pool budget.
func SourceDatabase(get func(string) string) (Database, error) {
	cfg, err := Load(func(key string) string {
		if strings.HasPrefix(key, "LOG_SERVICE_DB_") {
			return get(strings.Replace(key, "LOG_SERVICE_DB_", "LOG_SERVICE_SOURCE_DB_", 1))
		}
		return ""
	})
	cfg.Database.MaxConnections = 1
	return cfg.Database, err
}
