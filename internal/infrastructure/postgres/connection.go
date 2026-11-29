// Package postgres owns PostgreSQL connections and versioned service migrations.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
)

// Store owns the bounded pool and releases it after its callers have stopped.
type Store struct {
	// CloudFeedEnabled is immutable startup configuration, set before admitting workers or requests.
	CloudFeedEnabled bool
	SnapshotsEnabled bool
	pool             *pgxpool.Pool
	schema           string
	migrations       []migration
}

// Open verifies the configured database with a bounded connection attempt.
func Open(ctx context.Context, settings config.Database) (*Store, error) {
	cfg, err := connectionConfig(settings)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, databaseError("create service database pool", err)
	}
	pingContext, cancel := context.WithTimeout(ctx, settings.ConnectTimeout)
	defer cancel()
	if err := pool.Ping(pingContext); err != nil {
		pool.Close()
		return nil, databaseError("connect service database", err)
	}
	migrations, err := embeddedMigrations()
	if err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool, schema: settings.Schema, migrations: migrations}, nil
}

// Close releases all service database connections.
func (s *Store) Close() { s.pool.Close() }

// connectionConfig selects dedicated settings and encodes reserved credential characters.
func connectionConfig(settings config.Database) (*pgxpool.Config, error) {
	endpoint := &url.URL{Scheme: "postgresql", Host: net.JoinHostPort(settings.Host, strconv.Itoa(int(settings.Port))),
		User: url.UserPassword(settings.User, settings.Password), Path: "/" + settings.Name}
	query := url.Values{
		"sslmode":          {settings.SSLMode},
		"connect_timeout":  {strconv.Itoa(int(settings.ConnectTimeout / time.Second))},
		"application_name": {"log-services"},
	}
	if settings.RootCertificate != "" {
		query.Set("sslrootcert", settings.RootCertificate)
	}
	endpoint.RawQuery = query.Encode()
	cfg, err := pgxpool.ParseConfig(endpoint.String())
	if err != nil {
		return nil, errors.New("invalid service PostgreSQL connection settings")
	}
	cfg.MaxConns = settings.MaxConnections
	cfg.MinConns = 0
	cfg.MaxConnIdleTime = time.Minute
	cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{settings.Schema}.Sanitize()
	return cfg, nil
}

var plainErrorType = reflect.TypeOf(errors.New(""))

// databaseError returns diagnostic categories without exposing credentials or server payloads.
func databaseError(operation string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: %w", operation, err)
	}
	var pgError *pgconn.PgError
	if errors.As(err, &pgError) {
		return fmt.Errorf("%s failed (SQLSTATE %s)", operation, pgError.Code)
	}
	// Plain errors.New values are this service's fixed readiness messages and carry no connection details.
	if reflect.TypeOf(err) == plainErrorType {
		return fmt.Errorf("%s: %s", operation, err.Error())
	}
	// Otherwise only the error type (never its text) is shown, so hosts and credentials stay private.
	return fmt.Errorf("%s failed (%T); check database availability, credentials and TLS configuration", operation, err)
}
