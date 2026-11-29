package integrations

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	"math/big"
	"net"
	"regexp"
	"sort"
	"strings"
	"time"
)

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)
var idPattern = regexp.MustCompile(`^[0-9A-HJKMNP-TV-Z]{26}$`)
var hostname = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}$`)

// Service coordinates tests and immutable revisions through narrow ports.
type Activation interface {
	Deliveries(context.Context) ([]synchronization.DeliveryView, error)
	ScheduleBootstrap(context.Context, string, string) error
	Disable(context.Context, string) error
	Retry(context.Context, string) error
}

type Service struct {
	Runtime              Activation
	Store                Store
	Catalog              Catalog
	Probe                Probe
	Secrets              Secrets
	SourceID, SourceName string
}

// NewID creates a timestamped ULID without adding a runtime dependency.
func NewID() string {
	var bytes [16]byte
	if _, err := rand.Read(bytes[6:]); err != nil {
		panic("secure identifier generation failed")
	}
	milliseconds := uint64(time.Now().UnixMilli())
	for i := 5; i >= 0; i-- {
		bytes[i] = byte(milliseconds)
		milliseconds >>= 8
	}
	n := new(big.Int).SetBytes(bytes[:])
	var output [26]byte
	const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	for i := 25; i >= 0; i-- {
		output[i] = alphabet[n.Uint64()&31]
		n.Rsh(n, 5)
	}
	return string(output[:])
}

// Tables returns only supported source business tables, never the service's own infrastructure.
func (s *Service) Tables(ctx context.Context) ([]Table, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	return s.Catalog.Tables(ctx)
}

// Detail returns the active revision without decrypted credentials.
func (s *Service) Detail(ctx context.Context, id string) (Detail, error) {
	if err := s.ready(); err != nil {
		return Detail{}, err
	}
	if !idPattern.MatchString(id) {
		return Detail{}, invalid("Invalid integration ID")
	}
	stored, err := s.Store.LoadIntegration(ctx, s.SourceID, id)
	return stored.Detail, err
}

// Test verifies exact settings and stores an expiring proof; failures retain only safe diagnostics.
func (s *Service) Test(ctx context.Context, input Settings) (TestResult, error) {
	settings, tables, err := s.prepare(ctx, input)
	if err != nil {
		return TestResult{}, err
	}
	if err := s.Store.EnsureSource(ctx, s.SourceID, s.SourceName); err != nil {
		return TestResult{}, err
	}
	result := TestResult{ID: NewID(), Passed: true, ExpiresAt: time.Now().UTC().Add(10 * time.Minute), Message: "Connection, selected tables and write permissions verified"}
	if err := s.Probe.Check(ctx, settings, tables); err != nil {
		result.Passed = false
		result.ErrorCode = "CONNECTION_TEST_FAILED"
		result.Message = "Connection failed. Check host, credentials, selected tables, compatible columns and SELECT/INSERT/UPDATE/DELETE permissions."
		if safe, ok := err.(*Error); ok {
			result.ErrorCode = safe.Code
			result.Message = safe.Message
		}
	}
	if err := s.Store.RecordTest(ctx, TestRecord{TestResult: result, SourceID: s.SourceID, Fingerprint: s.fingerprint(settings, tables)}); err != nil {
		return TestResult{}, err
	}
	return result, nil
}

// Save consumes one matching proof atomically with the new revision; new or edited targets stay disabled.
func (s *Service) Save(ctx context.Context, input SaveRequest) (Detail, error) {
	if !idPattern.MatchString(input.TestID) {
		return Detail{}, invalid("Test the connection before saving")
	}
	settings, tables, err := s.prepare(ctx, input.Settings)
	if err != nil {
		return Detail{}, err
	}
	id := NewID()
	ciphertext, err := s.Secrets.Encrypt(settings.Password, id)
	if err != nil {
		return Detail{}, err
	}
	fingerprint := s.fingerprint(settings, tables)
	settings.Password = ""
	settings.UseStoredPassword = false
	return s.Store.SaveIntegration(ctx, Revision{Settings: settings, SourceID: s.SourceID, RevisionID: id, Fingerprint: fingerprint, TestID: input.TestID, SourceSchema: tables[0].Schema, Ciphertext: ciphertext})
}

// prepare validates selections and resolves an unchanged saved password only within this process.
func (s *Service) prepare(ctx context.Context, input Settings) (Settings, []Table, error) {
	if err := s.ready(); err != nil {
		return input, nil, err
	}
	input.Name = strings.TrimSpace(input.Name)
	input.Host = strings.TrimSpace(input.Host)
	if len(input.Name) < 1 || len(input.Name) > 100 || len(input.DatabaseName) < 1 || len(input.DatabaseName) > 63 || len(input.Username) < 1 || len(input.Username) > 63 {
		return input, nil, invalid("Name, database and username are required and must fit their limits")
	}
	if net.ParseIP(input.Host) == nil && !hostname.MatchString(input.Host) {
		return input, nil, invalid("Use a hostname or IP address")
	}
	if input.Port < 1 || input.Port > 65535 || input.ConnectTimeoutSecs < 1 || input.ConnectTimeoutSecs > 10 {
		return input, nil, invalid("Invalid port or connection timeout")
	}
	if input.TLSMode != "disable" && input.TLSMode != "verify-full" {
		return input, nil, invalid("Invalid TLS mode")
	}
	if input.MaxAttempts < 1 || input.MaxAttempts > 20 || input.InitialDelaySecs < 1 || input.InitialDelaySecs > 3600 || input.MaxDelaySecs < input.InitialDelaySecs || input.MaxDelaySecs > 86400 {
		return input, nil, invalid("Invalid retry policy")
	}
	if input.ID != "" {
		if !idPattern.MatchString(input.ID) || !idPattern.MatchString(input.BaseRevisionID) {
			return input, nil, invalid("Invalid integration revision")
		}
		old, err := s.Store.LoadIntegration(ctx, s.SourceID, input.ID)
		if err != nil {
			return input, nil, err
		}
		if old.RevisionID != input.BaseRevisionID {
			return input, nil, &Error{409, "REVISION_CHANGED", "This integration changed. Reload it before editing"}
		}
		if input.UseStoredPassword {
			if input.Password != "" {
				return input, nil, invalid("Choose a saved or a replacement password")
			}
			input.Password, err = s.Secrets.Decrypt(old.Ciphertext, old.RevisionID)
			if err != nil {
				return input, nil, err
			}
		}
	} else if input.UseStoredPassword || input.BaseRevisionID != "" {
		return input, nil, invalid("A saved password requires an existing integration")
	}
	input.UseStoredPassword = false
	if input.Password == "" || len(input.Password) > 4096 {
		return input, nil, invalid("A database password is required")
	}
	if len(input.Tables) < 1 || len(input.Tables) > 50 {
		return input, nil, invalid("Select at least one supported table")
	}
	available, err := s.Catalog.Tables(ctx)
	if err != nil {
		return input, nil, err
	}
	byName := map[string]Table{}
	for _, table := range available {
		byName[table.Name] = table
	}
	selected := []Table{}
	seen := map[string]bool{}
	input.Tables = append([]string(nil), input.Tables...)
	sort.Strings(input.Tables)
	for _, name := range input.Tables {
		table, ok := byName[name]
		if !identifier.MatchString(name) || !ok || seen[name] {
			return input, nil, invalid("Table selection contains unsupported or duplicate tables")
		}
		seen[name] = true
		selected = append(selected, table)
	}
	return input, selected, nil
}

// fingerprint includes all settings, the source and the base revision, with deterministic table ordering.
func (s *Service) fingerprint(input Settings, tables []Table) string {
	type contract struct {
		Schema, Name string
		Columns      []Column
	}
	contracts := make([]contract, 0, len(tables))
	for _, table := range tables {
		contracts = append(contracts, contract{table.Schema, table.Name, table.Columns})
	}
	data, _ := json.Marshal(struct {
		Source    string
		Settings  Settings
		Contracts []contract
	}{s.SourceID, input, contracts})
	return s.Secrets.Fingerprint(data)
}

// ready keeps status/control available while integration-specific environment settings are missing.
func (s *Service) ready() error {
	if s == nil || s.Store == nil || s.Catalog == nil || s.Probe == nil || s.Secrets == nil || !idPattern.MatchString(s.SourceID) {
		return &Error{503, "INTEGRATIONS_NOT_CONFIGURED", "Database integrations require source database settings and an encryption key"}
	}
	return nil
}

// invalid reports a stable input error without echoing the submitted connection settings.
func invalid(message string) error { return &Error{400, "VALIDATION_FAILED", message} }

// Activate schedules a verified revision's consistent initialization before enabling incoming routing.
func (s *Service) Activate(ctx context.Context, id, revision string) error {
	if err := s.ready(); err != nil {
		return err
	}
	if !idPattern.MatchString(id) || !idPattern.MatchString(revision) {
		return invalid("Invalid integration revision")
	}
	if s.Runtime == nil {
		return &Error{503, "DELIVERY_UNAVAILABLE", "Delivery runtime is not configured"}
	}
	return s.Runtime.ScheduleBootstrap(ctx, id, revision)
}

// Disable stops new routing while retaining previously captured obligations.
func (s *Service) Disable(ctx context.Context, id string) error {
	if s.Runtime == nil {
		return &Error{503, "DELIVERY_UNAVAILABLE", "Delivery runtime is not configured"}
	}
	if !idPattern.MatchString(id) {
		return invalid("Invalid integration ID")
	}
	return s.Runtime.Disable(ctx, id)
}

// Retry starts a new documented attempt cycle for an attention-required transaction.
func (s *Service) Retry(ctx context.Context, id string) error {
	if s.Runtime == nil {
		return &Error{503, "DELIVERY_UNAVAILABLE", "Delivery runtime is not configured"}
	}
	if !idPattern.MatchString(id) {
		return invalid("Invalid delivery ID")
	}
	return s.Runtime.Retry(ctx, id)
}

// Deliveries exposes sanitized operator progress and failure reasons.
func (s *Service) Deliveries(ctx context.Context) ([]synchronization.DeliveryView, error) {
	if s.Runtime == nil {
		return []synchronization.DeliveryView{}, nil
	}
	return s.Runtime.Deliveries(ctx)
}
