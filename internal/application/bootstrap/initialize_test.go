package bootstrap

import (
	"context"
	"errors"
	"github.com/jawimanagement/log-services/internal/domain/service"
	"reflect"
	"testing"
)

// schemaStub exercises startup decisions independently of PostgreSQL and River.
type schemaStub struct{ err error }

// Prepare simulates a schema installation or upgrade.
func (s schemaStub) Prepare(_ context.Context, installing func()) (Report, error) {
	installing()
	return Report{Version: 1}, s.err
}

// TestInitializeReportsMigrationFailure ensures a failed schema never returns ready state.
func TestInitializeReportsMigrationFailure(t *testing.T) {
	var states []service.State
	failure := errors.New("migration failed")
	_, err := Initialize(context.Background(), schemaStub{err: failure}, func(state service.State) { states = append(states, state) })
	if !errors.Is(err, failure) {
		t.Fatalf("expected migration failure, got %v", err)
	}
	if !reflect.DeepEqual(states, []service.State{service.StateStarting, service.StateInstalling, service.StateDegraded}) {
		t.Fatalf("unexpected states: %v", states)
	}
}
