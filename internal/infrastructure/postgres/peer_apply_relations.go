package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// unitValues merges intended final values without mutating the immutable received patch.
func unitValues(u *applyUnit) map[string]json.RawMessage {
	result := map[string]json.RawMessage{}
	for k, v := range u.references {
		result[k] = v
	}
	for k, v := range u.fields {
		result[k] = v
	}
	return result
}

// validateApplyRelations reads final transactional prerequisites after projection; a failure rolls back every effect.
// Accounts are existence-only references; their passwords/roles are neither copied nor created.
func (s *Store) validateApplyRelations(ctx context.Context, tx pgx.Tx, g domain.Group, units map[string]*applyUnit, relations []applyRelation) error {
	cache := map[string]map[string]json.RawMessage{}
	bytesRead := 0
	for _, u := range units {
		if u.operation == domain.Delete {
			continue
		}
		values := u.references
		parents := domain.RelationValues{}
		for _, relation := range relations {
			if relation.child != u.kind {
				continue
			}
			var id string
			if json.Unmarshal(values[relation.column], &id) != nil || id == "" {
				continue
			}
			key := relation.parent + "/" + id
			if parent := units[key]; parent != nil {
				if parent.operation == domain.Delete {
					return &app.ApplyFailure{State: domain.Conflict, Code: "REFERENCE_CONFLICT"}
				}
				parents[relation.column] = parent.references
				continue
			}
			row, found := cache[key]
			if !found {
				var raw []byte
				expression := "to_jsonb(p)"
				if relation.parent == "users" || relation.parent == "roles" {
					expression = "jsonb_build_object('id',p.id)"
				}
				err := tx.QueryRow(ctx, "SELECT "+expression+" FROM "+pgx.Identifier{s.schema, relation.parent}.Sanitize()+" p WHERE id=$1", id).Scan(&raw)
				if errors.Is(err, pgx.ErrNoRows) {
					return &app.ApplyFailure{State: domain.Waiting, Code: "MISSING_DEPENDENCY"}
				}
				if err != nil {
					return err
				}
				bytesRead += len(raw)
				if bytesRead > maxApplyRowBytes || len(raw) > domain.MaxGroupBytes {
					return &app.ApplyFailure{State: domain.NeedsAttention, Code: "ROW_SNAPSHOT_TOO_LARGE"}
				}
				if err := json.Unmarshal(raw, &row); err != nil {
					return err
				}
				cache[key] = row
			}
			parents[relation.column] = row
		}
		arena := 0
		if err := tx.QueryRow(ctx, "SELECT arena FROM log_service_peer_bindings WHERE entity_kind=$1 AND entity_id=$2", u.kind, u.id).Scan(&arena); err != nil {
			return err
		}
		_, execution := u.versions[domain.Execution]
		if err := domain.ValidateRelations(u.kind, g.EventID, arena, execution, values, parents); err != nil {
			return &app.ApplyFailure{State: domain.Conflict, Code: "RELATED_SCOPE_CONFLICT"}
		}
	}
	return nil
}
