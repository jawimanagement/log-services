package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// applyUnit merges disjoint ownership patches for one physical row while retaining separate versions.
type applyUnit struct {
	relations    []applyRelation
	kind, id     string
	operation    domain.Operation
	fields       map[string]json.RawMessage
	scopes       map[string]domain.OwnershipScope
	versions     map[domain.OwnershipScope]domain.Version
	nullable     map[string]bool
	before       []byte
	references   map[string]json.RawMessage
	dependencies map[string]bool
}

type applyRelation struct{ child, column, parent string }

// prepareApplyUnits locks current authority and rows and derives physical dependency ordering before any effect.
func (s *Store) prepareApplyUnits(ctx context.Context, tx pgx.Tx, g domain.Group) ([]*applyUnit, error) {
	byKey := map[string]*applyUnit{}
	byChange := map[string]string{}
	units := []*applyUnit{}
	bytesRead := 0
	created := map[string]map[string]json.RawMessage{}
	for _, c := range g.Changes {
		if c.Operation == domain.Delete {
			continue
		}
		key := c.Entity.Kind + "/" + c.Entity.ID
		if created[key] == nil {
			created[key] = map[string]json.RawMessage{"id": json.RawMessage(strconv.Quote(c.Entity.ID))}
		}
		for field, value := range c.Fields {
			created[key][field] = value
		}
	}
	provisioned := map[string]bool{}
	for _, c := range g.Changes {
		key := c.Entity.Kind + "/" + c.Entity.ID
		byChange[c.ID] = key
		if err := provisionIncoming(ctx, tx, g.OriginNodeID, c, created[key], provisioned); err != nil {
			return nil, err
		}
		if raw, moved := c.Fields["arena"]; moved && c.Entity.Kind == "match_schedule" && c.Operation != domain.Delete {
			// The planning owner moved a pending schedule; rebind it exactly as the writer did before validating.
			if _, err := tx.Exec(ctx, "SELECT log_service_peer_reassign_arena($1,($2::jsonb#>>'{}')::integer,$3)", c.Entity.ID, string(raw), g.OriginNodeID); err != nil {
				return nil, classifyApplication(err)
			}
		}
		u := byKey[key]
		if u == nil {
			u = &applyUnit{kind: c.Entity.Kind, id: c.Entity.ID, operation: c.Operation, fields: map[string]json.RawMessage{}, scopes: map[string]domain.OwnershipScope{}, versions: map[domain.OwnershipScope]domain.Version{}, nullable: map[string]bool{}, references: map[string]json.RawMessage{}, dependencies: map[string]bool{}}
			byKey[key] = u
			units = append(units, u)
		}
		if u.operation != c.Operation {
			return nil, &app.ApplyFailure{State: domain.Conflict, Code: "MIXED_OPERATIONS"}
		}
		for field, value := range c.Fields {
			u.fields[field] = value
			u.scopes[field] = c.Scope
		}
		u.versions[c.Scope] = c.Version
		var event string
		var arena int
		if err := tx.QueryRow(ctx, "SELECT event_id,arena FROM log_service_peer_bindings WHERE entity_kind=$1 AND entity_id=$2 FOR SHARE", c.Entity.Kind, c.Entity.ID).Scan(&event, &arena); errors.Is(err, pgx.ErrNoRows) {
			return nil, &app.ApplyFailure{State: domain.Waiting, Code: "MISSING_OWNERSHIP"}
		} else if err != nil {
			return nil, err
		}
		if event != g.EventID || arena != c.Arena {
			return nil, &app.ApplyFailure{State: domain.Conflict, Code: "BINDING_CONFLICT"}
		}
		rows, err := tx.Query(ctx, "SELECT event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version,deleted FROM log_service_peer_ownership WHERE entity_kind=$1 AND entity_id=$2 ORDER BY event_id,ownership_scope FOR UPDATE", c.Entity.Kind, c.Entity.ID)
		if err != nil {
			return nil, err
		}
		var current *domain.Ownership
		for rows.Next() {
			var own domain.Ownership
			if err := rows.Scan(&own.EventID, &own.Entity.Kind, &own.Entity.ID, &own.Scope, &own.Arena, &own.OwnerNodeID, &own.Epoch, &own.Version, &own.Deleted); err != nil {
				rows.Close()
				return nil, err
			}
			if own.EventID != g.EventID {
				rows.Close()
				return nil, &app.ApplyFailure{State: domain.Conflict, Code: "BINDING_CONFLICT"}
			}
			if own.Scope == c.Scope {
				copy := own
				current = &copy
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		if current == nil {
			return nil, &app.ApplyFailure{State: domain.Waiting, Code: "MISSING_OWNERSHIP"}
		}
		if current.OwnerNodeID != g.OriginNodeID || current.Epoch != c.Version.Epoch {
			return nil, &app.ApplyFailure{State: domain.Conflict, Code: "AUTHORITY_CONFLICT"}
		}
		if current.Version < c.Version.Expected {
			return nil, &app.ApplyFailure{State: domain.Waiting, Code: "WAITING_PREDECESSOR"}
		}
		if err := current.Authorize(g.EventID, g.OriginNodeID, c); err != nil {
			return nil, &app.ApplyFailure{State: domain.Conflict, Code: "VERSION_CONFLICT"}
		}
	}
	for _, c := range g.Changes {
		u := byKey[byChange[c.ID]]
		for _, id := range c.Dependencies {
			parent := byChange[id]
			if parent != byChange[c.ID] {
				u.dependencies[parent] = true
			}
		}
	}
	// Column metadata is read once per table; large groups touch many rows of few tables.
	type tableColumns struct {
		names    []string
		nullable map[string]bool
		types    map[string][2]string
	}
	catalog := map[string]*tableColumns{}
	for _, u := range units {
		meta := catalog[u.kind]
		if meta == nil {
			meta = &tableColumns{nullable: map[string]bool{}, types: map[string][2]string{}}
			rows, err := tx.Query(ctx, `SELECT a.attname,NOT a.attnotnull,t.typcategory::text,t.typname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid JOIN pg_type t ON t.oid=a.atttypid WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated='' ORDER BY a.attnum`, s.schema, u.kind)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var name string
				var nullable bool
				var category, typeName string
				if err := rows.Scan(&name, &nullable, &category, &typeName); err != nil {
					rows.Close()
					return nil, err
				}
				meta.names = append(meta.names, name)
				meta.nullable[name] = nullable
				meta.types[name] = [2]string{category, typeName}
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return nil, err
			}
			catalog[u.kind] = meta
		}
		columns, types := meta.names, meta.types
		for name, nullable := range meta.nullable {
			u.nullable[name] = nullable
		}
		if len(columns) == 0 {
			return nil, &app.ApplyFailure{State: domain.NeedsAttention, Code: "SCHEMA_INCOMPATIBLE"}
		}
		for field, value := range u.fields {
			if _, ok := u.nullable[field]; !ok {
				return nil, &app.ApplyFailure{State: domain.NeedsAttention, Code: "SCHEMA_INCOMPATIBLE"}
			}
			columnType := types[field]
			if !validJSONColumn(value, columnType[0], columnType[1], u.nullable[field]) {
				return nil, &app.ApplyFailure{State: domain.NeedsAttention, Code: "INVALID_BUSINESS_DATA"}
			}
		}
		err := tx.QueryRow(ctx, "SELECT to_jsonb(t) FROM "+pgx.Identifier{s.schema, u.kind}.Sanitize()+" t WHERE id=$1 FOR UPDATE", u.id).Scan(&u.before)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, err
		}
		if errors.Is(err, pgx.ErrNoRows) {
			u.before = nil
		}
		bytesRead += len(u.before)
		if bytesRead > maxApplyRowBytes || len(u.before) > domain.MaxGroupBytes {
			return nil, &app.ApplyFailure{State: domain.NeedsAttention, Code: "ROW_SNAPSHOT_TOO_LARGE"}
		}
		if u.before != nil {
			if err := json.Unmarshal(u.before, &u.references); err != nil {
				return nil, err
			}
		}
		if event, ok := u.references["events_id"]; ok {
			var id string
			if json.Unmarshal(event, &id) != nil || id != g.EventID {
				return nil, &app.ApplyFailure{State: domain.Conflict, Code: "EVENT_SCOPE_CONFLICT"}
			}
		}
		if u.kind == "match_schedule" {
			if err := domain.ValidateMatchPatch(u.fields); err != nil {
				return nil, &app.ApplyFailure{State: domain.NeedsAttention, Code: "INVALID_BUSINESS_DATA"}
			}
			for _, version := range g.Changes {
				if version.Entity.Kind == u.kind && version.Entity.ID == u.id {
					if raw, exists := u.fields["arena"]; exists {
						var arena int
						if json.Unmarshal(raw, &arena) != nil || arena != version.Arena {
							return nil, &app.ApplyFailure{State: domain.Conflict, Code: "BINDING_CONFLICT"}
						}
					}
					// A reassignment patch carries the new arena (checked above); otherwise the stored arena must match.
					if raw, exists := u.references["arena"]; exists && u.fields["arena"] == nil {
						var arena int
						if json.Unmarshal(raw, &arena) != nil || arena != version.Arena {
							return nil, &app.ApplyFailure{State: domain.Conflict, Code: "BINDING_CONFLICT"}
						}
					}
				}
			}
		}
		if u.kind == "events" && u.id != g.EventID {
			return nil, &app.ApplyFailure{State: domain.Conflict, Code: "EVENT_SCOPE_CONFLICT"}
		}
		if value, ok := u.fields["events_id"]; ok {
			var id string
			if json.Unmarshal(value, &id) != nil || id != g.EventID {
				return nil, &app.ApplyFailure{State: domain.Conflict, Code: "EVENT_SCOPE_CONFLICT"}
			}
		}
		if u.before == nil && u.operation != domain.Delete {
			// Partial patches cannot manufacture a missing baseline row, even when optional SQL fields are nullable.
			for _, column := range columns {
				if column == "id" {
					continue
				}
				if _, present := u.fields[column]; !present {
					return nil, &app.ApplyFailure{State: domain.Waiting, Code: "MISSING_DEPENDENCY"}
				}
			}
		}
	}
	// Catalog FK edges protect actual row prerequisites as well as the explicitly declared change dependencies.
	rows, err := tx.Query(ctx, `SELECT c.relname,a.attname,p.relname,b.attname,cardinality(f.conkey),cardinality(f.confkey),pn.nspname FROM pg_constraint f JOIN pg_class c ON c.oid=f.conrelid JOIN pg_class p ON p.oid=f.confrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_namespace pn ON pn.oid=p.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=f.conkey[1] JOIN pg_attribute b ON b.attrelid=p.oid AND b.attnum=f.confkey[1] WHERE f.contype='f' AND n.nspname=$1`, s.schema)
	if err != nil {
		return nil, err
	}
	relations := []applyRelation{}
	for rows.Next() {
		var child, column, parent, parentColumn, parentSchema string
		var childCount, parentCount int
		if err := rows.Scan(&child, &column, &parent, &parentColumn, &childCount, &parentCount, &parentSchema); err != nil {
			rows.Close()
			return nil, err
		}
		relations = append(relations, applyRelation{child: child, column: column, parent: parent})
		for key, u := range byKey {
			if u.kind != child {
				continue
			}
			if parentSchema != s.schema || childCount != 1 || parentCount != 1 || parentColumn != "id" {
				rows.Close()
				return nil, &app.ApplyFailure{State: domain.NeedsAttention, Code: "UNSUPPORTED_FOREIGN_KEY"}
			}
			var oldID, newID string
			_ = json.Unmarshal(u.references[column], &oldID)
			raw := u.references[column]
			if value, exists := u.fields[column]; exists {
				raw = value
			}
			_ = json.Unmarshal(raw, &newID)
			if oldParent := byKey[parent+"/"+oldID]; oldParent != nil && oldParent != u && oldParent.operation == domain.Delete {
				oldParent.dependencies[key] = true
			}
			if newParent := byKey[parent+"/"+newID]; newParent != nil && newParent != u && u.operation != domain.Delete && newParent.operation != domain.Delete {
				u.dependencies[parent+"/"+newID] = true
			}
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	for _, unit := range units {
		unit.relations = relations
	}
	ordered := []*applyUnit{}
	done := map[string]bool{}
	for len(ordered) < len(units) {
		progress := false
		for _, u := range units {
			key := u.kind + "/" + u.id
			if done[key] {
				continue
			}
			ready := true
			for dependency := range u.dependencies {
				if !done[dependency] {
					ready = false
				}
			}
			if ready {
				ordered = append(ordered, u)
				done[key] = true
				progress = true
			}
		}
		if !progress {
			return nil, &app.ApplyFailure{State: domain.NeedsAttention, Code: "CYCLIC_DEPENDENCY"}
		}
	}
	return ordered, nil
}

// provisionIncoming binds a record that does not exist locally yet using this receiver's own registry and
// the group's authenticated origin as writer. The payload cannot name an owner; ownership checks follow.
func provisionIncoming(ctx context.Context, tx pgx.Tx, origin string, c domain.Change, row map[string]json.RawMessage, done map[string]bool) error {
	key := c.Entity.Kind + "/" + c.Entity.ID
	if c.Operation == domain.Delete || done[key] {
		return nil
	}
	done[key] = true
	raw, err := json.Marshal(row)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SELECT log_service_peer_provision($1,$2,$3::jsonb,$4)", c.Entity.Kind, c.Entity.ID, string(raw), origin); err != nil {
		return classifyApplication(err)
	}
	return nil
}
