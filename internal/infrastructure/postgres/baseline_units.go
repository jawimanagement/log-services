package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// baselineUnit carries the merged field partitions and the exact ownership fence for its physical write.
type baselineUnit struct {
	*applyUnit
	item   domain.SnapshotItem
	owners map[domain.OwnershipScope]domain.SnapshotOwner
}

// prepareBaselineUnits validates row contracts and ownership before sorting actual FK dependencies.
func (s *Store) prepareBaselineUnits(ctx context.Context, tx pgx.Tx, m domain.SnapshotManifest, items []domain.SnapshotItem) ([]*baselineUnit, error) {
	relations, err := baselineRelations(ctx, tx, s.schema, m.Entities)
	if err != nil {
		return nil, err
	}
	units := []*baselineUnit{}
	byKey := map[string]*baselineUnit{}
	for _, item := range items {
		if item.Kind != "row" {
			continue
		}
		u := &baselineUnit{applyUnit: &applyUnit{kind: item.Entity.Kind, id: item.Entity.ID, operation: domain.Patch, fields: map[string]json.RawMessage{}, scopes: map[string]domain.OwnershipScope{}, versions: map[domain.OwnershipScope]domain.Version{}, nullable: map[string]bool{}, references: map[string]json.RawMessage{}, dependencies: map[string]bool{}, relations: relations}, item: item, owners: map[domain.OwnershipScope]domain.SnapshotOwner{}}
		if item.Row == nil {
			u.operation = domain.Delete
		}
		if err := s.prepareBaselineOwner(ctx, tx, m, u); err != nil {
			return nil, err
		}
		if err := s.prepareBaselineFields(ctx, tx, m, u); err != nil {
			return nil, err
		}
		units = append(units, u)
		byKey[u.kind+"/"+u.id] = u
	}
	for _, u := range units {
		for _, relation := range relations {
			if relation.child != u.kind {
				continue
			}
			var oldID, newID string
			_ = json.Unmarshal(u.references[relation.column], &oldID)
			raw := u.references[relation.column]
			if value, ok := u.fields[relation.column]; ok {
				raw = value
			}
			_ = json.Unmarshal(raw, &newID)
			if p := byKey[relation.parent+"/"+oldID]; p != nil && p != u && p.operation == domain.Delete {
				p.dependencies[u.kind+"/"+u.id] = true
			}
			if p := byKey[relation.parent+"/"+newID]; p != nil && p != u && u.operation != domain.Delete && p.operation != domain.Delete {
				u.dependencies[p.kind+"/"+p.id] = true
			}
		}
	}
	ordered := []*baselineUnit{}
	done := map[string]bool{}
	for len(ordered) < len(units) {
		progress := false
		for _, u := range units {
			key := u.kind + "/" + u.id
			if done[key] {
				continue
			}
			ready := true
			for dep := range u.dependencies {
				if !done[dep] {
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
			return nil, baselineConflict("SNAPSHOT_CYCLIC_DEPENDENCY")
		}
	}
	return ordered, nil
}

// prepareBaselineOwner refuses authority changes and preserves every existing local ownership partition.
func (s *Store) prepareBaselineOwner(ctx context.Context, tx pgx.Tx, m domain.SnapshotManifest, u *baselineUnit) error {
	var event string
	var arena int
	err := tx.QueryRow(ctx, "SELECT event_id,arena FROM log_service_peer_bindings WHERE entity_kind=$1 AND entity_id=$2 FOR UPDATE", u.kind, u.id).Scan(&event, &arena)
	bound := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if bound && (event != u.item.EventID || arena != u.item.Arena) {
		return baselineConflict("SNAPSHOT_BINDING_CONFLICT")
	}
	err = tx.QueryRow(ctx, "SELECT to_jsonb(t) FROM "+pgx.Identifier{s.schema, u.kind}.Sanitize()+" t WHERE id=$1 FOR UPDATE", u.id).Scan(&u.before)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if !bound && err == nil {
		return baselineConflict("SNAPSHOT_UNOWNED_EXISTING_ROW")
	}
	if u.before != nil {
		if err := json.Unmarshal(u.before, &u.references); err != nil {
			return err
		}
	}
	if !bound {
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_bindings(entity_kind,entity_id,event_id,arena) VALUES($1,$2,$3,$4)", u.kind, u.id, u.item.EventID, u.item.Arena); err != nil {
			return err
		}
	}
	rows, err := tx.Query(ctx, "SELECT ownership_scope,owner_node_id,authority_epoch,record_version,deleted FROM log_service_peer_ownership WHERE entity_kind=$1 AND entity_id=$2 ORDER BY ownership_scope FOR UPDATE", u.kind, u.id)
	if err != nil {
		return err
	}
	current := map[domain.OwnershipScope]domain.SnapshotOwner{}
	for rows.Next() {
		var own domain.SnapshotOwner
		if err := rows.Scan(&own.Scope, &own.NodeID, &own.Epoch, &own.Version, &own.Deleted); err != nil {
			rows.Close()
			return err
		}
		current[own.Scope] = own
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for scope, owner := range current {
		u.owners[scope] = owner
	}
	for _, owner := range u.item.Owners {
		old, exists := current[owner.Scope]
		if exists && (old.NodeID != owner.NodeID || old.Epoch != owner.Epoch) {
			return baselineConflict("SNAPSHOT_AUTHORITY_CONFLICT")
		}
		if owner.NodeID == m.TargetNodeID {
			if !exists || u.before == nil && !old.Deleted || old.Version < owner.Version {
				return baselineConflict("SNAPSHOT_LOCAL_RECOVERY_REQUIRED")
			}
			continue
		}
		if exists && (old.Version > owner.Version || old.Deleted && !owner.Deleted) {
			return baselineConflict("SNAPSHOT_TARGET_AHEAD")
		}
		if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version,deleted)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(event_id,entity_kind,entity_id,ownership_scope) DO UPDATE SET record_version=excluded.record_version,deleted=excluded.deleted`, u.item.EventID, u.kind, u.id, owner.Scope, u.item.Arena, owner.NodeID, owner.Epoch, owner.Version, owner.Deleted); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_local_grants(entity_kind,entity_id,ownership_scope,owner_node_id,authority_epoch) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, u.kind, u.id, owner.Scope, owner.NodeID, owner.Epoch); err != nil {
			return err
		}
		u.owners[owner.Scope] = owner
	}
	if u.operation == domain.Delete {
		for _, owner := range u.owners {
			if owner.NodeID == m.TargetNodeID || !owner.Deleted {
				return baselineConflict("SNAPSHOT_MIXED_OWNER_DELETE")
			}
		}
	}
	return nil
}

// prepareBaselineFields selects only imported authority fields; shared intent fields remain local when either partition is local.
func (s *Store) prepareBaselineFields(ctx context.Context, tx pgx.Tx, m domain.SnapshotManifest, u *baselineUnit) error {
	if u.operation == domain.Delete {
		return nil
	}
	local := false
	for _, owner := range u.owners {
		if owner.NodeID == m.TargetNodeID {
			local = true
		}
	}
	imported := map[domain.OwnershipScope]bool{}
	for _, owner := range u.item.Owners {
		imported[owner.Scope] = owner.NodeID != m.TargetNodeID && !owner.Deleted
	}
	rows, err := tx.Query(ctx, `SELECT a.attname,NOT a.attnotnull,t.typcategory::text,t.typname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid JOIN pg_type t ON t.oid=a.atttypid WHERE n.nspname=$1 AND c.relname=$2 AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated='' ORDER BY a.attnum`, s.schema, u.kind)
	if err != nil {
		return err
	}
	columns := map[string]bool{}
	for rows.Next() {
		var name, category, kind string
		var nullable bool
		if err := rows.Scan(&name, &nullable, &category, &kind); err != nil {
			rows.Close()
			return err
		}
		columns[name] = true
		u.nullable[name] = nullable
		value, present := u.item.Row[name]
		if !present {
			rows.Close()
			return baselineConflict("SNAPSHOT_INCOMPLETE_ROW")
		}
		if !validJSONColumn(value, category, kind, nullable) {
			rows.Close()
			return baselineConflict("SNAPSHOT_INVALID_BUSINESS_DATA")
		}
		if name == "id" {
			continue
		}
		planning, ok := domain.FieldScope(u.kind, name, domain.Planning)
		execution, _ := domain.FieldScope(u.kind, name, domain.Execution)
		if !ok {
			rows.Close()
			return baselineConflict("SNAPSHOT_UNSUPPORTED_FIELD")
		}
		intent := planning != execution
		scope := planning
		if intent {
			if local && u.before != nil {
				continue
			}
			if !imported[scope] {
				scope = domain.Execution
			}
		}
		if !imported[scope] {
			if u.before == nil {
				rows.Close()
				return baselineConflict("SNAPSHOT_MISSING_OWNER")
			}
			continue
		}
		// Canonical JSON equality avoids reissuing unchanged writes and redundant audit effects.
		if old, ok := u.references[name]; ok && sameJSON(old, value) {
			continue
		}
		u.fields[name] = value
		u.scopes[name] = scope
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if len(columns) != len(u.item.Row) {
		return baselineConflict("SNAPSHOT_UNSUPPORTED_FIELD")
	}
	if raw, ok := u.item.Row["events_id"]; ok {
		var event string
		if json.Unmarshal(raw, &event) != nil || event != u.item.EventID {
			return baselineConflict("SNAPSHOT_EVENT_CONFLICT")
		}
	}
	if u.kind == "events" && u.id != u.item.EventID {
		return baselineConflict("SNAPSHOT_EVENT_CONFLICT")
	}
	if u.kind == "match_schedule" {
		var arena int
		if json.Unmarshal(u.item.Row["arena"], &arena) != nil || arena != u.item.Arena {
			return baselineConflict("SNAPSHOT_BINDING_CONFLICT")
		}
		if domain.ValidateMatchPatch(u.fields) != nil {
			return baselineConflict("SNAPSHOT_INVALID_BUSINESS_DATA")
		}
	}
	return nil
}

// sameJSON compares values without treating JSON whitespace or object order as business changes.
func sameJSON(left, right json.RawMessage) bool {
	var x, y any
	a := json.NewDecoder(bytes.NewReader(left))
	a.UseNumber()
	b := json.NewDecoder(bytes.NewReader(right))
	b.UseNumber()
	if a.Decode(&x) != nil || b.Decode(&y) != nil {
		return false
	}
	p, _ := json.Marshal(x)
	q, _ := json.Marshal(y)
	return bytes.Equal(p, q)
}

// writeBaselineUnit grants exactly one guarded write after all ownership fences were installed in the same transaction.
func (s *Store) writeBaselineUnit(ctx context.Context, tx pgx.Tx, u *baselineUnit, fields map[string]json.RawMessage, final bool) error {
	if final && u.operation == domain.Delete && u.before == nil {
		return nil
	}
	if len(fields) == 0 && u.operation != domain.Delete {
		return nil
	}
	owners, _ := json.Marshal(u.owners)
	scopes := map[string]domain.OwnershipScope{}
	for key := range fields {
		scopes[key] = u.scopes[key]
	}
	scopeRaw, _ := json.Marshal(scopes)
	raw, _ := json.Marshal(fields)
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_snapshot_permits(source_transaction,entity_kind,entity_id,event_id,arena,operation,fields,field_scopes,ownership) VALUES(pg_current_xact_id()::text,$1,$2,$3,$4,$5,$6,$7,$8)`, u.kind, u.id, u.item.EventID, u.item.Arena, u.operation, string(raw), string(scopeRaw), string(owners)); err != nil {
		return err
	}
	table := pgx.Identifier{s.schema, u.kind}.Sanitize()
	if final && u.operation == domain.Delete {
		_, err := tx.Exec(ctx, "DELETE FROM "+table+" WHERE id=$1", u.id)
		return err
	}
	keys := []string{}
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if final && u.before == nil {
		values := map[string]json.RawMessage{}
		for key, value := range fields {
			values[key] = value
		}
		values["id"], _ = json.Marshal(u.id)
		raw, _ = json.Marshal(values)
		keys = append([]string{"id"}, keys...)
		columns, selected := []string{}, []string{}
		for _, key := range keys {
			column := pgx.Identifier{key}.Sanitize()
			columns = append(columns, column)
			selected = append(selected, "v."+column)
		}
		_, err := tx.Exec(ctx, "INSERT INTO "+table+" ("+strings.Join(columns, ",")+") SELECT "+strings.Join(selected, ",")+" FROM jsonb_populate_record(NULL::"+table+",$1::jsonb) v", string(raw))
		return err
	}
	assignments := []string{}
	for _, key := range keys {
		column := pgx.Identifier{key}.Sanitize()
		assignments = append(assignments, column+"=v."+column)
	}
	_, err := tx.Exec(ctx, "UPDATE "+table+" t SET "+strings.Join(assignments, ",")+" FROM jsonb_populate_record(NULL::"+table+",$1::jsonb) v WHERE t.id=$2", string(raw), u.id)
	return err
}
