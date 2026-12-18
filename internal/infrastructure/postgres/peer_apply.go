package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// maxApplyRowBytes bounds current-row snapshots read by one application transaction (4 096 changes).
const maxApplyRowBytes = 16 << 20

// Receipt returns committed scoring truth; matching replay never repeats data writes or audit effects.
func (s *Store) Receipt(ctx context.Context, origin, id, digest string) (*domain.ApplicationReceipt, error) {
	var r domain.ApplicationReceipt
	err := s.pool.QueryRow(ctx, "SELECT origin_node_id,group_id,digest,applied_at FROM log_service_peer_apply_receipts WHERE origin_node_id=$1 AND group_id=$2", origin, id).Scan(&r.OriginNodeID, &r.GroupID, &r.Digest, &r.AppliedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if r.Digest != digest {
		return nil, &app.ApplyFailure{State: domain.Conflict, Code: "RECEIPT_CONFLICT"}
	}
	return &r, nil
}

// PeerApplicationReady refuses effects unless guarded scoring metadata and audit infrastructure are ready.
func (s *Store) PeerApplicationReady(ctx context.Context, expectedNodeID string) error {
	var exists bool
	if err := s.pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{s.schema, "log_service_peer_apply_context"}.Sanitize()).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return errors.New("peer application requires scoring metadata version 3")
	}
	var ready bool
	if err := s.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) AND to_regclass('logs') IS NOT NULL").Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("peer application requires enabled source guards and audit storage")
	}
	var nodeID string
	if err := s.pool.QueryRow(ctx, "SELECT node_id FROM log_service_peer_local_control WHERE singleton").Scan(&nodeID); err != nil {
		return err
	}
	if expectedNodeID == "" || nodeID != expectedNodeID {
		return errors.New("scoring source identity differs from the configured application node")
	}
	return nil
}

// Apply validates owners, versions and prerequisites before committing all effects and one immutable receipt.
func (s *Store) Apply(ctx context.Context, g domain.Group) (domain.ApplicationReceipt, error) {
	var receipt domain.ApplicationReceipt
	if err := app.ValidateIncoming(g); err != nil {
		return receipt, &app.ApplyFailure{State: domain.Conflict, Code: "INVALID_GROUP"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return receipt, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SELECT pg_advisory_xact_lock(684261935)"); err != nil {
		return receipt, classifyApplication(err)
	}
	var storedDigest string
	err = tx.QueryRow(ctx, "SELECT origin_node_id,group_id,digest,applied_at FROM log_service_peer_apply_receipts WHERE origin_node_id=$1 AND group_id=$2", g.OriginNodeID, g.ID).Scan(&receipt.OriginNodeID, &receipt.GroupID, &storedDigest, &receipt.AppliedAt)
	if err == nil {
		if storedDigest != g.Digest {
			return receipt, &app.ApplyFailure{State: domain.Conflict, Code: "RECEIPT_CONFLICT"}
		}
		receipt.Digest = storedDigest
		return receipt, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return receipt, err
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled)").Scan(&enabled); err != nil {
		return receipt, err
	}
	if !enabled {
		return receipt, errors.New("peer application guards are disabled")
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_streams(origin_node_id,event_id,applied_sequence) VALUES($1,$2,0) ON CONFLICT DO NOTHING", g.OriginNodeID, g.EventID); err != nil {
		return receipt, err
	}
	var previous uint64
	if err := tx.QueryRow(ctx, "SELECT applied_sequence FROM log_service_peer_streams WHERE origin_node_id=$1 AND event_id=$2 FOR UPDATE", g.OriginNodeID, g.EventID).Scan(&previous); err != nil {
		return receipt, err
	}
	if g.Sequence > previous+1 {
		return receipt, &app.ApplyFailure{State: domain.Waiting, Code: "WAITING_PREDECESSOR"}
	}
	if g.Sequence != previous+1 {
		return receipt, &app.ApplyFailure{State: domain.Conflict, Code: "STREAM_CONFLICT"}
	}
	units, err := s.prepareApplyUnits(ctx, tx, g)
	if err != nil {
		return receipt, classifyApplication(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_apply_context(source_transaction,origin_node_id,group_id,event_id,digest,mode) VALUES(pg_current_xact_id()::text,$1,$2,$3,$4,'apply')", g.OriginNodeID, g.ID, g.EventID, g.Digest); err != nil {
		return receipt, err
	}
	// Nullable unique numbers are staged only when explicitly owned by this group; final values remain atomic.
	for _, u := range units {
		if u.kind != "match_schedule" || u.before == nil {
			continue
		}
		fields := map[string]json.RawMessage{}
		for _, key := range []string{"schedule_number", "bracket_number"} {
			if _, present := u.fields[key]; present {
				if !u.nullable[key] {
					return receipt, &app.ApplyFailure{State: domain.NeedsAttention, Code: "UNSUPPORTED_SCHEMA"}
				}
				fields[key] = json.RawMessage(`null`)
			}
		}
		if len(fields) > 0 {
			if err := s.writeApplyUnit(ctx, tx, g, u, fields, false); err != nil {
				return receipt, classifyApplication(err)
			}
		}
	}
	for _, u := range units {
		if err := s.writeApplyUnit(ctx, tx, g, u, u.fields, true); err != nil {
			return receipt, classifyApplication(err)
		}
	}
	// Materialize derived slots before validating dependent records in this same atomic group.
	var progression bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass($1) AND tgname='log_service_peer_progression')", pgx.Identifier{s.schema, "match_schedule"}.Sanitize()).Scan(&progression); err != nil {
		return receipt, err
	}
	if progression {
		if _, err := tx.Exec(ctx, "SET CONSTRAINTS "+pgx.Identifier{s.schema, "log_service_peer_progression"}.Sanitize()+" IMMEDIATE"); err != nil {
			return receipt, classifyApplication(err)
		}
	}
	finalUnits := map[string]*applyUnit{}
	postBytes := 0
	for _, unit := range units {
		finalUnits[unit.kind+"/"+unit.id] = unit
		if unit.operation == domain.Delete {
			continue
		}
		var row []byte
		if err := tx.QueryRow(ctx, "SELECT to_jsonb(t) FROM "+pgx.Identifier{s.schema, unit.kind}.Sanitize()+" t WHERE id=$1", unit.id).Scan(&row); err != nil {
			return receipt, err
		}
		postBytes += len(row)
		if postBytes > maxApplyRowBytes || len(row) > domain.MaxGroupBytes {
			return receipt, &app.ApplyFailure{State: domain.NeedsAttention, Code: "ROW_SNAPSHOT_TOO_LARGE"}
		}
		if err := json.Unmarshal(row, &unit.references); err != nil {
			return receipt, err
		}
	}
	if err := s.validateApplyRelations(ctx, tx, g, finalUnits, units[0].relations); err != nil {
		return receipt, classifyApplication(err)
	}
	for _, c := range g.Changes {
		if _, err := tx.Exec(ctx, "UPDATE log_service_peer_ownership SET record_version=$1,deleted=$2 WHERE event_id=$3 AND entity_kind=$4 AND entity_id=$5 AND ownership_scope=$6", c.Version.Result, c.Operation == domain.Delete, g.EventID, c.Entity.Kind, c.Entity.ID, c.Scope); err != nil {
			return receipt, err
		}
	}
	for _, u := range units {
		var after []byte
		if u.operation != domain.Delete {
			if err := tx.QueryRow(ctx, "SELECT to_jsonb(t) FROM "+pgx.Identifier{s.schema, u.kind}.Sanitize()+" t WHERE id=$1", u.id).Scan(&after); err != nil {
				return receipt, err
			}
		}
		op := "update"
		if u.operation == domain.Delete {
			op = "delete"
		} else if u.before == nil {
			op = "create"
		}
		if _, err := tx.Exec(ctx, "SELECT log_service_peer_audit($1,$2,$3,$4,$5,'root')", u.kind, u.id, op, jsonArg(u.before), jsonArg(after)); err != nil {
			return receipt, classifyApplication(err)
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_streams SET applied_sequence=$1 WHERE origin_node_id=$2 AND event_id=$3", g.Sequence, g.OriginNodeID, g.EventID); err != nil {
		return receipt, err
	}
	if err := tx.QueryRow(ctx, "INSERT INTO log_service_peer_apply_receipts(origin_node_id,group_id,digest,event_id,origin_sequence) VALUES($1,$2,$3,$4,$5) RETURNING origin_node_id,group_id,digest,applied_at", g.OriginNodeID, g.ID, g.Digest, g.EventID, g.Sequence).Scan(&receipt.OriginNodeID, &receipt.GroupID, &receipt.Digest, &receipt.AppliedAt); err != nil {
		return receipt, err
	}
	kinds := map[string]bool{}
	for _, u := range units {
		kinds[u.kind] = true
	}
	if err := notifyPeerChange(ctx, tx, map[string]bool{g.EventID: true}, kinds); err != nil {
		return receipt, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.ApplicationReceipt{}, classifyApplication(err)
	}
	return receipt, nil
}

// jsonArg preserves SQL NULL rather than turning a missing before/after row into invalid empty JSON.
func jsonArg(raw []byte) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

// writeApplyUnit binds typed JSON values to allowlisted catalog identifiers and an exact one-write permit.
func (s *Store) writeApplyUnit(ctx context.Context, tx pgx.Tx, g domain.Group, u *applyUnit, fields map[string]json.RawMessage, final bool) error {
	if final && u.operation == domain.Delete && u.before == nil {
		return nil
	}
	versions, _ := json.Marshal(u.versions)
	scopes := map[string]domain.OwnershipScope{}
	for field := range fields {
		scopes[field] = u.scopes[field]
	}
	scopeJSON, _ := json.Marshal(scopes)
	fieldJSON, _ := json.Marshal(fields)
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_apply_permits(source_transaction,entity_kind,entity_id,operation,effect_kind,fields,field_scopes,versions) VALUES(pg_current_xact_id()::text,$1,$2,$3,'root',$4,$5,$6)`, u.kind, u.id, u.operation, string(fieldJSON), string(scopeJSON), string(versions)); err != nil {
		return err
	}
	table := pgx.Identifier{s.schema, u.kind}.Sanitize()
	if final && u.operation == domain.Delete {
		result, err := tx.Exec(ctx, "DELETE FROM "+table+" WHERE id=$1", u.id)
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return &app.ApplyFailure{State: domain.Conflict, Code: "ROW_CHANGED"}
		}
		return nil
	}
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if final && u.before == nil {
		values := map[string]json.RawMessage{}
		for k, v := range fields {
			values[k] = v
		}
		id, _ := json.Marshal(u.id)
		values["id"] = id
		payload, _ := json.Marshal(values)
		keys = append([]string{"id"}, keys...)
		columns, selected := []string{}, []string{}
		for _, key := range keys {
			column := pgx.Identifier{key}.Sanitize()
			columns = append(columns, column)
			selected = append(selected, "v."+column)
		}
		_, err := tx.Exec(ctx, "INSERT INTO "+table+" ("+strings.Join(columns, ",")+") SELECT "+strings.Join(selected, ",")+" FROM jsonb_populate_record(NULL::"+table+",$1::jsonb) v", string(payload))
		return err
	}
	assignments := []string{}
	for _, key := range keys {
		column := pgx.Identifier{key}.Sanitize()
		assignments = append(assignments, column+"=v."+column)
	}
	result, err := tx.Exec(ctx, "UPDATE "+table+" t SET "+strings.Join(assignments, ",")+" FROM jsonb_populate_record(NULL::"+table+",$1::jsonb) v WHERE t.id=$2", string(fieldJSON), u.id)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return &app.ApplyFailure{State: domain.Conflict, Code: "ROW_CHANGED"}
	}
	return nil
}

// classifyApplication maps database categories to safe state decisions; no raw server text reaches status APIs.
func classifyApplication(err error) error {
	var safe *app.ApplyFailure
	if errors.As(err, &safe) {
		return err
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "23503":
			// Accounts are not synchronized: a missing created_by/updated_by user never arrives by itself.
			if strings.HasSuffix(pg.ConstraintName, "_by_fkey") {
				return &app.ApplyFailure{State: domain.Waiting, Code: "MISSING_OPERATOR_ACCOUNT"}
			}
			return &app.ApplyFailure{State: domain.Waiting, Code: "MISSING_DEPENDENCY"}
		case "23505":
			return &app.ApplyFailure{State: domain.Conflict, Code: "UNIQUE_CONFLICT"}
		case "42501":
			return &app.ApplyFailure{State: domain.Conflict, Code: "AUTHORITY_CONFLICT"}
		case "42704":
			return &app.ApplyFailure{State: domain.NeedsAttention, Code: "AUTHORITY_NOT_PROVISIONED"}
		case "55000":
			// An unbound existing row needs a baseline; snapshot recovery can supply its ownership later.
			return &app.ApplyFailure{State: domain.Waiting, Code: "MISSING_OWNERSHIP"}
		case "22P02", "22003", "23502", "23514":
			return &app.ApplyFailure{State: domain.NeedsAttention, Code: "INVALID_BUSINESS_DATA"}
		case "42P01", "42703", "42883":
			return &app.ApplyFailure{State: domain.NeedsAttention, Code: "SCHEMA_INCOMPATIBLE"}
		}
	}
	return fmt.Errorf("peer scoring application: %w", err)
}
