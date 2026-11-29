package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// baselineConflict is deliberately terminal: a snapshot is never an implicit ownership transfer or rewind.
func baselineConflict(code string) error {
	return &app.ApplyFailure{State: domain.NeedsAttention, Code: code}
}

// SnapshotReceipt reconciles a committed scoring installation before a worker retries service-side completion.
func (s *Store) SnapshotReceipt(ctx context.Context, m domain.SnapshotManifest) (*domain.SnapshotReceipt, error) {
	var digest, target, source, subscription string
	var generation, position uint64
	err := s.pool.QueryRow(ctx, "SELECT digest,target_node_id,source_node_id,subscription_id,generation,feed_position FROM log_service_peer_snapshot_receipts WHERE snapshot_id=$1", m.ID).Scan(&digest, &target, &source, &subscription, &generation, &position)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	cut, _ := m.Cursor.PositionValue()
	if digest != m.Digest || target != m.TargetNodeID || source != m.SourceNodeID || subscription != m.Cursor.SubscriptionID || generation != m.Cursor.Generation || position != cut {
		return nil, baselineConflict("SNAPSHOT_RECEIPT_CONFLICT")
	}
	return &domain.SnapshotReceipt{SnapshotID: m.ID, Digest: m.Digest, Cursor: m.Cursor}, nil
}

// InstallSnapshot atomically merges foreign authority partitions, receipt proofs and replay vectors.
// Existing locally owned partitions and unrelated events are preserved; any conflict rolls back the entire baseline.
func (s *Store) InstallSnapshot(ctx context.Context, m domain.SnapshotManifest, items []domain.SnapshotItem) (domain.SnapshotReceipt, error) {
	result := domain.SnapshotReceipt{SnapshotID: m.ID, Digest: m.Digest, Cursor: m.Cursor}
	if err := validateSnapshotItems(m, items); err != nil {
		return result, err
	}
	if err := s.PeerApplicationReady(ctx, m.TargetNodeID); err != nil {
		return result, err
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return result, err
	}
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SELECT pg_advisory_xact_lock(684261935)"); err != nil {
		return result, err
	}
	var existing string
	err = tx.QueryRow(ctx, "SELECT digest FROM log_service_peer_snapshot_receipts WHERE snapshot_id=$1", m.ID).Scan(&existing)
	if err == nil {
		if existing != m.Digest {
			return result, baselineConflict("SNAPSHOT_RECEIPT_CONFLICT")
		}
		return result, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return result, err
	}
	schema, err := baselineSchemaDigest(ctx, conn.Conn(), s.schema, m.Entities)
	if err != nil {
		return result, err
	}
	if schema != m.SchemaDigest {
		return result, baselineConflict("SNAPSHOT_SCHEMA_INCOMPATIBLE")
	}
	if err := s.installSnapshotProofs(ctx, tx, m, items); err != nil {
		return result, err
	}
	units, err := s.prepareBaselineUnits(ctx, tx, m, items)
	if err != nil {
		return result, classifyApplication(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_apply_context(source_transaction,origin_node_id,group_id,event_id,digest,mode) VALUES(pg_current_xact_id()::text,$1,$2,$3,$4,'apply')", m.SourceNodeID, m.ID, m.Scopes[0].EventID, m.Digest); err != nil {
		return result, err
	}
	// Stage nullable unique numbers for genuine permutations before any final row values are written.
	for _, u := range units {
		if u.kind != "match_schedule" || u.before == nil || u.operation == domain.Delete {
			continue
		}
		fields := map[string]json.RawMessage{}
		for _, key := range []string{"schedule_number", "bracket_number"} {
			if _, ok := u.fields[key]; ok {
				if !u.nullable[key] {
					return result, baselineConflict("SNAPSHOT_UNSUPPORTED_SCHEMA")
				}
				fields[key] = json.RawMessage(`null`)
			}
		}
		if len(fields) > 0 {
			if err := s.writeBaselineUnit(ctx, tx, u, fields, false); err != nil {
				return result, classifyApplication(err)
			}
		}
	}
	for _, u := range units {
		if err := s.writeBaselineUnit(ctx, tx, u, u.fields, true); err != nil {
			return result, classifyApplication(err)
		}
	}
	var progression bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass($1) AND tgname='log_service_peer_progression')", pgx.Identifier{s.schema, "match_schedule"}.Sanitize()).Scan(&progression); err != nil {
		return result, err
	}
	if progression {
		if _, err := tx.Exec(ctx, "SET CONSTRAINTS "+pgx.Identifier{s.schema, "log_service_peer_progression"}.Sanitize()+" IMMEDIATE"); err != nil {
			return result, classifyApplication(err)
		}
	}
	byEvent := map[string]map[string]*applyUnit{}
	for _, u := range units {
		var event string
		if err := tx.QueryRow(ctx, "SELECT event_id FROM log_service_peer_bindings WHERE entity_kind=$1 AND entity_id=$2", u.kind, u.id).Scan(&event); err != nil {
			return result, err
		}
		if byEvent[event] == nil {
			byEvent[event] = map[string]*applyUnit{}
		}
		byEvent[event][u.kind+"/"+u.id] = u.applyUnit
		var after []byte
		if u.operation != domain.Delete {
			if err := tx.QueryRow(ctx, "SELECT to_jsonb(t) FROM "+pgx.Identifier{s.schema, u.kind}.Sanitize()+" t WHERE id=$1", u.id).Scan(&after); err != nil {
				return result, err
			}
			if err := json.Unmarshal(after, &u.references); err != nil {
				return result, err
			}
		}
		if len(u.fields) > 0 || u.operation == domain.Delete {
			if _, err := tx.Exec(ctx, "UPDATE log_service_peer_apply_context SET event_id=$1 WHERE source_transaction=pg_current_xact_id()::text", event); err != nil {
				return result, err
			}
			op := "update"
			if u.operation == domain.Delete {
				op = "delete"
			} else if u.before == nil {
				op = "create"
			}
			if _, err := tx.Exec(ctx, "SELECT log_service_peer_audit($1,$2,$3,$4,$5,'root')", u.kind, u.id, op, jsonArg(u.before), jsonArg(after)); err != nil {
				return result, err
			}
		}
	}
	for event, rows := range byEvent {
		if len(units) > 0 {
			if err := s.validateApplyRelations(ctx, tx, domain.Group{EventID: event}, rows, units[0].relations); err != nil {
				return result, err
			}
		}
	}
	cut, _ := m.Cursor.PositionValue()
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_snapshot_receipts(snapshot_id,digest,subscription_id,generation,feed_position,target_node_id,source_node_id) VALUES($1,$2,$3,$4,$5,$6,$7)", m.ID, m.Digest, m.Cursor.SubscriptionID, m.Cursor.Generation, cut, m.TargetNodeID, m.SourceNodeID); err != nil {
		return result, err
	}
	kinds, events := map[string]bool{}, map[string]bool{}
	for event, rows := range byEvent {
		events[event] = true
		for _, unit := range rows {
			kinds[unit.kind] = true
		}
	}
	if err := notifyPeerChange(ctx, tx, events, kinds); err != nil {
		return result, err
	}
	if err := tx.Commit(ctx); err != nil {
		return result, classifyApplication(err)
	}
	return result, nil
}

// validateSnapshotItems rechecks aggregate bounds and immutable membership even for non-HTTP callers.
func validateSnapshotItems(m domain.SnapshotManifest, items []domain.SnapshotItem) error {
	if m.Validate() != nil || len(items) != m.ItemCount {
		return baselineConflict("SNAPSHOT_INTEGRITY_ERROR")
	}
	seen := map[string]bool{}
	entities := map[string]bool{}
	for _, kind := range m.Entities {
		entities[kind] = true
	}
	bytes := 0
	for _, item := range items {
		if item.Validate(m.Scopes, m.Origins) != nil {
			return baselineConflict("SNAPSHOT_INTEGRITY_ERROR")
		}
		key := item.Kind + "/" + item.EventID + "/" + item.OriginNodeID
		switch item.Kind {
		case "row":
			key += "/" + item.Entity.Kind + "/" + item.Entity.ID
			if !entities[item.Entity.Kind] {
				return baselineConflict("SNAPSHOT_INTEGRITY_ERROR")
			}
		case "receipt":
			key += "/" + item.GroupID
		}
		if seen[key] {
			return baselineConflict("SNAPSHOT_DUPLICATE_ITEM")
		}
		seen[key] = true
		raw, _ := json.Marshal(item)
		bytes += len(raw)
		if bytes > domain.MaxSnapshotBytes {
			return baselineConflict("SNAPSHOT_TOO_LARGE")
		}
	}
	return nil
}

// installSnapshotProofs imports exact original identities so unpublished-at-cut groups replay harmlessly afterward.
func (s *Store) installSnapshotProofs(ctx context.Context, tx pgx.Tx, m domain.SnapshotManifest, items []domain.SnapshotItem) error {
	vectors := map[string]domain.SnapshotItem{}
	proofs := map[string]map[uint64]bool{}
	for _, item := range items {
		if item.Kind == "stream" {
			vectors[item.OriginNodeID+"/"+item.EventID] = item
		}
	}
	for _, item := range items {
		if item.Kind != "receipt" {
			continue
		}
		key := item.OriginNodeID + "/" + item.EventID
		vector, ok := vectors[key]
		if !ok || item.Sequence > vector.Sequence {
			return baselineConflict("SNAPSHOT_PROOF_CONFLICT")
		}
		if proofs[key] == nil {
			proofs[key] = map[uint64]bool{}
		}
		if proofs[key][item.Sequence] {
			return baselineConflict("SNAPSHOT_PROOF_CONFLICT")
		}
		proofs[key][item.Sequence] = true
		var id, digest, event string
		var sequence uint64
		err := tx.QueryRow(ctx, `SELECT group_id,digest,event_id,origin_sequence FROM log_service_peer_apply_receipts WHERE (origin_node_id=$1 AND group_id=$2) OR (origin_node_id=$1 AND event_id=$3 AND origin_sequence=$4)`, item.OriginNodeID, item.GroupID, item.EventID, item.Sequence).Scan(&id, &digest, &event, &sequence)
		if err == nil {
			if id != item.GroupID || digest != item.Digest || event != item.EventID || sequence != item.Sequence {
				return baselineConflict("SNAPSHOT_PROOF_CONFLICT")
			}
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// Local journals already carry these identities; never fabricate a new local origin sequence.
		if item.OriginNodeID == m.TargetNodeID {
			var exact bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_local_groups WHERE origin_node_id=$1 AND group_id=$2 AND event_id=$3 AND origin_sequence=$4 AND digest=$5)", item.OriginNodeID, item.GroupID, item.EventID, item.Sequence, item.Digest).Scan(&exact); err != nil {
				return err
			}
			if !exact {
				return baselineConflict("SNAPSHOT_LOCAL_RECOVERY_REQUIRED")
			}
		}
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_apply_receipts(origin_node_id,group_id,digest,event_id,origin_sequence) VALUES($1,$2,$3,$4,$5)", item.OriginNodeID, item.GroupID, item.Digest, item.EventID, item.Sequence); err != nil {
			return classifyApplication(err)
		}
	}
	for key, item := range vectors {
		if uint64(len(proofs[key])) != item.Sequence {
			return baselineConflict("SNAPSHOT_PROOF_GAP")
		}
		var applied, local uint64
		err := tx.QueryRow(ctx, "SELECT applied_sequence,local_sequence FROM log_service_peer_streams WHERE origin_node_id=$1 AND event_id=$2 FOR UPDATE", item.OriginNodeID, item.EventID).Scan(&applied, &local)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if item.OriginNodeID == m.TargetNodeID {
			if local < item.Sequence {
				return baselineConflict("SNAPSHOT_LOCAL_RECOVERY_REQUIRED")
			}
			continue
		}
		if applied > item.Sequence {
			return baselineConflict("SNAPSHOT_TARGET_AHEAD")
		}
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_streams(origin_node_id,event_id,applied_sequence) VALUES($1,$2,$3) ON CONFLICT(origin_node_id,event_id) DO UPDATE SET applied_sequence=excluded.applied_sequence", item.OriginNodeID, item.EventID, item.Sequence); err != nil {
			return err
		}
	}
	return nil
}

var _ app.BaselineScoring = (*Store)(nil)
