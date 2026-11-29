package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// localFact retains FK values privately for dependency ordering; they never become peer patch fields.
type localFact struct {
	Change    domain.Change
	Reference map[string]json.RawMessage
}

// NextLocal seals an already committed source transaction once; absent optional metadata is inert.
func (s *Store) NextLocal(ctx context.Context) (domain.Group, error) {
	var group domain.Group
	var exists bool
	if err := s.pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{s.schema, "log_service_peer_local_groups"}.Sanitize()).Scan(&exists); err != nil || !exists {
		return group, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return group, err
	}
	defer rollback(tx)
	var content []byte
	var digest *string
	err = tx.QueryRow(ctx, `SELECT group_id,origin_node_id,event_id,origin_sequence,source_transaction,sealed_content,digest FROM log_service_peer_local_groups WHERE NOT captured ORDER BY origin_sequence,group_id LIMIT 1 FOR UPDATE`).Scan(&group.ID, &group.OriginNodeID, &group.EventID, &group.Sequence, &group.OriginTransactionID, &content, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Group{}, nil
	}
	if err != nil {
		return group, err
	}
	if digest != nil {
		if err := json.Unmarshal(content, &group); err != nil {
			return group, err
		}
		group.Digest = *digest
		return group, group.Validate()
	}
	group.ProtocolVersion, group.PayloadVersion = domain.ProtocolVersion, 1
	rows, err := tx.Query(ctx, `SELECT change_id,entity_kind,entity_id,ownership_scope,arena,authority_epoch,expected_version,result_version,operation,fields,reference_row FROM log_service_peer_local_facts WHERE source_transaction=$1 ORDER BY fact_order`, group.OriginTransactionID)
	if err != nil {
		return group, err
	}
	facts := []localFact{}
	for rows.Next() {
		var fact localFact
		var fields, reference []byte
		c := &fact.Change
		c.Version.OwnerNodeID = group.OriginNodeID
		if err := rows.Scan(&c.ID, &c.Entity.Kind, &c.Entity.ID, &c.Scope, &c.Arena, &c.Version.Epoch, &c.Version.Expected, &c.Version.Result, &c.Operation, &fields, &reference); err != nil {
			rows.Close()
			return group, err
		}
		if err := json.Unmarshal(fields, &c.Fields); err != nil {
			rows.Close()
			return group, err
		}
		if err := json.Unmarshal(reference, &fact.Reference); err != nil {
			rows.Close()
			return group, err
		}
		for field := range c.Fields {
			scope, ok := domain.FieldScope(c.Entity.Kind, field, c.Scope)
			if !ok || scope != c.Scope {
				rows.Close()
				return group, errors.New("captured field violates peer ownership policy")
			}
		}
		facts = append(facts, fact)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return group, err
	}
	group.Changes, err = s.orderLocalFacts(ctx, tx, facts)
	if err != nil {
		return group, err
	}
	group.Digest, err = group.ContentDigest()
	if err != nil {
		return group, err
	}
	content, err = group.CanonicalBytes()
	if err != nil {
		return group, err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_local_groups SET sealed_content=$1,digest=$2 WHERE source_transaction=$3", content, group.Digest, group.OriginTransactionID); err != nil {
		return group, err
	}
	if err := tx.Commit(ctx); err != nil {
		return group, err
	}
	return group, nil
}

// orderLocalFacts discovers simple FK edges and sorts whole changes without splitting a transaction.
// Mandatory or nullable cycles remain visible failures until explicit apply handlers are introduced.
func (s *Store) orderLocalFacts(ctx context.Context, tx pgx.Tx, facts []localFact) ([]domain.Change, error) {
	rows, err := tx.Query(ctx, `SELECT c.relname,a.attname,p.relname FROM pg_constraint f JOIN pg_class c ON c.oid=f.conrelid JOIN pg_class p ON p.oid=f.confrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_namespace pn ON pn.oid=p.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=f.conkey[1] WHERE f.contype='f' AND cardinality(f.conkey)=1 AND cardinality(f.confkey)=1 AND n.nspname=$1 AND pn.nspname=$1`, s.schema)
	if err != nil {
		return nil, err
	}
	type edge struct{ child, column, parent string }
	edges := []edge{}
	for rows.Next() {
		var e edge
		if err := rows.Scan(&e.child, &e.column, &e.parent); err != nil {
			rows.Close()
			return nil, err
		}
		edges = append(edges, e)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	deps := make([]map[int]bool, len(facts))
	for i := range deps {
		deps[i] = map[int]bool{}
	}
	for i, fact := range facts {
		for _, e := range edges {
			if e.child != fact.Change.Entity.Kind {
				continue
			}
			var parentID string
			if json.Unmarshal(fact.Reference[e.column], &parentID) != nil {
				continue
			}
			for j, parent := range facts {
				if i == j || parent.Change.Entity.Kind != e.parent || parent.Change.Entity.ID != parentID {
					continue
				}
				if fact.Change.Operation == domain.Delete && parent.Change.Operation == domain.Delete {
					deps[j][i] = true
				} else if fact.Change.Operation != domain.Delete && parent.Change.Operation != domain.Delete {
					deps[i][j] = true
				}
			}
		}
	}
	result := []domain.Change{}
	done := map[int]bool{}
	for len(result) < len(facts) {
		progress := false
		for i, fact := range facts {
			if done[i] {
				continue
			}
			ready := true
			for j := range deps[i] {
				if !done[j] {
					ready = false
				}
			}
			if !ready {
				continue
			}
			c := fact.Change
			// Iterate fact order for stable dependency lists instead of Go map order.
			for j := range facts {
				if deps[i][j] {
					c.Dependencies = append(c.Dependencies, facts[j].Change.ID)
				}
			}
			result = append(result, c)
			done[i] = true
			progress = true
		}
		if !progress {
			return nil, errors.New("peer transaction needs an explicit cyclic dependency handler")
		}
	}
	return result, nil
}

// MarkLocalCaptured acknowledges only a matching sealed group after durable service acceptance.
func (s *Store) MarkLocalCaptured(ctx context.Context, group domain.Group) error {
	result, err := s.pool.Exec(ctx, `UPDATE log_service_peer_local_groups SET captured=true WHERE source_transaction=$1 AND origin_node_id=$2 AND group_id=$3 AND digest=$4`, group.OriginTransactionID, group.OriginNodeID, group.ID, group.Digest)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return errors.New("local capture acknowledgment does not match sealed group")
	}
	return nil
}
