package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// snapshotPageWriter durably stages bounded immutable pages while a source MVCC snapshot remains open.
type snapshotPageWriter struct {
	manifest *domain.SnapshotManifest
	page     domain.SnapshotPage
	write    func(domain.SnapshotPage) error
}

// append validates byte/count bounds without exposing a partial manifest to clients.
func (w *snapshotPageWriter) append(item domain.SnapshotItem) error {
	w.page.Items = append(w.page.Items, item)
	raw, _ := json.Marshal(w.page)
	if len(raw) > domain.MaxSnapshotPageBytes-256 || len(w.page.Items) > 256 {
		w.page.Items = w.page.Items[:len(w.page.Items)-1]
		if len(w.page.Items) == 0 {
			return errors.New("snapshot item exceeds page bound")
		}
		if err := w.flush(); err != nil {
			return err
		}
		w.page.Items = append(w.page.Items, item)
		raw, _ = json.Marshal(w.page)
		if len(raw) > domain.MaxSnapshotPageBytes-256 {
			return errors.New("snapshot item exceeds page bound")
		}
	}
	w.manifest.ItemCount++
	if w.manifest.ItemCount > domain.MaxSnapshotItems {
		return errors.New("snapshot item limit exceeded")
	}
	return nil
}

// flush commits one page through the caller and advances only the unpublished manifest's digest chain.
func (w *snapshotPageWriter) flush() error {
	if w.page.Items == nil {
		w.page.Items = []domain.SnapshotItem{}
	}
	w.page.Digest, _ = w.page.ContentDigest()
	raw, _ := json.Marshal(w.page)
	if len(w.manifest.PageDigests) >= domain.MaxSnapshotPages || w.manifest.ByteCount+len(raw) > domain.MaxSnapshotBytes {
		return errors.New("snapshot transfer bound exceeded")
	}
	if err := w.write(w.page); err != nil {
		return err
	}
	w.manifest.PageDigests = append(w.manifest.PageDigests, w.page.Digest)
	w.manifest.ByteCount += len(raw)
	w.page = domain.SnapshotPage{SnapshotID: w.manifest.ID, Index: len(w.manifest.PageDigests), PreviousDigest: w.page.Digest, Items: []domain.SnapshotItem{}}
	return nil
}

// ExportSnapshot establishes the scoring/feed cut before releasing writers, then copies an MVCC view in bounded pages.
// The service publication lock is never held while the bulk rows are copied.
func (source *Store) ExportSnapshot(ctx context.Context, service *Store, job snapshotBuild, write func(domain.SnapshotPage) error) (domain.SnapshotManifest, error) {
	manifest := domain.SnapshotManifest{ID: job.ID, SourceNodeID: job.SourceNodeID, TargetNodeID: job.PeerNodeID, Scopes: job.Scopes, PageDigests: []string{}}
	if err := source.PeerApplicationReady(ctx, job.SourceNodeID); err != nil {
		return manifest, err
	}
	conn, err := source.pool.Acquire(ctx)
	if err != nil {
		return manifest, err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(684261935)"); err != nil {
		return manifest, err
	}
	locked := true
	defer func() {
		if locked {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = conn.Exec(cleanup, "SELECT pg_advisory_unlock(684261935)")
		}
	}()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return manifest, err
	}
	defer rollback(tx)
	// Force the MVCC snapshot only after the session write lock was acquired outside this transaction.
	if _, err := tx.Exec(ctx, "SELECT txid_current_snapshot()"); err != nil {
		return manifest, err
	}
	manifest.Cursor, err = service.snapshotCut(ctx, job)
	if err != nil {
		return manifest, err
	}
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_unlock(684261935)"); err != nil {
		return manifest, err
	}
	locked = false
	events := []string{}
	for _, scope := range job.Scopes {
		events = append(events, scope.EventID)
	}
	var unsealed bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_local_groups WHERE event_id=ANY($1) AND digest IS NULL)", events).Scan(&unsealed); err != nil {
		return manifest, err
	}
	if unsealed {
		return manifest, &app.ApplyFailure{State: domain.Waiting, Code: "SNAPSHOT_WAITING_LOCAL_CAPTURE"}
	}
	rows, err := tx.Query(ctx, "SELECT DISTINCT entity_kind FROM log_service_peer_bindings WHERE event_id=ANY($1) ORDER BY entity_kind", events)
	if err != nil {
		return manifest, err
	}
	manifest.Entities = []string{}
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			rows.Close()
			return manifest, err
		}
		if !domain.SnapshotEntityAllowed(kind) {
			rows.Close()
			return manifest, errors.New("protected or unsupported snapshot entity")
		}
		manifest.Entities = append(manifest.Entities, kind)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return manifest, err
	}
	manifest.SchemaDigest, err = baselineSchemaDigest(ctx, conn.Conn(), source.schema, manifest.Entities)
	if err != nil {
		return manifest, err
	}
	relations, err := baselineRelations(ctx, tx, source.schema, manifest.Entities)
	if err != nil {
		return manifest, err
	}
	for _, relation := range relations {
		if relation.parent == "users" || relation.parent == "roles" {
			continue
		}
		var missing bool
		query := `SELECT EXISTS(SELECT 1 FROM ` + pgx.Identifier{source.schema, relation.child}.Sanitize() + ` c JOIN log_service_peer_bindings b ON b.entity_kind=$2 AND b.entity_id=c.id::text
 WHERE b.event_id=ANY($1) AND c.` + pgx.Identifier{relation.column}.Sanitize() + ` IS NOT NULL AND NOT EXISTS(
 SELECT 1 FROM log_service_peer_bindings parent WHERE parent.entity_kind=$3 AND parent.entity_id=c.` + pgx.Identifier{relation.column}.Sanitize() + `::text AND parent.event_id=ANY($1)))`
		if err := tx.QueryRow(ctx, query, events, relation.child, relation.parent).Scan(&missing); err != nil {
			return manifest, err
		}
		if missing {
			return manifest, errors.New("snapshot prerequisite has no authorized ownership binding")
		}
	}
	writer := snapshotPageWriter{manifest: &manifest, page: domain.SnapshotPage{SnapshotID: job.ID, Items: []domain.SnapshotItem{}}, write: write}
	origins := map[string]bool{}
	for _, kind := range manifest.Entities {
		query := `SELECT b.entity_id,b.event_id,b.arena,to_jsonb(t),coalesce((SELECT jsonb_agg(jsonb_build_object(
 'scope',o.ownership_scope,'node_id',o.owner_node_id,'epoch',o.authority_epoch,'version',o.record_version,'deleted',o.deleted) ORDER BY o.ownership_scope)
 FROM log_service_peer_ownership o WHERE o.event_id=b.event_id AND o.entity_kind=b.entity_kind AND o.entity_id=b.entity_id),'[]')
 FROM log_service_peer_bindings b LEFT JOIN ` + pgx.Identifier{source.schema, kind}.Sanitize() + ` t ON t.id::text=b.entity_id
 WHERE b.entity_kind=$1 AND b.event_id=ANY($2) ORDER BY b.event_id,b.entity_id`
		rows, err := tx.Query(ctx, query, kind, events)
		if err != nil {
			return manifest, err
		}
		for rows.Next() {
			item := domain.SnapshotItem{Kind: "row", Entity: domain.Entity{Kind: kind}}
			var row, owners []byte
			if err := rows.Scan(&item.Entity.ID, &item.EventID, &item.Arena, &row, &owners); err != nil {
				rows.Close()
				return manifest, err
			}
			if len(row) > 0 {
				if err := json.Unmarshal(row, &item.Row); err != nil {
					rows.Close()
					return manifest, err
				}
			}
			if err := json.Unmarshal(owners, &item.Owners); err != nil {
				rows.Close()
				return manifest, err
			}
			for _, owner := range item.Owners {
				origins[owner.NodeID] = true
			}
			if err := writer.append(item); err != nil {
				rows.Close()
				return manifest, err
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return manifest, err
		}
	}
	rows, err = tx.Query(ctx, `SELECT origin_node_id,event_id,greatest(applied_sequence,CASE WHEN origin_node_id=$2 THEN local_sequence ELSE 0 END)
 FROM log_service_peer_streams WHERE event_id=ANY($1) ORDER BY event_id,origin_node_id`, events, job.SourceNodeID)
	if err != nil {
		return manifest, err
	}
	for rows.Next() {
		item := domain.SnapshotItem{Kind: "stream"}
		if err := rows.Scan(&item.OriginNodeID, &item.EventID, &item.Sequence); err != nil {
			rows.Close()
			return manifest, err
		}
		origins[item.OriginNodeID] = true
		if err := writer.append(item); err != nil {
			rows.Close()
			return manifest, err
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return manifest, err
	}
	rows, err = tx.Query(ctx, `SELECT origin_node_id,event_id,origin_sequence,group_id,digest FROM log_service_peer_apply_receipts WHERE event_id=ANY($1)
 UNION SELECT origin_node_id,event_id,origin_sequence,group_id,digest FROM log_service_peer_local_groups WHERE event_id=ANY($1) AND digest IS NOT NULL
 ORDER BY 2,1,3`, events)
	if err != nil {
		return manifest, err
	}
	for rows.Next() {
		item := domain.SnapshotItem{Kind: "receipt"}
		if err := rows.Scan(&item.OriginNodeID, &item.EventID, &item.Sequence, &item.GroupID, &item.Digest); err != nil {
			rows.Close()
			return manifest, err
		}
		origins[item.OriginNodeID] = true
		if err := writer.append(item); err != nil {
			rows.Close()
			return manifest, err
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return manifest, err
	}
	if err := writer.flush(); err != nil {
		return manifest, err
	}
	manifest.Origins = []string{}
	for origin := range origins {
		manifest.Origins = append(manifest.Origins, origin)
	}
	sort.Strings(manifest.Origins)
	manifest.Digest, _ = manifest.ContentDigest()
	if err := manifest.Validate(); err != nil {
		return manifest, err
	}
	return manifest, tx.Commit(ctx)
}
