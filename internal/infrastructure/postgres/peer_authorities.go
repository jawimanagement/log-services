package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	configapp "github.com/jawimanagement/log-services/internal/application/peerconfig"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
)

// AuthorityRegistry owns a small writable scoring pool used only for the provisioning registry.
// It never edits business rows, per-record ownership or grants.
type AuthorityRegistry struct {
	pool   *pgxpool.Pool
	schema string
}

const registryEntryLimit = 500
const registryEventLimit = 200

// OpenAuthorityRegistry creates a lazy two-connection scoring pool; connection failures surface per request.
func OpenAuthorityRegistry(ctx context.Context, settings config.Database) (*AuthorityRegistry, error) {
	cfg, err := connectionConfig(settings)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("invalid source database settings")
	}
	return &AuthorityRegistry{pool: pool, schema: settings.Schema}, nil
}

// Close releases the registry connections during shutdown.
func (r *AuthorityRegistry) Close() { r.pool.Close() }

// registryInstalled reports whether scoring metadata version 5 created the registry in this schema.
func (r *AuthorityRegistry) registryInstalled(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (bool, error) {
	var installed bool
	err := q.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{r.schema, "log_service_peer_authorities"}.Sanitize()).Scan(&installed)
	return installed, err
}

// ReadAuthorities returns bounded registry rows, local events with their planning owner and the fingerprint.
func (r *AuthorityRegistry) ReadAuthorities(ctx context.Context) (configapp.AuthorityRegistryView, error) {
	view := configapp.AuthorityRegistryView{CatalogScopeID: domain.CatalogScopeID, Entries: []configapp.AuthorityView{}, Events: []configapp.AuthorityEvent{}}
	installed, err := r.registryInstalled(ctx, r.pool)
	if err != nil || !installed {
		return view, err
	}
	view.Installed = true
	rows, err := r.pool.Query(ctx, `SELECT scope_id,ownership_scope,arena,owner_node_id,authority_epoch,origin,assigned_at FROM log_service_peer_authorities
 ORDER BY scope_id<>$1,origin,scope_id,ownership_scope,arena LIMIT $2`, domain.CatalogScopeID, registryEntryLimit+1)
	if err != nil {
		return view, err
	}
	for rows.Next() {
		var entry configapp.AuthorityView
		if err := rows.Scan(&entry.ScopeID, &entry.Scope, &entry.Arena, &entry.OwnerNodeID, &entry.Epoch, &entry.Origin, &entry.AssignedAt); err != nil {
			rows.Close()
			return view, err
		}
		view.Entries = append(view.Entries, entry)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return view, err
	}
	if len(view.Entries) > registryEntryLimit {
		view.Entries, view.Truncated = view.Entries[:registryEntryLimit], true
	}
	if view.Fingerprint, err = r.AuthorityFingerprint(ctx); err != nil {
		return view, err
	}
	var events bool
	if err := r.pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{r.schema, "events"}.Sanitize()).Scan(&events); err != nil || !events {
		return view, err
	}
	rows, err = r.pool.Query(ctx, `SELECT e.id::text,e.name::text,(to_jsonb(e)->>'arena')::integer,a.owner_node_id FROM events e
 LEFT JOIN log_service_peer_authorities a ON a.scope_id=e.id::text AND a.ownership_scope='planning' AND a.arena=0
 ORDER BY e.name,e.id LIMIT $1`, registryEventLimit+1)
	if err != nil {
		return view, err
	}
	defer rows.Close()
	for rows.Next() {
		var event configapp.AuthorityEvent
		if err := rows.Scan(&event.ID, &event.Name, &event.Arenas, &event.PlanningOwnerNodeID); err != nil {
			return view, err
		}
		view.Events = append(view.Events, event)
	}
	if len(view.Events) > registryEventLimit {
		view.Events, view.Truncated = view.Events[:registryEventLimit], true
	}
	return view, rows.Err()
}

// AuthorityFingerprint hashes every configured row; an absent registry reports an empty fingerprint.
func (r *AuthorityRegistry) AuthorityFingerprint(ctx context.Context) (string, error) {
	installed, err := r.registryInstalled(ctx, r.pool)
	if err != nil || !installed {
		return "", err
	}
	rows, err := r.pool.Query(ctx, "SELECT scope_id,ownership_scope,arena,owner_node_id,authority_epoch,origin FROM log_service_peer_authorities WHERE origin='configured'")
	if err != nil {
		return "", err
	}
	defer rows.Close()
	entries := []domain.Authority{}
	for rows.Next() {
		var entry domain.Authority
		if err := rows.Scan(&entry.ScopeID, &entry.Scope, &entry.Arena, &entry.OwnerNodeID, &entry.Epoch, &entry.Origin); err != nil {
			return "", err
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return domain.AuthorityFingerprint(entries), nil
}

// AssignPlanningAuthority inserts a first owner at epoch 1 under the scoring write lock. An existing
// assignment or conflicting record ownership is rejected; changing owners needs a fenced transfer.
func (r *AuthorityRegistry) AssignPlanningAuthority(ctx context.Context, entry domain.Authority, actor string) error {
	if entry.Validate() != nil || entry.Scope != domain.Planning || entry.Epoch != 1 || entry.Origin != domain.ConfiguredAuthority {
		return &configapp.Error{Status: 400, Code: "VALIDATION_FAILED", Message: "Only a first planning owner can be assigned here"}
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='5s'"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(684261935)"); err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "55P03" {
			return &configapp.Error{Status: 503, Code: "SCORING_WRITE_BUSY", Message: "Scoring writes are busy; try again shortly"}
		}
		return err
	}
	installed, err := r.registryInstalled(ctx, tx)
	if err != nil {
		return err
	}
	if !installed {
		return &configapp.Error{Status: 503, Code: "AUTHORITY_REGISTRY_UNAVAILABLE", Message: "The authority registry requires scoring metadata version 5"}
	}
	if entry.ScopeID != domain.CatalogScopeID {
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{r.schema, "events"}.Sanitize()).Scan(&exists); err != nil {
			return err
		}
		if exists {
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM events WHERE id=$1)", entry.ScopeID).Scan(&exists); err != nil {
				return err
			}
		}
		if !exists {
			return &configapp.Error{Status: 404, Code: "EVENT_NOT_FOUND", Message: "The selected event does not exist on this installation"}
		}
	}
	var conflict bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_ownership WHERE event_id=$1 AND ownership_scope='planning' AND (owner_node_id<>$2 OR authority_epoch<>1))", entry.ScopeID, entry.OwnerNodeID).Scan(&conflict); err != nil {
		return err
	}
	if conflict {
		return &configapp.Error{Status: 409, Code: "OWNERSHIP_CONFLICT", Message: "Existing records in this scope have another planning owner; use a fenced transfer"}
	}
	result, err := tx.Exec(ctx, `INSERT INTO log_service_peer_authorities(scope_id,ownership_scope,arena,owner_node_id,authority_epoch,origin,assigned_by)
 VALUES($1,'planning',0,$2,1,'configured',$3) ON CONFLICT DO NOTHING`, entry.ScopeID, entry.OwnerNodeID, actor)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return &configapp.Error{Status: 409, Code: "AUTHORITY_ALREADY_ASSIGNED", Message: "This scope already has a planning owner; changing it needs a fenced transfer"}
	}
	closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return tx.Commit(closing)
}

var _ configapp.Authorities = (*AuthorityRegistry)(nil)

// adoptionBatch bounds each adoption transaction so scoring writes wait at most one short batch.
const adoptionBatch = 2000

// adoptionLimit bounds one management request; a larger scope is finished by repeating the action.
const adoptionLimit = 200000

// registryQuerier is satisfied by the pool and by a locked transaction.
type registryQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// PeerMode reads guard state and unbound counts per business table present in this schema.
func (r *AuthorityRegistry) PeerMode(ctx context.Context) (configapp.PeerModeView, error) {
	return r.peerMode(ctx, r.pool)
}

// peerMode reads through the supplied querier so enabling can count inside its locked transaction.
func (r *AuthorityRegistry) peerMode(ctx context.Context, q registryQuerier) (configapp.PeerModeView, error) {
	view := configapp.PeerModeView{Unbound: []configapp.UnboundRecords{}}
	installed, err := r.registryInstalled(ctx, q)
	if err != nil || !installed {
		return view, err
	}
	view.Installed = true
	err = q.QueryRow(ctx, "SELECT node_id,enabled,enabled_at FROM log_service_peer_local_control WHERE singleton").Scan(&view.NodeID, &view.Enabled, &view.EnabledAt)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return view, err
	}
	rows, err := q.Query(ctx, `SELECT DISTINCT p.entity_kind FROM log_service_peer_field_policy p JOIN pg_class c ON c.relname=p.entity_kind
 JOIN pg_namespace n ON n.oid=c.relnamespace AND n.nspname=$1 ORDER BY 1`, r.schema)
	if err != nil {
		return view, err
	}
	kinds := []string{}
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			rows.Close()
			return view, err
		}
		kinds = append(kinds, kind)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return view, err
	}
	for _, kind := range kinds {
		var count int64
		table := pgx.Identifier{r.schema, kind}.Sanitize()
		if err := q.QueryRow(ctx, "SELECT count(*) FROM "+table+" t WHERE NOT EXISTS(SELECT 1 FROM log_service_peer_bindings b WHERE b.entity_kind=$1 AND b.entity_id=t.id::text)", kind).Scan(&count); err != nil {
			return view, err
		}
		if count > 0 {
			view.Unbound = append(view.Unbound, configapp.UnboundRecords{Kind: kind, Count: count})
			view.UnboundTotal += count
		}
	}
	return view, nil
}

// AdoptScope binds existing rows in bounded transactions under the scoring write lock.
func (r *AuthorityRegistry) AdoptScope(ctx context.Context, scope, localNode string) (int64, error) {
	var total int64
	for total < adoptionLimit {
		bound, err := r.adoptBatch(ctx, scope, localNode)
		if err != nil {
			return total, err
		}
		total += bound
		if bound < adoptionBatch {
			return total, nil
		}
	}
	return total, nil
}

// adoptBatch binds one batch atomically; a failure leaves earlier committed batches valid and resumable.
func (r *AuthorityRegistry) adoptBatch(ctx context.Context, scope, localNode string) (int64, error) {
	tx, err := r.beginLocked(ctx)
	if err != nil {
		return 0, err
	}
	defer rollback(tx)
	var owner bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_authorities WHERE scope_id=$1 AND ownership_scope='planning' AND arena=0)", scope).Scan(&owner); err != nil {
		return 0, err
	}
	if !owner {
		return 0, &configapp.Error{Status: 409, Code: "AUTHORITY_REQUIRED", Message: "Assign this scope's planning owner before adopting its records"}
	}
	var bound int64
	if err := tx.QueryRow(ctx, "SELECT log_service_peer_adopt_scope($1,$2,$3)", scope, localNode, adoptionBatch).Scan(&bound); err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23503" {
			return 0, &configapp.Error{Status: 409, Code: "PARENT_NOT_ADOPTED", Message: "Some records depend on unbound parents; adopt the shared catalog and the event first"}
		}
		if errors.As(err, &pg) && (pg.Code == "42501" || pg.Code == "42704") {
			return 0, &configapp.Error{Status: 409, Code: "ADOPTION_REJECTED", Message: "Some records cannot be adopted with the current registry; check event and catalog owners"}
		}
		return 0, err
	}
	closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return bound, tx.Commit(closing)
}

// EnablePeerMode sets the source guard after verifying registry, identity and complete record coverage.
func (r *AuthorityRegistry) EnablePeerMode(ctx context.Context, localNode, actor string) error {
	tx, err := r.beginLocked(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var current *string
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT node_id,enabled FROM log_service_peer_local_control WHERE singleton FOR UPDATE").Scan(&current, &enabled); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if current != nil && *current != localNode {
		return &configapp.Error{Status: 409, Code: "NODE_IDENTITY_CHANGED", Message: "This scoring database belongs to another node identity; reviewed recovery is required"}
	}
	if enabled {
		return &configapp.Error{Status: 409, Code: "PEER_MODE_ENABLED", Message: "Peer mode is already enabled"}
	}
	var catalog bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_authorities WHERE scope_id=$1 AND ownership_scope='planning')", domain.CatalogScopeID).Scan(&catalog); err != nil {
		return err
	}
	if !catalog {
		return &configapp.Error{Status: 409, Code: "AUTHORITY_REQUIRED", Message: "Assign the shared catalog owner before enabling peer mode"}
	}
	view, err := r.peerMode(ctx, tx)
	if err != nil {
		return err
	}
	if view.UnboundTotal > 0 {
		return &configapp.Error{Status: 409, Code: "RECORDS_NOT_ADOPTED", Message: "Adopt every existing record before enabling peer mode"}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_local_control(singleton,node_id,enabled,enabled_by,enabled_at) VALUES(true,$1,true,$2,clock_timestamp())
 ON CONFLICT(singleton) DO UPDATE SET enabled=true,enabled_by=excluded.enabled_by,enabled_at=excluded.enabled_at`, localNode, actor); err != nil {
		return err
	}
	closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return tx.Commit(closing)
}

// beginLocked opens a transaction holding the scoring write lock with a bounded wait.
func (r *AuthorityRegistry) beginLocked(ctx context.Context) (pgx.Tx, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='5s'"); err != nil {
		rollback(tx)
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(684261935)"); err != nil {
		rollback(tx)
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "55P03" {
			return nil, &configapp.Error{Status: 503, Code: "SCORING_WRITE_BUSY", Message: "Scoring writes are busy; try again shortly"}
		}
		return nil, err
	}
	installed, err := r.registryInstalled(ctx, tx)
	if err == nil && !installed {
		err = &configapp.Error{Status: 503, Code: "AUTHORITY_REGISTRY_UNAVAILABLE", Message: "The authority registry requires scoring metadata version 5"}
	}
	if err != nil {
		rollback(tx)
		return nil, err
	}
	return tx, nil
}

var _ configapp.PeerModeStore = (*AuthorityRegistry)(nil)

// TransferExecution moves one arena's execution ownership to a new owner at epoch+1. On the current owner the
// fence is its own stream position; elsewhere the old owner's stream must already be applied up to the fence.
func (r *AuthorityRegistry) TransferExecution(ctx context.Context, input configapp.ExecutionTransfer, localNode, actor string) (configapp.TransferResult, error) {
	result := configapp.TransferResult{EventID: input.EventID, Arena: input.Arena, OwnerNodeID: input.OwnerNodeID}
	tx, err := r.beginLocked(ctx)
	if err != nil {
		return result, err
	}
	defer rollback(tx)
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled AND node_id=$1)", localNode).Scan(&enabled); err != nil {
		return result, err
	}
	if !enabled {
		return result, &configapp.Error{Status: 409, Code: "PEER_MODE_REQUIRED", Message: "Enable peer mode before transferring arena execution"}
	}
	var owner string
	var epoch uint64
	err = tx.QueryRow(ctx, `SELECT owner_node_id,authority_epoch FROM log_service_peer_authorities WHERE scope_id=$1 AND ((ownership_scope='execution' AND arena=$2) OR (ownership_scope='planning' AND arena=0))
 ORDER BY ownership_scope='execution' DESC LIMIT 1 FOR UPDATE`, input.EventID, input.Arena).Scan(&owner, &epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, &configapp.Error{Status: 409, Code: "AUTHORITY_REQUIRED", Message: "Assign the event's planning owner first"}
	}
	if err != nil {
		return result, err
	}
	result.PreviousOwner = owner
	if epoch != input.ExpectedEpoch {
		return result, &configapp.Error{Status: 409, Code: "EPOCH_CHANGED", Message: "The arena's authority epoch differs; reload and check whether this transfer was already applied"}
	}
	if owner == input.OwnerNodeID {
		return result, &configapp.Error{Status: 409, Code: "SAME_OWNER", Message: "This node already owns the arena's execution"}
	}
	if owner == localNode {
		if input.FenceSequence != nil {
			return result, &configapp.Error{Status: 400, Code: "VALIDATION_FAILED", Message: "The current owner records its own fence; leave the fence empty here"}
		}
		var pending bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_local_groups WHERE origin_node_id=$1 AND event_id=$2 AND NOT captured)", localNode, input.EventID).Scan(&pending); err != nil {
			return result, err
		}
		if pending {
			return result, &configapp.Error{Status: 409, Code: "CAPTURE_PENDING", Message: "Local changes for this event are still being captured; try again shortly"}
		}
		if err := tx.QueryRow(ctx, "SELECT coalesce((SELECT local_sequence FROM log_service_peer_streams WHERE origin_node_id=$1 AND event_id=$2),0)", localNode, input.EventID).Scan(&result.FenceSequence); err != nil {
			return result, err
		}
	} else {
		if input.FenceSequence == nil {
			return result, &configapp.Error{Status: 400, Code: "FENCE_REQUIRED", Message: "Transfer on the current owner first and enter the fence sequence it reports"}
		}
		var applied uint64
		if err := tx.QueryRow(ctx, "SELECT coalesce((SELECT applied_sequence FROM log_service_peer_streams WHERE origin_node_id=$1 AND event_id=$2),0)", owner, input.EventID).Scan(&applied); err != nil {
			return result, err
		}
		if applied < *input.FenceSequence {
			return result, &configapp.Error{Status: 409, Code: "FENCE_NOT_REACHED", Message: "This installation has not applied the previous owner's changes up to the fence yet"}
		}
		result.FenceSequence = *input.FenceSequence
	}
	result.Epoch = epoch + 1
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_authorities(scope_id,ownership_scope,arena,owner_node_id,authority_epoch,origin,assigned_by,assigned_at)
 VALUES($1,'execution',$2,$3,$4,'configured',$5,clock_timestamp())
 ON CONFLICT(scope_id,ownership_scope,arena) DO UPDATE SET owner_node_id=excluded.owner_node_id,authority_epoch=excluded.authority_epoch,origin='configured',assigned_by=excluded.assigned_by,assigned_at=excluded.assigned_at`,
		input.EventID, input.Arena, input.OwnerNodeID, result.Epoch, actor); err != nil {
		return result, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM log_service_peer_local_grants g USING log_service_peer_ownership o
 WHERE o.event_id=$1 AND o.ownership_scope='execution' AND o.arena=$2 AND g.entity_kind=o.entity_kind AND g.entity_id=o.entity_id AND g.ownership_scope='execution'`, input.EventID, input.Arena); err != nil {
		return result, err
	}
	tag, err := tx.Exec(ctx, "UPDATE log_service_peer_ownership SET owner_node_id=$3,authority_epoch=$4 WHERE event_id=$1 AND ownership_scope='execution' AND arena=$2", input.EventID, input.Arena, input.OwnerNodeID, result.Epoch)
	if err != nil {
		return result, err
	}
	result.Moved = tag.RowsAffected()
	if input.OwnerNodeID == localNode {
		if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_local_grants(entity_kind,entity_id,ownership_scope,owner_node_id,authority_epoch)
 SELECT entity_kind,entity_id,'execution',$3,$4 FROM log_service_peer_ownership WHERE event_id=$1 AND ownership_scope='execution' AND arena=$2`, input.EventID, input.Arena, localNode, result.Epoch); err != nil {
			return result, err
		}
	}
	closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return result, tx.Commit(closing)
}

var _ configapp.TransferStore = (*AuthorityRegistry)(nil)
