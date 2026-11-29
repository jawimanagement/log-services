package postgres

import (
	"context"
	"time"

	"github.com/jawimanagement/log-services/internal/application/management"
	"github.com/jawimanagement/log-services/internal/domain/service"
)

// Snapshot reads the singleton control, sanitized destinations and aggregate delivery counts.
func (s *Store) Snapshot(ctx context.Context) (management.Snapshot, error) {
	result := management.Snapshot{Databases: []management.Database{}, Deliveries: map[string]int64{}}
	control, err := s.Control(ctx)
	if err != nil {
		return result, err
	}
	result.Control = control
	rows, err := s.pool.Query(ctx, `SELECT d.id,d.name,d.enabled,r.database_name,
 (SELECT count(*) FROM log_service_database_tables t WHERE t.revision_id=r.id),
 r.max_attempts,coalesce(b.status,'required'),coalesce(b.last_error_message,'')
 FROM log_service_external_databases d JOIN log_service_database_revisions r ON r.id=d.current_revision_id AND r.database_id=d.id
 LEFT JOIN log_service_database_bootstraps b ON b.database_id=d.id ORDER BY d.created_at,d.id LIMIT 1000`)
	if err != nil {
		return result, databaseError("read database integrations", err)
	}
	for rows.Next() {
		var database management.Database
		if err := rows.Scan(&database.ID, &database.Name, &database.Enabled, &database.DatabaseName, &database.TableCount, &database.MaxAttempts, &database.BootstrapStatus, &database.BootstrapError); err != nil {
			rows.Close()
			return result, databaseError("read database integration", err)
		}
		result.Databases = append(result.Databases, database)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return result, databaseError("read database integrations", err)
	}
	rows, err = s.pool.Query(ctx, `SELECT status,count(*) FROM log_service_deliveries GROUP BY status`)
	if err != nil {
		return result, databaseError("read delivery counts", err)
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var count int64
		if err := rows.Scan(&state, &count); err != nil {
			return result, databaseError("read delivery count", err)
		}
		result.Deliveries[state] = count
	}
	if err := rows.Err(); err != nil {
		return result, databaseError("read delivery counts", err)
	}
	rows.Close()
	if err := s.peerForwardProgress(ctx, &result); err != nil {
		return result, databaseError("read peer forwarding progress", err)
	}
	if err := s.cloudProgress(ctx, &result); err != nil {
		return result, databaseError("read cloud feed progress", err)
	}
	if err := s.snapshotProgress(ctx, &result); err != nil {
		return result, databaseError("read snapshot progress", err)
	}
	return result, nil
}

// SetControl persists the desired state and records which verified administrator changed it.
func (s *Store) SetControl(ctx context.Context, enabled bool, actor string) error {
	_, err := s.pool.Exec(ctx, `UPDATE log_service_control SET enabled=$1,updated_at=now(),updated_by=$2 WHERE singleton=true`, enabled, actor)
	if err != nil {
		return databaseError("update service control", err)
	}
	return nil
}

// Heartbeat upserts only this process's liveness record.
func (s *Store) Heartbeat(ctx context.Context, h service.Heartbeat) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO log_service_worker_heartbeats(worker_id,state,version,started_at,last_heartbeat_at,last_error_code,last_error_message)
 VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(worker_id) DO UPDATE SET state=excluded.state,last_heartbeat_at=excluded.last_heartbeat_at,last_error_code=excluded.last_error_code,last_error_message=excluded.last_error_message`, h.WorkerID, h.State, h.Version, h.StartedAt, h.LastHeartbeatAt, h.LastErrorCode, h.LastErrorMessage)
	if err != nil {
		return databaseError("record service heartbeat", err)
	}
	return nil
}

// LastHeartbeat returns the last committed heartbeat instead of manufacturing a fresh timestamp.
func (s *Store) LastHeartbeat(ctx context.Context, id string) (time.Time, error) {
	var at time.Time
	err := s.pool.QueryRow(ctx, `SELECT last_heartbeat_at FROM log_service_worker_heartbeats WHERE worker_id=$1`, id).Scan(&at)
	if err != nil {
		return at, databaseError("read service heartbeat", err)
	}
	return at, nil
}

// Control reads only the singleton setting, keeping heartbeat queries independent of queue size.
func (s *Store) Control(ctx context.Context) (management.Control, error) {
	var control management.Control
	err := s.pool.QueryRow(ctx, `SELECT enabled,updated_at,updated_by FROM log_service_control WHERE singleton=true`).Scan(&control.Enabled, &control.UpdatedAt, &control.UpdatedBy)
	if err != nil {
		return control, databaseError("read service control", err)
	}
	return control, nil
}
