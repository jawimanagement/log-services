package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// ReadAcknowledgment authenticates stored origin/scope before exposing only its application state and digest.
func (s *Store) ReadAcknowledgment(ctx context.Context, actor app.Principal, origin, id string) (domain.Acknowledgment, error) {
	var ack domain.Acknowledgment
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ack, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='3s'"); err != nil {
		return ack, err
	}
	var raw []byte
	var group domain.Group
	err = tx.QueryRow(ctx, "SELECT canonical_content,digest FROM log_service_peer_groups WHERE origin_node_id=$1 AND group_id=$2", origin, id).Scan(&raw, &group.Digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return ack, &app.Failure{Code: "NOT_FOUND"}
	}
	if err != nil {
		return ack, err
	}
	if err := json.Unmarshal(raw, &group); err != nil {
		return ack, err
	}
	if err := authorizeIncoming(ctx, tx, actor, group); err != nil {
		return ack, err
	}
	ack = domain.Acknowledgment{OriginNodeID: group.OriginNodeID, GroupID: group.ID, Digest: group.Digest}
	if err := tx.QueryRow(ctx, "SELECT state FROM log_service_peer_applications WHERE origin_node_id=$1 AND group_id=$2", origin, id).Scan(&ack.State); err != nil {
		return ack, err
	}
	if err := ack.ValidateFor(group); err != nil {
		return domain.Acknowledgment{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Acknowledgment{}, err
	}
	return ack, nil
}

var _ app.InboxStatus = (*Store)(nil)
