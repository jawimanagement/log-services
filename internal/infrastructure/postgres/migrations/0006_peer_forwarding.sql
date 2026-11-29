-- No sender is activated by this migration. Existing obligations retain their original destination.
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS endpoint_snapshot text;
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS credential_revision_id text;
UPDATE log_service_peer_forwarding f SET endpoint_snapshot=p.endpoint,
 credential_revision_id=r.credential_revision_id
 FROM log_service_peer_routes r JOIN log_service_peers p ON p.node_id=r.peer_node_id
 WHERE r.id=f.route_revision_id AND (f.endpoint_snapshot IS NULL OR f.credential_revision_id IS NULL);
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS claim_id text;
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz;
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS claim_count integer NOT NULL DEFAULT 0 CHECK(claim_count>=0);
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS connection_failures integer NOT NULL DEFAULT 0 CHECK(connection_failures>=0);
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS last_error_code text;
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS remote_state text;
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS remote_checked_at timestamptz;
ALTER TABLE log_service_peer_forwarding ADD COLUMN IF NOT EXISTS remote_check_at timestamptz;
DO $migration$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='log_service_peer_forwarding'::regclass AND conname='log_service_peer_forward_claim_check') THEN
  ALTER TABLE log_service_peer_forwarding ADD CONSTRAINT log_service_peer_forward_claim_check
   CHECK((claim_id IS NULL)=(lease_expires_at IS NULL));
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='log_service_peer_forwarding'::regclass AND conname='log_service_peer_forward_remote_state_check') THEN
  ALTER TABLE log_service_peer_forwarding ADD CONSTRAINT log_service_peer_forward_remote_state_check
   CHECK(remote_state IS NULL OR remote_state IN ('received','applying','waiting_predecessor','applied','conflict','needs_attention'));
 END IF;
END
$migration$;
ALTER TABLE log_service_peer_attempts DROP CONSTRAINT IF EXISTS log_service_peer_attempts_outcome_check;
ALTER TABLE log_service_peer_attempts ADD CONSTRAINT log_service_peer_attempts_outcome_check
 CHECK(outcome IN ('running','accepted','transient_error','permanent_error','interrupted','waiting','status_checked','revoked'));
ALTER TABLE log_service_peer_attempts ADD COLUMN IF NOT EXISTS is_status_check boolean NOT NULL DEFAULT false;
-- Preserve any pre-sender pilot history and recover a legacy sending state without inventing acceptance.
UPDATE log_service_peer_forwarding f SET claim_count=greatest(f.claim_count,
 coalesce((SELECT max(a.attempt_number) FROM log_service_peer_attempts a WHERE a.forwarding_id=f.id),0));
UPDATE log_service_peer_attempts a SET outcome='interrupted',finished_at=clock_timestamp(),error_code='DELIVERY_INTERRUPTED'
 FROM log_service_peer_forwarding f WHERE a.forwarding_id=f.id AND a.outcome='running' AND f.state='sending' AND f.claim_id IS NULL;
UPDATE log_service_peer_forwarding SET state='retry_waiting',next_attempt_at=clock_timestamp(),last_error_code='DELIVERY_INTERRUPTED'
 WHERE state='sending' AND claim_id IS NULL;
CREATE INDEX IF NOT EXISTS log_service_peer_forward_lease_idx
 ON log_service_peer_forwarding(lease_expires_at) WHERE claim_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS log_service_peer_forward_status_idx
 ON log_service_peer_forwarding(remote_check_at) WHERE state='delivered' AND remote_state NOT IN ('applied','conflict','needs_attention');
