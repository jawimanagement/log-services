-- Review draft for every PostgreSQL destination.
-- Insert the receipt and apply the data change within the SAME destination transaction.
CREATE TABLE log_service_applied_logs (
    source_id char(26) NOT NULL,
    log_id char(26) NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, log_id)
);
