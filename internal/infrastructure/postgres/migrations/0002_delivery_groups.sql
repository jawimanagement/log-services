ALTER TABLE log_service_log_receipts ADD COLUMN IF NOT EXISTS source_transaction text NOT NULL DEFAULT 'legacy';
ALTER TABLE log_service_log_receipts ADD COLUMN IF NOT EXISTS dependencies jsonb NOT NULL DEFAULT '[]';
CREATE INDEX IF NOT EXISTS log_service_receipt_transaction_idx ON log_service_log_receipts(source_id,source_transaction,sequence);
