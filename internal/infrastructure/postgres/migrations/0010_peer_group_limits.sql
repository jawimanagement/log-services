-- Complete draws and schedule generation are single atomic groups of up to 4096 changes (4 MiB canonical bytes).
-- Splitting a business transaction across groups would break origin atomicity, so the stored bound rises instead.
DO $migration$
DECLARE item record;
BEGIN
 FOR item IN SELECT conname FROM pg_constraint WHERE conrelid='log_service_peer_groups'::regclass AND contype='c'
  AND pg_get_constraintdef(oid) LIKE '%canonical_content%' AND pg_get_constraintdef(oid) LIKE '%1048576%' LOOP
  EXECUTE format('ALTER TABLE log_service_peer_groups DROP CONSTRAINT %I',item.conname);
 END LOOP;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='log_service_peer_groups'::regclass AND conname='log_service_peer_groups_content_size_check') THEN
  ALTER TABLE log_service_peer_groups ADD CONSTRAINT log_service_peer_groups_content_size_check CHECK(octet_length(canonical_content) BETWEEN 1 AND 4194304);
 END IF;
END
$migration$;
