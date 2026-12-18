ALTER TABLE connector_health ADD COLUMN IF NOT EXISTS probe_owner TEXT;
ALTER TABLE connector_health ADD COLUMN IF NOT EXISTS probe_until TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS ix_ingestion_jobs_retry ON ingestion_jobs(available_at, created_at)
WHERE status IN ('RECEIVED', 'RETRY_WAIT');
