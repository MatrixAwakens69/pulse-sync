ALTER TABLE ingestion_jobs
    ADD COLUMN IF NOT EXISTS replay_of UUID REFERENCES ingestion_jobs(id);

ALTER TABLE dead_letter_items
    ADD COLUMN IF NOT EXISTS replay_job_id UUID REFERENCES ingestion_jobs(id);
