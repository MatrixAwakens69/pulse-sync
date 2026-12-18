CREATE UNIQUE INDEX IF NOT EXISTS ux_sync_active_scope
ON sync_runs(connector_key, scope)
WHERE status IN ('REQUESTED', 'CLAIMED', 'RUNNING', 'COMMITTING');
