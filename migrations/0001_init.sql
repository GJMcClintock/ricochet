CREATE TABLE workspaces (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ
);

CREATE TABLE connections (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('snowflake', 'salesforce', 'demo')),
    name TEXT NOT NULL,
    config BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workspace_id, name)
);

CREATE TABLE syncs (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    source_connection_id UUID NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
    destination_connection_id UUID NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
    raw_table TEXT NOT NULL,
    model_table TEXT NOT NULL,
    destination_object TEXT NOT NULL,
    key_column TEXT NOT NULL,
    key_field TEXT NOT NULL,
    mappings JSONB NOT NULL,
    sync_mode TEXT NOT NULL CHECK (sync_mode IN ('insert', 'update', 'upsert')),
    delete_behavior TEXT NOT NULL CHECK (delete_behavior IN ('ignore', 'delete', 'clear')),
    initial_sync_mode TEXT NOT NULL CHECK (initial_sync_mode IN ('hash_diff', 'full_reload')),
    schedule_cron TEXT,
    next_run_at TIMESTAMPTZ,
    batch_size INTEGER NOT NULL DEFAULT 200 CHECK (batch_size BETWEEN 1 AND 10000),
    parallelism INTEGER NOT NULL DEFAULT 4 CHECK (parallelism BETWEEN 1 AND 32),
    logging_enabled BOOLEAN NOT NULL DEFAULT true,
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workspace_id, name)
);

CREATE TABLE sync_runs (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    sync_id UUID NOT NULL REFERENCES syncs(id) ON DELETE CASCADE,
    trigger TEXT NOT NULL CHECK (trigger IN ('manual', 'schedule')),
    status TEXT NOT NULL CHECK (status IN ('running', 'success', 'partial', 'failed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    rows_read INTEGER NOT NULL DEFAULT 0,
    rows_inserted INTEGER NOT NULL DEFAULT 0,
    rows_updated INTEGER NOT NULL DEFAULT 0,
    rows_deleted INTEGER NOT NULL DEFAULT 0,
    rows_cleared INTEGER NOT NULL DEFAULT 0,
    rows_skipped INTEGER NOT NULL DEFAULT 0,
    rows_failed INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    logging_error TEXT
);

CREATE UNIQUE INDEX sync_runs_one_running ON sync_runs(sync_id) WHERE status = 'running';

CREATE TABLE record_state (
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connection_id UUID NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
    destination_object TEXT NOT NULL,
    key_field TEXT NOT NULL,
    record_key TEXT NOT NULL,
    destination_record_id TEXT,
    fields JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, connection_id, destination_object, key_field, record_key)
);

CREATE TABLE sync_membership (
    sync_id UUID NOT NULL REFERENCES syncs(id) ON DELETE CASCADE,
    record_key TEXT NOT NULL,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connection_id UUID NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
    destination_object TEXT NOT NULL,
    key_field TEXT NOT NULL,
    destination_record_id TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sync_id, record_key)
);

CREATE TABLE record_logs (
    id BIGSERIAL PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    sync_id UUID NOT NULL REFERENCES syncs(id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES sync_runs(id) ON DELETE CASCADE,
    record_key TEXT NOT NULL,
    action TEXT NOT NULL,
    destination_object TEXT NOT NULL,
    destination_record_id TEXT,
    fields JSONB,
    changed_fields JSONB NOT NULL DEFAULT '{}'::jsonb,
    lineage JSONB NOT NULL DEFAULT '[]'::jsonb,
    row_hash TEXT,
    error TEXT,
    created BOOLEAN,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX record_logs_run ON record_logs(run_id, id);

-- Demo connector storage. Real connectors use Snowflake and Salesforce directly.
CREATE TABLE demo_source_rows (
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connection_id UUID NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
    table_name TEXT NOT NULL,
    record_key TEXT NOT NULL,
    data JSONB NOT NULL,
    PRIMARY KEY (workspace_id, connection_id, table_name, record_key)
);

CREATE TABLE demo_destination_records (
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connection_id UUID NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
    object_name TEXT NOT NULL,
    record_key TEXT NOT NULL,
    dest_id TEXT NOT NULL,
    fields JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, connection_id, object_name, record_key)
);
