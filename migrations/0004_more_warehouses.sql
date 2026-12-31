ALTER TABLE connections DROP CONSTRAINT IF EXISTS connections_kind_check;
ALTER TABLE connections
    ADD CONSTRAINT connections_kind_check CHECK (kind IN (
        'snowflake', 'salesforce', 'demo', 'postgres',
        'bigquery', 'databricks', 'redshift', 'clickhouse', 'duckdb'
    ));
