ALTER TABLE syncs
    ADD COLUMN logging_connection_id UUID REFERENCES connections(id) ON DELETE SET NULL,
    ADD COLUMN logging_database TEXT,
    ADD COLUMN logging_schema TEXT;
