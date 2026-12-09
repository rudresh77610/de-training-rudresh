-- One row per load run (a batch). A failed run is written here too, after the rollback.
CREATE TABLE IF NOT EXISTS etl_batch_log (
    batch_id       TEXT PRIMARY KEY,
    started_at     TIMESTAMP NOT NULL,
    finished_at    TIMESTAMP,
    status         TEXT NOT NULL CHECK (status IN ('success', 'failed')),
    stage_rows     INTEGER,
    rejected_rows  INTEGER,
    fact_rows      INTEGER,
    error_message  TEXT,
    created_at     TIMESTAMP NOT NULL DEFAULT now(),
    updated_at     TIMESTAMP NOT NULL DEFAULT now(),
    source_file    TEXT NOT NULL
);
