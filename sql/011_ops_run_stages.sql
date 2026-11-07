-- 011_ops_run_stages.sql
-- Run log of the hourly pipeline chain (python -m pipelines.orchestration.run_pipeline): one row per stage per run,
-- and a marker on ops.runs for which entry point made the run.
--
-- Applied as grid_pipeline through pipelines.common.db.apply_sql_file, AFTER sql/007. Safe to re-run.
-- (No percent signs in this file: the database driver would read them as parameters.)
--
-- Why a new table and not ops.run_items: run_items is per component AND zone with chunk counters (ingestion detail, key
-- run_id + component + zone_id). A stage (ingestion, clean, quality, analytics) has no zone and no chunks. run_items stays
-- the detail of the ingestion stage; the stage itself is one row here.

-- run_incremental | run_pipeline; NULL on rows from before this column.
-- ALTER TABLE ... ADD COLUMN IF NOT EXISTS takes an ACCESS EXCLUSIVE lock even when it changes nothing, and would queue behind (and then block)
-- any open reader of ops.runs. So the catalog is checked first and the ALTER only runs when the column is really missing.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('ops.runs') AND attname = 'entry_point' AND NOT attisdropped
    ) THEN
        ALTER TABLE ops.runs ADD COLUMN IF NOT EXISTS entry_point text;
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS ops.run_stages (
    run_id           bigint           NOT NULL REFERENCES ops.runs (run_id) ON DELETE CASCADE,
    seq              smallint         NOT NULL,   -- order in the chain, 1 = first
    stage            text             NOT NULL,   -- ingestion | clean | quality | analytics
    status           text             NOT NULL,   -- running | ok | partial | failed | skipped | abandoned
    exit_code        smallint,                    -- the stage's own exit code; NULL if skipped, or if it raised before returning one
    started_at       timestamptz,                 -- NULL if skipped
    finished_at      timestamptz,
    runtime_seconds  double precision,
    message          text,
    PRIMARY KEY (run_id, stage),
    CONSTRAINT run_stages_status_ck CHECK (status IN ('running', 'ok', 'partial', 'failed', 'skipped', 'abandoned'))  -- 'partial' since sql/012
);
