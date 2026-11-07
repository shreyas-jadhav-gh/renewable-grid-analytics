-- 007_ops_run_log.sql
-- Run log of the incremental update run: one row per run, one per run and component/zone, and the
-- freshness report of each run.
--
-- Applied as grid_pipeline through pipelines.common.db.apply_sql_file, AFTER an admin has created the
-- schema with sql/006_ops_schema_admin.sql. Safe to re-run.
-- (No percent signs in this file: the database driver would read them as parameters.)

CREATE TABLE IF NOT EXISTS ops.runs (
    run_id       bigserial   PRIMARY KEY,
    started_at   timestamptz NOT NULL,
    finished_at  timestamptz,                 -- null while running, or if the process died (status 'abandoned')
    components   text        NOT NULL,        -- comma list: prices,quantities,weather
    zones        text        NOT NULL,        -- comma list, or 'all'
    args         text        NOT NULL,        -- the command line arguments
    status       text        NOT NULL,        -- running | ok | warning | failed | abandoned
    exit_code    smallint,
    git_commit   text,                        -- git rev-parse HEAD; null if git is unavailable
    git_dirty    boolean,                     -- true if there were uncommitted changes; null if git is unavailable
    host         text,
    pid          integer,
    log_file     text,                        -- plain-text log of this run, relative to the repo root
    lock_notes   text,                        -- e.g. a stale lock that was cleared
    message      text                         -- summary or error text
);

CREATE TABLE IF NOT EXISTS ops.run_items (
    run_id          bigint      NOT NULL REFERENCES ops.runs (run_id) ON DELETE CASCADE,
    component       text        NOT NULL,     -- prices | quantities | weather
    zone_id         text        NOT NULL,
    window_start    timestamptz,              -- earliest start / latest end over the component's chunks
    window_end      timestamptz,
    started_at      timestamptz NOT NULL,
    finished_at     timestamptz NOT NULL,
    chunks_ok       integer     NOT NULL,
    chunks_empty    integer     NOT NULL,
    chunks_failed   integer     NOT NULL,
    rows_written    bigint      NOT NULL,
    revised_values  bigint      NOT NULL,     -- stored values whose value changed (same key, new value); information only
    status          text        NOT NULL,     -- ok | empty | failed
    error_message   text,
    PRIMARY KEY (run_id, component, zone_id)
);

CREATE TABLE IF NOT EXISTS ops.freshness (
    run_id         bigint           NOT NULL REFERENCES ops.runs (run_id) ON DELETE CASCADE,
    zone_id        text             NOT NULL,
    series         text             NOT NULL, -- prices | weather | <measure> | <measure>/<production type>
    latest_utc     timestamptz,               -- newest interval start loaded; null = never loaded
    expected_utc   timestamptz      NOT NULL, -- the threshold the newest value should reach
    behind_hours   double precision NOT NULL,
    status         text             NOT NULL, -- ok | behind | absent
    PRIMARY KEY (run_id, zone_id, series)
);

-- Guarded by a catalog check so a run that changes nothing takes no lock on the table (a reader must never make an hourly run wait).
DO $$
BEGIN
    IF to_regclass('ops.runs_started_at_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS runs_started_at_idx ON ops.runs (started_at);
    END IF;
END
$$;
