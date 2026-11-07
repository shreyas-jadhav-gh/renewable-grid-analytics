-- 009_clean_quality.sql
-- Quality layer (part B): rule flags and Isolation Forest scores on top of clean.zone_hourly, plus the quality report of each run.
--
-- Applied as grid_pipeline (the owner of schemas clean and ops) through pipelines.common.db.apply_sql_file. Safe to re-run.
-- Built by python -m pipelines.quality.run_quality: the data go to the *_staging tables first, then ONE transaction replaces the
-- final table from staging. Flags and scores NEVER change or delete anything in clean.zone_hourly; they are for a person to review.
-- (No percent signs in this file: the database driver would read them as parameters.)

-- One row per flagged value: zone, hour, column, rule. A value can carry several rules; an hour can carry several columns.
CREATE TABLE IF NOT EXISTS clean.quality_flags (
    zone_id        text             NOT NULL,   -- id from config/zones.yaml
    utc_timestamp  timestamptz      NOT NULL,   -- start of the flagged hour, UTC
    column_name    text             NOT NULL,   -- the clean.zone_hourly column the flag is about
    rule           text             NOT NULL,   -- negative_generation | load_not_positive | price_outside_limits | price_placeholder |
                                                -- price_zero_run | solar_at_night | stuck_value | spike_mad | forecast_gap
    severity       text             NOT NULL,   -- error (impossible) | warning (suspicious) | info (often a real event)
    value          double precision,            -- the flagged value (NULL if the hour is flagged without one)
    detail         text             NOT NULL,   -- short human-readable reason, e.g. "run of 26 h at 284.59" or "z=14.2, median 31.5"
    built_at       timestamptz      NOT NULL,   -- start of the run that wrote this row
    PRIMARY KEY (zone_id, utc_timestamp, column_name, rule),
    CONSTRAINT quality_flags_severity_ck CHECK (severity IN ('error', 'warning', 'info'))
);
-- Guarded by a catalog check so a run that changes nothing takes no lock on the table (a reader must never make an hourly run wait).
DO $$
BEGIN
    IF to_regclass('clean.quality_flags_rule_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS quality_flags_rule_idx ON clean.quality_flags (rule, zone_id);
    END IF;
END
$$;
CREATE TABLE IF NOT EXISTS clean.quality_flags_staging (LIKE clean.quality_flags INCLUDING ALL);

-- One row per zone and hour that the Isolation Forest scored (all of its features present). Higher score = more unusual.
CREATE TABLE IF NOT EXISTS clean.anomaly_scores (
    zone_id        text             NOT NULL,
    utc_timestamp  timestamptz      NOT NULL,
    anomaly_score  double precision NOT NULL,   -- minus scikit-learn's score_samples: higher means more unusual
    is_anomaly     boolean          NOT NULL,   -- in the highest top_share_pct of the zone's scores (config global.quality.isolation_forest)
    model_version  text             NOT NULL,   -- library version, settings and feature list that made the score
    built_at       timestamptz      NOT NULL,
    PRIMARY KEY (zone_id, utc_timestamp)
);
CREATE TABLE IF NOT EXISTS clean.anomaly_scores_staging (LIKE clean.anomaly_scores INCLUDING ALL);

-- One row per quality run.
CREATE TABLE IF NOT EXISTS ops.quality_runs (
    quality_run_id  bigserial        PRIMARY KEY,
    started_at      timestamptz      NOT NULL,
    finished_at     timestamptz,                -- NULL while running, or if the process died (status 'abandoned')
    status          text             NOT NULL,  -- running | ok | failed | abandoned
    exit_code       smallint,
    git_commit      text,                       -- git rev-parse HEAD; NULL if git is unavailable
    git_dirty       boolean,
    thresholds_sha  text             NOT NULL,  -- SHA-256 of the global.quality block as parsed, to tell two runs' settings apart
    model_version   text,
    stage_seconds   jsonb,                      -- runtime per stage, e.g. {"rules": 41.2, "isolation forest": 9.8}
    report_file     text,                       -- the readable report, relative to the repo root (logs/quality_report_<UTC>.md)
    message         text
);

-- The report in long form. Key columns that do not apply are '' (not NULL) so they can be part of the primary key.
--   section            column_name        rule              metric                         value_num / value_text
--   completeness       <column>           ''                present | filled | null_leading | null_interior | null_trailing   hours
--   rule_flags         <column>           <rule>            hours                          flagged hours
--   severity_counts    ''                 ''                error | warning | info         flagged values
--   anomalies          ''                 ''                scored_hours | anomaly_hours | score_threshold
--   top_anomalies      ''                 ''                rank_01 .. rank_10             value_num = score, value_text = JSON (UTC hour and the values)
--   iforest_validation ''                 <known case>      cases | scorable | in_top_share | in_top_50 | in_top_10
CREATE TABLE IF NOT EXISTS ops.quality_report (
    quality_run_id  bigint           NOT NULL REFERENCES ops.quality_runs (quality_run_id) ON DELETE CASCADE,
    section         text             NOT NULL,
    zone_id         text             NOT NULL,
    column_name     text             NOT NULL DEFAULT '',
    rule            text             NOT NULL DEFAULT '',
    metric          text             NOT NULL,
    value_num       double precision,
    value_text      text,
    PRIMARY KEY (quality_run_id, section, zone_id, column_name, rule, metric)
);
