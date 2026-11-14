-- name: runs
SELECT run_id,
       started_at AT TIME ZONE 'Asia/Kolkata' AS started_ist,
       finished_at AT TIME ZONE 'Asia/Kolkata' AS finished_ist,
       round((extract(epoch FROM finished_at - started_at) / 60.0)::numeric, 1) AS minutes,
       status, exit_code, left(git_commit, 7) AS git_commit, git_dirty, entry_point,
       (started_at >= TIMESTAMPTZ '2026-11-07 06:50:00+00'
        AND started_at < TIMESTAMPTZ '2026-11-14 06:50:00+00') AS in_7day_window,
       message
FROM ops.runs

-- name: run_stages
SELECT run_id, seq, stage, status, exit_code, runtime_seconds, message
FROM ops.run_stages

-- name: freshness_latest
SELECT zone_id, series,
       latest_utc AT TIME ZONE 'UTC' AS latest_utc,
       expected_utc AT TIME ZONE 'UTC' AS expected_utc,
       behind_hours, status
FROM ops.freshness
WHERE run_id = (SELECT max(run_id) FROM ops.freshness)

-- name: freshness_by_run
SELECT run_id,
       count(*) FILTER (WHERE status = 'ok') AS series_ok,
       count(*) FILTER (WHERE status = 'behind') AS series_behind,
       count(*) FILTER (WHERE status = 'absent') AS series_absent
FROM ops.freshness
GROUP BY run_id

-- name: quality_flags
SELECT zone_id, rule, severity, count(*) AS flags, count(DISTINCT utc_timestamp) AS flagged_hours
FROM clean.quality_flags
GROUP BY zone_id, rule, severity

-- name: anomalies_by_year
SELECT zone_id, local_year,
       count(*) FILTER (WHERE is_anomaly) AS anomaly_hours,
       count(*) FILTER (WHERE is_anomaly IS NOT NULL) AS scored_hours
FROM analytics.zone_hourly
GROUP BY zone_id, local_year