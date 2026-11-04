-- 04_de_load_api_vs_opsd.sql
-- German actual load, API (area DE, Germany only) vs OPSD: ratio of means per UTC year.
-- Read-only. ratio = mean(API) / mean(OPSD) over hours where BOTH have a value. API 15-minute values
-- are averaged to hourly first, and only complete hours are used. Same definition as
-- python -m pipelines.quality.quantities_overlap (docs/data_dictionary.md 6.1). Differences are
-- reported, never corrected.

WITH api AS (
    SELECT date_trunc('hour', utc_timestamp) AS hour_ts, avg(value) AS api_mw
    FROM raw.entsoe_quantities
    WHERE zone_id = 'DE' AND measure = 'load_actual'
    GROUP BY 1
    HAVING count(*) = 60 / max(resolution_minutes)
),
opsd AS (
    SELECT utc_timestamp AS hour_ts, value AS opsd_mw
    FROM raw.opsd_hourly
    WHERE zone_id = 'DE' AND measure = 'load_actual'
)
SELECT extract(year FROM hour_ts)::int                        AS year,
       count(*)                                               AS matched_hours,
       round(avg(api_mw)::numeric, 1)                         AS api_mean_mw,
       round(avg(opsd_mw)::numeric, 1)                        AS opsd_mean_mw,
       round((sum(api_mw) / sum(opsd_mw))::numeric, 4)        AS ratio_api_over_opsd,
       round(avg(abs(api_mw - opsd_mw))::numeric, 1)          AS mean_abs_diff_mw
FROM api JOIN opsd USING (hour_ts)
GROUP BY 1
ORDER BY 1;
