-- name: zones
SELECT zone_id,
       CASE zone_id WHEN 'DK_1' THEN 'West Denmark'
                    WHEN 'DE' THEN 'Germany'
                    WHEN 'IT_NORD' THEN 'North Italy'
                    WHEN 'NO_2' THEN 'South Norway'
                    WHEN 'GB_GBN' THEN 'Great Britain (to Sep 2020)' END AS zone_name
FROM (SELECT DISTINCT zone_id FROM analytics.zone_yearly) z

-- name: zone_yearly_kpis
SELECT y.zone_id, y.local_year,
       y.price_mean_eur_mwh, y.daily_volatility_mean,
       y.negative_hours, y.deep_negative_hours,
       y.vre_share_mean, e.vre_share_energy,
       y.value_factor_wind, y.value_factor_wind_unstable,
       y.value_factor_solar, y.value_factor_solar_unstable,
       y.hours_in_timeline, y.hours_with_price,
       round(100.0 * y.hours_with_price / NULLIF(y.hours_in_timeline, 0), 2) AS price_completeness_pct,
       (y.local_year = 2026 OR (y.zone_id = 'GB_GBN' AND y.local_year = 2020)) AS is_partial_year
FROM analytics.zone_yearly y
LEFT JOIN (
    SELECT zone_id, local_year,
           sum(vre_share * load_actual_mw) / NULLIF(sum(load_actual_mw), 0) AS vre_share_energy
    FROM analytics.zone_hourly
    WHERE NOT has_error_flag AND vre_share IS NOT NULL AND load_actual_mw IS NOT NULL
    GROUP BY zone_id, local_year
) e ON e.zone_id = y.zone_id AND e.local_year = y.local_year

-- name: zone_monthly_kpis
SELECT zone_id, local_year, local_month,
       make_date(local_year, local_month, 1) AS month_start,
       price_mean_eur_mwh, daily_volatility_mean,
       negative_hours, deep_negative_hours, vre_share_mean
FROM analytics.zone_monthly

-- name: zone_daily_kpis
SELECT zone_id, local_date,
       EXTRACT(year FROM local_date)::int AS local_year,
       price_mean_eur_mwh, daily_volatility, vre_share_mean, negative_hours
FROM analytics.zone_daily