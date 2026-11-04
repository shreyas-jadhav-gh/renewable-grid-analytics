-- 02_quantities_coverage.sql
-- Coverage of raw.entsoe_quantities: hours present per zone, measure, production type and year.
-- Read-only. An hour counts as present if the series has at least one slot in it (15-minute series
-- have four slots per hour, so slots are collapsed to hours here). Years are UTC years.
-- hours_in_year is the calendar length of the UTC year (8760 or 8784); the current year (2026) is
-- incomplete by definition, and days not yet published by ENTSO-E are not holes.
-- Read gaps as hours_in_year - hours_present. Absent series (e.g. IT_NORD B18) have no rows at all
-- and therefore do not appear.

SELECT zone_id,
       measure,
       psr_type,
       extract(year FROM utc_timestamp)::int AS year,
       count(DISTINCT date_trunc('hour', utc_timestamp)) AS hours_present,
       (extract(epoch FROM make_timestamptz(extract(year FROM utc_timestamp)::int + 1, 1, 1, 0, 0, 0, 'UTC')
                         - make_timestamptz(extract(year FROM utc_timestamp)::int, 1, 1, 0, 0, 0, 'UTC')) / 3600)::int
           AS hours_in_year
FROM raw.entsoe_quantities
GROUP BY zone_id, measure, psr_type, extract(year FROM utc_timestamp)
ORDER BY zone_id, measure, psr_type, year;
