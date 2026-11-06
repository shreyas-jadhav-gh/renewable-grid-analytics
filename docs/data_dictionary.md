# Data Dictionary

**Project:** Renewable Grid Integration and Price Volatility Analytics
**Last updated:** 6 November 2026
**Status:** OPSD source columns inspected; derived metrics and flags defined (section 7) after the literature review. ENTSO-E raw tables are loaded (section 6.1). Open-Meteo weather is loaded into the raw layer and verified (section 8).

## 1. Sources

| Source | Content | Period used | Access |
|---|---|---|---|
| Open Power System Data (OPSD), time series package, hourly, single-index CSV | Load, day-ahead price, wind and solar generation per zone | 2014-12-31 23:00 UTC to 2020-09-30 23:00 UTC | Free download, https://data.open-power-system-data.org/ |
| ENTSO-E Transparency Platform, Restful API | Load, generation by production type, day-ahead prices | Prices from 1 Sep 2020 (September 2020 is the overlap check), German prices for the whole period; actual load, actual generation by type (B16 solar, B18 wind offshore, B19 wind onshore) and day-ahead forecasts (load, wind, solar) for every zone over its whole range from 2015; OPSD validates these | Free, token granted 12 Oct 2026 |
| Open-Meteo, Historical Weather API (`archive-api.open-meteo.com/v1/archive`), model ERA5 only | Temperature, 100 m wind speed, shortwave radiation, cloud cover, precipitation at 3 proxy points per zone (DE, DK_1, IT_NORD, NO_2; none for GB_GBN) | 2015-01-01 to 2026-10-31 UTC (ERA5 is published about 5 days late) | Free, no key. Attribution required, see section 9 |

## 2. File overview (OPSD)

- 50,401 rows by 299 data columns, plus the timestamp index
- Hourly resolution, timestamps in UTC (`utc_timestamp`); a local-time column `cet_cest_timestamp` is also present
- One row per hour, no duplicate timestamps and no missing timestamps (checked)
- The final row (2020-09-30 23:00 UTC) is only partly populated: 66 of 299 columns
- Many columns are not used by this project (other countries, TSO sub-areas, forecasts, capacity, profiles)

## 3. Column naming convention

`<ZONE>_<measure>` where the zone prefix is the bidding zone or country code.

| Measure suffix | Meaning | Unit |
|---|---|---|
| `price_day_ahead` | Day-ahead spot price for that hour | EUR/MWh (GB: currency to be verified) |
| `load_actual_entsoe_transparency` | Actual total electricity consumption | MW |
| `solar_generation_actual` | Actual solar generation | MW |
| `wind_generation_actual` | Actual total wind generation (onshore plus offshore) | MW |
| `wind_onshore_generation_actual` | Actual onshore wind generation | MW |
| `wind_offshore_generation_actual` | Actual offshore wind generation | MW |

Load and generation units are inferred from magnitudes (for example Germany's load averages about 55,000, which corresponds to about 55 GW). Confirm against the OPSD column documentation before publishing. The EUR/MWh unit for DK_1 prices is supported by an exact match with the ENTSO-E API for September 2020.

## 4. Series used in this project

| Zone | Column | Min | Max | Mean | Empty cells % |
|---|---|---|---|---|---|
| DK_1 | `DK_1_price_day_ahead` | -58.80 | 200.04 | 31.3 | 0.03 |
| DK_1 | `DK_1_load_actual_entsoe_transparency` | 1,201.30 | 6,711.91 | 2,273.6 | 0.01 |
| DK_1 | `DK_1_solar_generation_actual` | 0.00 | 726.71 | 69.1 | 0.02 |
| DK_1 | `DK_1_wind_generation_actual` | 1.22 | 7,107.49 | 1,293.4 | 0.01 |
| Germany | `DE_LU_price_day_ahead` (starts Oct 2018) | -90.01 | 200.04 | 35.8 | 65.20 |
| Germany | `DE_load_actual_entsoe_transparency` | 31,307 | 77,549 | 55,492.5 | 0.00 |
| Germany | `DE_solar_generation_actual` | 0 | 32,947 | 4,566.0 | 0.21 |
| Germany | `DE_wind_generation_actual` | 135 | 46,064 | 11,552.2 | 0.15 |
| IT_NORD | `IT_NORD_price_day_ahead` | 0.00 | 206.12 | 50.0 | 0.27 |
| IT_NORD | `IT_NORD_load_actual_entsoe_transparency` | 7,541 | 31,508 | 18,361.0 | 0.01 |
| IT_NORD | `IT_NORD_solar_generation_actual` | 0 | 4,808 | 793.6 | 0.08 |
| IT_NORD | `IT_NORD_wind_onshore_generation_actual` | 0 | 98 | 10.7 | 0.12 |
| NO_2 | `NO_2_price_day_ahead` | -0.09 | 114.70 | 28.2 | 0.03 |
| NO_2 | `NO_2_load_actual_entsoe_transparency` | 2,459.71 | 11,761.26 | 4,047.8 | 0.37 |
| NO_2 | `NO_2_wind_onshore_generation_actual` | 0.00 | 1,118.57 | 172.8 | 0.30 |
| GB_GBN (stretch) | `GB_GBN_price_day_ahead` | -38.80 | 999.00 | 43.4 | 0.22 |
| GB_GBN (stretch) | `GB_GBN_load_actual_entsoe_transparency` | 511 | 57,388 | 34,920.9 | 0.01 |
| GB_GBN (stretch) | `GB_GBN_solar_generation_actual` | 0 | 9,544 | 1,184.9 | 0.11 |
| GB_GBN (stretch) | `GB_GBN_wind_generation_actual` | 0 | 13,956 | 4,512.8 | 0.08 |

Statistics are over the whole file, 2015 to September 2020.

## 5. Sample rows (UTC, 15 July 2019)

| utc_timestamp | DK_1 price | DK_1 load | DK_1 wind | DE load | DE solar | DE wind | IT_NORD solar |
|---|---|---|---|---|---|---|---|
| 2019-07-15 10:00 | 39.02 | 2,505.29 | 793.33 | 66,294 | 15,457 | 7,875 | 928 |
| 2019-07-15 11:00 | 39.00 | 2,511.82 | 633.45 | 65,452 | 16,091 | 8,875 | 1,155 |
| 2019-07-15 12:00 | 37.93 | 2,461.49 | 910.85 | 64,143 | 16,246 | 9,861 | 1,473 |
| 2019-07-15 13:00 | 37.78 | 2,393.65 | 725.32 | 63,048 | 15,521 | 10,631 | 1,389 |

## 6. Known data-quality issues

| Issue | Evidence | Planned handling |
|---|---|---|
| Final OPSD row partly empty | 66 of 299 columns populated at 2020-09-30 23:00 UTC; no price columns populated | Treat OPSD as complete to 22:00 UTC and take later hours from the API |
| Series end at different hours | Most end at 22:00 UTC; some load and wind series run to 23:00; solar series end between 15:00 and 17:00 | Prices: pull the API from 1 Sep 2020 and let it take precedence in the overlap. Load, generation and forecasts: the API covers the whole range from 2015, and OPSD only validates it |
| Germany price split | Austria price ends 2018-10-02 21:00 UTC; Germany-Luxembourg starts 2018-09-30 23:00 UTC; the API shows the joint zone `DE_AT_LU` ending at 21:00 UTC and `DE_LU` starting at 22:00 UTC on 30 Sep 2018 | Use the API for the German price over the whole period, described as a two-zone series |
| OPSD Austria price differs from the joint-zone price | All values in `AT_price_day_ahead` are whole numbers; the mean absolute difference from the API joint-zone price was about 6.4 EUR/MWh over 46 hours | Do not use the OPSD Austrian column as a German price |
| One-hour gap at the zone boundary | `DE_LU_price_day_ahead` is empty at 22:00 UTC on 30 Sep 2018 while the API has a value | Fill from the API |
| No German day-ahead price for 1 to 4 January 2015 | ENTSO-E day-ahead prices for `DE_AT_LU` start at 2015-01-04 23:00 UTC, so 95 hours (2015-01-01 00:00 to 2015-01-04 22:00 UTC) have no value. The January 2015 request returned data from that point on, so this is a source gap, not a loader gap | Leave empty and flag in the quality report; it is longer than the 2-hour fill limit, so no interpolation |
| Luxembourg and Austria in German quantities | OPSD `DE_` load, wind and solar exclude Luxembourg. API `DE_LU` includes it (load +1.0% in September 2020, 399 to 720 MW); `DE_AT_LU` includes Austria (load +13%, onshore wind forecast +23% on 2016-06-15). The API area `DE` (Germany only) equals the sum of the four control areas exactly | All German quantities (actual and forecast) are loaded from `DE` for the whole range, set in `config/zones.yaml` (`quantities_areas`); prices keep `DE_AT_LU` / `DE_LU` |
| German API vs OPSD, pilot windows | Hourly, API `DE` vs OPSD (ratio = API mean / OPSD mean). September 2020 (719 matched hours): load +2.05% (mean abs 1,196 MW, max 4,277 MW), wind -0.3% (63 MW, max 289 MW), solar -0.2% (43 MW, max 312 MW). June 2016 (720 hours load, 699 wind and solar): load +2.30% (1,239 MW, max 5,318 MW), wind +1.9% (109 MW, max 647 MW), solar -0.1% (108 MW, max 1,108 MW). Timing is aligned (mean of the four quarter-hours, no shift; solar correlation 1.0000 in September 2020). The load offset is not constant over the years (ratio 1.047 in 2015, 1.014 in 2019, 1.024 in 2020; table in section 6.1) | Documented difference between the two sources (OPSD validates the API). Our German series is API-only, so there is no OPSD-to-API step; both are stored as published, nothing is spliced or scaled. Cause not yet found |
| IT_NORD API vs OPSD, September 2020 | 719 matched hours: load -0.9% (mean abs 208 MW, max 416 MW), solar +0.7% (mean abs 17.8 MW, max 612 MW), wind at most 6 MW (90.7% of hours within 1 MW). June 2016 is exact. DK_1 and NO_2 are exact (0 MW) in both windows | Documented difference; the API is kept as published |
| Missing IT_NORD solar forecast days | The raw document for September 2020 has four periods with the local days 21, 26 and 29 Sep absent (72 hours missing in `raw.entsoe_quantities`); the loader reported no gap because the file has no points there | Source gap: leave empty, flag in the quality report; no interpolation (longer than 2 hours) |
| DK_1 solar actual, March 2026 gap is in the source | Spot check on 4 Nov 2026 (read-only, saved XML `data/raw/entsoe/quantities/DK_1/generation_actual__B16/2026-01-01__*.xml` vs `raw.entsoe_quantities`). March 2026 has 2,762 quarter-hour slots in the XML and the same 2,762 in the table: nothing is in the XML and missing from the table. The 45 hours with no slot form six runs (starting 9 Mar 18:00 UTC: 5 h; 14 Mar 02:00: 3 h; 14 Mar 19:00: 10 h; 19 Mar 22:00: 7 h; 20 Mar 18:00: 11 h; 21 Mar 18:00: 9 h) | Source gap: leave empty, flag in the quality report; longer than 2 hours, so no interpolation |
| IT_NORD solar forecast holes are in the source | Spot check on 4 Nov 2026. The table has 76 holes (1,971 hours): six of 48 h, three of 25 h, 67 of 24 h; the longest are 48 h (for example 24 Jun 2019 22:00 to 26 Jun 22:00 UTC). None of the 76 holes lies inside any `Period` time interval of a B16 series in the saved XML (106 periods), so ENTSO-E published nothing there; the loader dropped nothing. (A03 series omit repeated positions inside a period; that is a different case and is handled by the parser) | Source gap: leave empty, flag in the quality report; no interpolation |
| NO_2 load 2015: OPSD is exactly double the API on 28 May 2015 | Hourly, 8,687 matched hours; 29 hours differ by more than 1 MW. The five largest \|API - OPSD\| (UTC, OPSD / API / difference in MW): 28 May 17:00 11,761.26 / 5,880.63 / -5,880.63; 18:00 11,707.49 / 5,853.74 / -5,853.75; 19:00 11,648.45 / 5,824.23 / -5,824.22; 20:00 11,273.50 / 5,636.75 / -5,636.75; 21:00 10,133.62 / 5,066.81 / -5,066.81. OPSD / API is 2.0000 in 24 consecutive hours (27 May 22:00 to 28 May 21:00 UTC) and the API values sit next to hours of about 3,400 to 4,100 MW, so the API looks like the plausible level and OPSD looks doubled. Other differing hours are 31 May 20:00 (ratio 0.67), the DST changes on 29 Mar and 25 Oct 2015 (2 h each) | Documented difference (cause in OPSD not verified). The API is kept as published; nothing is corrected. This explains the NO_2 2015 load ratio of 0.9970 |
| Generation resolution changes by zone | Actual generation is 15-minute in DE (from 2015), and in IT_NORD and NO_2 in 2026 (96 points on 2026-10-14) but hourly in 2020 | Use `resolution_minutes` per row; raw keeps native resolution |
| IT_NORD wind onshore has a consumption series in 2017-07..2018-12 | ENTSO-E's actual-generation answer for B19 holds an `outBiddingZone` (consumption) series next to the generation series in the three half-years 2017-07-01 to 2019-01-01: 29 hours in total (18, 1 and 10), 262 MWh, about 0.5% of the generation energy, at most 16 MW. It never shares an hour with the generation series: it only sits in hours where that series has no value, and OPSD is empty in most of those hours too. The generation series alone matches OPSD (ratios 1.0000, 1.0000, 0.9991; mean abs at most 0.01 MW; differing hours are the 25 Mar 2018 DST change and 11 hours on 16-17 Dec 2018, up to 4 MW) | Narrow exception in `config/zones.yaml` (`consumption_exceptions`, IT_NORD, `generation_actual`, B19, [2017-07-01, 2019-01-01) UTC): load the generation series, drop the consumption series, log its energy per chunk. The 29 hours stay **empty (no row), not zero** and are not filled or interpolated; the quality report flags them. The guard is unchanged everywhere else |
| Production types absent for some zones | IT_NORD has no B18 and NO_2 has no B16 (empty answers, 2020 and 2026); NO_2 B18 appears in 2026 as zeros only | `psr_types` is [B16, B18, B19] for every zone; empty answers are logged, not written |
| GB price outliers and placeholders | Maximum 999.00; two 24-hour stretches of exactly 0.0 in January 2015 | Flag in the quality report; verify against the OPSD documentation |
| GB load minimum looks implausible | Minimum 511 MW against a mean of about 34,900 MW | Flag as an outlier and investigate |
| Small night-time solar values | GB solar shows 1 to 2 MW at 01:00 to 03:00 UTC in June 2018 | Add a sanity check for solar output when the sun is down |
| IT_NORD never prices below zero | Minimum price 0.00 | Report as an observation; cause not verified |
| Technologies too small for a value factor | IT_NORD wind max 98 MW; NO_2 has no solar series; DK_1 solar small | Compute value factors only where the technology is material (section 7) |
| API returns local time | ENTSO-E timestamps carry the zone's UTC offset | Convert to UTC immediately after ingestion |
| Mixed resolution, varying by zone and day | Day-ahead prices are 15-minute from 2024-12-31 23:00 UTC in IT_NORD, from 2025-02-20 23:00 UTC in NO_2 (with some days published hourly again) and from 2025-09-30 22:00 UTC in DE_LU and DK_1. Before 2025-09-30 22:00 UTC the 15-minute values of IT_NORD and NO_2 are hourly prices repeated four times (all four quarter-hours identical in every checked hour) | Use `resolution_minutes` per row, never a date. Keep raw values; average to hourly in the clean layer; record `mtu_minutes`. Load and generation resolution is checked per series at ingestion |
| API and OPSD prices identical in September 2020 | 719 overlapping hours for DK_1, maximum difference 0.0 | Expected, since OPSD draws much of its data from ENTSO-E; this tests OPSD's processing, not ENTSO-E's accuracy |

### 6.1 Whole-range verification of `raw.entsoe_quantities` (API vs OPSD, gaps)

Output of `python -m pipelines.quality.quantities_overlap` (read-only; run again on 4 Nov 2026 after the IT_NORD B19 reload). Ratio = API mean / OPSD mean over matched hours; API 15-minute values are averaged to hourly for the comparison only. Differences are reported, never corrected.

**Germany (API `DE` vs OPSD national columns), ratio per year**

| Year | Load | Wind | Solar |
|---|---|---|---|
| 2015 | 1.047 | 1.028 | 0.996 |
| 2016 | 1.035 | 1.020 | 1.013 |
| 2017 | 1.030 | 1.007 | 0.997 |
| 2018 | 1.021 | 0.998 | 0.999 |
| 2019 | 1.014 | 1.002 | 0.995 |
| 2020 (Jan-Sep) | 1.024 | 1.000 | 1.000 |

The cause of the German differences is not found.

**Other zones**

| Zone | Result |
|---|---|
| DK_1 | Load, wind and solar match every year (ratios 0.9998 to 1.0000, within 1 MW in 100% of hours to rounding). A few single hours differ more (largest: 1,714 MW, load 2019) |
| NO_2 wind | Matches every year (within 1 MW in at least 99.9% of hours) |
| NO_2 load | Within 0.3%: ratio 0.9970 in 2015 (a few large single-hour differences, max 5,881 MW), 0.9998 to 1.0000 in every other year |
| IT_NORD 2015-2019 | Load, solar and wind match (ratios 0.9996 to 1.0001; within 1 MW in at least 99.9% of hours; wind max difference 4 MW) |
| IT_NORD 2020 (Jan-Sep) | Slightly different: load 0.9984, solar 1.0013, wind 0.9980 (within 1 MW in 86.5%, 93.2% and 98.6% of hours) |

**Gaps in the API data**, regenerated on 4 Nov 2026 with `python -m pipelines.quality.quantities_overlap --monthly-gaps 2015-01-01T00:00:00Z 2026-11-01T00:00:00Z --no-token-scan`, i.e. the fixed window [2015-01-01 00:00 UTC, 2026-11-01 00:00 UTC), so the days ENTSO-E had not yet published are not counted. The module reports three counts per series: `missing_hours` (distinct UTC hours with no row at all), `partial_hours` (hours with some rows but not all slots) and `missing_slots` (timestamps of the series' own resolution, split into 60-min and 15-min; a slot is an hour before a series turned 15-minute and a quarter-hour after). In the table, "h" means `missing_hours`; slots and partial hours are named where they differ. All gaps stay empty (no row); nothing is filled.

| Series | Gaps |
|---|---|
| DE load, actual generation, load forecast | Complete |
| DE generation forecasts | One missing day each (24 h, 96 slots): B18 in Jan 2015; B16 and B19 in Oct 2026 |
| DK_1 actual generation | B16: 123 h missing plus 90 partial hours (674 slots: 1 hourly, 673 quarter-hour), 80 holes, longest 11 h; the largest month is Mar 2026 with 214 slots (45 h with no row, see the spot-check row in section 6). B18: 9 h plus 25 partial (79 slots). B19: 5 h plus 8 partial (35 slots). Months: 1 h in Oct 2016, then Apr 2025 to Aug 2026 |
| DK_1 load | Actual: 54 h in 35 holes, longest 5 h, 33 of the slots in Oct 2026. Day-ahead forecast: complete |
| DK_1 generation forecasts | B16: 408 h in 16 holes (624 slots), B18: 312 h in 10 holes (816 slots), B19: 378 h plus 1 partial in 16 holes (723 slots); longest 48 h in each. Mainly 2020-2022 and 2025-2026 |
| IT_NORD actual generation | B19: 30 h in 8 holes (the 29 hours of the consumption exception above, plus 1 h in Jan 2015). B16: 1 h in Jan 2015. B18: no rows at all |
| IT_NORD generation forecasts | B16: 1,971 h in 76 holes (2,043 slots: 1,947 hourly, 96 quarter-hour), longest 48 h, in 31 months. B19: 314 h in 13 holes (386 slots), longest 25 h. B18: no rows at all |
| IT_NORD load | Actual and forecast: complete |
| NO_2 actual generation | B19: 76 h (24 h in Aug 2015, 49 h in Oct 2015, 1 h in each Oct 2016-2018). B18: only from 2025-08-25, with 1 h (4 slots) missing in Oct 2026. B16: no rows at all |
| NO_2 load | Actual: 16 h in Jul 2016, plus 5 partial hours (5 quarter-hour slots in Sep and Oct 2026). Day-ahead forecast: 24 h in Nov 2015 |
| NO_2 generation forecasts | B16 and B19: 54 h each, 1 h in most Octobers (2015-2020, 2022) and 47 h in Nov 2022. B18: 62,875 of 103,728 hours present (first row 2015-01-01), 9 holes, the longest 15,935 h |

**Backfill.** The 2 Nov 2026 whole-range run (as reported by that run): 576 requests, 82 minutes, about 6.16 M rows. The IT_NORD generation re-run of 4 Nov (9 requests, 62 s) added 13,147 B19 rows; the table now holds 6,171,695 rows.

## 7. Derived metrics and flags (analytics layer)

Computed in SQL in the DEE pipeline and stored in the analytics tables. All are planned; none has been computed yet.

| Field | Definition | Unit | Basis |
|---|---|---|---|
| `residual_load` | load minus wind minus solar | MW | Standard way to relate price to renewables |
| `vre_share` | (wind + solar) / load | fraction | OPSD has no hydro, so this is the variable renewable share, not the full renewable share |
| `share_band` | decile of `vre_share` within each zone | 1 to 10 | Effect is not linear in share [6] |
| `value_factor_wind`, `value_factor_solar` | generation-weighted average price / time-weighted average price, per zone and year | ratio | Hirth (2013) [6]; only where the technology is material: wind for DK_1, DE, NO_2, GB; solar for DE, IT_NORD, GB |
| `daily_volatility` | standard deviation of the 24 hourly prices of a UTC day | EUR/MWh | Volatility as an outcome [7] |
| `is_negative` | price < 0 | flag | Negative prices kept in every sample |
| `is_deep_negative` | price <= -100 | flag | Threshold used in Nicolosi (2010) [8] |
| `hour_utc`, `weekday`, `month`, `year` | calendar fields from `utc_timestamp` | | Conditions for negative prices; month-by-year effects |
| `mtu_minutes` | resolution of the source value before hourly averaging: 60, or 15 where the source publishes 15-minute values (taken from `resolution_minutes` per row; the start differs by zone, see known issues). Early IT_NORD and NO_2 values with 15 are hourly prices repeated four times | minutes | Regime flag; hourly averages hide variation within the hour |
| `price_zone` | `DE_AT_LU` before 22:00 UTC 30 Sep 2018, `DE_LU` after | label | Regime flag for the German split |
| `source` | `OPSD` or `API` | label | Provenance of each value |
| `is_filled` | value filled or interpolated by the pipeline | flag | Marker columns, following OPSD practice [1] |
| `anomaly_score`, `is_anomaly` | Isolation Forest score and flag on each hour's combination of price, load, wind, solar and time; for review, never used to delete data | score, flag | Liu, Ting & Zhou (2008); ML layer in data quality |
| `shap_wind`, `shap_solar` | SHAP contribution of wind and of solar to the modelled price (LightGBM), per hour; averaged per zone and year for the dashboard | EUR/MWh | Lundberg & Lee (2017); explainable ML in the EDA |

## 8. Weather (Open-Meteo ERA5, raw layer)

### 8.1 Source and requests

- One fixed model for the whole period, `models=era5`. Without it the API's "best match" mixes in other models over time (a probe on 6 Nov 2026 answered the same point from a different grid cell: 55.5009 / 8.5455 instead of 55.5 / 8.5). The model is pinned in `config/zones.yaml` (`global.weather.model`) and sent on every request.
- `timezone=GMT`, `wind_speed_unit=ms`. Every answer is checked for GMT with a zero UTC offset.
- One request per zone and calendar year, all three points of the zone in one call (48 requests for the full backfill, about 1,852 weighted API calls; Open-Meteo counts locations x days/14 x variables/10). The loader pauses 6 s between requests and retries 429/5xx; an hourly or daily limit stops the run.
- **Range convention.** Everything inside the pipeline is half-open `[start, end)`. Open-Meteo's `end_date` is **inclusive**, so the conversion `end_date = end - 1 day` is done in one place only (`request_params` in `pipelines/ingestion/openmeteo_weather.py`). The default end is `today - 6 days` (inclusive last day, `global.weather.lag_days`), i.e. the exclusive bound is the midnight after that day.
- Raw JSON is saved exactly as received under `data/raw/openmeteo/weather/<zone>/` (git-ignored), nulls included.
- **Nulls.** As in every raw table, a value the API did not publish has **no row**, and `value` is NOT NULL. The loader counts nulls per chunk, split into *not yet published* (an unbroken null run that reaches the last hour and starts within 8 days of now) and *real gaps*. A later run fills the unpublished hours (delete-then-insert per chunk).

### 8.2 Tables

`raw.weather_hourly` (`sql/005_raw_weather.sql`), long format, key `(zone_id, point_id, variable, utc_timestamp)`:

| Column | Meaning |
|---|---|
| `utc_timestamp` | The API's hourly timestamp, as returned, UTC. Not shifted (see 8.4) |
| `zone_id`, `point_id` | Zone and proxy point from `weather_points` in `config/zones.yaml` |
| `variable` | `temperature_2m`, `wind_speed_100m`, `shortwave_radiation`, `cloud_cover`, `precipitation` |
| `value`, `unit` | As returned; the unit is read from the answer and checked |
| `model` | `era5` |
| `source_file`, `loaded_at` | Raw JSON path (relative to the repo root) and load time |

`raw.weather_points`, one row per `(zone_id, point_id, model)`: the requested `requested_lat` / `requested_lon`, the grid cell centre the API answered from (`grid_latitude`, `grid_longitude`), its `elevation` in metres, and `first_seen` / `last_seen`. The loader upserts it on every request and **fails the chunk** if a known point is ever answered from a different cell, or if the cell is more than 0.25 degrees from the requested point.

| Zone | Point | Requested lat / lon | Grid cell lat / lon | Elevation |
|---|---|---|---|---|
| DE | husum | 54.48 / 9.05 | 54.50 / 9.00 | 25 m |
| DE | kassel | 51.32 / 9.50 | 51.25 / 9.50 | 158 m |
| DE | munich | 48.14 / 11.58 | 48.25 / 11.50 | 524 m |
| DK_1 | esbjerg | 55.47 / 8.45 | 55.50 / 8.50 | 16 m |
| DK_1 | aarhus | 56.16 / 10.21 | 56.25 / 10.25 | 8 m |
| DK_1 | aalborg | 57.05 / 9.92 | 57.00 / 10.00 | 6 m |
| IT_NORD | turin | 45.07 / 7.69 | 45.00 / 7.75 | 241 m |
| IT_NORD | milan | 45.46 / 9.19 | 45.50 / 9.25 | 138 m |
| IT_NORD | bologna | 44.49 / 11.34 | 44.50 / 11.25 | 78 m |
| NO_2 | stavanger | 58.97 / 5.73 | 58.75 / 5.75 | 1 m |
| NO_2 | kristiansand | 58.15 / 8.00 | 58.25 / 8.00 | 5 m |
| NO_2 | arendal | 58.46 / 8.77 | 58.50 / 8.75 | 29 m |

The ERA5 grid is 0.25 degrees, so a point is answered from the nearest cell (Stavanger is the farthest, 0.22 degrees in latitude). The three points are proxies for a zone, not measurements of it; zone averages are built later in the clean layer.

### 8.3 Variables

| Variable | Unit | What the value covers | Notes |
|---|---|---|---|
| `temperature_2m` | °C | **Instantaneous**: the value at the timestamp | |
| `wind_speed_100m` | m/s | **Instantaneous** | 100 m is close to turbine hub height |
| `shortwave_radiation` | W/m² | **Preceding hour**: mean over the hour *before* the timestamp | Global horizontal irradiance. Open-Meteo: "Shortwave solar radiation as average of the preceding hour" |
| `cloud_cover` | % | **Instantaneous** | |
| `precipitation` | mm | **Preceding hour**: sum over the hour before the timestamp | Stored with 0.1 mm precision by Open-Meteo |

### 8.4 One-hour alignment rule

ENTSO-E values are stamped with the **start** of the interval they cover (a value at `T` covers `T` to `T+1h`). Open-Meteo `shortwave_radiation` and `precipitation` are stamped with the **end** of the interval (a value at `T` covers `T-1h` to `T`). So the weather for the interval that a generation value at `T` covers is the radiation (or precipitation) stamped **`T+1h`**. Raw is never shifted; the clean layer joins radiation and precipitation at `T+1h`, and the instantaneous variables (temperature, wind speed, cloud cover) at `T`. This was confirmed on real data (section 8.5, check 4).

### 8.5 Verification results (6 Nov 2026)

Output of `python -m pipelines.quality.weather_verification` (read-only). The full backfill ran on 6 Nov 2026: 48 requests, all ok, 290 s in total (the sum of the per-request times in the log, pauses included).

1. **Completeness.** Window `[2015-01-01, 2026-11-01)` = 4,322 days = 103,728 hours; 4 zones x 3 points x 5 variables = 60 series; expected 6,223,680 rows. Loaded: **6,223,680 rows**, every one of the 60 series has 103,728 rows, first hour 2015-01-01 00:00 UTC, last 2026-10-31 23:00 UTC. Nulls: none, so there are no not-yet-published trailing hours and no gaps (the default end already stops at the last published day). For the record, a probe on 6 Nov 2026 with a window ending 5 Nov got nulls from 1 Nov 00:00 UTC onward; that response is the test fixture `real_DK_1_trailing_nulls_2026-10-30_2026-11-05.json`.
2. **Physical ranges** (all 1,244,736 rows per variable inside the allowed range): temperature -21.3 to 40.6 °C; wind speed 0.00 to 27.35 m/s; shortwave radiation 0 to 958 W/m² (allowed 0 to 1,100); cloud cover 0 to 100 %; precipitation 0 to 26.9 mm.
3. **Night radiation.** An hour counts as night only if the sun is below -3 degrees at both `T-1h` and `T` (the value is the mean of the preceding hour); tolerance 5 W/m². Result: **0 night hours above tolerance at all 12 points**, and the maximum radiation in any night hour is 0.00 W/m². Night hours per point are between 42,462 (kristiansand) and 44,510 (bologna). The sun position is computed with the NOAA formulas (no refraction) at the grid cell centre.
4. **Alignment, Germany 2019 (8,760 hours).** Pearson correlation of DE solar generation (B16, quarter-hours averaged to hourly, `raw.entsoe_quantities` zone `DE`) at `T` with the mean `shortwave_radiation` of the three DE points at: `T-1h` 0.8185; `T` 0.9337; **`T+1h` 0.9774**. The best match is `T+1h`, as the rule in 8.4 predicts.
5. **Plausibility, DK_1 2019 (8,760 hours).** Hourly wind generation (B18 + B19) vs the mean `wind_speed_100m` of the three DK_1 points at the same hour: Pearson **0.9252**, Spearman **0.9489**. This is an association, not a model.

## 9. Licensing and reuse

Access to ENTSO-E data is free of charge under Regulation (EU) No 543/2013. Terms for reuse have varied over time, so the current Terms and Conditions must be read and cited. OPSD notes that most of its source data is not under an open licence. The repository is private, and raw data files are excluded from version control.

**Weather data attribution** (wording from the Open-Meteo licence page, https://open-meteo.com/en/licence, read on 6 Nov 2026). Open-Meteo API data are offered under Attribution 4.0 International (CC BY 4.0, https://creativecommons.org/licenses/by/4.0/). The page asks users to "give appropriate credit, provide a link to the licence, and indicate if changes were made" and to include a link next to any location where the data are displayed, for example "Weather data by Open-Meteo.com" linking to https://open-meteo.com/. Our use changes the data (hourly values are averaged over points and aligned in the clean layer). Credit line to use in the report, slides and dashboard: **Weather data by [Open-Meteo.com](https://open-meteo.com/), CC BY 4.0.**

Open-Meteo's Historical Weather API documentation gives this acknowledgement for ERA5 data: **"Generated using Copernicus Climate Change Service information 2022."** The reanalysis cited there is Hersbach, H., et al. (2023), *ERA5 hourly data on single levels from 1940 to present*, ECMWF, https://doi.org/10.24381/cds.adbb2d47. The licence page also lists "Weather reanalysis, air quality forecasts and elevation data from Copernicus Climate Change Service C3S" as a source. Suggested software citation from the licence page: Zippenfenig, P. (2023). *Open-Meteo.com Weather API* [Computer software]. Zenodo. https://doi.org/10.5281/ZENODO.7970649.

## 10. Operations tables (`ops` schema, incremental update run)

Written by `python -m pipelines.orchestration.run_incremental` (see `docs/scope.md` section 7.1). The schema is created once by an admin (`sql/006_ops_schema_admin.sql`, owner `grid_pipeline`); the tables come from `sql/007_ops_run_log.sql`. These tables describe the pipeline, not the grid data. A plain-text log of every run is also written to `logs/run_incremental_<UTC time>.log` (git-ignored).

`ops.runs`, one row per run:

| Column | Meaning |
|---|---|
| `run_id`, `started_at`, `finished_at` | Run number and times (UTC). `finished_at` is null while running, or for a run that died |
| `components`, `zones`, `args` | What was asked for (`zones` is `all` unless `--zone` was used) |
| `status` | `running`, `ok`, `warning` (all chunks fine, but at least one series is behind), `failed` (at least one chunk failed), `abandoned` (the process ended without finishing; set by the next run) |
| `exit_code` | 0 for `ok` and `warning`, 1 for `failed`. Exit codes 3 (lock held) and 4 (ops schema missing) write no row |
| `git_commit`, `git_dirty` | `git rev-parse HEAD` and whether there were uncommitted changes; null if git is unavailable. Evidence that the code stayed frozen during the 7-day run |
| `host`, `pid`, `log_file`, `lock_notes`, `message` | Machine, process, text log path, a stale lock that was cleared, and a one-line summary |

`ops.run_items`, one row per run, component and zone: `window_start` / `window_end` (earliest start and latest end over the component's windows), `chunks_ok`, `chunks_empty`, `chunks_failed`, `rows_written` (rows replaced in the window, not net new rows), `revised_values`, `status` (`failed` if any chunk failed, `empty` if there was no chunk with data, else `ok`) and `error_message`.

`revised_values` counts stored values inside the window whose number changed in the new answer (same key, different value, tolerance 1e-9). It is information only: the source revises actual load and generation, and re-publishes day-ahead forecasts, and the run never treats this as an error.

`ops.freshness`, one row per run and series: `latest_utc` (newest interval start loaded; null = never loaded), `expected_utc` (the threshold it should reach), `behind_hours` and `status`:
- `ok`, `behind`, or `absent` (never had a row; known for IT_NORD wind offshore actual and forecast and for NO_2 solar actual; not counted as behind).
- Thresholds (`global.incremental.freshness` in `config/zones.yaml`): day-ahead data (prices and forecasts) must reach 3 hours before the end of tomorrow from 16:00 UTC on, and the end of today before that; actual load and generation must be at most 6 hours old; weather at most 1 day older than its last expected hour.

**Trial results, 6 Nov 2026** (real runs, tree not yet committed, so `git_dirty` is true in both rows):

| | Run 1 (07:19 UTC, 237 s) | Run 2 (4 minutes later) |
|---|---|---|
| Groups ok / failed | 12 / 0 | 12 / 0 |
| Rows replaced in windows | 48,880 | 37,498 |
| Net new rows | prices +1,920 (+480 per zone = 5 days x 96 quarter-hours), quantities +9,057, weather 0 | prices 0, quantities +13 (DE +4, NO_2 +9), weather 0 |
| Revised values | 669 (quantities) | 17 (DE quantities) |
| Status | `warning`, exit 0 | `warning`, exit 0 |

Run 2 is not strictly "nothing changed" because the source kept publishing: the 13 new rows are quarter-hours that appeared between the two runs, and the 17 values are DE actuals that ENTSO-E revised. Prices and weather were identical. After both runs, 0 of the 414,187 price rows, 6,150,456 quantity rows and 6,207,840 weather rows older than the earliest window start had been touched (loaded_at unchanged). Freshness after both runs: 34 ok, 3 absent, 3 behind. The 3 behind are DK_1 actual generation B16, B18 and B19: the ENTSO-E answer itself ends at 2026-11-04 07:45 UTC, so this is a source lag (about 41 hours behind the threshold on 6 Nov), not a loader gap. A retried read timeout in run 2 (one attempt, 2.9 s backoff) did not affect the result.

## 11. Clean layer, part A: `clean.zone_hourly`

One row per (`zone_id`, `utc_timestamp`) for every zone including GB_GBN; `utc_timestamp` is `timestamptz`, the start of the hour (UTC). The timeline runs from the zone start (2015-01-01 00:00) to the newest hour any raw series has (GB_GBN to 2020-09-30 22:00). Built by `python -m pipelines.processing.clean_zone_hourly` (Spark; DDL `sql/008`). Quality rules and anomaly flags come in part B; nothing is flagged or removed here. A missing value is NULL (never zero).

| Column | Unit | Meaning |
|---|---|---|
| `price_eur_mwh` | EUR/MWh | Day-ahead price. OPSD before `global.api_from`, ENTSO-E API from then; DE from the API for the whole period |
| `price_source` | text | `OPSD` or `API`; follows the configured windows, never NULL |
| `price_area` | text | Bidding zone of the price (`DE_AT_LU` until 2018-09-30 21:00 UTC, `DE_LU` from 22:00, otherwise the zone id); never NULL |
| `price_mtu_minutes` | min | Original resolution of the price rows behind the hour (15 or 60; the smallest if an hour mixes); NULL if there is no price or it was filled |
| `load_actual_mw`, `load_forecast_da_mw` | MW | Load, actual and day-ahead forecast |
| `solar_actual_mw`, `solar_forecast_da_mw` | MW | Solar (B16 types listed in the zone's `clean.solar_types`) |
| `wind_onshore_*_mw`, `wind_offshore_*_mw`, `wind_total_*_mw` | MW | `*` = `actual` or `forecast_da`. Total = onshore + offshore of the zone's configured `wind_types`, computed AFTER gap filling; missing type means missing total. GB_GBN total comes straight from OPSD |
| `temperature_2m_c`, `wind_speed_100m_ms`, `shortwave_radiation_wm2`, `cloud_cover_pct`, `precipitation_mm` | see section 8.3 | Zone mean of the 3 weather points (all 3 required). GB_GBN has none |
| `<value column>_filled` (16 columns) | boolean | True if that value was linearly interpolated (gap of at most `global.clean.max_fill_hours` = 2); `wind_total_*_filled` is true if a part was filled and the total has a value. Never true on a NULL |
| `built_at` | timestamptz | When the row was built |

Rules in short:
- **Hourly mean:** weighted by `resolution_minutes`; an hour counts only if its slot minutes add up to 60, else it is missing. More than one series on a slot, or more than 60 minutes in an hour, fails the build.
- **Weather alignment** (section 8.4): `shortwave_radiation` and `precipitation` take the raw value at T+1h (they describe the hour before their stamp); `temperature_2m`, `wind_speed_100m`, `cloud_cover` are the mean of the raw values at T and T+1h.
- **Gaps:** only gaps inside a series of at most 2 hours are filled and flagged; longer gaps stay NULL. NO_2 B18 (offshore) is ignored on purpose (zeros from 2025-08-25, see `config/zones.yaml`).
- **Three kinds of NULL**: leading (before the series starts, for example DE price 2015-01-01..04 = 95 h), interior (a real gap), trailing (not yet published, for example the newest 24 h of prices or 168 h of weather).

### 11.1 Verification (6 Nov 2026, `python -m pipelines.quality.clean_zone_hourly_verification`)

Row counts equal the expected hours: DK_1, DE, IT_NORD, NO_2 103,895 each; GB_GBN 50,399. Known answers: 2019-07-15 10:00 UTC DK_1 price 39.02, load 2,505.29, total wind 793.33; IT_NORD solar 928; DE price 2015-01-01 00:00..2015-01-04 22:00 NULL and unfilled (95 h); DE price at 2018-09-30 22:00 present with area DE_LU; DE October 2025 hourly prices equal the SQL average of the raw quarter-hours (max difference 6e-14 over 744 h); DE shortwave at 2019-07-15 10:00 (510.67 W/m2) equals the mean of the 3 raw values at 11:00. NULL counts per column, split into leading, interior and trailing, and the filled counts, are printed by the same command. A first build flagged 2 DK_1 forecast totals (2025-04-08 22:00, 23:00) as filled while NULL; fixed and covered by a test.

