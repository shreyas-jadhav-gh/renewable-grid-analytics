# Data Dictionary

**Project:** Renewable Grid Integration and Price Volatility Analytics
**Last updated:** 6 November 2026
**Status:** OPSD source columns inspected; derived metrics and flags defined after the literature review and built in the analytics layer (sections 7 and 13). ENTSO-E raw tables are loaded (section 6.1). Open-Meteo weather is loaded into the raw layer and verified (section 8).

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
| DK_1 load is 0.0 MW for two hours | API `load_actual` is exactly 0.0 on 2019-05-01 15:00 and 16:00 UTC; OPSD has interpolated values there (see section 6.1, DK_1 row) | Kept as published; flagged `load_not_positive` (error) in `clean.quality_flags` |
| GB_GBN price placeholders | One hour at exactly 999 (2016-09-15 18:00 UTC, next to a genuine 960 on 2016-09-19) and two 24-hour runs of exactly 0.0 (2015-01-10 23:00 to 2015-01-11 22:00 and 2015-01-14 23:00 to 2015-01-15 22:00 UTC); currency unconfirmed | Kept as published; flagged `price_placeholder` and `price_zero_run` (warning) |
| DK_1 solar stuck at 284.59 MW | 26 hours in a row at exactly 284.59 MW in daylight, 2020-06-02 09:00 to 2020-06-03 10:00 UTC | Kept; flagged `stuck_value` (warning) |
| One-hour gap at the zone boundary | `DE_LU_price_day_ahead` is empty at 22:00 UTC on 30 Sep 2018 while the API has a value | Fill from the API |
| No German day-ahead price for 1 to 4 January 2015 | ENTSO-E day-ahead prices for `DE_AT_LU` start at 2015-01-04 23:00 UTC, so 95 hours (2015-01-01 00:00 to 2015-01-04 22:00 UTC) have no value. The January 2015 request returned data from that point on, so this is a source gap, not a loader gap | Leave empty and flag in the quality report; it is longer than the 2-hour fill limit, so no interpolation |
| Luxembourg and Austria in German quantities | OPSD `DE_` load, wind and solar exclude Luxembourg. API `DE_LU` includes it (load +1.0% in September 2020, 399 to 720 MW); `DE_AT_LU` includes Austria (load +13%, onshore wind forecast +23% on 2016-06-15). The API area `DE` (Germany only) equals the sum of the four control areas exactly | All German quantities (actual and forecast) are loaded from `DE` for the whole range, set in `config/zones.yaml` (`quantities_areas`); prices keep `DE_AT_LU` / `DE_LU` |
| German API vs OPSD, pilot windows | Hourly, API `DE` vs OPSD (ratio = API mean / OPSD mean). September 2020 (719 matched hours): load +2.05% (mean abs 1,196 MW, max 4,277 MW), wind -0.3% (63 MW, max 289 MW), solar -0.2% (43 MW, max 312 MW). June 2016 (720 hours load, 699 wind and solar): load +2.30% (1,239 MW, max 5,318 MW), wind +1.9% (109 MW, max 647 MW), solar -0.1% (108 MW, max 1,108 MW). Timing is aligned (mean of the four quarter-hours, no shift; solar correlation 1.0000 in September 2020). The load offset is not constant over the years (ratio 1.047 in 2015, 1.014 in 2019, 1.024 in 2020; table in section 6.1) | Documented difference between the two sources (OPSD validates the API). Our German series is API-only, so there is no OPSD-to-API step; both are stored as published, nothing is spliced or scaled. Cause not yet found |
| IT_NORD API vs OPSD, September 2020 | 719 matched hours: load -0.9% (mean abs 208 MW, max 416 MW), solar +0.7% (mean abs 17.8 MW, max 612 MW), wind at most 6 MW (90.7% of hours within 1 MW). June 2016 is exact. DK_1 and NO_2 are exact (0 MW) in both windows | Documented difference; the API is kept as published |
| DK_1 actual generation (B16, B18, B19) stops at 2026-11-04 07:45 UTC (noted 7 Nov 2026) | In `ops.freshness`, runs 1 to 18 (6 Nov 07:19 UTC to 7 Nov 04:56 UTC) all show the same newest value, 2026-11-04 07:45 UTC, for all three series, and all 18 runs mark them `behind`. The newest stored row in `raw.entsoe_quantities` is the same (07:45 UTC, B16 144,495 rows, B18 145,081, B19 145,125). The DK_1 quantities group of each run completed without a failed chunk in 17 of the 18 runs (run 13 failed during an internet outage), and DK_1 `load_actual` in the same runs advanced to 2026-11-07 03:00 UTC. The earlier 6 Nov observation (section 10) found the stop in the ENTSO-E answer itself; no new API call was made on 7 Nov | Expected until the source recovers: these three series are `behind` in every run and the run status is `warning`. Nothing is filled or corrected; the per-series limit is NOT raised (`freshness.overrides` stays empty) |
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
| DK_1 | Load, wind and solar match every year (ratios 0.9998 to 1.0000, within 1 MW in 100% of hours to rounding). A few single hours differ more (largest: 1,714 MW, load 2019). The largest is DK_1 load on 2019-05-01 15:00 UTC: the API holds 0.0 MW there (and at 16:00), OPSD holds 1,714.11 and 1,702.10 MW, which lie on the straight line between 1,726.12 (14:00) and 1,690.09 (17:00), a constant step of 12.01 MW, so OPSD interpolated the two hours. We keep the API's 0.0 (nothing is spliced) and the quality rule `load_not_positive` flags both hours as errors (section 12) |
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

Built in part C (6 Nov 2026) by `python -m pipelines.processing.build_analytics` from `clean.zone_hourly`, `clean.quality_flags` and `clean.anomaly_scores`; tables, rules and verification results are in section 13. Storage is UTC; "local" means the zone's own time zone (`timezone` in `config/zones.yaml`), because day-ahead auctions sell local delivery days. Still planned (not built): `shap_wind`, `shap_solar` (ML layer).

| Field | Definition | Unit | Basis |
|---|---|---|---|
| `residual_load_mw` | load - total wind - solar. NO_2 has no solar series: solar counts as 0 there. In a zone that has a solar series, a missing solar hour makes the value NULL (no silent zero) | MW | Standard way to relate price to renewables |
| `vre_share` | (total wind + solar) / load, same NO_2 rule. Not capped: DK_1 can exceed 1. NULL if load is NULL or not positive | fraction | OPSD has no hydro, so this is the variable renewable share, not the full renewable share |
| `share_band` | decile 1 to 10 of `vre_share` within each zone over the full period at build time: `least(10, ceil(10 * cume_dist))` among hours that have a share. Equal shares always get the same band (`ntile` would split ties arbitrarily). The bands shift when data are added | 1 to 10 | Effect is not linear in share [6] |
| `value_factor_wind`, `value_factor_solar` | (generation-weighted mean price) / (time-weighted mean price), both over the KPI hours where the price AND that technology's generation exist; per zone and local month or year. Only where the technology is material (`analytics.value_factors` in `zones.yaml`): wind for DK_1, DE, NO_2, GB_GBN; solar for DE, IT_NORD, GB_GBN. Other zones: NULL. Companion columns `_hours` (hours behind the ratio), `_mean_price_eur_mwh` (the denominator) and `_unstable` (true when the absolute mean price is below 10 EUR/MWh, `global.analytics.unstable_mean_price_eur_mwh`: the ratio is then unreliable; shown, never hidden) | ratio | Hirth (2013) [6] |
| `daily_volatility` | SAMPLE standard deviation of the KPI hourly prices of one LOCAL delivery day (23, 24 or 25 hours); NULL with fewer than 18 price hours (`min_hours_for_daily_volatility`). Monthly and yearly tables hold the mean over their days that have one | EUR/MWh | Volatility as an outcome [7] |
| `is_negative` | price < 0 (zero is not negative). NULL if the price is NULL | flag | Negative prices kept in every sample |
| `is_deep_negative` | price <= -100 (`global.analytics.deep_negative_eur_mwh`). NULL if the price is NULL | flag | Threshold used in Nicolosi (2010) [8] |
| `hour_utc`, `local_hour`, `local_date`, `local_weekday` (ISO, 1 = Monday), `local_month`, `local_year` | calendar fields; `local_date` is the delivery day. On the day summer time ends the local 02:00 hour occurs twice: the UTC timestamp is the key, not the local hour | | Conditions for negative prices; month-by-year effects |
| `price_mtu_minutes` | resolution of the source price rows before hourly averaging: 60, or 15 (taken per row, never from a date; see section 11). Carried from the clean table | minutes | Regime flag; hourly averages hide variation within the hour |
| `price_area` | `DE_AT_LU` until 2018-09-30 21:00 UTC, `DE_LU` from 22:00 (other zones: the zone id). Carried from the clean table | label | Regime flag for the German split |
| `has_error_flag`, `has_warning_flag` | any `clean.quality_flags` row of that severity for the hour, on any column | flag | Quality layer (section 12) |
| `is_anomaly` | Isolation Forest top share (section 12.3). NULL = the hour was not scored (a feature is missing): "not checked" is not "checked and normal". For review only, never used to delete data | flag | Liu, Ting & Zhou (2008) |

**GB_GBN prices:** they come from OPSD and their currency (EUR or GBP) is still unconfirmed. Every GB price column and price KPI in the analytics tables (`price_eur_mwh`, price mean, min, max, volatility, and the fixed -100 and 10 thresholds for deep-negative and unstable) carries that uncertainty; the column name says EUR/MWh only as the common label. Value factors are ratios of two prices in the same unit and are not affected.

**KPI hours:** hours without an error-severity flag. Every daily, monthly and yearly KPI leaves out the other hours (counted in `hours_excluded_error`); filled values count (they are marked in the clean layer). The hourly table keeps all hours.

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
| `status` | `running`, `ok`, `warning` (all chunks fine, but at least one series is behind), `partial` (since 7 Nov 2026: some downloads failed after their retries, everything else finished; the message starts `partial: 12 of 40 chunks failed (5 of 12 groups)`), `failed` (the run crashed; in the hourly chain also a stage failed or was refused), `abandoned` (the process ended without finishing; set by the next run) |
| `exit_code` | 0 for `ok` and `warning`, 6 for `partial`, 1 for `failed`. Before 7 Nov 2026 failed downloads gave `failed` and 1 (runs 13 and 14). Exit codes 3 (lock held) and 4 (ops schema missing) write no row in `run_incremental` |
| `git_commit`, `git_dirty` | `git rev-parse HEAD` and whether there were uncommitted changes; null if git is unavailable. Evidence that the code stayed frozen during the 7-day run |
| `host`, `pid`, `log_file`, `lock_notes`, `message` | Machine, process, text log path, a stale lock that was cleared, and a one-line summary |

`ops.run_items`, one row per run, component and zone: `window_start` / `window_end` (earliest start and latest end over the component's windows), `chunks_ok`, `chunks_empty`, `chunks_failed`, `rows_written` (rows replaced in the window, not net new rows), `revised_values`, `status` (`failed` if any chunk failed, `empty` if there was no chunk with data, `skipped` for weather that was not due, else `ok`) and `error_message` (for a `skipped` group it holds the reason, for example `not due: last success 3.2 h ago, interval 20 h`; counters are 0). A skipped group is never a failure and does not count as a successful fetch.

`revised_values` counts stored values inside the window whose number changed in the new answer (same key, different value, tolerance 1e-9). It is information only: the source revises actual load and generation, and re-publishes day-ahead forecasts, and the run never treats this as an error.

`ops.freshness`, one row per run and series: `latest_utc` (newest interval start loaded; null = never loaded), `expected_utc` (the threshold it should reach), `behind_hours` and `status`:
- `ok`, `behind`, or `absent` (never had a row; known for IT_NORD wind offshore actual and forecast and for NO_2 solar actual; not counted as behind).
- Thresholds (`global.incremental.freshness` in `config/zones.yaml`): day-ahead data (prices and forecasts) must reach 3 hours before the end of tomorrow from 16:00 UTC on, and the end of today before that; actual load and generation must be at most 6 hours old; weather at most 1 day older than its last expected hour. Any single series can get its own limit in hours in `global.incremental.freshness.overrides` (`"ZONE/measure"` or `"ZONE/generation_actual/B16"`; the most specific key wins); the map is empty (section 10.2).

**Trial results, 6 Nov 2026** (real runs, tree not yet committed, so `git_dirty` is true in both rows):

| | Run 1 (07:19 UTC, 237 s) | Run 2 (4 minutes later) |
|---|---|---|
| Groups ok / failed | 12 / 0 | 12 / 0 |
| Rows replaced in windows | 48,880 | 37,498 |
| Net new rows | prices +1,920 (+480 per zone = 5 days x 96 quarter-hours), quantities +9,057, weather 0 | prices 0, quantities +13 (DE +4, NO_2 +9), weather 0 |
| Revised values | 669 (quantities) | 17 (DE quantities) |
| Status | `warning`, exit 0 | `warning`, exit 0 |

Run 2 is not strictly "nothing changed" because the source kept publishing: the 13 new rows are quarter-hours that appeared between the two runs, and the 17 values are DE actuals that ENTSO-E revised. Prices and weather were identical. After both runs, 0 of the 414,187 price rows, 6,150,456 quantity rows and 6,207,840 weather rows older than the earliest window start had been touched (loaded_at unchanged). Freshness after both runs: 34 ok, 3 absent, 3 behind. The 3 behind are DK_1 actual generation B16, B18 and B19: the ENTSO-E answer itself ends at 2026-11-04 07:45 UTC, so this is a source lag (about 41 hours behind the threshold on 6 Nov), not a loader gap. A retried read timeout in run 2 (one attempt, 2.9 s backoff) did not affect the result.

### 10.1 Hourly chain: `ops.run_stages` and the new run states (`python -m pipelines.orchestration.run_pipeline`, `sql/011`)

The chain writes to the same `ops.runs` table (with `entry_point = 'run_pipeline'`; rows written by `run_incremental` carry `run_incremental`, older rows are NULL) and to one new table. `ops.run_items` and `ops.freshness` keep the ingestion detail of the same run.

`ops.runs.status` has one more value: `skipped_lock_held` (the chain could not get the run lock within `--lock-wait-minutes`, default 10; `exit_code` 3, `finished_at` = `started_at`, `message` says who held the lock, no stage rows). For chain runs `components` lists the ingestion components (`none` if `--skip-ingestion`).

`ops.run_stages`, one row per run and stage (also for skipped stages), key (`run_id`, `stage`):

| Column | Meaning |
|---|---|
| `seq`, `stage` | Order in the chain and name: `ingestion`, `clean`, `quality`, `analytics` |
| `status` | `running` (set at the start, so a crash leaves evidence), `ok`, `partial` (ingestion only, since 7 Nov 2026: some downloads failed, the stage finished; its exit code is 1), `failed`, `skipped`, `abandoned` (still `running` when the next run starts; set by that run) |
| `exit_code` | The stage's OWN exit code (clean, quality, analytics: 0, 1, 3 or 5; ingestion: 0 or 1). NULL if skipped or if the stage raised |
| `started_at`, `finished_at`, `runtime_seconds` | UTC times and the stage's runtime. `started_at` is NULL for a skipped stage |
| `message` | Summary, or the failure reason followed by which tables are still the previous good ones; for a skipped stage the reason (`skipped because clean failed`, `--skip-ingestion`) |

Exit codes of the chain: 0 all stages ok (a series 'behind' only makes the run status `warning`); 1 a stage failed or was refused, or the run crashed (status `failed`); 2 usage error; 3 run lock held for the whole wait; 4 `ops` schema missing; **6 partial** (since 7 Nov 2026): all stages finished, but some downloads failed after their retries (status `partial`). Before that date this case was exit 1 and status `failed`. Policy: failed ingestion chunks do not stop the chain (the ingestion stage is recorded `partial`); a stage that raises or returns non-zero skips every later stage. Precedence of the run status: `failed`, then `partial`, then `warning`, then `ok`. The message counts both levels, `partial: 12 of 40 chunks failed (5 of 12 groups)`, so a fully offline hour (`40 of 40 chunks failed (12 of 12 groups)`) stands out from one flaky download.

### 10.2 Per-series limits and the weather schedule (7 Nov 2026)

**Limits.** `python -m pipelines.orchestration.freshness_history [--since ISO --until ISO | --run-min N --run-max N]` (read-only) prints, per series, the number of runs and min / median / p95 / max of `age_h` (run start minus newest interval start) and `short_h` (expected minus newest, negative = ahead of the threshold), leaving out runs with failed download items and the first run after a gap of more than 3 h. Rule for a limit: `ceil(max age + 2 h)`, never below the default (actual 6 h). Result on the 14 usable runs of 6 Nov 2026 (runs 1 to 12, 15, 16; about 12 hours of history, so thin): max age 1.2 h (DE, IT_NORD, NO_2 load and generation), 1.6 h (NO_2 generation), 2.9 h (DK_1 load); all day-ahead series (prices, forecasts) at least 1.0 h ahead of their threshold; weather exactly 24 h ahead of its threshold. Every series stays within its default, so `freshness.overrides` is empty. DK_1 actual generation was behind in all 14 runs (age 47.6 to 59.2 h, still growing): a source stop (section 6), not a publishing delay, so no limit can be derived from it. Rerun the command for the 7-day window and tune the map from those numbers.

**Weather schedule.** ERA5 arrives about 6 days late, so weather is fetched only when due: a zone is fetched when its last successful weather fetch (`ops.run_items`, component `weather`, status `ok` or `empty`, newest `finished_at`) is at least `global.incremental.weather_min_interval_hours` old (20) or there is none. Otherwise its `run_items` row has status `skipped` and the run message says `N weather groups not due`. A failed zone stays due and is retried by the next hourly run; after a missed block of hours the first run that finds it due fetches it. `--force-weather` fetches regardless. Prices and quantities are still fetched every hour, and the clean, quality and analytics stages still run every hour. With hourly runs the interval means a fetch about every 21 hours, so now and then two fetches fall on one UTC day. The weather freshness limit (1 day) is unchanged; `tests/test_weather_due.py` replays hourly runs over ten days with the real configuration and finds no `behind` weather series at 20 h (the same replay does show `behind` hours at 30 h and above).

### 10.3 Startup DDL and open readers

Every hourly run applies the DDL files `sql/003` to `sql/005` and `sql/007` to `sql/012` before it starts (001, 002 and 006 are one-off). They are idempotent AND guarded by catalog checks (`DO` blocks: `to_regclass`, `pg_attribute`, `pg_constraint`), because `ALTER TABLE ... IF NOT EXISTS` takes an ACCESS EXCLUSIVE lock even when it changes nothing and would queue behind, then block, any open read transaction. `pipelines.common.db.apply_sql_file` also sets `lock_timeout` to 30 s for its transaction, so a blocked file fails with a message that names the file instead of hanging. `sql/012` allows the stage status `partial` and is a no-op once the constraint has it. Other statements the stages run: `TRUNCATE` only on the `*_staging` tables (`clean.zone_hourly_staging`, `clean.quality_flags_staging`, `clean.anomaly_scores_staging`, `analytics.zone_hourly_staging`, `analytics.zone_daily_staging`, `analytics.zone_monthly_staging`, `analytics.zone_yearly_staging`), so readers must not use them; final tables are replaced by `DELETE` + `INSERT` in one transaction; `VACUUM (ANALYZE)` is the plain kind. `tests/test_ddl_no_lock.py` applies every startup file while another session holds an open transaction that has read all tables.

**Real runs, 6 Nov 2026** (tree not yet committed, so `git_dirty` is true):

| Stage | Run 10 (14:01 UTC) | Run 11 |
|---|---|---|
| ingestion | 427.7 s, 37,858 rows replaced, 11 values revised | 453.9 s, 37,770 rows replaced, 63 values revised |
| clean | 149.5 s | 98.6 s |
| quality | 139.5 s | 101.2 s |
| analytics | 38.2 s | 29.0 s |
| whole run | 12 min 35 s | 11 min 23 s |

Both runs: all four stages `ok`, run status `warning`, exit 0; freshness 34 ok, 3 absent (known), 3 behind (DK_1 actual generation B16, B18, B19, newest 2026-11-04 07:45 UTC in the source answer, 48.3 h behind at run 10). Row counts of the clean and analytics tables did not change between the two runs. One Spark session served the three Spark stages.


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


## 12. Quality layer, part B: `clean.quality_flags`, `clean.anomaly_scores` and the quality report

Built by `python -m pipelines.quality.run_quality` (rules in Spark, Isolation Forest in scikit-learn, DDL `sql/009`). It reads `clean.zone_hourly` and never changes or deletes anything in it (each run compares a row count, the newest `built_at` and an exact checksum before and after). Flags and scores are for a person to review. It takes the same run lock as the incremental update and the clean build (waits up to 15 minutes) and is not part of the hourly run yet. Every threshold is in `config/zones.yaml` under `global.quality` (and a zone's own `quality` block), read and validated by `pipelines/common/config.py`; the SHA-256 of the settings is stored with each run.

### 12.1 Tables

| Table | Key | Content |
|---|---|---|
| `clean.quality_flags` | zone, hour, column, rule | One row per flagged value: `severity` (`error` impossible, `warning` suspicious, `info` often a real event), `value`, a short `detail`, `built_at`. `timestamptz`. Replaced in full on each run (staging, then one transaction) |
| `clean.anomaly_scores` | zone, hour | `anomaly_score` (higher = more unusual), `is_anomaly` (the highest 0.5 percent of the zone's scores), `model_version`. Only hours where every feature is present |
| `ops.quality_runs` | run | Start and end, status, git commit and dirty flag, SHA-256 of the thresholds, model versions, seconds per stage, report file |
| `ops.quality_report` | run, section, zone, column, rule, metric | The report in long form: `completeness` (present, filled, null_leading, null_interior, null_trailing), `rule_flags`, `severity_counts`, `anomalies`, `top_anomalies` (rank_01 to rank_10, score and a JSON of the values), `iforest_validation` |

The readable report is `logs/quality_report_<UTC>.md` (git-ignored); the table and the file are built from the same rows.

### 12.2 Rules and thresholds

Thresholds were chosen from the distributions of the clean table on 6 Nov 2026, after looking at how many hours each candidate would flag.

| Rule | Severity | What is flagged | Threshold |
|---|---|---|---|
| `negative_generation` | error | Solar or wind (actual or forecast) below 0 | none found |
| `load_not_positive` | error | Load (actual or forecast) of 0 or less | none found except DK_1 2019-05-01 15:00 and 16:00 UTC |
| `price_outside_limits` | error | Price outside the SDAC harmonised limits, both limits inclusive | -500 and +4000 EUR/MWh |
| `price_placeholder` | warning | Price exactly equal to a placeholder | 999 |
| `price_zero_run` | warning | Price exactly 0.0 for a run of hours (interpolated hours do not count) | 12 h |
| `stuck_value` | warning | The same value for a run of hours; empty and interpolated hours break a run; zero is skipped for price, solar, wind; for solar and wind the value must exceed 1 percent of the zone's maximum | price 12 h, load 4 h, wind 6 h, solar 12 h; IT_NORD wind exempt |
| `solar_at_night` | warning | Solar above 5 percent of its rolling 30-day maximum while radiation is 0 at T-1, T and T+1 | needs 168 h of history; not for GB_GBN (no weather) or NO_2 (no solar) |
| `spike_mad` | info | Robust z = distance from the rolling median / (1.4826 x rolling MAD) above 10, centred 168 h window, and at least 20 EUR/MWh (price) or 10 percent of the zone median (load, total wind) away; interpolated hours never | price, load, total wind |
| `forecast_gap` | info | Actual minus day-ahead forecast. Load: above 20 percent of the rolling 30-day mean. Wind and solar: above a percent of the rolling 30-day maximum actual (a capacity proxy) | DE 15, DK_1 30, IT_NORD solar 30, NO_2 wind 25; default 30; IT_NORD wind exempt |

**Price limits, source.** ACER Decision 02/2026 of 4 February 2026, Annex I, Article 3: reference maximum clearing price +4000 EUR/MWh and reference minimum -500 EUR/MWh for SDAC; Article 4 lets them move (maximum +500 EUR/MWh, minimum -100 EUR/MWh, after a price passes 70 percent of the limit in at least two market time units on at least two days within 30 days; announced 21 days ahead). ACER Decision 01/2023 of 10 January 2023, recital 82, states that 4000 and -500 were the values then applied. Before the 2022 increase the maximum was 3000 (Decision 04/2017); the date of the increase was not confirmed from the primary texts. No price in the data exceeds 999, and the lowest price is exactly -500.00 (DE, 2023-07-02 12:00 UTC, a legal price), so one pair of limits is used for the whole period.

**Forecast-gap thresholds are not comparable across zones.** The wind and solar thresholds were chosen per zone to flag about 1 percent of the zone's hours (0.4 to 1.4 percent), so the counts say nothing about which zone has the better forecasts.

**Spike counts are approximate.** Spark computes the median and MAD with `percentile_approx`; the exploration used exact pandas rolling medians. The counts differ by a few hours (for example DK_1 price: 515 in the pipeline, 516 exact; GB_GBN 108 against 104).

### 12.3 Isolation Forest

One model per zone (scikit-learn 1.9.1, 200 trees, `random_state` 42, whole history), features standardised, only hours with every feature present are scored. Features: price as a robust z-score (price minus its centred 30-day median, divided by 1.4826 x the 30-day MAD, the MAD at least 5 EUR/MWh), load, total wind, solar (not NO_2: no solar series), and hour of day and weekday as sine/cosine pairs. `is_anomaly` marks the highest 0.5 percent of the zone's scores. A high score is an unusual combination of values, not an error: the top hours are real market events (for example DE on 1 May 2026, price -499 EUR/MWh with 46.7 GW of solar).

**Price feature, alternatives tried** (exploration of 6 Nov 2026 with a scratch script, same settings). Share of each zone's top 0.5 percent anomalies that fall in 2021-22; hours in 2021-22 are 17 percent of all hours (GB_GBN has no data after 2020).

| Zone | raw price | minus 30-day rolling median | minus monthly mean | robust z (used) |
|---|---|---|---|---|
| DE | 27 percent | 10 | 15 | 6 |
| DK_1 | 10 | 1 | 1 | 0 |
| IT_NORD | 20 | 2 | 3 | 1 |
| NO_2 | 98 | 70 | 84 | 30 |

With the raw price the forest mostly flags the gas crisis (real market behaviour, not a data problem); the robust z-score removes most of that. NO_2 stays high: its 2021-22 prices were extreme relative to the surrounding month.

**Temporal features, tried and not adopted.** Added for price (robust z), load, total wind and (variant 1 only) solar: the absolute change from the previous hour and the rolling 6-hour standard deviation. The condition to adopt was no shift of the top anomalies towards dawn and dusk (hours where radiation at T-1, T, T+1 is neither all dark nor all light; 17 percent of all hours):

| Variant | dawn/dusk share of top 0.5 percent: DE | DK_1 | IT_NORD | GB_GBN 999 hour: rank | DK_1 zero-load hours: in top 0.5 percent, best rank |
|---|---|---|---|---|---|
| base (used) | 1 percent | 2 | 0 | 617 | 0 of 2, 1,112 |
| temporal, all four series | 17 | 13 | 11 | 8 | 1 of 2, 195 |
| temporal, price/load/wind only | 24 | 28 | 16 | 36 | 2 of 2, 5 |

The temporal variants do catch the two jump-type cases, which the rules already catch, but they lift dawn and dusk hours to or above their normal share, put daytime solar ramps at the top in DK_1 and IT_NORD, and make the night-solar cases rank worse. The base version was kept. The other known cases (GB_GBN zero runs, stuck and night solar) were in no variant among the top 0.5 percent.

### 12.4 Validation against the rule flags and what it means

Known cases = hours the rules flagged as error or warning. For each zone and rule, the report lists how many the forest ranks in its marked top share, top 10 and top 50 (run of 6 Nov 2026, 12:39 UTC):

| Zone | Known case (rule) | Cases | Scorable | In marked share | In top 50 | Best rank | Median rank |
|---|---|---|---|---|---|---|---|
| DK_1 | `load_not_positive` | 2 | 2 | 0 | 0 | 1,112 | 2,042 |
| DK_1 | `solar_at_night` | 31 | 31 | 0 | 0 | 16,721 | 40,665 |
| DK_1 | `stuck_value` | 40 | 40 | 0 | 0 | 7,968 | 38,880 |
| GB_GBN | `price_placeholder` | 1 | 1 | 0 | 0 | 617 | 617 |
| GB_GBN | `price_zero_run` | 48 | 48 | 0 | 0 | 876 | 4,021 |
| IT_NORD | `solar_at_night` | 6 | 6 | 0 | 0 | 57,987 | 67,733 |

None of the 128 known cases is among the forest's marked anomalies. Conclusion: **the forest complements the rules.** It finds unusual combinations of values (it is built for those), while persistent faults (stuck runs, zero runs, night solar) look normal one hour at a time and are caught by the rules. The validation rests on few known cases (one placeholder hour, two zero-load hours, six night-solar hours in IT_NORD), so it is evidence about the kind of fault the forest misses, not a precise measure of its accuracy.

### 12.5 Result of the first full run (6 Nov 2026, 12:39 UTC, `clean.zone_hourly` 465,979 rows, unchanged by the run)

| Zone | error | warning | info |
|---|---|---|---|
| DE | 0 | 0 | 2,302 |
| DK_1 | 2 | 71 | 3,401 |
| GB_GBN | 0 | 49 | 108 |
| IT_NORD | 0 | 6 | 655 |
| NO_2 | 0 | 0 | 4,209 |

10,803 flag rows in total (2 error, 126 warning, 10,675 info); 465,116 hours scored (DE 103,763; DK_1 103,613; GB_GBN 50,258; IT_NORD 103,713; NO_2 103,769), 2,328 marked. A second run reproduced the same counts. Runtime 109 s: start Spark and read 11.1 s, rules and flag staging 56.9 s, flag replace 0.2 s, Isolation Forest 7.2 s, scores written and replaced 18.0 s, report rows 14.0 s, VACUUM and unchanged-check 1.6 s. Completeness per zone and column (present, filled, leading, interior and trailing NULLs) is in the report.

## 13. Analytics layer (part C): `analytics.zone_hourly`, `zone_daily`, `zone_monthly`, `zone_yearly`

Built by `python -m pipelines.processing.build_analytics` (Spark; DDL `sql/010`; stage 4 of the hourly chain, section 10.1). A full rebuild each time: Spark writes the four `*_staging` tables, then ONE transaction replaces all four final tables, then `VACUUM (ANALYZE)`. The swap is refused (exit 5, nothing changed) if a staging table is empty, if the hourly rows per zone differ from `clean.zone_hourly`, or if the daily, monthly or yearly `hours_in_timeline` do not add up to those rows. It takes the same lock file as the other runs. Definitions of the derived fields: section 7.

| Table | One row per | Rows (6 Nov 2026) | Main content |
|---|---|---|---|
| `analytics.zone_hourly` | zone and UTC hour | 465,979 (= `clean.zone_hourly`) | price, load, total wind, solar and the two forecasts, residual load, `vre_share`, `share_band`, negative flags, local calendar, error / warning / anomaly flags |
| `analytics.zone_daily` | zone and local delivery day | 19,416 | mean / min / max price, `daily_volatility`, negative and deep-negative hours, mean `vre_share`, mean residual load, `hours_in_day` (23, 24 or 25), `hours_in_timeline`, `hours_with_price`, `hours_excluded_error` |
| `analytics.zone_monthly` | zone and local month | 641 | time-weighted mean price, mean daily volatility, negative hours, mean `vre_share`, value factors, completeness counts |
| `analytics.zone_yearly` | zone and local year | 54 | the same for the year (built from the hourly rows, not from the monthly ones) |

`hours_in_timeline` counts the hours a zone's timeline has inside the period; it is less than the full length on the first and last day (the timeline starts at 2015-01-01 00:00 UTC, which is 01:00 local, and ends at the newest hour any series has). Time-weighted mean price: every KPI hour counts once.

### 13.1 Verification (6 Nov 2026, `python -m pipelines.quality.analytics_verification`, read-only; all checks pass)

- **Hours:** all four tables account for the 465,979 `clean.zone_hourly` hours per zone. Every local day has 23, 24 or 25 hours; for every complete local year the day lengths add up to the real length of the year (`hours_in_day` sums), and the `hours_in_timeline` sums equal the hourly rows of that local year.
- **Negative-price hours** (counted on the hourly table, UTC calendar year, the definition of `sql/queries/03`): DE 211 in 2019; 246 from 2020-01-01 to 2020-09-30 22:00 UTC; 27 from 2018-09-30 22:00 UTC to the end of 2018; 576 in 2025 (equal to `sql/queries/03`). DK_1: 539 from 2015-01-01 to 2020-09-30 22:00 UTC. The year definition matters at the boundary: DE by UTC year / by local year is 133 / 134 (2018), 70 / 69 (2022) and 300 / 301 (2023), and equal in the other years from 2018 to 2025. The yearly table (local years) can therefore differ by one hour from a UTC-year count.
- **Error-flag exclusion:** 2 hours in the whole data have an error flag, both DK_1 hours with a price; they are left out of every DK_1 KPI, and neither is a negative-price hour (yearly negative and deep-negative hours equal the hourly counts). Hours without a price: DE 119, DK_1 25, GB_GBN 96, IT_NORD 144, NO_2 25.
- **Spot check** DK_1 2019-07-15 10:00 UTC: load 2,505.29, total wind 793.33 (the known values), solar 209.46, residual load 1,502.50 MW, `vre_share` 0.4003, `share_band` 4.
- **Share bands:** each of the 10 bands holds one tenth of a zone's hours with a share (band sizes differ by at most one hour; IT_NORD and NO_2 are exactly equal). Hours not scored by the Isolation Forest (`is_anomaly` NULL): DE 132, DK_1 282, GB_GBN 141, IT_NORD 182, NO_2 126.
- **Rebuild is reproducible:** a second full rebuild gave the same MD5 per table (without `built_at`).
- **Runtime:** 37.5 s for the first full rebuild (start Spark 4.6 s, plan 4.6 s, write hourly staging 18.5 s, daily 1.4 s, monthly 1.5 s, yearly 1.3 s, swap 3.3 s, VACUUM 0.4 s), 39.4 s for the second.

### 13.2 Value factors by local year (complete years 2015 to 2025)

\* = unstable (the mean price over the hours used is below 10 EUR/MWh in absolute value). GB_GBN ends in September 2020, so 2020 is a partial year for it. An empty cell means no value factor for that zone and technology. These are associations, not causes.

| Year | DK_1 wind | DE wind | DE solar | IT_NORD solar | NO_2 wind | GB_GBN wind | GB_GBN solar |
|---|---|---|---|---|---|---|---|
| 2015 | 0.859 | 0.857 | 0.970 | 1.015 | 1.012 | 0.963 | 1.061 |
| 2016 | 0.902 | 0.863 | 0.922 | 0.948 | 0.993 | 0.966 | 0.947 |
| 2017 | 0.879 | 0.819 | 0.924 | 0.948 | 0.997 | 0.997 | 0.938 |
| 2018 | 0.899 | 0.858 | 0.985 | 1.002 | 0.984 | 0.994 | 0.983 |
| 2019 | 0.903 | 0.871 | 0.927 | 0.986 | 1.002 | 0.979 | 0.961 |
| 2020 | 0.760 | 0.829 | 0.804 | 0.883 | 1.073* | 0.961 | 0.947 |
| 2021 | 0.863 | 0.859 | 0.779 | 0.848 | 1.023 |  |  |
| 2022 | 0.757 | 0.737 | 0.944 | 1.026 | 0.883 |  |  |
| 2023 | 0.793 | 0.839 | 0.758 | 0.855 | 0.909 |  |  |
| 2024 | 0.783 | 0.838 | 0.589 | 0.895 | 0.915 |  |  |
| 2025 | 0.845 | 0.884 | 0.516 | 0.819 | 0.903 |  |  |

Germany: wind and solar are below 1 in all 12 local years of the yearly table (2015 to 2026, 2026 partial), and the solar value factor falls over the years (linear slope -0.041 per year); 2022, the gas-price crisis year, is a break in that decline (0.944). 9 of NO_2's 143 months are flagged unstable, none in the other zones.
