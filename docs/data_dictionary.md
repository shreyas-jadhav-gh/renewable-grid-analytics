# Data Dictionary

**Project:** Renewable Grid Integration and Price Volatility Analytics
**Last updated:** 21 October 2026
**Status:** OPSD source columns inspected; derived metrics and flags defined (section 7) after the literature review. ENTSO-E API and Open-Meteo raw fields will be added when those layers are built.

## 1. Sources

| Source | Content | Period used | Access |
|---|---|---|---|
| Open Power System Data (OPSD), time series package, hourly, single-index CSV | Load, day-ahead price, wind and solar generation per zone | 2014-12-31 23:00 UTC to 2020-09-30 23:00 UTC | Free download, https://data.open-power-system-data.org/ |
| ENTSO-E Transparency Platform, Restful API | Load, generation by production type, day-ahead prices | Prices from 1 Sep 2020 (September 2020 is the overlap check), German prices for the whole period; actual load, actual generation by type (B16 solar, B18 wind offshore, B19 wind onshore) and day-ahead forecasts (load, wind, solar) for every zone over its whole range from 2015; OPSD validates these | Free, token granted 12 Oct 2026 |
| Open-Meteo, archive API | Wind speed, solar radiation | Matches grid data period | Free, no key for non-commercial use |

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

## 8. Licensing and reuse

Access to ENTSO-E data is free of charge under Regulation (EU) No 543/2013. Terms for reuse have varied over time, so the current Terms and Conditions must be read and cited. OPSD notes that most of its source data is not under an open licence. The repository is private, and raw data files are excluded from version control.
