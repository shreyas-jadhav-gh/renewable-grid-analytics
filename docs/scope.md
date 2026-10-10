# Project Scope

**Project:** Renewable Grid Integration and Price Volatility Analytics
**Programme:** M.Tech (AIML), Symbiosis Institute of Technology, Pune
**Courses:** Data Engineering Essentials + Exploratory Data Analysis (common capstone)
**Last updated:** 10 October 2026 (revised after inspecting the actual OPSD file)

## 1. Unit of analysis: bidding zones

Electricity prices in Europe are set per **bidding zone**, not per country. Germany and Luxembourg share one zone (`DE_LU`), Denmark has two (`DK_1`, `DK_2`), and Norway and Sweden have several each. This project compares **zones**.

## 2. Selected zones

| Zone | Grid character | Usable OPSD coverage |
|---|---|---|
| `DK_1` (West Denmark) | Very wind-heavy | Jan 2015 to Sep 2020 |
| `DE` (Germany) | Wind, solar and coal; Europe's largest market | Jan 2015 to Sep 2020 (see 4.2 for how price is stitched) |
| `IT_NORD` (Northern Italy) | Solar and gas | Jan 2015 to Sep 2020 |
| `NO_2` (Southern Norway) | Hydro-dominated price contrast | Jan 2015 to Sep 2020 (price, load, small wind only) |
| `GB_GBN` (Great Britain) | Offshore wind and gas | Jan 2015 to Sep 2020 |

## 3. Data sources and period

| Layer | Source | Period | Role |
|---|---|---|---|
| Batch history | Open Power System Data, hourly time series CSV | 2015 to 30 Sep 2020 | Historical baseline; pipeline development |
| Recent and live data | ENTSO-E Transparency Platform (REST API) | Oct 2020 onwards | Gap to the present; scheduled pulls; full generation mix |
| Weather | Open-Meteo archive API | Matches grid data period | Wind speed and solar radiation |

ENTSO-E API access has been requested and is pending. Manual CSV download from the ENTSO-E website is the fallback.

## 4. Findings from inspecting the OPSD file

### 4.1 Structure and integrity
- 50,401 rows x 300 columns, hourly, 2014-12-31 23:00 UTC to 2020-09-30 23:00 UTC (about 130 MB).
- Timestamp integrity is clean: no duplicate timestamps and no missing hours. The local-time column handles daylight saving correctly. UTC is used as the master timestamp.
- Only four kinds of variable exist per zone: actual load, day-ahead price, wind generation (total, onshore, offshore) and solar generation, plus forecasts, installed capacity and normalised profile columns for some zones. **There is no hydro, nuclear, coal or gas generation in this file.**
- Consequence: from OPSD the renewable metric is the **wind + solar share of load** (variable renewable share), not the full renewable share. The complete generation mix comes from the ENTSO-E API.

### 4.2 Germany and Austria price series
- `AT_price_day_ahead` is valid until 2018-10-02 21:00 UTC and `DE_LU_price_day_ahead` starts at 2018-09-30 23:00 UTC. They overlap for 47 hours, and the values differ in that overlap, as expected for two separate zones after the split.
- Germany's national columns (`DE_load_actual_entsoe_transparency`, `DE_solar_generation_actual`, `DE_wind_generation_actual`) are complete for the whole period (0.0 to 0.2% missing), so only the **price** is split.
- Plan: use the `AT` price column up to the October 2018 split and the `DE_LU` price after it. Stitched this way, German-area price is 0.12% missing. Before the split, Germany and Austria were believed to share one zone with Luxembourg; this must be cross-checked against ENTSO-E before relying on it.
- Caveat: `DE_` national columns exclude Luxembourg, while `DE_LU` includes it.

### 4.3 Zone-specific observations
| Zone | Observation |
|---|---|
| `DK_1` | Cleanest zone. 15 missing price hours. 539 negative-price hours in total. |
| `DE` | Negative-price hours (DE_LU) rise from 27 in late 2018 to 211 in 2019 and 246 in Jan to Sep 2020. |
| `IT_NORD` | Price never goes below 0.00. Wind is negligible (max 98 MW), so solar is its renewable signal. 136 missing price hours. |
| `NO_2` | No solar column. Wind is small (max about 1.1 GW). 15 missing price hours. Hydro, its main source, is not in OPSD. |
| `GB_GBN` | 111 missing price hours. Extreme values in Sept 2016 (up to 999). Two 24-hour stretches of exactly 0.0 on 10 and 14 January 2015, likely placeholders. Price currency to be checked in the OPSD documentation (likely GBP rather than EUR). |

### 4.4 Columns excluded
`HR_solar_generation_actual` (100% missing), `PL_solar_generation_actual` (91.7%), `PT_wind_generation_actual` (94.3%).

## 5. Open items to verify
- Whether Great Britain continues to report to ENTSO-E after 2020; if not, `GB_GBN` stays a historical comparison zone.
- The GB price currency, and whether the 999 spikes and the 0.0 stretches are real or data artefacts.
- That the stitched German price series is consistent with ENTSO-E data.
- Completeness of ENTSO-E data for the selected zones from Oct 2020 onwards once API access is granted.

## 6. Environment
- PostgreSQL 18.6 (local), database `grid_analytics`
- Python virtual environment; packages pinned in `requirements.txt`
