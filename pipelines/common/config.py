"""Load config/zones.yaml into typed, timezone-aware objects.

Why: the zone list and all date ranges live in one YAML file, never in code. This module is the only
place that turns the file's text into datetimes, so every timestamp is UTC-aware and every range is
half-open [start, end).
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping

import yaml

logger = logging.getLogger(__name__)

# The measures we load from OPSD, in the vocabulary of docs/data_dictionary.md.
OPSD_MEASURES = ("price_day_ahead", "load_actual", "wind_generation", "solar_generation")

DEFAULT_ZONES_PATH = Path(__file__).resolve().parents[2] / "config" / "zones.yaml"

# Strict on purpose: YAML turns unquoted timestamps into naive or aware datetimes inconsistently,
# so we only accept quoted strings of exactly this shape.
_UTC_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def parse_utc(value: Any) -> datetime:
    """Parse a quoted ISO string such as "2020-09-30T22:00:00Z" to a timezone-aware UTC datetime.

    Raises ValueError for anything else (unquoted YAML datetimes, missing Z, offsets, dates only),
    because a silently wrong timezone would shift every hour in the dataset.
    """
    if not isinstance(value, str) or not _UTC_PATTERN.match(value):
        raise ValueError(
            f"Timestamp must be a quoted ISO string like '2020-09-30T22:00:00Z', got {value!r}"
        )
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def _parse_optional_utc(value: Any) -> datetime | None:
    """Parse an end bound, where null means 'ongoing'."""
    return None if value is None else parse_utc(value)


def _parse_api_flag(zone_id: str, value: Any) -> bool:
    """Read the optional per-zone `api` flag (default true); only a real YAML boolean is accepted.

    Why strict: a string such as "false" is truthy in Python, so it would silently keep API loading
    switched on for a zone that was meant to be skipped.
    """
    if value is None:
        return True
    if not isinstance(value, bool):
        raise ValueError(f"Zone {zone_id}: api must be true or false (unquoted), got {value!r}")
    return value


def _parse_sequence(zone_id: str, value: Any) -> int | None:
    """Read the optional per-area `sequence` (a whole number >= 1); missing means 'no filter'.

    Why strict: DE_LU has two parallel auctions per day in the API; a wrong or stringly-typed value
    would silently select the wrong one (or none).
    """
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"Zone {zone_id}: sequence must be a whole number >= 1, got {value!r}")
    return value


def _parse_ignore_sequences(zone_id: str, value: Any, sequence: Any) -> tuple[int, ...]:
    """Read the optional per-area `ignore_sequences` list (whole numbers >= 1, no repeats).

    Why strict: this list lets the loader drop rows, so a typo must not silently drop the wrong
    series. It may not contain the area's own `sequence`, which is the one being kept.
    """
    if value is None:
        return ()
    if not isinstance(value, list) or not value:
        raise ValueError(f"Zone {zone_id}: ignore_sequences must be a non-empty list of whole numbers, got {value!r}")
    for item in value:
        if isinstance(item, bool) or not isinstance(item, int) or item < 1:
            raise ValueError(f"Zone {zone_id}: ignore_sequences entries must be whole numbers >= 1, got {item!r}")
    if len(set(value)) != len(value):
        raise ValueError(f"Zone {zone_id}: ignore_sequences lists a sequence twice: {value!r}")
    if sequence in value:
        raise ValueError(f"Zone {zone_id}: sequence {sequence} cannot also be in ignore_sequences")
    return tuple(value)


def _parse_opsd_measures(zone_id: str, value: Any) -> Mapping[str, str]:
    """Validate a zone's measure -> OPSD column mapping.

    Why strict: a typo'd measure or a column used twice would silently load the wrong series into the
    raw layer, and nothing downstream could tell.
    """
    if not isinstance(value, dict) or not value:
        raise ValueError(f"Zone {zone_id}: opsd_measures must be a non-empty mapping")
    unknown = set(value) - set(OPSD_MEASURES)
    if unknown:
        raise ValueError(
            f"Zone {zone_id}: unknown measure(s) {sorted(unknown)}; allowed: {list(OPSD_MEASURES)}"
        )
    columns = list(value.values())
    if not all(isinstance(c, str) and c for c in columns):
        raise ValueError(f"Zone {zone_id}: every OPSD column name must be a non-empty string")
    if len(set(columns)) != len(columns):
        raise ValueError(f"Zone {zone_id}: the same OPSD column is mapped to two measures")
    return MappingProxyType(dict(value))


PSR_TYPES = ("B16", "B18", "B19")  # ENTSO-E production types we load: solar, wind offshore, wind onshore


def _parse_psr_types(zone_id: str, value: Any) -> tuple[str, ...]:
    """Read the optional per-zone `psr_types` list; missing means 'no generation request for this zone'.

    Why strict: a typo'd code would be sent to the API and come back empty, which the loader treats
    as 'this zone has no such series', so the series would silently never load.
    """
    if value is None:
        return ()
    if not isinstance(value, list) or not value:
        raise ValueError(f"Zone {zone_id}: psr_types must be a non-empty list, got {value!r}")
    unknown = [v for v in value if v not in PSR_TYPES]
    if unknown:
        raise ValueError(f"Zone {zone_id}: unknown psr_types {unknown}; allowed: {list(PSR_TYPES)}")
    if len(set(value)) != len(value):
        raise ValueError(f"Zone {zone_id}: psr_types lists a type twice: {value!r}")
    return tuple(value)


EXCEPTION_MEASURES = ("generation_actual",)  # the only measure whose consumption-series guard can be excepted
_EXCEPTION_KEYS = {"measure", "psr_type", "start", "end"}


def _parse_consumption_exceptions(zone_id: str, value: Any, psr_types: tuple[str, ...]) -> tuple[ConsumptionException, ...]:
    """Read the optional per-zone `consumption_exceptions` list (see ConsumptionException).

    Why strict: an exception switches off a safety guard, so a typo must fail loudly instead of
    widening it. Only known keys, a known measure, a production type the zone requests, a real
    range (start < end) and no two overlapping ranges for the same series are accepted.
    """
    if value is None:
        return ()
    if not isinstance(value, list) or not value:
        raise ValueError(f"Zone {zone_id}: consumption_exceptions must be a non-empty list, got {value!r}")
    found: list[ConsumptionException] = []
    for item in value:
        if not isinstance(item, dict) or set(item) != _EXCEPTION_KEYS:
            raise ValueError(f"Zone {zone_id}: each consumption_exceptions entry needs exactly the keys {sorted(_EXCEPTION_KEYS)}, got {item!r}")
        if item["measure"] not in EXCEPTION_MEASURES:
            raise ValueError(f"Zone {zone_id}: consumption_exceptions measure must be one of {list(EXCEPTION_MEASURES)}, got {item['measure']!r}")
        if item["psr_type"] not in psr_types:
            raise ValueError(f"Zone {zone_id}: consumption_exceptions psr_type {item['psr_type']!r} is not in the zone's psr_types {list(psr_types)}")
        entry = ConsumptionException(item["measure"], item["psr_type"], parse_utc(item["start"]), parse_utc(item["end"]))
        if entry.start >= entry.end:
            raise ValueError(f"Zone {zone_id}: consumption_exceptions start must be before end, got {item['start']} .. {item['end']}")
        for other in found:
            if (other.measure, other.psr_type) == (entry.measure, entry.psr_type) and entry.start < other.end and other.start < entry.end:
                raise ValueError(f"Zone {zone_id}: consumption_exceptions overlap for {entry.measure}/{entry.psr_type}")
        found.append(entry)
    return tuple(found)


_WEATHER_POINT_KEYS = {"point_id", "name", "lat", "lon"}
_POINT_ID = re.compile(r"^[a-z][a-z0-9_]*$")


def _is_number(value: Any) -> bool:
    """True for a real int/float (a YAML bool is an int in Python, so it is excluded explicitly)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _parse_weather_points(zone_id: str, value: Any) -> tuple[WeatherPoint, ...]:
    """Read the optional per-zone `weather_points` list; missing means 'no weather for this zone'.

    Why strict: a swapped lat/lon or a repeated id would load another place's weather under a point's
    name, and nothing downstream could tell. Only known keys, coordinates in range, ids that are safe
    to use in file names and unique within the zone are accepted.
    """
    if value is None:
        return ()
    if not isinstance(value, list) or not value:
        raise ValueError(f"Zone {zone_id}: weather_points must be a non-empty list, got {value!r}")
    found: list[WeatherPoint] = []
    for item in value:
        if not isinstance(item, dict) or set(item) != _WEATHER_POINT_KEYS:
            raise ValueError(f"Zone {zone_id}: each weather_points entry needs exactly the keys {sorted(_WEATHER_POINT_KEYS)}, got {item!r}")
        if not isinstance(item["point_id"], str) or not _POINT_ID.match(item["point_id"]):
            raise ValueError(f"Zone {zone_id}: weather point_id must be lowercase letters, digits and _, got {item['point_id']!r}")
        if not isinstance(item["name"], str) or not item["name"].strip():
            raise ValueError(f"Zone {zone_id}: weather point {item['point_id']}: name must be a non-empty string")
        if not _is_number(item["lat"]) or not -90 <= item["lat"] <= 90:
            raise ValueError(f"Zone {zone_id}: weather point {item['point_id']}: lat must be a number from -90 to 90, got {item['lat']!r}")
        if not _is_number(item["lon"]) or not -180 <= item["lon"] <= 180:
            raise ValueError(f"Zone {zone_id}: weather point {item['point_id']}: lon must be a number from -180 to 180, got {item['lon']!r}")
        if any(p.point_id == item["point_id"] for p in found):
            raise ValueError(f"Zone {zone_id}: weather point_id {item['point_id']!r} appears twice")
        found.append(WeatherPoint(item["point_id"], item["name"].strip(), float(item["lat"]), float(item["lon"])))
    return tuple(found)


def _parse_weather_settings(value: Any) -> tuple[str, int]:
    """Read `global.weather` -> (model, lag_days). Both are required: the model is pinned on purpose."""
    if not isinstance(value, dict) or set(value) != {"model", "lag_days"}:
        raise ValueError(f"global.weather needs exactly the keys ['lag_days', 'model'], got {value!r}")
    model, lag = value["model"], value["lag_days"]
    if not isinstance(model, str) or not model.strip():
        raise ValueError(f"global.weather.model must be a non-empty string, got {model!r}")
    if isinstance(lag, bool) or not isinstance(lag, int) or lag < 0:
        raise ValueError(f"global.weather.lag_days must be a whole number >= 0, got {lag!r}")
    return model.strip(), lag


def _whole_number(path: str, value: Any, low: int, high: int) -> int:
    """A YAML whole number within [low, high]; bools, floats and strings are refused."""
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"{path} must be a whole number from {low} to {high}, got {value!r}")
    return value


def _exact_keys(path: str, value: Any, keys: set[str]) -> dict[str, Any]:
    """Require a mapping with exactly these keys, so a typo cannot silently fall back to a default."""
    if not isinstance(value, dict) or set(value) != keys:
        raise ValueError(f"{path} needs exactly the keys {sorted(keys)}, got {value!r}")
    return value


def _parse_incremental(value: Any) -> IncrementalConfig:
    """Read `global.incremental`: look-back lengths, the stale-lock age and the freshness expectations.

    Why strict: these numbers decide how much history an unattended run re-fetches and when a series
    counts as 'behind'; a typo must stop the run, not change it quietly.
    """
    top = _exact_keys("global.incremental", value, {"lookback_days", "stale_lock_hours", "freshness"})
    look = _exact_keys("global.incremental.lookback_days", top["lookback_days"], {"prices", "quantities", "weather"})
    fresh = _exact_keys(
        "global.incremental.freshness", top["freshness"],
        {"day_ahead_expected_after_utc_hour", "actual_max_lag_hours", "weather_max_lag_days"},
    )
    return IncrementalConfig(
        lookback_prices=_whole_number("lookback_days.prices", look["prices"], 1, 60),
        lookback_quantities=_whole_number("lookback_days.quantities", look["quantities"], 1, 60),
        lookback_weather=_whole_number("lookback_days.weather", look["weather"], 1, 60),
        stale_lock_hours=_whole_number("stale_lock_hours", top["stale_lock_hours"], 1, 24),
        day_ahead_expected_after_utc_hour=_whole_number("freshness.day_ahead_expected_after_utc_hour", fresh["day_ahead_expected_after_utc_hour"], 0, 23),
        actual_max_lag_hours=_whole_number("freshness.actual_max_lag_hours", fresh["actual_max_lag_hours"], 1, 48),
        weather_max_lag_days=_whole_number("freshness.weather_max_lag_days", fresh["weather_max_lag_days"], 0, 10),
    )


SOLAR_TYPES = ("B16",)  # production types that count as solar in the clean layer
WIND_TYPES = ("B18", "B19")  # B19 = wind onshore, B18 = wind offshore


def _parse_zone_clean(zone_id: str, value: Any, psr_types: tuple[str, ...], api: bool) -> ZoneClean | None:
    """Read the per-zone `clean` block: which production types make up solar and wind in the clean layer.

    Why strict: this decides which series are summed into total wind. A typo or a type the zone does not
    request would silently drop (or invent) a part of the total. Required for zones loaded from the API;
    a zone without it (GB_GBN) takes its solar and total wind from OPSD.
    """
    if value is None:
        if api:
            raise ValueError(f"Zone {zone_id}: the clean block (solar_types, wind_types) is required for zones loaded from the API")
        return None
    value = _exact_keys(f"Zone {zone_id}: clean", value, {"solar_types", "wind_types"})
    parsed: dict[str, tuple[str, ...]] = {}
    for key, allowed in (("solar_types", SOLAR_TYPES), ("wind_types", WIND_TYPES)):
        items = value[key]
        if not isinstance(items, list):
            raise ValueError(f"Zone {zone_id}: clean.{key} must be a list (empty for 'none'), got {items!r}")
        unknown = [t for t in items if t not in allowed]
        if unknown:
            raise ValueError(f"Zone {zone_id}: clean.{key} {unknown} not allowed; allowed: {list(allowed)}")
        if len(set(items)) != len(items):
            raise ValueError(f"Zone {zone_id}: clean.{key} lists a type twice: {items!r}")
        missing = [t for t in items if t not in psr_types]
        if missing:
            raise ValueError(f"Zone {zone_id}: clean.{key} {missing} is not in the zone's psr_types {list(psr_types)}")
        parsed[key] = tuple(items)
    return ZoneClean(solar_types=parsed["solar_types"], wind_types=parsed["wind_types"])


def _parse_clean_settings(value: Any) -> CleanConfig:
    """Read `global.clean`: the longest interior gap (in hours) that may be interpolated."""
    top = _exact_keys("global.clean", value, {"max_fill_hours"})
    return CleanConfig(max_fill_hours=_whole_number("global.clean.max_fill_hours", top["max_fill_hours"], 0, 24))


def _parse_windows(zone_id: str, items: list[dict[str, Any]], key: str, allow_sequence: bool) -> tuple[AreaWindow, ...]:
    """Parse a list of area windows; `quantities_areas` may not carry auction-sequence settings."""
    windows = []
    for a in items:
        if not allow_sequence and ("sequence" in a or "ignore_sequences" in a):
            raise ValueError(f"Zone {zone_id}: {key} cannot have sequence or ignore_sequences (they are for prices)")
        windows.append(
            AreaWindow(
                a["area"],
                parse_utc(a["start"]),
                _parse_optional_utc(a["end"]),
                _parse_sequence(zone_id, a.get("sequence")),
                _parse_ignore_sequences(zone_id, a.get("ignore_sequences"), a.get("sequence")),
            )
        )
    return tuple(windows)


@dataclass(frozen=True)
class AreaWindow:
    """An ENTSO-E area valid over the half-open range [start, end). end=None means ongoing."""

    area: str
    start: datetime
    end: datetime | None
    # ENTSO-E auction sequence to request (classificationSequence position); None = send no filter.
    sequence: int | None = None
    # Sequences the loader may drop from an answer, but only after proving they only repeat the kept
    # series (see entsoe_prices.drop_ignored_sequences). Empty = none are tolerated.
    ignore_sequences: tuple[int, ...] = ()


@dataclass(frozen=True)
class ConsumptionException:
    """A known range where an actual-generation answer may carry a non-zero consumption (out) series.

    Why: ENTSO-E sometimes publishes an outBiddingZone series next to the generation series (IT_NORD
    wind onshore 2017-07..2018-12: it only fills hours where the generation series has no value, and
    the generation series alone matches OPSD). The loader normally refuses such an answer; inside
    [start, end) it loads the generation series, drops the consumption series and logs its energy.
    """

    measure: str
    psr_type: str
    start: datetime
    end: datetime


@dataclass(frozen=True)
class WeatherPoint:
    """A proxy location whose weather stands in for a zone (zone averages are built later, in the clean layer)."""

    point_id: str
    name: str
    lat: float
    lon: float


@dataclass(frozen=True)
class ZoneClean:
    """Which production types the clean layer sums for a zone (see _parse_zone_clean)."""

    solar_types: tuple[str, ...]  # [] = the zone has no solar series
    wind_types: tuple[str, ...]  # B19 -> wind onshore, B18 -> wind offshore; total wind sums exactly these


@dataclass(frozen=True)
class CleanConfig:
    """Settings shared by all zones for the clean layer."""

    max_fill_hours: int = 2  # an interior gap up to this long is interpolated and flagged; longer stays empty


@dataclass(frozen=True)
class Zone:
    """One bidding zone: its OPSD columns per measure, ENTSO-E areas and overall date range."""

    id: str
    role: str
    opsd_measures: Mapping[str, str]  # our measure name -> exact OPSD column name
    entsoe_areas: tuple[AreaWindow, ...]
    start: datetime
    end: datetime | None
    api: bool = True  # False = never load this zone from the ENTSO-E API (see zones.yaml)
    psr_types: tuple[str, ...] = ()  # production types requested for actual generation
    quantities_areas: tuple[AreaWindow, ...] = ()  # areas for load/generation/forecasts; empty = use entsoe_areas
    consumption_exceptions: tuple[ConsumptionException, ...] = ()  # narrow ranges where the consumption guard is relaxed
    weather_points: tuple[WeatherPoint, ...] = ()  # proxy locations for Open-Meteo; empty = no weather for this zone
    clean: ZoneClean | None = None  # solar / wind production types for the clean layer; None = take OPSD totals (GB_GBN)

    @property
    def quantity_windows(self) -> tuple[AreaWindow, ...]:
        """The area windows to use for load, generation and forecasts (prices use `entsoe_areas`)."""
        return self.quantities_areas or self.entsoe_areas


@dataclass(frozen=True)
class IncrementalConfig:
    """Settings of the incremental (daily/hourly) update run; see pipelines/orchestration."""

    lookback_prices: int = 3  # days re-fetched before the latest loaded price
    lookback_quantities: int = 7  # days re-fetched before the latest loaded load / generation / forecast
    lookback_weather: int = 10  # days re-fetched before the latest loaded weather hour
    stale_lock_hours: int = 2  # a run lock older than this is reported and cleared
    day_ahead_expected_after_utc_hour: int = 16  # from this UTC hour on, tomorrow's day-ahead data should exist
    actual_max_lag_hours: int = 6  # actual load / generation may trail 'now' by this much before it is 'behind'
    weather_max_lag_days: int = 1  # weather may trail its expected last hour by this many days


@dataclass(frozen=True)
class GlobalConfig:
    """Settings shared by all zones (handover, overlap window, 15-minute regime)."""

    opsd_last_complete_utc: datetime
    opsd_csv_path: Path  # relative to the repo root, or absolute
    api_from: datetime
    overlap_start: datetime
    overlap_end: datetime
    api_wins_on_overlap: bool
    mtu_15min_from: datetime
    weather_model: str = "era5"  # the ONE Open-Meteo model for the whole period (no 'best match' mixing)
    weather_lag_days: int = 6  # default weather end = today - this many days (ERA5 is ~5 days behind)
    incremental: IncrementalConfig = IncrementalConfig()
    clean: CleanConfig = CleanConfig()


@dataclass(frozen=True)
class ZonesConfig:
    """The whole parsed zones.yaml."""

    global_: GlobalConfig
    zones: tuple[Zone, ...]

    def zone(self, zone_id: str) -> Zone:
        """Return the zone with this id, or raise KeyError listing the valid ids."""
        for z in self.zones:
            if z.id == zone_id:
                return z
        raise KeyError(f"Unknown zone {zone_id!r}; known: {[z.id for z in self.zones]}")


def load_zones(path: Path | str | None = None) -> ZonesConfig:
    """Read and validate zones.yaml (default: config/zones.yaml in this repo)."""
    path = Path(path) if path else DEFAULT_ZONES_PATH
    with path.open(encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    g = raw["global"]
    weather_model, weather_lag_days = _parse_weather_settings(g.get("weather"))
    global_ = GlobalConfig(
        opsd_last_complete_utc=parse_utc(g["opsd_last_complete_utc"]),
        opsd_csv_path=Path(g["opsd_csv_path"]),
        api_from=parse_utc(g["api_from"]),
        overlap_start=parse_utc(g["overlap_check"]["start"]),
        overlap_end=parse_utc(g["overlap_check"]["end"]),
        api_wins_on_overlap=bool(g["api_wins_on_overlap"]),
        mtu_15min_from=parse_utc(g["mtu_15min_from"]),
        weather_model=weather_model,
        weather_lag_days=weather_lag_days,
        incremental=_parse_incremental(g.get("incremental")),
        clean=_parse_clean_settings(g.get("clean")),
    )

    zones = tuple(
        Zone(
            id=z["id"],
            role=z["role"],
            opsd_measures=_parse_opsd_measures(z["id"], z.get("opsd_measures")),
            entsoe_areas=_parse_windows(z["id"], z["entsoe_areas"], "entsoe_areas", allow_sequence=True),
            start=parse_utc(z["start"]),
            end=_parse_optional_utc(z["end"]),
            api=_parse_api_flag(z["id"], z.get("api")),
            psr_types=_parse_psr_types(z["id"], z.get("psr_types")),
            quantities_areas=_parse_windows(z["id"], z.get("quantities_areas") or [], "quantities_areas", allow_sequence=False),
            consumption_exceptions=_parse_consumption_exceptions(z["id"], z.get("consumption_exceptions"), _parse_psr_types(z["id"], z.get("psr_types"))),
            weather_points=_parse_weather_points(z["id"], z.get("weather_points")),
            clean=_parse_zone_clean(z["id"], z.get("clean"), _parse_psr_types(z["id"], z.get("psr_types")), _parse_api_flag(z["id"], z.get("api"))),
        )
        for z in raw["zones"]
    )
    logger.info("Loaded %d zones from %s", len(zones), path)
    return ZonesConfig(global_=global_, zones=zones)
