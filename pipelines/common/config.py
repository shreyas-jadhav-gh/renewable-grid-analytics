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

    @property
    def quantity_windows(self) -> tuple[AreaWindow, ...]:
        """The area windows to use for load, generation and forecasts (prices use `entsoe_areas`)."""
        return self.quantities_areas or self.entsoe_areas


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
    global_ = GlobalConfig(
        opsd_last_complete_utc=parse_utc(g["opsd_last_complete_utc"]),
        opsd_csv_path=Path(g["opsd_csv_path"]),
        api_from=parse_utc(g["api_from"]),
        overlap_start=parse_utc(g["overlap_check"]["start"]),
        overlap_end=parse_utc(g["overlap_check"]["end"]),
        api_wins_on_overlap=bool(g["api_wins_on_overlap"]),
        mtu_15min_from=parse_utc(g["mtu_15min_from"]),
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
        )
        for z in raw["zones"]
    )
    logger.info("Loaded %d zones from %s", len(zones), path)
    return ZonesConfig(global_=global_, zones=zones)
