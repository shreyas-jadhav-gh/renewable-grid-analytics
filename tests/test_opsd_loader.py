"""Tests for pipelines.ingestion.opsd_loader.extract_long, using a tiny synthetic CSV (never the real file)."""

import logging
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pytest

from pipelines.common.config import AreaWindow, GlobalConfig, Zone, ZonesConfig
from pipelines.ingestion.opsd_loader import LONG_COLUMNS, extract_long


def _utc(h: int) -> datetime:
    return datetime(2019, 7, 15, h, 0, tzinfo=UTC)


def _cfg(*zones: Zone) -> ZonesConfig:
    """Synthetic config: complete up to 13:00 UTC on 2019-07-15."""
    g = GlobalConfig(
        opsd_last_complete_utc=_utc(13),
        opsd_csv_path=Path("unused.csv"),
        api_from=_utc(0), overlap_start=_utc(0), overlap_end=_utc(1),
        api_wins_on_overlap=True, mtu_15min_from=_utc(0),
    )
    return ZonesConfig(global_=g, zones=zones)


def _zone(zone_id: str, measures: dict[str, str], start: int = 10, end: int | None = None) -> Zone:
    return Zone(
        id=zone_id, role="core", opsd_measures=measures,
        entsoe_areas=(AreaWindow("X", _utc(start), None),),
        start=_utc(start), end=None if end is None else _utc(end),
    )


# Hours 09:00..15:00 UTC. The CET column is deliberately wrong-looking (+0200) and must be ignored.
CSV = """utc_timestamp,cet_cest_timestamp,IT_NORD_price_day_ahead,IT_NORD_AT_price_day_ahead,DK_1_wind_generation_actual,GB_GBN_price_day_ahead,UNUSED_col
2019-07-15T09:00:00Z,2019-07-15T11:00:00+0200,1.0,91.0,100.0,5.0,7
2019-07-15T10:00:00Z,2019-07-15T12:00:00+0200,39.02,92.0,793.33,6.0,7
2019-07-15T11:00:00Z,2019-07-15T13:00:00+0200,0.0,93.0,,7.0,7
2019-07-15T12:00:00Z,2019-07-15T14:00:00+0200,-5.5,94.0,910.85,8.0,7
2019-07-15T13:00:00Z,2019-07-15T15:00:00+0200,37.78,95.0,725.32,9.0,7
2019-07-15T14:00:00Z,2019-07-15T16:00:00+0200,50.0,96.0,111.0,10.0,7
2019-07-15T15:00:00Z,2019-07-15T17:00:00+0200,60.0,97.0,222.0,11.0,7
"""


@pytest.fixture
def csv_path(tmp_path: Path) -> Path:
    p = tmp_path / "opsd.csv"
    p.write_text(CSV, encoding="utf-8")
    return p


def _rows(df: pd.DataFrame, zone: str, measure: str) -> pd.DataFrame:
    return df[(df.zone_id == zone) & (df.measure == measure)].reset_index(drop=True)


def test_exact_column_match_ignores_border_price_and_unused_columns(csv_path: Path) -> None:
    cfg = _cfg(_zone("IT_NORD", {"price_day_ahead": "IT_NORD_price_day_ahead"}))
    out = extract_long(csv_path, cfg)
    assert list(out.columns) == LONG_COLUMNS
    assert set(out.source_column) == {"IT_NORD_price_day_ahead"}
    assert 91.0 not in out.value.to_numpy()  # IT_NORD_AT_price_day_ahead was not picked up


def test_missing_configured_column_raises_and_names_it(csv_path: Path) -> None:
    cfg = _cfg(_zone("IT_NORD", {"price_day_ahead": "IT_NORD_price_day_ahea"}))  # typo, no startswith rescue
    with pytest.raises(ValueError, match="IT_NORD_price_day_ahea"):
        extract_long(csv_path, cfg)


def test_cutoff_zone_start_and_last_complete_hour_are_inclusive(csv_path: Path) -> None:
    cfg = _cfg(_zone("IT_NORD", {"price_day_ahead": "IT_NORD_price_day_ahead"}, start=10))
    ts = extract_long(csv_path, cfg)["utc_timestamp"].tolist()
    assert ts[0] == pd.Timestamp(_utc(10))  # 09:00 is before the zone start
    assert ts[-1] == pd.Timestamp(_utc(13))  # last complete hour included, 14:00 and 15:00 dropped
    assert len(ts) == 4


def test_zone_end_is_excluded(csv_path: Path) -> None:
    cfg = _cfg(_zone("GB_GBN", {"price_day_ahead": "GB_GBN_price_day_ahead"}, start=10, end=12))
    out = extract_long(csv_path, cfg)
    assert out["utc_timestamp"].tolist() == [pd.Timestamp(_utc(10)), pd.Timestamp(_utc(11))]


def test_timestamps_are_utc_aware_and_exact(csv_path: Path) -> None:
    cfg = _cfg(_zone("DK_1", {"wind_generation": "DK_1_wind_generation_actual"}))
    out = extract_long(csv_path, cfg)
    assert str(out["utc_timestamp"].dt.tz) == "UTC"
    first = out.iloc[0]
    assert first.utc_timestamp == pd.Timestamp("2019-07-15T10:00:00Z")  # not shifted by the +0200 column
    assert first.value == 793.33


def test_empty_cells_skipped_and_zero_and_negative_kept_unchanged(csv_path: Path) -> None:
    cfg = _cfg(
        _zone("DK_1", {"wind_generation": "DK_1_wind_generation_actual"}),
        _zone("IT_NORD", {"price_day_ahead": "IT_NORD_price_day_ahead"}),
    )
    out = extract_long(csv_path, cfg)
    wind = _rows(out, "DK_1", "wind_generation")
    assert wind["utc_timestamp"].tolist() == [pd.Timestamp(_utc(h)) for h in (10, 12, 13)]  # 11:00 is empty
    assert wind.value.tolist() == [793.33, 910.85, 725.32]
    price = _rows(out, "IT_NORD", "price_day_ahead")
    assert price.value.tolist() == [39.02, 0.0, -5.5, 37.78]
    assert (price.zone_id == "IT_NORD").all() and (price.measure == "price_day_ahead").all()


def test_a_column_with_no_rows_logs_a_warning(csv_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    cfg = _cfg(_zone("DK_1", {"wind_generation": "DK_1_wind_generation_actual"}, start=14))
    with caplog.at_level(logging.WARNING, logger="pipelines.ingestion.opsd_loader"):
        out = extract_long(csv_path, cfg)
    assert out.empty
    assert any("DK_1_wind_generation_actual" in r.message and r.levelno == logging.WARNING for r in caplog.records)


def test_duplicate_hours_in_the_csv_are_refused(tmp_path: Path) -> None:
    p = tmp_path / "dup.csv"
    p.write_text(
        "utc_timestamp,A\n2019-07-15T10:00:00Z,1\n2019-07-15T10:00:00Z,2\n", encoding="utf-8"
    )
    cfg = _cfg(_zone("Z", {"price_day_ahead": "A"}))
    with pytest.raises(ValueError, match="duplicate"):
        extract_long(p, cfg)


def test_time_column_without_utc_marker_is_refused(tmp_path: Path) -> None:
    p = tmp_path / "naive.csv"
    p.write_text("utc_timestamp,A\n2019-07-15T10:00:00,1\n", encoding="utf-8")
    cfg = _cfg(_zone("Z", {"price_day_ahead": "A"}))
    with pytest.raises(ValueError, match="UTC"):
        extract_long(p, cfg)


# ---------- database write: needs a live PostgreSQL, uses a TEMP table, never the real one ----------

from collections.abc import Iterator  # noqa: E402

from sqlalchemy import text  # noqa: E402
from sqlalchemy.engine import Connection  # noqa: E402

from pipelines.common import db  # noqa: E402
from pipelines.ingestion.opsd_loader import configured_pairs, replace_rows  # noqa: E402

TEMP = "pg_temp.opsd_test"


@pytest.fixture
def conn() -> Iterator[Connection]:
    """A connection whose transaction is rolled back at the end; the temp table lives only inside it."""
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:  # no .env, DB down, wrong password: skip, but say why
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    c.exec_driver_sql(f"CREATE TEMP TABLE opsd_test (LIKE raw.opsd_hourly INCLUDING ALL)")
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


def _count(c: Connection, table: str = TEMP) -> int:
    return c.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()


def _cfg_two() -> ZonesConfig:
    return _cfg(
        _zone("DK_1", {"wind_generation": "DK_1_wind_generation_actual"}),
        _zone("IT_NORD", {"price_day_ahead": "IT_NORD_price_day_ahead"}),
    )


def test_write_stores_exact_values_and_rerun_does_not_duplicate(conn: Connection, csv_path: Path) -> None:
    cfg = _cfg_two()
    df = extract_long(csv_path, cfg)
    real_before = _count(conn, "raw.opsd_hourly")
    assert replace_rows(conn, df, configured_pairs(cfg), table=TEMP) == 7
    assert _count(conn) == 7
    assert replace_rows(conn, df, configured_pairs(cfg), table=TEMP) == 7
    assert _count(conn) == 7  # re-run replaced, did not add
    row = conn.execute(
        text(f"SELECT value, source_column, loaded_at, utc_timestamp FROM {TEMP} "
             "WHERE zone_id='DK_1' AND utc_timestamp='2019-07-15T10:00:00Z'")
    ).one()
    assert row.value == 793.33 and row.source_column == "DK_1_wind_generation_actual"
    assert row.loaded_at is not None
    assert _count(conn, "raw.opsd_hourly") == real_before  # the real table was never touched


def test_rerun_replaces_changed_values_and_removes_stale_rows(
    conn: Connection, csv_path: Path, tmp_path: Path
) -> None:
    cfg = _cfg_two()
    replace_rows(conn, extract_long(csv_path, cfg), configured_pairs(cfg), table=TEMP)
    # Second file: one value changed, and the 12:00 DK_1 wind cell is now empty.
    changed = tmp_path / "changed.csv"
    changed.write_text(
        CSV.replace("793.33", "800.0").replace("-5.5,94.0,910.85", "-5.5,94.0,"),
        encoding="utf-8",
    )
    replace_rows(conn, extract_long(changed, cfg), configured_pairs(cfg), table=TEMP)
    vals = {
        r.utc_timestamp.astimezone(UTC).hour: r.value
        for r in conn.execute(text(f"SELECT utc_timestamp, value FROM {TEMP} WHERE zone_id='DK_1'"))
    }
    assert vals == {10: 800.0, 13: 725.32}  # 12:00 gone, 11:00 still empty, 10:00 updated
    assert _count(conn) == 6


def test_a_series_with_no_rows_now_loses_its_stale_rows(conn: Connection, csv_path: Path) -> None:
    cfg = _cfg_two()
    replace_rows(conn, extract_long(csv_path, cfg), configured_pairs(cfg), table=TEMP)
    empty = pd.DataFrame(columns=LONG_COLUMNS)
    assert replace_rows(conn, empty, [("DK_1", "wind_generation")], table=TEMP) == 0
    assert _count(conn) == 4  # only IT_NORD price remains


def test_unsafe_table_names_are_refused() -> None:
    with pytest.raises(ValueError, match="unsafe"):
        replace_rows(None, pd.DataFrame(columns=LONG_COLUMNS), [], table="raw.opsd_hourly; drop table x")  # type: ignore[arg-type]
