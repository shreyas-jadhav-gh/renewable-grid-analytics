"""Tests for the hourly chain (pipelines.orchestration.run_pipeline) with fake stages.

The real run log is used on TEMP tables made from sql/007 and sql/011 (rolled back); stages, Spark and the lock path are fakes or tmp paths.
No API, no Spark JVM. Every number is made up.
"""

import json
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.common.config import load_zones
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration import run_pipeline as rp
from pipelines.orchestration.run_pipeline import Context, SharedSpark, Stage, StageOutcome
from tests.ops_temp import TEMP, create_temp_ops_tables

CFG = load_zones()
NOW = datetime(2026, 11, 6, 17, 0, tzinfo=UTC)
NAMES = ["ingestion", "clean", "quality", "analytics"]


class FakeSession:
    def __init__(self) -> None:
        self.stopped = 0
        self.cache_cleared = 0
        self.catalog = self

    def clearCache(self) -> None:  # noqa: N802 - the Spark method name
        self.cache_cleared += 1

    def stop(self) -> None:
        self.stopped += 1


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    create_temp_ops_tables(c)
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


class Chain:
    """Fake stages that record what they saw, and a helper that runs the chain on the temp tables."""

    def __init__(self, conn: Connection, tmp_path: Path) -> None:
        self.conn, self.tmp_path = conn, tmp_path
        self.lock_path = tmp_path / "run.lock"
        self.calls: list[str] = []
        self.lock_seen: list[tuple[bool, bool]] = []  # (lock object says held, lock file exists) while each stage ran
        self.spark = SharedSpark(start=FakeSession)

    def stage(self, name: str, outcome: StageOutcome | Exception | None = None, uses_spark: bool = False) -> Stage:
        def run(ctx: Context) -> StageOutcome:
            self.calls.append(name)
            self.lock_seen.append((ctx.lock.held, self.lock_path.exists()))
            if uses_spark:
                ctx.spark.get()
            if isinstance(outcome, Exception):
                raise outcome
            return outcome or StageOutcome(0, "fine")

        return Stage(name, run)

    def stages(self, **outcomes: StageOutcome | Exception) -> list[Stage]:
        return [self.stage(n, outcomes.get(n), uses_spark=n != "ingestion") for n in NAMES]

    def go(self, stages: list[Stage], **kwargs) -> int:
        @contextmanager
        def begin() -> Iterator[Connection]:
            yield self.conn

        defaults = dict(
            lock_wait=timedelta(0), tables=TEMP, apply_ddl=False, ops_ready=lambda e: True, repo_root=self.tmp_path,
            spark_tmp_dir=None, spark=self.spark, lock_path=self.lock_path, log_file="logs/test.log",
        )
        return rp.run(CFG, NOW, ["prices"], [], "--test", None, begin, stages, **{**defaults, **kwargs})

    def runs(self) -> list[tuple]:
        return [tuple(r) for r in self.conn.execute(text(f"SELECT status, exit_code, entry_point, git_commit, message FROM {TEMP.runs} ORDER BY run_id"))]

    def stage_rows(self) -> list[tuple]:
        return [tuple(r) for r in self.conn.execute(text(f"SELECT seq, stage, status, exit_code, message, runtime_seconds, started_at IS NOT NULL FROM {TEMP.stages} ORDER BY run_id, seq"))]


@pytest.fixture
def chain(conn: Connection, tmp_path: Path) -> Chain:
    return Chain(conn, tmp_path)


# ---------- order, success ----------


def test_stages_run_in_order_and_every_stage_has_one_row(chain: Chain) -> None:
    assert chain.go(chain.stages()) == 0
    assert chain.calls == NAMES
    assert chain.runs()[0][:3] == ("ok", 0, "run_pipeline")
    rows = chain.stage_rows()
    assert [(r[0], r[1], r[2], r[3]) for r in rows] == [(1, "ingestion", "ok", 0), (2, "clean", "ok", 0), (3, "quality", "ok", 0), (4, "analytics", "ok", 0)]
    assert all(r[5] is not None and r[6] for r in rows)  # runtime and start time recorded


def test_series_behind_make_a_warning_but_exit_0(chain: Chain) -> None:
    assert chain.go(chain.stages(ingestion=StageOutcome(0, "x", behind=True))) == 0
    assert chain.runs()[0][:2] == ("warning", 0)


# ---------- failure policy ----------


def test_a_failed_stage_skips_every_later_one_and_exits_1(chain: Chain, caplog: pytest.LogCaptureFixture) -> None:
    bad = StageOutcome(1, "clean_zone_hourly returned exit code 1", proceed=False)
    assert chain.go(chain.stages(clean=bad)) == 1
    assert chain.calls == ["ingestion", "clean"]
    rows = {r[1]: r for r in chain.stage_rows()}
    assert rows["clean"][2:4] == ("failed", 1) and "previous good table stays in place" in rows["clean"][4]
    for name in ("quality", "analytics"):
        assert rows[name][2] == "skipped" and rows[name][3] is None and "skipped because clean failed" in rows[name][4] and not rows[name][6]
    assert chain.runs()[0][:2] == ("failed", 1)
    assert "previous good table stays in place" in caplog.text


def test_a_stage_that_raises_fails_and_skips_the_rest(chain: Chain) -> None:
    assert chain.go(chain.stages(quality=RuntimeError("boom"))) == 1
    assert chain.calls == ["ingestion", "clean", "quality"]
    rows = {r[1]: r for r in chain.stage_rows()}
    assert rows["quality"][2] == "failed" and "raised RuntimeError: boom" in rows["quality"][4]
    assert "two separate transactions" in rows["quality"][4]  # said exactly, not "previous tables stay"
    assert rows["analytics"][2] == "skipped"


@pytest.mark.parametrize("code", [3, 5])
def test_a_build_that_returns_3_or_5_is_a_failure_and_its_code_is_kept(chain: Chain, code: int) -> None:
    out = rp.builds_outcome("analytics", code)
    assert (out.exit_code, out.proceed) == (code, False)
    assert chain.go(chain.stages(clean=rp.builds_outcome("clean", code))) == 1
    assert {r[1]: r[3] for r in chain.stage_rows()}["clean"] == code
    assert chain.runs()[0][1] == 1  # the run's own exit code stays 1


HEAD = "partial: 12 of 40 chunks failed (5 of 12 groups)"


def partial_ingestion(behind: bool = False) -> StageOutcome:
    return StageOutcome(1, f"{HEAD}; 12 component/zone groups", proceed=True, behind=behind, partial=True, headline=HEAD)


def test_failed_ingestion_chunks_make_the_run_partial_exit_6_and_the_later_stages_still_run(chain: Chain) -> None:
    assert chain.go(chain.stages(ingestion=partial_ingestion())) == rp.EXIT_PARTIAL == 6
    assert chain.calls == NAMES
    rows = {r[1]: r for r in chain.stage_rows()}
    assert rows["ingestion"][2:4] == ("partial", 1) and HEAD in rows["ingestion"][4] and rows["analytics"][2] == "ok"
    status, code, _, _, message = chain.runs()[0]
    assert (status, code) == ("partial", 6) and message.startswith(HEAD + "; ingestion partial ")


def test_partial_beats_behind_and_a_failed_stage_beats_partial(chain: Chain) -> None:
    assert chain.go(chain.stages(ingestion=partial_ingestion(behind=True))) == 6
    assert chain.runs()[-1][:2] == ("partial", 6)
    bad = StageOutcome(1, "clean returned exit code 1", proceed=False)
    assert chain.go(chain.stages(ingestion=partial_ingestion(), clean=bad)) == 1
    status, code, _, _, message = chain.runs()[-1]
    assert (status, code) == ("failed", 1) and message.startswith(HEAD)  # the download count stays visible
    assert {r[1]: r[2] for r in chain.stage_rows()[-4:]} == {"ingestion": "partial", "clean": "failed", "quality": "skipped", "analytics": "skipped"}


def test_an_ordinary_ingestion_failure_exit_is_still_a_failed_stage(chain: Chain) -> None:
    """A stage that returns non-zero WITHOUT the partial flag (for example a crash reported as an outcome) is 'failed'."""
    assert chain.go(chain.stages(ingestion=StageOutcome(1, "db down", proceed=False))) == 1
    assert {r[1]: r[2] for r in chain.stage_rows()}["ingestion"] == "failed"


def test_the_stage_table_accepts_partial(chain: Chain) -> None:
    chain.go(chain.stages(ingestion=partial_ingestion()))
    assert chain.conn.execute(text(f"SELECT count(*) FROM {TEMP.stages} WHERE status = 'partial'")).scalar_one() == 1


def test_an_ingestion_stage_that_raises_skips_everything_after_it(chain: Chain) -> None:
    assert chain.go(chain.stages(ingestion=ConnectionError("db down"))) == 1
    assert chain.calls == ["ingestion"]
    assert [r[2] for r in chain.stage_rows()] == ["failed", "skipped", "skipped", "skipped"]


def test_skip_ingestion_records_a_skipped_row_and_runs_the_rest(chain: Chain) -> None:
    assert chain.go(chain.stages(), skip_ingestion=True) == 0
    assert chain.calls == ["clean", "quality", "analytics"]
    assert chain.stage_rows()[0][1:5] == ("ingestion", "skipped", None, "--skip-ingestion")


# ---------- the lock ----------


def test_the_lock_is_taken_once_held_by_every_stage_and_released_at_the_end(chain: Chain, monkeypatch: pytest.MonkeyPatch) -> None:
    taken = []
    real = rp.acquire_waiting
    monkeypatch.setattr(rp, "acquire_waiting", lambda lock, wait, **kw: (taken.append(1), real(lock, wait, **kw))[1])
    assert chain.go(chain.stages()) == 0
    assert len(taken) == 1
    assert chain.lock_seen == [(True, True)] * 4
    assert not chain.lock_path.exists()


def test_the_lock_is_released_after_a_failure_and_after_a_raising_stage(chain: Chain) -> None:
    chain.go(chain.stages(clean=RuntimeError("boom")))
    assert not chain.lock_path.exists()


def hold_lock_as_another_run(path: Path) -> None:
    """A live, recent lock: this test process's own pid counts as alive, so the chain sees 'another run is active'."""
    path.write_text(json.dumps({"pid": os.getpid(), "started_at": datetime.now(UTC).isoformat()}), encoding="utf-8")


def test_a_lock_held_for_the_whole_wait_exits_3_and_leaves_a_trace_row(chain: Chain) -> None:
    hold_lock_as_another_run(chain.lock_path)
    code = chain.go(chain.stages(), repo_root=REPO_ROOT)
    assert code == 3
    assert chain.calls == []
    (run,) = chain.runs()
    assert run[:3] == ("skipped_lock_held", 3, "run_pipeline")
    assert run[3] is not None and "another run is active" in run[4]  # git commit recorded, reason in the message
    assert chain.stage_rows() == []
    assert chain.lock_path.exists()  # the other run's lock is never removed


def test_housekeeping_runs_after_the_lock_and_not_when_the_lock_is_held(chain: Chain) -> None:
    spark_tmp = chain.tmp_path / "spark_tmp"
    old = spark_tmp / "spark-old"
    old.mkdir(parents=True)
    stamp = (NOW - timedelta(days=3)).timestamp()
    os.utime(old, (stamp, stamp))
    hold_lock_as_another_run(chain.lock_path)
    assert chain.go(chain.stages(), spark_tmp_dir=spark_tmp) == 3
    assert old.exists()  # lock not obtained: nothing deleted
    chain.lock_path.unlink()
    assert chain.go(chain.stages(), spark_tmp_dir=spark_tmp) == 0
    assert not old.exists() and spark_tmp.exists()  # lock obtained: the old directory goes, the temp dir itself stays


def test_a_missing_ops_schema_exits_4_and_writes_nothing(chain: Chain) -> None:
    assert chain.go(chain.stages(), ops_ready=lambda e: False) == 4
    assert chain.calls == [] and chain.runs() == [] and not chain.lock_path.exists()


# ---------- Spark ----------


def test_one_spark_session_serves_all_stages_and_is_stopped_once(chain: Chain) -> None:
    assert chain.go(chain.stages()) == 0
    assert chain.spark.started == 1  # clean, quality and analytics each called get(): one session
    assert chain.spark._session is None  # stopped


def test_the_session_is_stopped_even_when_a_stage_raises(chain: Chain) -> None:
    sessions: list[FakeSession] = []

    def start() -> FakeSession:
        sessions.append(FakeSession())
        return sessions[-1]

    chain.spark = SharedSpark(start=start)
    chain.go(chain.stages(quality=RuntimeError("boom")))
    assert len(sessions) == 1 and sessions[0].stopped == 1
    assert sessions[0].cache_cleared >= 2  # cached tables are dropped between stages


def test_no_session_is_started_when_no_stage_needs_one(chain: Chain) -> None:
    assert chain.go([chain.stage("ingestion")]) == 0
    assert chain.spark.started == 0


# ---------- run log details ----------


def test_an_earlier_unfinished_run_and_its_running_stage_are_marked_abandoned(chain: Chain) -> None:
    chain.conn.execute(text(f"INSERT INTO {TEMP.runs} (run_id, started_at, components, zones, args, status) VALUES (900, now(), 'x', 'all', '', 'running')"))
    chain.conn.execute(text(f"INSERT INTO {TEMP.stages} (run_id, seq, stage, status) VALUES (900, 1, 'clean', 'running')"))
    chain.go(chain.stages())
    statuses = {r[0]: r[1] for r in chain.conn.execute(text(f"SELECT run_id, status FROM {TEMP.runs}"))}
    assert statuses[900] == "abandoned"
    assert chain.conn.execute(text(f"SELECT status FROM {TEMP.stages} WHERE run_id = 900")).scalar_one() == "abandoned"


def test_the_stage_status_check_refuses_an_unknown_status(chain: Chain) -> None:
    from sqlalchemy.exc import IntegrityError

    chain.go(chain.stages())
    with pytest.raises(IntegrityError):
        chain.conn.execute(text(f"UPDATE {TEMP.stages} SET status = 'weird'"))


# ---------- dry run ----------


def test_a_dry_run_plans_and_writes_nothing(tmp_path: Path) -> None:
    try:
        engine = db.get_engine()
        with engine.connect() as c:
            before = c.execute(text("SELECT count(*), coalesce(max(run_id), 0) FROM ops.runs")).one()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable ({type(exc).__name__})")
    spark_tmp = tmp_path / "spark_tmp"
    old = spark_tmp / "spark-old"
    old.mkdir(parents=True)
    stamp = (datetime.now(UTC) - timedelta(days=3)).timestamp()
    os.utime(old, (stamp, stamp))
    lock_path = tmp_path / "run.lock"
    try:
        lines = rp.dry_run_lines(CFG, NOW, engine, ["prices"], ["DE"], False, lock_path, spark_tmp)
        after_skip = rp.dry_run_lines(CFG, NOW, engine, ["prices"], [], True, lock_path, spark_tmp)
        with engine.connect() as c:
            after = c.execute(text("SELECT count(*), coalesce(max(run_id), 0) FROM ops.runs")).one()
    finally:
        engine.dispose()
    assert tuple(before) == tuple(after)  # no run row
    assert old.exists() and not lock_path.exists()  # nothing deleted, no lock taken
    text_out = "\n".join(lines)
    assert "would delete 1 old Spark directories" in text_out and "spark-old" in text_out
    assert "Stage 1 ingestion:" in text_out and "Stage 4 analytics" in text_out
    assert any("skipped (--skip-ingestion)" in line for line in after_skip)


def test_dry_run_reports_a_held_lock_without_touching_it(tmp_path: Path) -> None:
    try:
        engine = db.get_engine()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable ({type(exc).__name__})")
    lock_path = tmp_path / "run.lock"
    hold_lock_as_another_run(lock_path)
    try:
        lines = rp.dry_run_lines(CFG, NOW, engine, ["prices"], [], True, lock_path, None)
    finally:
        engine.dispose()
    assert lines[0].startswith("Lock: HELD") and lock_path.exists()


def test_an_unknown_component_is_a_usage_error() -> None:
    with pytest.raises(SystemExit) as exc:
        rp.main(["--components", "nonsense"])
    assert exc.value.code == 2
