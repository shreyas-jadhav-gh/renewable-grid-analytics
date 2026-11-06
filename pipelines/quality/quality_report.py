"""The quality report of a run (quality layer, part B): rows for ops.quality_report and the readable markdown file.

Both outputs come from ONE list of ReportRow, so the table and the file cannot disagree. The rows are read from the finished tables
(clean.zone_hourly, clean.quality_flags, clean.anomaly_scores) with SQL; the validation and top-anomaly rows come from the pandas
frames of the Isolation Forest step. Nothing here changes data.

Section vocabulary (see sql/009_clean_quality.sql): completeness, rule_flags, severity_counts, anomalies, top_anomalies, iforest_validation.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from pipelines.processing.hourly_rules import VALUE_COLUMNS
from pipelines.quality.clean_zone_hourly_verification import null_classes

logger = logging.getLogger(__name__)

SEVERITIES = ("error", "warning", "info")
NULL_CLASSES = ("null_leading", "null_interior", "null_trailing")


@dataclass(frozen=True)
class ReportRow:
    """One line of ops.quality_report; key fields that do not apply are ''."""

    section: str
    zone_id: str
    metric: str
    value_num: float | None = None
    value_text: str | None = None
    column_name: str = ""
    rule: str = ""

    def as_params(self, run_id: int) -> tuple:
        return (run_id, self.section, self.zone_id, self.column_name, self.rule, self.metric, self.value_num, self.value_text)


# --- building the rows ---------------------------------------------------------------------------------


def completeness_rows(engine: Engine) -> list[ReportRow]:
    """Per zone and value column: hours with a value (present), interpolated hours (filled), and the NULLs split into leading, interior, trailing."""
    parts = [f"SELECT zone_id, '{c}' AS col, count({c}) AS present, count(*) FILTER (WHERE {c}_filled) AS filled FROM clean.zone_hourly GROUP BY zone_id" for c in VALUE_COLUMNS]
    with engine.connect() as conn:
        present = pd.read_sql(text(" UNION ALL ".join(parts)), conn)
    classes = null_classes(engine).rename(columns={"leading": "null_leading", "interior": "null_interior", "trailing": "null_trailing"})
    merged = present.merge(classes[["zone_id", "col", *NULL_CLASSES]], on=["zone_id", "col"], how="left").fillna(0)
    rows = []
    for r in merged.sort_values(["zone_id", "col"]).itertuples(index=False):
        for metric in ("present", "filled", *NULL_CLASSES):
            rows.append(ReportRow("completeness", r.zone_id, metric, float(getattr(r, metric)), column_name=r.col))
    return rows


def flag_rows(conn: Connection) -> list[ReportRow]:
    """Flagged hours per zone, column and rule, and flagged values per zone and severity."""
    rows = [
        ReportRow("rule_flags", z, "hours", float(n), column_name=c, rule=r)
        for z, c, r, n in conn.exec_driver_sql("SELECT zone_id, column_name, rule, count(*) FROM clean.quality_flags GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
    ]
    seen = {(z, s): n for z, s, n in conn.exec_driver_sql("SELECT zone_id, severity, count(*) FROM clean.quality_flags GROUP BY 1, 2")}
    zones = [z for (z,) in conn.exec_driver_sql("SELECT DISTINCT zone_id FROM clean.zone_hourly ORDER BY 1")]
    rows += [ReportRow("severity_counts", z, s, float(seen.get((z, s), 0))) for z in zones for s in SEVERITIES]
    return rows


def anomaly_rows(conn: Connection) -> list[ReportRow]:
    """Per zone: hours scored, hours marked is_anomaly, and the lowest score that is marked (the threshold)."""
    sql = ("SELECT zone_id, count(*), count(*) FILTER (WHERE is_anomaly), min(anomaly_score) FILTER (WHERE is_anomaly) "
           "FROM clean.anomaly_scores GROUP BY zone_id ORDER BY zone_id")
    rows: list[ReportRow] = []
    for zone, scored, marked, threshold in conn.exec_driver_sql(sql):
        rows += [ReportRow("anomalies", zone, "scored_hours", float(scored)), ReportRow("anomalies", zone, "anomaly_hours", float(marked)),
                 ReportRow("anomalies", zone, "score_threshold", None if threshold is None else float(threshold))]
    return rows


def top_rows(top: pd.DataFrame) -> list[ReportRow]:
    """The top anomalies per zone: value_num = score, value_text = JSON with the UTC hour and the values."""
    rows = []
    for r in top.itertuples(index=False):
        values = {
            "utc_hour": pd.Timestamp(r.utc_timestamp).strftime("%Y-%m-%d %H:%M"),
            "price_eur_mwh": _num(r.price_eur_mwh), "load_actual_mw": _num(r.load_actual_mw),
            "wind_total_actual_mw": _num(r.wind_total_actual_mw), "solar_actual_mw": _num(r.solar_actual_mw),
        }
        rows.append(ReportRow("top_anomalies", r.zone_id, f"rank_{int(r.rank):02d}", float(r.anomaly_score), json.dumps(values)))
    return rows


def validation_rows(validation: pd.DataFrame) -> list[ReportRow]:
    """The forest's hits among the rules' known cases, one row per zone, rule and metric."""
    rows = []
    for r in validation.to_dict("records"):
        for metric in ("cases", "scorable", "in_top_share", "in_top_10", "in_top_50", "best_rank", "median_rank"):
            value = r.get(metric)
            rows.append(ReportRow("iforest_validation", r["zone_id"], metric, None if value is None or pd.isna(value) else float(value), rule=r["rule"]))
    return rows


def _num(value) -> float | None:
    return None if value is None or pd.isna(value) else round(float(value), 4)


def build_rows(engine: Engine, validation: pd.DataFrame, top: pd.DataFrame) -> list[ReportRow]:
    with engine.connect() as conn:
        return completeness_rows(engine) + flag_rows(conn) + anomaly_rows(conn) + validation_rows(validation) + top_rows(top)


# --- writing --------------------------------------------------------------------------------------------


def store_rows(conn: Connection, run_id: int, rows: Sequence[ReportRow]) -> None:
    """Insert the rows of this run into ops.quality_report (on the caller's transaction)."""
    conn.exec_driver_sql(
        "INSERT INTO ops.quality_report (quality_run_id, section, zone_id, column_name, rule, metric, value_num, value_text) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        [r.as_params(run_id) for r in rows],
    )


# --- the readable report --------------------------------------------------------------------------------


def _by_zone(rows: Sequence[ReportRow], section: str) -> Mapping[str, list[ReportRow]]:
    out: dict[str, list[ReportRow]] = defaultdict(list)
    for r in rows:
        if r.section == section:
            out[r.zone_id].append(r)
    return out


def _table(headers: Sequence[str], body: Sequence[Sequence[object]]) -> list[str]:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in body]
    return lines + [""]


def _int(value: float | None) -> str:
    return "" if value is None else f"{int(round(value)):,}"


def render_markdown(rows: Sequence[ReportRow], header: Mapping[str, object], stages: Mapping[str, float]) -> str:
    """The report as markdown. `header`: run facts (id, started, commit, dirty, thresholds sha, model versions); `stages`: seconds per stage."""
    out = ["# Quality report", ""]
    out += [f"- **{k}:** {v}" for k, v in header.items()]
    out += ["", "Flags and scores never change or delete data; they are for a person to review. Times are UTC.", ""]

    out += ["## Runtime", ""] + _table(["stage", "seconds"], [(k, f"{v:.1f}") for k, v in stages.items()] + [("total", f"{sum(stages.values()):.1f}")])

    sev = _by_zone(rows, "severity_counts")
    out += ["## Flags by severity (values flagged)", ""]
    out += _table(["zone", *SEVERITIES], [(z, *[_int(next((r.value_num for r in rs if r.metric == s), 0)) for s in SEVERITIES]) for z, rs in sorted(sev.items())])

    out += ["## Flags by rule (flagged hours)", ""]
    flags = [r for r in rows if r.section == "rule_flags"]
    out += _table(["zone", "column", "rule", "hours"], [(r.zone_id, r.column_name, r.rule, _int(r.value_num)) for r in flags]) if flags else ["No rule flagged anything.", ""]

    out += ["## Isolation Forest", ""]
    an = _by_zone(rows, "anomalies")
    out += _table(
        ["zone", "scored hours", "marked", "score threshold"],
        [(z, _int(_m(rs, "scored_hours")), _int(_m(rs, "anomaly_hours")), "" if _m(rs, "score_threshold") is None else f"{_m(rs, 'score_threshold'):.3f}") for z, rs in sorted(an.items())],
    )
    val = [r for r in rows if r.section == "iforest_validation"]
    out += ["### Known cases among the forest's top anomalies", "",
            "Known cases are the hours the rules flagged as an error or a warning. The forest is not built to find persistent faults (a stuck run or a "
            "night-solar hour looks normal one hour at a time), so low numbers here are expected. The check rests on few cases in some zones: read the counts.", ""]
    keyed: dict[tuple[str, str], dict[str, float | None]] = defaultdict(dict)
    for r in val:
        keyed[(r.zone_id, r.rule)][r.metric] = r.value_num
    out += _table(
        ["zone", "known case (rule)", "cases", "scorable", "in marked share", "in top 10", "in top 50", "best rank", "median rank"],
        [(z, rule, _int(m.get("cases")), _int(m.get("scorable")), _int(m.get("in_top_share")), _int(m.get("in_top_10")), _int(m.get("in_top_50")),
          _int(m.get("best_rank")), _int(m.get("median_rank"))) for (z, rule), m in sorted(keyed.items())],
    ) if keyed else ["No rule produced a known case.", ""]

    out += ["## Completeness", "", "Hours per value column: with a value (present), interpolated (filled, at most 2 h), and empty before the series starts (leading), "
            "inside it (interior) or after its last value (trailing). Only columns with any empty or filled hour are listed.", ""]
    comp: dict[tuple[str, str], dict[str, float | None]] = defaultdict(dict)
    for r in rows:
        if r.section == "completeness":
            comp[(r.zone_id, r.column_name)][r.metric] = r.value_num
    shown = [(k, m) for k, m in sorted(comp.items()) if any((m.get(x) or 0) > 0 for x in ("filled", *NULL_CLASSES))]
    out += _table(["zone", "column", "present", "filled", "leading", "interior", "trailing"],
                  [(z, c, _int(m.get("present")), _int(m.get("filled")), _int(m.get("null_leading")), _int(m.get("null_interior")), _int(m.get("null_trailing"))) for (z, c), m in shown])

    out += ["## Top anomalies per zone", ""]
    for z, rs in sorted(_by_zone(rows, "top_anomalies").items()):
        out += [f"### {z}", ""]
        body = []
        for r in sorted(rs, key=lambda x: x.metric):
            v = json.loads(r.value_text or "{}")
            body.append((r.metric[5:].lstrip("0"), v.get("utc_hour", ""), f"{r.value_num:.3f}", *[("" if v.get(k) is None else f"{v[k]:,.1f}") for k in ("price_eur_mwh", "load_actual_mw", "wind_total_actual_mw", "solar_actual_mw")]))
        out += _table(["rank", "UTC hour", "score", "price EUR/MWh", "load MW", "wind MW", "solar MW"], body)
    return "\n".join(out)


def _m(rows: Sequence[ReportRow], metric: str) -> float | None:
    return next((r.value_num for r in rows if r.metric == metric), None)


def report_file_name(started_at: datetime) -> str:
    return f"quality_report_{started_at:%Y%m%dT%H%M%SZ}.md"
