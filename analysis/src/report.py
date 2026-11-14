"""Small helpers for the generated summary cells of the notebooks (no database access here)."""
from __future__ import annotations

import pandas as pd


def md_table(df: pd.DataFrame, fmt: dict | None = None) -> str:
    """Render a DataFrame as a GitHub markdown table. fmt maps column -> format string like '{:.2f}'."""
    fmt = fmt or {}
    cols = list(df.columns)
    lines = ["| " + " | ".join(str(c) for c in cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for _, row in df.iterrows():
        cells = []
        for c in cols:
            v = row[c]
            if pd.isna(v):
                cells.append("n/a")
            elif c in fmt:
                cells.append(fmt[c].format(v))
            else:
                cells.append(str(v))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)
