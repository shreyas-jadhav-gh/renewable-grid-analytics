"""One zone colour map and figure helpers, shared by every notebook (and copied to Power BI).

Colours are slots 1-5 of the reference categorical palette of the dataviz skill (light mode,
surface #fcfcfb), in this fixed order. Checked with a Python port of the skill's validator
(the Node original could not run here; the port reproduces its documented adjacent-pair
figures, 9.1 CVD / 19.6 normal-vision):
  adjacent pairs (the order below): worst colour-blind dE 9.1 (target 8), normal vision 19.6 (floor 15)  -> pass
  all pairs (scatter, small multiples): worst colour-blind dE 6.1, normal vision 12.9                     -> FAIL
Because all-pairs fails beyond three slots, a zone is NEVER identified by colour alone: every figure
also carries a legend or direct label, and lines add a line style / marker (ZONE_STYLE).
Light contrast vs the surface is below 3:1 for aqua, yellow and magenta, so labels or a table view
must accompany the chart (the relief rule).
"""
from __future__ import annotations

from pathlib import Path

import matplotlib as mpl
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
FIGURES = ROOT / "figures"

ZONES = ["DK_1", "DE", "IT_NORD", "NO_2", "GB_GBN"]            # fixed order = colour slot order
ZONE_COLORS = {
    "DK_1": "#2a78d6",      # blue
    "DE": "#eb6834",        # orange
    "IT_NORD": "#1baf7a",   # aqua
    "NO_2": "#eda100",      # yellow
    "GB_GBN": "#e87ba4",    # magenta (comparison zone, historical only)
}
ZONE_STYLE = {                                                  # secondary encoding for lines
    "DK_1": dict(linestyle="-", marker="o"),
    "DE": dict(linestyle="-", marker="s"),
    "IT_NORD": dict(linestyle="-", marker="^"),
    "NO_2": dict(linestyle="-", marker="D"),
    "GB_GBN": dict(linestyle="--", marker="v"),
}
ZONE_LABELS = {"DK_1": "DK_1 (West Denmark)", "DE": "DE (Germany)", "IT_NORD": "IT_NORD (N. Italy)",
               "NO_2": "NO_2 (S. Norway)", "GB_GBN": "GB_GBN (to Sep 2020)"}

SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK_2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"
SEQ_BLUE = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]   # sequential, light to dark
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402
SEQ_CMAP = LinearSegmentedColormap.from_list("seq_blue", SEQ_BLUE)
STATUS = {"pass": "#0ca30c", "documented": "#fab219", "fail": "#d03b3b"}                    # status colours; always with a text label


def apply_style() -> None:
    """Set matplotlib defaults: thin marks, quiet grid, text in ink (never the series colour)."""
    mpl.rcParams.update({
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "axes.edgecolor": AXIS, "axes.labelcolor": INK_2, "axes.titlecolor": INK,
        "axes.titlesize": 11, "axes.titleweight": "bold", "axes.titlelocation": "left",
        "axes.labelsize": 9, "xtick.color": MUTED, "ytick.color": MUTED,
        "xtick.labelsize": 8, "ytick.labelsize": 8, "text.color": INK,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
        "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False,
        "lines.linewidth": 1.6, "lines.markersize": 5, "legend.frameon": False,
        "legend.fontsize": 8, "font.family": "sans-serif",
        "font.sans-serif": ["Segoe UI", "DejaVu Sans"], "figure.dpi": 100, "savefig.dpi": 150,
    })


def zone_handles(zones=ZONES):
    """Legend handles (colour + line style + marker) for the given zones."""
    from matplotlib.lines import Line2D
    return [Line2D([0], [0], color=ZONE_COLORS[z], label=ZONE_LABELS[z], **ZONE_STYLE[z]) for z in zones]


def save_fig(fig, notebook: str, name: str) -> Path:
    """Save to figures/<notebook>_<name>.png (figures are named after the notebook that made them)."""
    FIGURES.mkdir(exist_ok=True)
    path = FIGURES / f"{notebook}_{name}.png"
    fig.savefig(path, bbox_inches="tight")
    return path
