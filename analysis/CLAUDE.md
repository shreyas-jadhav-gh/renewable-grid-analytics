# Analysis workspace: Renewable Grid Integration and Price Volatility Analytics (Project ID 7)

This folder holds the EDA, statistical models, the LightGBM + SHAP price model and the figures.

## Status
- The data pipeline is a separate repo (C:\EDA_DEE_Project\GitHub\renewable-grid-analytics), frozen at tag freeze-2026-11-07.
- The 7-day unattended run ended on 14 Nov 2026 (last run: 187). The hourly task is disabled and the database is
  frozen at run 187, unless the user re-enables the task for the demo.
- If the task is re-enabled, the pipeline runs again at :25-:35 past the hour, so long jobs must avoid that window.

## Repo layout and where to edit
- This folder is also included in the main repo C:\EDA_DEE_Project\GitHub\renewable-grid-analytics as a git subtree
  under analysis/.
- Edit only here. Never edit the main repo's analysis/ copy.
- Changes reach the main repo through `git subtree pull`, which the user runs there.

## Hard rules
- Pipeline repo: reading is fine (e.g. docs/scope.md, docs/data_dictionary.md, config/zones.yaml, sql/*.sql, CLAUDE.md).
  Changes to it happen only in a Claude Code session started there. Never use its .venv.
- Python: always .\.venv\Scripts\python.exe in this folder. Ask before installing any package; install only into this .venv.
- Database: connect only via python-dotenv + SQLAlchemy "postgresql+psycopg://" (PG* variables from .env).
  The login (grid_reader) is read-only. Never open, print, copy or echo .env. No credentials in code, notebooks, outputs or commits.
- No *_staging tables. Keep connections short (with engine.connect() blocks); never leave a transaction open.
- No made-up results: every number, table and figure must come from code that ran here. Label estimates and anything untested.
- Long jobs (over 5 minutes) avoid :25-:35 past the hour whenever the pipeline task is enabled.
- Git: local repo with a private GitHub remote for backup. Claude Code never pushes; the user pushes. Commit only when asked;
  check git status first; stage explicit paths only. .env, .venv and outputs/ are never committed.
- Manual permission mode. Explain the plan before editing.

## Layout
- notebooks/: numbered (00_, 01_, ...), executed so outputs are saved.
- figures/: PNG, named after the notebook that made them.
- src/: shared helpers (e.g. db.py with get_engine()).
- outputs/: CSV extracts (git-ignored).

## Data notes
- Timestamps are UTC. Local delivery days use each zone's timezone from config/zones.yaml.
- KPIs come from analytics.zone_hourly; error-flagged hours are already excluded from KPIs; is_anomaly NULL = not scored.
- DK_1 actual generation stops at 2026-11-04 07:45 UTC (source outage at ENTSO-E).
- Oct 2018 German bidding zone split (DE_AT_LU to DE_LU) is a regime break.
- GB_GBN is historical only (to Sep 2020).
