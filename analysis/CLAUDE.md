\# Analysis workspace: Renewable Grid Integration and Price Volatility Analytics (Project ID 7)



This folder holds the EDA, statistical models, the LightGBM + SHAP price model and the figures.

The data pipeline is a separate repo (C:\\EDA\_DEE\_Project\\GitHub\\renewable-grid-analytics). It is frozen

(tag freeze-2026-11-07) and running a 7-day unattended test until Sat 14 Nov 2026, 12:26 IST.



\## Hard rules

\- Never write to, run anything in, or run git in the pipeline repo, and never use its .venv.

&#x20; You may only READ: docs/scope.md, docs/data\_dictionary.md, config/zones.yaml, sql/\*.sql, CLAUDE.md there.

\- Python: always .\\.venv\\Scripts\\python.exe in this folder. Ask before installing any package; install only into this .venv.

\- Database: connect only via python-dotenv + SQLAlchemy "postgresql+psycopg://" (PG\* variables from .env).

&#x20; The login (grid\_reader) is read-only. Never open, print, copy or echo .env. No credentials in code, notebooks, outputs or commits.

\- No \*\_staging tables. Keep connections short (with engine.connect() blocks); never leave a transaction open.

\- No made-up results: every number, table and figure must come from code that ran here. Label estimates and anything untested.

\- Long jobs (over 5 minutes) avoid :25-:35 past the hour, when the pipeline runs.

\- Git: local repo with a private GitHub remote for backup. Claude Code never pushes; I push myself. Commit only when asked; check git status first; stage explicit paths only.

&#x20; .env, .venv and outputs/ are never committed.

\- Manual permission mode. Explain the plan before editing.



\## Layout

\- notebooks/: numbered (00\_, 01\_, ...), executed so outputs are saved.

\- figures/: PNG, named after the notebook that made them.

\- src/: shared helpers (e.g. db.py with get\_engine()).

\- outputs/: CSV extracts (git-ignored).



\## Data notes

\- Timestamps are UTC. Local delivery days use each zone's timezone from config/zones.yaml.

\- KPIs come from analytics.zone\_hourly; error-flagged hours are already excluded from KPIs; is\_anomaly NULL = not scored.

\- DK\_1 actual generation stops at 2026-11-04 07:45 UTC (source outage at ENTSO-E).

\- Oct 2018 German bidding zone split (DE\_AT\_LU to DE\_LU) is a regime break.

\- GB\_GBN is historical only (to Sep 2020).

