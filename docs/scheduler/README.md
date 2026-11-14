# Scheduler: Windows Task Scheduler task `\GridAnalytics\Incremental-Hourly`

Apache Airflow does not run natively on Windows, so the hourly pipeline was run by a Windows Task Scheduler task. The task
definition is exported to `Incremental-Hourly.xml` in this folder. It was exported on 14 Nov 2026 with
`Export-ScheduledTask -TaskPath "\GridAnalytics\" -TaskName "Incremental-Hourly"`.

## What the file contains

| Item | Value in the XML |
|---|---|
| Action | `powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -Command "& '<repo>\.venv\Scripts\python.exe' -m pipelines.orchestration.run_pipeline; exit $LASTEXITCODE"`. The window is hidden, and the PowerShell exit code is the pipeline's exit code. |
| Working directory | the repo root (a local path of the author's laptop) |
| Trigger | a time trigger, first start 2026-11-06 14:26:11 (+05:30, IST), repeating every 1 hour (`PT1H`) for 14 days (`P14D`), then stopping. This gives one run per hour at :26 local time (:56 UTC). |
| `WakeToRun` | `true`: the task may wake the laptop from sleep to run |
| `StartWhenAvailable` | `true`: a run missed while the laptop was off starts when it can |
| Power | `DisallowStartIfOnBatteries` and `StopIfGoingOnBatteries` are both `false` |
| Time limit | 50 minutes (`PT50M`) |
| Overlap | `IgnoreNew`: a new start is skipped while a run is still going |
| Logon | `InteractiveToken`: it runs only while the user is logged on |
| State in the export | **Disabled** (`<Enabled>false</Enabled>`). The task has been disabled since 14 Nov 2026, after the 7-day run ended. |
| User | placeholder `DOMAIN\USER`. The real account name and SID were removed before saving. |

The pipeline also takes its own lock file, so two runs never overlap even if the scheduler starts one. See `CLAUDE.md`
(Hourly chain) for the stages, the exit codes and the rule not to start Spark or tests between :24 and :40 while the task is
enabled. Results of the one week it ran are in the README, section 3.

## Import and enable on another machine

This was **not tested** here: the export was only checked to be well-formed XML. Do it step by step.

1. Edit `Incremental-Hourly.xml` (it is UTF-16, so use an editor that keeps the encoding, or PowerShell):
   - `<UserId>`: replace `DOMAIN\USER` with the account that should run it (for example `MYPC\myname`).
   - `<Command>` arguments and `<WorkingDirectory>`: change the repo path and the `.venv` path to yours.
   - `<StartBoundary>`: set a start time in the future, at the minute you want the hourly run (the current one is 6 Nov 2026).
     With `P14D` the repetition stops 14 days after the start; remove the `<Duration>` and `<StopAtDurationEnd>` lines for a
     task that repeats without end.
2. Register it from an elevated or normal PowerShell, whichever your policy needs:
   ```powershell
   Register-ScheduledTask -Xml (Get-Content -Raw .\docs\scheduler\Incremental-Hourly.xml) `
       -TaskPath "\GridAnalytics\" -TaskName "Incremental-Hourly"
   ```
   The task is created **disabled**, because the file says `<Enabled>false</Enabled>`.
3. Check the definition, then enable it:
   ```powershell
   Get-ScheduledTask -TaskPath "\GridAnalytics\" -TaskName "Incremental-Hourly" | Get-ScheduledTaskInfo
   Enable-ScheduledTask -TaskPath "\GridAnalytics\" -TaskName "Incremental-Hourly"
   ```
4. Before enabling, run `python -m pipelines.orchestration.run_pipeline --dry-run` by hand. It writes and locks nothing and
   prints the plan.
5. To stop it again: `Disable-ScheduledTask -TaskPath "\GridAnalytics\" -TaskName "Incremental-Hourly"`.

The `.env` file with the database and ENTSO-E settings must exist in the repo root first (names in `env.example.txt`).
The scheduler stores no secret: the task only starts the Python process, which reads `.env` itself.
