-- 013_grid_reader.sql
--
-- Purpose: (re)create the read-only analysis login `grid_reader`, used by the analysis notebooks and the
-- Power BI dashboard. It can read the pipeline's tables and the `project` views, and nothing else: no
-- INSERT/UPDATE/DELETE/TRUNCATE, no CREATE on any schema or on the database, and NO access to the seven
-- `*_staging` tables (the pipeline TRUNCATEs them, so readers must never query them).
--
-- Run by: `postgres` (admin), by hand. Not applied by the pipeline code.
-- Order:  after sql/001_roles_and_schemas.sql (schemas raw, clean, analytics) and sql/006_ops_schema_admin.sql
--         (schema ops). The tables themselves are created by the pipeline code (sql/002-012), so run this file
--         after the first pipeline run; a table or schema that does not exist yet is skipped with a NOTICE
--         (names in the list below), so run the file again once it exists.
--
-- Command (from the repo root):
--     psql -U postgres -d grid_analytics -f sql/013_grid_reader.sql
--
-- Safe to run twice: the role is created only if missing, everything else reapplies the same state.
-- No password is set here. The grants are an explicit table-by-table list, never ON ALL TABLES, so a staging
-- table can not be included by accident. State captured from the live catalog on 14 Nov 2026.

-- 1. Role (no password) -------------------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid_reader') THEN
        CREATE ROLE grid_reader LOGIN;
    END IF;
END
$$;

ALTER ROLE grid_reader
    LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT
    CONNECTION LIMIT 20;

-- Role settings (the same as the live role: read-only sessions, no runaway or idle-in-transaction sessions).
ALTER ROLE grid_reader SET default_transaction_read_only = 'on';
ALTER ROLE grid_reader SET idle_in_transaction_session_timeout = '5min';
ALTER ROLE grid_reader SET statement_timeout = '15min';

-- 2. Database privileges ------------------------------------------------------------------------------------
GRANT CONNECT, TEMPORARY ON DATABASE grid_analytics TO grid_reader;

-- 3. Schema and table privileges ------------------------------------------------------------------------------
-- USAGE on a schema and SELECT on each listed relation, only where the schema / relation exists.
-- The `project` schema is owned by postgres, the others by grid_pipeline; granting as postgres works for both.
DO $$
DECLARE
    grants constant text[][] := ARRAY[
        ['raw',       'entsoe_day_ahead_prices'],
        ['raw',       'entsoe_quantities'],
        ['raw',       'opsd_hourly'],
        ['raw',       'weather_hourly'],
        ['raw',       'weather_points'],
        ['clean',     'anomaly_scores'],
        ['clean',     'quality_flags'],
        ['clean',     'zone_hourly'],
        ['analytics', 'zone_daily'],
        ['analytics', 'zone_hourly'],
        ['analytics', 'zone_monthly'],
        ['analytics', 'zone_yearly'],
        ['ops',       'freshness'],
        ['ops',       'quality_report'],
        ['ops',       'quality_runs'],
        ['ops',       'run_items'],
        ['ops',       'run_stages'],
        ['ops',       'runs'],
        ['project',   'vw_negative_hours_monthly'],
        ['project',   'vw_run_stage_summary'],
        ['project',   'vw_zone_year_overview']
    ];
    s text;
    i int;
BEGIN
    FOREACH s IN ARRAY ARRAY['raw', 'clean', 'analytics', 'ops', 'project'] LOOP
        IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = s) THEN
            EXECUTE format('GRANT USAGE ON SCHEMA %I TO grid_reader', s);
        ELSE
            RAISE NOTICE 'schema % does not exist yet: skipped (run this file again later)', s;
        END IF;
    END LOOP;

    FOR i IN 1 .. array_length(grants, 1) LOOP
        IF to_regclass(format('%I.%I', grants[i][1], grants[i][2])) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT ON %I.%I TO grid_reader', grants[i][1], grants[i][2]);
        ELSE
            RAISE NOTICE 'relation %.% does not exist yet: skipped (run this file again later)',
                grants[i][1], grants[i][2];
        END IF;
    END LOOP;
END
$$;

-- 4. Default privileges: none. pg_default_acl has no entry for grid_reader, so a table created later is NOT
--    readable until it is added to the list above on purpose.

-- 5. Password: not in this file. Only when the role was just created on a fresh database does the admin
--    need to set one, interactively, in psql:
--        \password grid_reader
--    and put it in analysis/.env (PGPASSWORD), never in a file that is committed.
--    Re-running this file on an existing role does not touch its password, so \password is not needed then.
