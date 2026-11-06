-- 006_ops_schema_admin.sql
-- Creates the schema `ops` (run log and freshness history of the incremental update run).
--
-- Run ONCE as the postgres admin, connected to grid_analytics (safe to re-run):
--     psql -U postgres -d grid_analytics -f sql/006_ops_schema_admin.sql
--
-- Why a separate admin step: the pipeline role grid_pipeline has no CREATE privilege on the database, by
-- design. The role owns the new schema, so the pipeline can then create its own tables in it
-- (sql/007_ops_run_log.sql, applied automatically by pipelines.orchestration.run_incremental).
-- No roles or passwords are changed here.

CREATE SCHEMA IF NOT EXISTS ops AUTHORIZATION grid_pipeline;
ALTER SCHEMA ops OWNER TO grid_pipeline;
