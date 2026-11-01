-- 001_roles_and_schemas.sql
-- Creates the pipeline login role and the three schemas (raw, clean, analytics) in grid_analytics.
--
-- Run ONCE as the postgres admin, connected to grid_analytics (safe to re-run):
--     psql -U postgres -d grid_analytics -f sql/001_roles_and_schemas.sql
--
-- PASSWORD: this file deliberately sets NO password. Set it yourself afterwards, interactively:
--     psql -U postgres -d grid_analytics
--     \password grid_pipeline
-- psql prompts with hidden input and sends only a hash, so the password never lands in a file
-- or in shell history. Then add PIPELINE_DB_USER and PIPELINE_DB_PASSWORD to .env yourself.
-- Until a password is set, the role cannot log in with password authentication.

\set ON_ERROR_STOP on

-- Why a dedicated role: pipeline code must never connect as the all-powerful postgres user.
-- The role can only work inside the three schemas below.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid_pipeline') THEN
        CREATE ROLE grid_pipeline LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
    END IF;
END
$$;

-- The role owns the schemas, so Python and Spark (JDBC) can create and replace their own tables.
CREATE SCHEMA IF NOT EXISTS raw       AUTHORIZATION grid_pipeline;
CREATE SCHEMA IF NOT EXISTS clean     AUTHORIZATION grid_pipeline;
CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION grid_pipeline;

-- Re-run safety: if a schema already existed under another owner, hand it to the pipeline role.
ALTER SCHEMA raw       OWNER TO grid_pipeline;
ALTER SCHEMA clean     OWNER TO grid_pipeline;
ALTER SCHEMA analytics OWNER TO grid_pipeline;

-- Allow connecting to this database only, and keep the role out of the shared public schema.
GRANT CONNECT ON DATABASE grid_analytics TO grid_pipeline;
REVOKE CREATE ON SCHEMA public FROM grid_pipeline;

-- Why: timestamptz values are displayed in the session time zone. Without this, a query run from an
-- IST machine shows 10:00 UTC as 15:30, which is easy to misread. Setting the database default to
-- UTC makes every new session show UTC. Stored instants do not change. Applies to NEW sessions only.
ALTER DATABASE grid_analytics SET timezone TO 'UTC';
