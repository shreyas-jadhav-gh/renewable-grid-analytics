-- 012_ops_partial_status.sql
-- Allow the stage status 'partial' in ops.run_stages (the ingestion stage when some downloads failed after their retries
-- but the stage finished and the later stages ran). ops.runs.status has no CHECK constraint, so 'partial' needs nothing there.
--
-- Applied as grid_pipeline through pipelines.common.db.apply_sql_file, AFTER sql/011 (grid_pipeline owns the table; no admin step).
-- A NO-OP when the constraint already allows 'partial': the catalog is read first, so a normal run takes no lock on ops.run_stages
-- and an open reader can never make it wait. Only the first application drops and re-adds the constraint (ACCESS EXCLUSIVE, briefly).
-- (No percent signs in this file: the database driver would read them as parameters.)

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = to_regclass('ops.run_stages')
          AND conname = 'run_stages_status_ck'
          AND position('''partial''' IN pg_get_constraintdef(oid)) > 0
    ) THEN
        ALTER TABLE ops.run_stages DROP CONSTRAINT IF EXISTS run_stages_status_ck;
        ALTER TABLE ops.run_stages ADD CONSTRAINT run_stages_status_ck
            CHECK (status IN ('running', 'ok', 'partial', 'failed', 'skipped', 'abandoned'));
    END IF;
END
$$;
