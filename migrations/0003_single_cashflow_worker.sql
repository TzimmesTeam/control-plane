BEGIN;

LOCK TABLE cp_runs IN ACCESS EXCLUSIVE MODE;

DO $migration$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'cp_runs'::regclass AND conname = 'cp_runs_running_curves_check'
    ) THEN
        RETURN;
    END IF;

    -- Old tasks may already be visible in JetStream with the two-worker contract.
    UPDATE cp_runs
    SET body = body || jsonb_build_object(
        'state', 'failed',
        'results_ready', false,
        'error', 'run interrupted by upgrade to the single cashflow worker',
        'updated_at', now()
    ), updated_at = now()
    WHERE body->>'state' = 'running';

    -- No tasks were issued for these runs. Prepare them with the new curves source.
    UPDATE cp_runs
    SET body = (body - ARRAY['curves_uri', 'planning_token', 'planning_until', 'planning_attempts', 'error'])
        || jsonb_build_object(
            'state', 'waiting',
            'defaulted_fields', COALESCE(body->'defaulted_fields', '[]'::jsonb) - 'curves_uri',
            'updated_at', now()
        ), updated_at = now()
    WHERE body->>'state' IN ('waiting', 'preparing');

    ALTER TABLE cp_runs ADD CONSTRAINT cp_runs_running_curves_check
        CHECK (body->>'state' <> 'running' OR COALESCE(body->>'curves_uri', '') LIKE 's3://%');
END;
$migration$;

COMMIT;
