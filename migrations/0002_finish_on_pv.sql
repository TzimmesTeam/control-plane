BEGIN;

-- An issued PV task with an output_prefix belonged to the S3 results contract.
-- Its work cannot be counted toward a run expecting results in the worker DB.
UPDATE cp_runs AS r
SET body = r.body || jsonb_build_object(
    'state', 'failed',
    'error', 'run interrupted by upgrade to PV database results',
    'updated_at', now()
), updated_at = now()
WHERE r.body->>'state' = 'aggregating'
   OR (r.body->>'state' = 'running' AND EXISTS (
       SELECT 1 FROM cp_tasks t
       WHERE t.run_id = r.id AND t.payload->>'stage' = 'pv'
         AND t.payload ? 'output_prefix'
   ));

ALTER TABLE cp_runs DROP CONSTRAINT IF EXISTS cp_runs_body_check;
ALTER TABLE cp_runs DROP CONSTRAINT IF EXISTS cp_runs_state_check;
ALTER TABLE cp_runs ADD CONSTRAINT cp_runs_state_check
    CHECK (body->>'state' IN ('waiting', 'preparing', 'running', 'succeeded', 'failed', 'canceled'));

COMMIT;
