package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

// After success, lease_until is cleared so the worker can no longer time out.
// For tasks carrying a verification, available_at is the verifier's claim deadline
// or the next eligible retry time.
func (r *Repository) EnqueueVerification(ctx context.Context, id string, source *models.ReportObject) error {
	data, err := json.Marshal(source)
	if err != nil {
		return err
	}
	_, err = r.q(ctx).ExecContext(ctx, `UPDATE cp_tasks SET state='sent',lease_until=NULL,available_at=clock_timestamp(),
 payload=jsonb_set(payload,'{verification}',jsonb_build_object('source',$2::jsonb,'parts','{}'::jsonb))
 WHERE id=$1 AND state<>'done' AND NOT (payload ? 'verification')`, id, string(data))
	return err
}

func (r *Repository) ClaimVerification(ctx context.Context, lease time.Duration) (*models.VerificationJob, error) {
	job, err := readJSON[models.VerificationJob](r.db.QueryRowContext(ctx, `UPDATE cp_tasks t
 SET payload=jsonb_set(t.payload,'{verification,owner}',to_jsonb($1::text)),
 available_at=clock_timestamp()+$2::double precision*interval '1 second'
 WHERE t.id=(SELECT pending.id FROM cp_tasks pending JOIN cp_runs run ON run.id=pending.run_id
 WHERE pending.state='sent' AND pending.payload ? 'verification'
 AND pending.available_at<=clock_timestamp() AND run.body->>'state'='running'
 ORDER BY pending.available_at,pending.id LIMIT 1 FOR UPDATE OF pending SKIP LOCKED)
 RETURNING jsonb_build_object('task',t.payload-'verification','verification',t.payload->'verification')`, uuid.NewString(), lease.Seconds()))
	if errors.Is(err, models.ErrNotFound) {
		return nil, nil
	}
	return job, err
}

func (r *Repository) RenewVerification(ctx context.Context, job *models.VerificationJob, lease time.Duration) (bool, error) {
	result, err := r.db.ExecContext(ctx, `UPDATE cp_tasks t
 SET available_at=clock_timestamp()+$3::double precision*interval '1 second'
 FROM cp_runs run WHERE t.run_id=run.id AND run.body->>'state'='running'
 AND t.id=$1 AND t.state='sent' AND t.payload #>> '{verification,owner}'=$2
 AND t.available_at>clock_timestamp()`, job.Task.ID, job.Verification.Owner, lease.Seconds())
	return verificationUpdated(result, err)
}

func (r *Repository) SaveVerifiedPart(ctx context.Context, job *models.VerificationJob, index int, part *models.ReportObject) error {
	data, err := json.Marshal(part)
	if err != nil {
		return err
	}
	result, execErr := r.db.ExecContext(ctx, `UPDATE cp_tasks t
 SET payload=jsonb_set(t.payload,ARRAY['verification','parts',$3],$4::jsonb)
 FROM cp_runs run WHERE t.run_id=run.id AND run.body->>'state'='running'
 AND t.id=$1 AND t.state='sent' AND t.payload #>> '{verification,owner}'=$2
 AND t.available_at>clock_timestamp()`, job.Task.ID, job.Verification.Owner, strconv.Itoa(index), string(data))
	updated, err := verificationUpdated(result, execErr)
	if err == nil && !updated {
		return models.ErrVerificationClaimLost
	}
	return err
}

// LockVerification fences completion against a verifier that reclaimed the task.
// The caller holds the run lock and accepts the batch in this transaction.
func (r *Repository) LockVerification(ctx context.Context, job *models.VerificationJob) (bool, error) {
	var owned bool
	err := r.q(ctx).QueryRowContext(ctx, `SELECT true FROM cp_tasks WHERE id=$1 AND state='sent'
 AND payload #>> '{verification,owner}'=$2 AND available_at>clock_timestamp() FOR UPDATE`,
		job.Task.ID, job.Verification.Owner).Scan(&owned)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return owned, err
}

func (r *Repository) RequeueVerification(ctx context.Context, job *models.VerificationJob) error {
	_, err := r.db.ExecContext(ctx, `UPDATE cp_tasks
 SET available_at=clock_timestamp()+interval '2 seconds',payload=payload #- '{verification,owner}'
 WHERE id=$1 AND state='sent' AND payload #>> '{verification,owner}'=$2
 AND available_at>clock_timestamp()`, job.Task.ID, job.Verification.Owner)
	return err
}

func verificationUpdated(result sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	return rows == 1, err
}
