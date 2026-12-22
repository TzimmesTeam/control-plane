package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func (r *Repository) AddTask(ctx context.Context, task *models.Task) error {
	body, err := json.Marshal(task)
	if err != nil {
		return err
	}
	_, err = r.q(ctx).ExecContext(ctx, `INSERT INTO cp_tasks(id,run_id,payload) VALUES($1,$2,$3) ON CONFLICT(id) DO NOTHING`, task.ID, task.RunID, string(body))
	return err
}
func (r *Repository) GetTask(ctx context.Context, id string) (*models.Delivery, error) {
	var result models.Delivery
	var raw []byte
	var lease sql.NullTime
	err := r.q(ctx).QueryRowContext(ctx, `SELECT payload-'verification',state,lease_until,
 coalesce(lease_until<=clock_timestamp(),false),payload ? 'verification'
 FROM cp_tasks WHERE id=$1`, id).Scan(&raw, &result.State, &lease, &result.Expired, &result.Verifying)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, models.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &result.Task); err != nil {
		return nil, err
	}
	result.LeaseUntil = lease.Time
	return &result, nil
}
func (r *Repository) FinishTask(ctx context.Context, id string) error {
	_, err := r.q(ctx).ExecContext(ctx, `UPDATE cp_tasks SET state='done',lease_until=NULL WHERE id=$1`, id)
	return err
}
func (r *Repository) AcceptAttempt(ctx context.Context, batch *models.Batch) error {
	tx, ok := ctx.Value(txKey{repo: r}).(*sql.Tx)
	if !ok {
		return errors.New("accept attempt requires the run transaction")
	}
	if batch.Manifest != nil {
		_, err := tx.ExecContext(ctx, "INSERT INTO cp_accepted_attempts(run_id,batch_id,task_id) VALUES($1,$2,$3)", batch.RunID, batch.ID, batch.TaskID)
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO cp_accepted_attempts(run_id,batch_id,task_id)
 SELECT run_id,batch_id,task_id FROM worker_results.completed_attempts
 WHERE run_id=$1 AND batch_id=$2 AND task_id=$3 AND deal_count=$4`,
		batch.RunID, batch.ID, batch.TaskID, batch.DealCount)
	if err != nil {
		return fmt.Errorf("accept worker attempt %s: %w", batch.TaskID, err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("missing completed attempt %s with deal_count=%d", batch.TaskID, batch.DealCount)
	}
	return nil
}
func (r *Repository) ClaimTasks(ctx context.Context, limit int, lease time.Duration) ([]models.Task, error) {
	return listJSON[models.Task](ctx, r.q(ctx), `UPDATE cp_tasks SET state='publishing',lease_until=now()+$2::double precision*interval '1 second'
 WHERE id IN (SELECT t.id FROM cp_tasks t JOIN cp_runs r ON r.id=t.run_id
 WHERE r.body->>'state'='running' AND
 ((t.state='pending' AND t.available_at<=now()) OR (t.state='publishing' AND t.lease_until<now()))
 ORDER BY t.available_at,t.id LIMIT $1 FOR UPDATE OF t SKIP LOCKED) RETURNING payload`, limit, lease.Seconds())
}
func (r *Repository) MarkSent(ctx context.Context, id string, lease time.Duration) error {
	_, err := r.q(ctx).ExecContext(ctx, `UPDATE cp_tasks SET state='sent',lease_until=now()+$2::double precision*interval '1 second' WHERE id=$1 AND state='publishing'`, id, lease.Seconds())
	return err
}
func (r *Repository) ReleaseTask(ctx context.Context, id string) error {
	_, err := r.q(ctx).ExecContext(ctx, `UPDATE cp_tasks SET state='pending',lease_until=NULL,available_at=now()+interval '2 seconds' WHERE id=$1 AND state='publishing'`, id)
	return err
}

// A start event may arrive before the publisher receives its acknowledgement.
// Redelivered or out-of-order progress never extends the execution deadline.
func (r *Repository) RecordProgress(ctx context.Context, id string, processed int64, ttl time.Duration) error {
	_, err := r.q(ctx).ExecContext(ctx, `UPDATE cp_tasks SET state='sent',processed_deals=$2,
 lease_until=clock_timestamp()+$3::double precision*interval '1 second'
 WHERE id=$1 AND state IN ('publishing','sent') AND NOT (payload ? 'verification')
 AND (processed_deals IS NULL OR processed_deals<$2)`, id, processed, ttl.Seconds())
	return err
}
func (r *Repository) ExpiredTasks(ctx context.Context, limit int) ([]models.Task, error) {
	return listJSON[models.Task](ctx, r.q(ctx), `SELECT t.payload FROM cp_tasks t JOIN cp_runs r ON r.id=t.run_id
 WHERE t.state='sent' AND NOT (t.payload ? 'verification')
 AND t.lease_until<=statement_timestamp() AND r.body->>'state'='running'
 ORDER BY t.lease_until,t.id LIMIT $1`, limit)
}
