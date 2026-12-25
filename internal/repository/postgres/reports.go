package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

type Claim struct {
	RunID, Owner, Revision string
	Attempts               int
}

func (repo *Repository) ClaimReport(ctx context.Context) (*Claim, error) {
	job := Claim{Owner: uuid.NewString()}
	err := repo.db.QueryRowContext(ctx, `UPDATE cp_reports SET owner=$1,lease_until=now()+interval '5 minutes',attempts=attempts+1
 WHERE run_id=(SELECT job.run_id FROM cp_reports job JOIN cp_runs run ON run.id=job.run_id
 WHERE job.manifest IS NULL AND run.body->>'state'='reporting' AND job.lease_until<=now()
 ORDER BY job.lease_until,job.run_id FOR UPDATE OF job SKIP LOCKED LIMIT 1)
 RETURNING run_id,attempts`, job.Owner).Scan(&job.RunID, &job.Attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &job, err
}

func (repo *Repository) FinishReport(ctx context.Context, job *Claim, revision string, manifest []byte) error {
	return repo.WithinTx(ctx, func(ctx context.Context) error {
		run, err := repo.LockRun(ctx, job.RunID)
		if err != nil || run.State != models.Reporting {
			return err
		}
		var owned bool
		if err = repo.q(ctx).QueryRowContext(ctx, `SELECT owner=$2 AND lease_until>clock_timestamp() FROM cp_reports WHERE run_id=$1 FOR UPDATE`, job.RunID, job.Owner).Scan(&owned); err != nil || !owned {
			return err
		}
		if revision == "" {
			if job.Attempts < 4 {
				_, err = repo.q(ctx).ExecContext(ctx, `UPDATE cp_reports SET lease_until=now()+interval '10 seconds' WHERE run_id=$1`, job.RunID)
				return err
			}
			run.State = models.Failed
			run.Error = "report publication failed after four attempts"
		} else {
			_, err = repo.q(ctx).ExecContext(ctx, `UPDATE cp_reports SET manifest=$2,revision=$3 WHERE run_id=$1`, job.RunID, string(manifest), revision)
			if err != nil {
				return err
			}
			run.State = models.Succeeded
			run.ResultsReady = true
			run.ReportRevision = revision
			run.Error = ""
		}
		return repo.SaveRun(ctx, run)
	})
}

func (repo *Repository) ReportPointer(ctx context.Context, run *models.Run) ([]byte, error) {
	var raw []byte
	err := repo.db.QueryRowContext(ctx, "SELECT manifest FROM cp_reports WHERE run_id=$1 AND revision=$2", run.ID, run.ReportRevision).Scan(&raw)
	return raw, err
}

func (repo *Repository) AcceptedPayments(ctx context.Context, batch *models.Batch) (*sql.Rows, error) {
	return repo.db.QueryContext(ctx, `SELECT deal_id,flow_seq,to_char(payment_date,'YYYY-MM-DD'),flow_type,
 amount,balance_after,accrual_days,scenario_code,
 pv_amount
 FROM worker_results.accepted_pv WHERE run_id=$1 AND batch_id=$2 AND task_id=$3
 ORDER BY deal_id,flow_seq,scenario_code`, batch.RunID, batch.ID, batch.TaskID)
}
