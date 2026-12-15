package postgres

import (
	"context"
	"database/sql"
	"errors"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/google/uuid"
)

func (repo *Repository) ClaimImport(ctx context.Context) (*Claim, error) {
	_, err := repo.db.ExecContext(ctx, `INSERT INTO cp_report_imports(run_id,revision)
 SELECT run_id,revision FROM cp_reports WHERE revision IS NOT NULL AND NOT EXISTS
 (SELECT 1 FROM cp_report_imports i WHERE i.run_id=cp_reports.run_id AND i.revision=cp_reports.revision AND schema_version=1)
 LIMIT 20 ON CONFLICT DO NOTHING`)
	if err != nil {
		return nil, err
	}
	claim := Claim{Owner: uuid.NewString()}
	err = repo.db.QueryRowContext(ctx, `UPDATE cp_report_imports SET status='pending',owner=$1,attempts=attempts+1,lease_until=now()+interval '30 minutes'
 WHERE (run_id,revision,schema_version)=(SELECT run_id,revision,schema_version FROM cp_report_imports
 WHERE status IN ('pending','failed') AND schema_version=1 AND lease_until<=now() ORDER BY lease_until FOR UPDATE SKIP LOCKED LIMIT 1)
 RETURNING run_id,attempts`, claim.Owner).Scan(&claim.RunID, &claim.Attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &claim, err
}

func (repo *Repository) FinishImport(ctx context.Context, job *Claim, ok bool) error {
	_, err := repo.db.ExecContext(ctx, `UPDATE cp_report_imports SET
 generation=CASE WHEN $3 THEN owner END,status=CASE WHEN $3 THEN 'active' WHEN attempts>=3 THEN 'failed' ELSE 'pending' END,
 lease_until=now()+CASE WHEN attempts>=3 THEN interval '10 minutes' ELSE interval '15 seconds' END
 WHERE run_id=$1 AND owner=$2 AND status='pending' AND schema_version=1 AND lease_until>now()
 AND revision=(SELECT revision FROM cp_reports WHERE run_id=$1)`, job.RunID, job.Owner, ok)
	return err
}
func (repo *Repository) ImportState(ctx context.Context, run *models.Run) (string, string) {
	var status, generation string
	err := repo.db.QueryRowContext(ctx, `SELECT status,coalesce(generation::text,'') FROM cp_report_imports
 WHERE run_id=$1 AND revision=$2 AND schema_version=1`, run.ID, run.ReportRevision).Scan(&status, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return "pending", ""
	}
	if err != nil {
		return "unavailable", ""
	}
	return status, generation
}

// RequeueMissing only invalidates the generation observed by this reader.
func (repo *Repository) RequeueMissing(ctx context.Context, run *models.Run, generation string) error {
	_, err := repo.db.ExecContext(ctx, `UPDATE cp_report_imports SET status='pending',
 owner=NULL,generation=NULL,attempts=0,lease_until=now()
 WHERE run_id=$1 AND revision=$2 AND schema_version=1 AND status='active' AND generation=$3`, run.ID, run.ReportRevision, generation)
	return err
}
