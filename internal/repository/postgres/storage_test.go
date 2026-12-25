package postgres

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func integrationRepo(t *testing.T) *Repository {
	t.Helper()
	repo := openIntegrationRepo(t)
	applyMigrations(t, repo, "0001_simple_state_machine.sql", "0002_finish_on_pv.sql", "0003_single_cashflow_worker.sql", "0004_accept_worker_attempt.sql", "0005_task_progress.sql")
	if schemaErr := repo.CheckSchema(t.Context()); schemaErr != nil {
		t.Fatal(schemaErr)
	}
	return repo
}

func openIntegrationRepo(t *testing.T) *Repository {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set TEST_POSTGRES_DSN to run PostgreSQL integration tests")
	}
	admin, openErr := sql.Open("postgres", dsn)
	if openErr != nil {
		t.Fatal(openErr)
	}
	t.Cleanup(func() {
		if err := admin.Close(); err != nil {
			t.Error(err)
		}
	})
	schema := "cp_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.ExecContext(context.WithoutCancel(t.Context()), `CREATE SCHEMA `+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.ExecContext(context.WithoutCancel(t.Context()), `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	if strings.Contains(dsn, "://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema
	}
	repo, err := New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := repo.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	return repo
}

func applyMigrations(t *testing.T, repo *Repository, files ...string) {
	t.Helper()
	dir := os.Getenv("CP_MIGRATIONS_DIR")
	if dir == "" {
		dir = "../../../../infrastructure/migrations/control-plane"
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	for _, file := range files {
		migration, readErr := root.ReadFile(file)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if _, execErr := repo.db.ExecContext(t.Context(), string(migration)); execErr != nil { // #nosec G701 -- SQL comes from trusted infrastructure migrations in the test fixture.
			t.Fatal(execErr)
		}
	}
}

func TestPostgresSingleWorkerMigration(t *testing.T) {
	repo := openIntegrationRepo(t)
	ctx := t.Context()
	applyMigrations(t, repo, "0001_simple_state_machine.sql", "0002_finish_on_pv.sql")
	if err := repo.CheckSchema(ctx); err == nil {
		t.Fatal("startup accepted the two-worker schema")
	}

	for _, before := range []*models.Run{
		{SnapshotID: "preparing", State: models.Preparing, Ready: true, CurvesURI: "s3://curated/old.parquet", PlanningToken: "old", PlanningAttempts: 1, DefaultedFields: []string{"curves_uri", "portfolio_id"}},
		{SnapshotID: "running", State: models.Running, CurvesURI: "s3://curated/old.parquet"},
		{SnapshotID: "completed", State: models.Succeeded, ResultsReady: true},
	} {
		before.ID = uuid.NewString()
		if err := repo.EnsureRun(ctx, before.ID, before.SnapshotID); err != nil {
			t.Fatal(err)
		}
		if err := repo.SaveRun(ctx, before); err != nil {
			t.Fatal(err)
		}
	}

	applyMigrations(t, repo, "0003_single_cashflow_worker.sql", "0004_accept_worker_attempt.sql", "0005_task_progress.sql")
	if err := repo.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	waiting := checkSingleWorkerRuns(t, repo)
	waiting.State = models.Running
	if err := repo.SaveRun(ctx, waiting); err == nil {
		t.Fatal("running state without uploaded curves")
	}
	waiting.CurvesURI = "s3://curated/uploaded.parquet"
	if err := repo.SaveRun(ctx, waiting); err != nil {
		t.Fatal(err)
	}
	applyMigrations(t, repo, "0003_single_cashflow_worker.sql")
	if run, err := repo.GetRun(ctx, waiting.ID); err != nil || run.State != models.Running {
		t.Fatal("migration interrupted a new run on reapplication", run, err)
	}
}

func checkSingleWorkerRuns(t *testing.T, repo *Repository) *models.Run {
	t.Helper()
	runs, err := listJSON[models.Run](t.Context(), repo.db, `SELECT body FROM cp_runs ORDER BY snapshot_id`)
	if err != nil || len(runs) != 3 {
		t.Fatal(runs, err)
	}
	if completed := &runs[0]; completed.State != models.Succeeded || !completed.ResultsReady {
		t.Fatal("completed run changed", completed)
	}
	waiting := &runs[1]
	if waiting.State != models.Waiting || !waiting.Ready || waiting.CurvesURI != "" || waiting.PlanningToken != "" || waiting.PlanningAttempts != 0 || !slices.Equal(waiting.DefaultedFields, []string{"portfolio_id"}) {
		t.Fatal("old preparation did not reset", waiting)
	}
	if interrupted := &runs[2]; interrupted.State != models.Failed || interrupted.ResultsReady || interrupted.Error == "" {
		t.Fatal("old running task survived the upgrade", interrupted)
	}

	return waiting
}

func TestPostgresStateAndOutbox(t *testing.T) {
	r := integrationRepo(t)
	ctx := context.Background()
	runID := uuid.NewString()
	taskID := uuid.NewString()
	if err := r.EnsureRun(ctx, runID, "snapshot"); err != nil {
		t.Fatal(err)
	}
	if err := r.EnsureRun(ctx, runID, "snapshot"); err != nil {
		t.Fatal(err)
	}
	testOutboxRollback(t, ctx, r, runID, taskID)
	testOutboxClaimAndAcknowledgement(t, ctx, r, runID, taskID)
	testBatchProgress(t, ctx, r, runID, taskID)
}

func TestProgressCannotRenewLostSibling(t *testing.T) {
	r := integrationRepo(t)
	ctx := t.Context()
	runID, active, lost := uuid.NewString(), uuid.NewString(), uuid.NewString()
	if err := r.EnsureRun(ctx, runID, runID); err != nil {
		t.Fatal(err)
	}
	run, getErr := r.GetRun(ctx, runID)
	if getErr != nil {
		t.Fatal(getErr)
	}
	run.State, run.CurvesURI = models.Running, "s3://curves/test"
	if err := r.SaveRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{active, lost} {
		if err := r.AddTask(ctx, &models.Task{ID: id, RunID: runID}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.db.ExecContext(ctx, `UPDATE cp_tasks SET state='sent',lease_until=now()-interval '1 second',processed_deals=0`); err != nil {
		t.Fatal(err)
	}
	for id, n := range map[string]int64{active: 1, lost: 0} {
		if err := r.RecordProgress(ctx, id, n, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	expired, err := r.ExpiredTasks(ctx, 10)
	if err != nil || len(expired) != 1 || expired[0].ID != lost {
		t.Fatalf("expired: %+v %v", expired, err)
	}
}
func TestPostgresRunLookupAndMissingUpdate(t *testing.T) {
	r := integrationRepo(t)
	ctx := t.Context()
	id := uuid.NewString()
	if err := r.EnsureRun(ctx, id, "snapshot"); err != nil {
		t.Fatal(err)
	}
	alias := "urn:uuid:" + id
	run, err := r.GetRun(ctx, alias)
	if err != nil || run.ID != id {
		t.Fatalf("look up UUID alias: %v, %v", run, err)
	}
	if txErr := r.WithinTx(ctx, func(ctx context.Context) error {
		_, lockErr := r.LockRun(ctx, alias)
		return lockErr
	}); txErr != nil {
		t.Fatalf("lock UUID alias: %v", txErr)
	}
	run.ID = uuid.NewString()
	if saveErr := r.SaveRun(ctx, run); !errors.Is(saveErr, models.ErrNotFound) {
		t.Fatalf("save missing run: %v", saveErr)
	}
}

func TestPostgresListsRequestedRunBeforePreparedNotification(t *testing.T) {
	repo := integrationRepo(t)
	ctx := t.Context()
	id := uuid.NewString()
	if err := repo.EnsureRun(ctx, id, "snapshot"); err != nil {
		t.Fatal(err)
	}
	run, err := repo.GetRun(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	run.PortfolioID = run.SnapshotID
	if saveErr := repo.SaveRun(ctx, run); saveErr != nil {
		t.Fatal(saveErr)
	}
	if pending, pendingErr := repo.ActiveRuns(ctx, 10); pendingErr != nil || len(pending) != 0 {
		t.Fatal("undated registration must wait", pending, pendingErr)
	}
	run.ReportDate = "2026-11-16"
	if saveErr := repo.SaveRun(ctx, run); saveErr != nil {
		t.Fatal(saveErr)
	}
	active, err := repo.ActiveRuns(ctx, 10)
	if err != nil || len(active) != 1 || active[0].ID != id || active[0].Ready {
		t.Fatal("expected to pick up the request before a prepared notification", active, err)
	}
}

func TestPostgresAcceptedAttemptRollsBackWithBatch(t *testing.T) {
	r := integrationRepo(t)
	ctx := t.Context()
	batch := &models.Batch{
		RunID: uuid.NewString(), ID: uuid.NewString(), TaskID: uuid.NewString(), Seq: 1,
		DealCount: 2, Stage: models.Cashflow,
	}
	if err := r.EnsureRun(ctx, batch.RunID, "acceptance"); err != nil {
		t.Fatal(err)
	}
	if err := r.SaveBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := r.AddTask(ctx, &models.Task{ID: batch.TaskID, RunID: batch.RunID, BatchID: batch.ID}); err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("roll back acceptance")
	err := r.WithinTx(ctx, func(ctx context.Context) error {
		if _, err := r.LockRun(ctx, batch.RunID); err != nil {
			return err
		}
		if err := acceptTestAttempt(ctx, r, batch); err != nil {
			return err
		}
		finished := *batch
		finished.Stage = models.Done
		if err := r.SaveBatch(ctx, &finished); err != nil {
			return err
		}
		var accepted string
		readErr := r.q(ctx).QueryRowContext(ctx, `SELECT task_id FROM cp_accepted_attempts WHERE run_id=$1 AND batch_id=$2`, batch.RunID, batch.ID).Scan(&accepted)
		if readErr != nil || accepted != batch.TaskID {
			t.Fatalf("read accepted pointer inside transaction: %s, %v", accepted, readErr)
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	var count int
	if err := r.db.QueryRowContext(ctx, `SELECT count(*) FROM cp_accepted_attempts`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("pointer survived rollback: %d, %v", count, err)
	}
	if current, err := r.GetBatch(ctx, batch.RunID, batch.ID); err != nil || current.Stage != models.Cashflow {
		t.Fatalf("batch update survived rollback: %v, %v", current, err)
	}
}

func testOutboxRollback(t *testing.T, ctx context.Context, r *Repository, runID, taskID string) {
	t.Helper()
	sentinel := errors.New("rollback")
	txErr := r.WithinTx(ctx, func(ctx context.Context) error {
		run, err := r.LockRun(ctx, runID)
		if err != nil {
			return err
		}
		run.State = models.Running
		run.CurvesURI = "s3://curated/curves.parquet"
		if err := r.SaveRun(ctx, run); err != nil {
			return err
		}
		if err := r.AddTask(ctx, &models.Task{ID: taskID, RunID: runID, Stage: models.Cashflow, Attempt: 1}); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(txErr, sentinel) {
		t.Fatal(txErr)
	}
	if _, err := r.GetTask(ctx, taskID); !errors.Is(err, models.ErrNotFound) {
		t.Fatal("task survived rollback", err)
	}
	run, err := r.GetRun(ctx, runID)
	if err != nil || run.State != models.Waiting {
		t.Fatal("run survived rollback", err)
	}
}

func testOutboxClaimAndAcknowledgement(t *testing.T, ctx context.Context, r *Repository, runID, taskID string) {
	t.Helper()
	run, loadErr := r.GetRun(ctx, runID)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	run.State = models.Running
	run.CurvesURI = "s3://curated/curves.parquet"
	if err := r.SaveRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	task := models.Task{ID: taskID, RunID: runID, Stage: models.Cashflow, Attempt: 1}
	if err := r.AddTask(ctx, &task); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	claims := make(chan []models.Publication, 2)
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); tasks, err := r.ClaimTasks(ctx, 1, time.Minute); claims <- tasks; errs <- err }()
	}
	wg.Wait()
	close(claims)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var claimed []models.Publication
	for tasks := range claims {
		claimed = append(claimed, tasks...)
	}
	if len(claimed) != 1 {
		t.Fatal("double claim", len(claimed))
	}
	checkPublicationLease(t, ctx, r, taskID, claimed[0].Token)
}
func checkPublicationLease(t *testing.T, ctx context.Context, r *Repository, taskID, token string) {
	if _, err := r.db.ExecContext(ctx, `UPDATE cp_tasks SET lease_until=now() WHERE id=$1`, taskID); err != nil {
		t.Fatal(err)
	}
	reclaimed, claimErr := r.ClaimTasks(ctx, 1, time.Minute)
	if claimErr != nil || len(reclaimed) != 1 || reclaimed[0].Token == token || reclaimed[0].Task.ID != taskID {
		t.Fatal("expired publication not recovered", reclaimed, claimErr)
	}
	if err := r.ReleaseTask(ctx, taskID, token); err != nil {
		t.Fatal(err)
	}
	if err := r.MarkSent(ctx, taskID, token, time.Minute); err != nil {
		t.Fatal(err)
	}
	if delivery, err := r.GetTask(ctx, taskID); err != nil || delivery.State != "publishing" {
		t.Fatal("old publisher changed a newer claim", delivery, err)
	}
	if err := r.FinishTask(ctx, taskID); err != nil {
		t.Fatal(err)
	}
	if err := r.MarkSent(ctx, taskID, reclaimed[0].Token, time.Minute); err != nil {
		t.Fatal(err)
	}
	delivery, err := r.GetTask(ctx, taskID)
	if err != nil || delivery.State != "done" {
		t.Fatal("late publish acknowledgement reverted task", err)
	}
}

func testBatchProgress(t *testing.T, ctx context.Context, r *Repository, runID, taskID string) {
	t.Helper()
	batch := models.Batch{ID: uuid.NewString(), RunID: runID, Seq: 1, Stage: models.Cashflow, TaskID: taskID}
	if err := r.SaveBatch(ctx, &batch); err != nil {
		t.Fatal(err)
	}
	if remaining, err := r.HasRemainingBatches(ctx, runID); err != nil || !remaining {
		t.Fatal(remaining, err)
	}
	batch.Stage = models.Done
	if err := r.SaveBatch(ctx, &batch); err != nil {
		t.Fatal(err)
	}
	if remaining, err := r.HasRemainingBatches(ctx, runID); err != nil || remaining {
		t.Fatal(remaining, err)
	}
	batches, err := r.ListBatches(ctx, runID)
	if err != nil || len(batches) != 1 {
		t.Fatal(batches, err)
	}
}

func acceptTestAttempt(ctx context.Context, r *Repository, batch *models.Batch) error {
	// If there is no worker migration in the test database, this transaction
	// supplies the compatible marker table and rolls it back on exit.
	_, schemaErr := r.q(ctx).ExecContext(ctx, `
CREATE SCHEMA IF NOT EXISTS worker_results;
CREATE TABLE IF NOT EXISTS worker_results.completed_attempts (
	run_id UUID NOT NULL, batch_id UUID NOT NULL, task_id UUID NOT NULL,
	deal_count BIGINT NOT NULL, cashflow_count BIGINT NOT NULL, pv_count BIGINT NOT NULL
)`)
	if schemaErr != nil {
		return schemaErr
	}
	if err := r.AcceptAttempt(ctx, batch); err == nil {
		return errors.New("accepted attempt without a completion marker")
	}
	_, insertErr := r.q(ctx).ExecContext(ctx, `INSERT INTO worker_results.completed_attempts
 (run_id,batch_id,task_id,deal_count,cashflow_count,pv_count) VALUES($1,$2,$3,2,2,14)`, batch.RunID, batch.ID, batch.TaskID)
	if insertErr != nil {
		return insertErr
	}
	if err := r.AcceptAttempt(ctx, batch); err != nil {
		return err
	}
	return nil
}

func TestPostgresNativeLeasesAndReportRevision(t *testing.T) {
	r := integrationRepo(t)
	applyMigrations(t, r, "0006_result_manifests.sql", "0007_report_imports.sql")
	ctx := t.Context()
	runID, batchID, taskID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	if err := r.EnsureRun(ctx, runID, runID); err != nil {
		t.Fatal(err)
	}
	run, loadErr := r.GetRun(ctx, runID)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	run.State, run.CurvesURI = models.Running, "s3://curves/test"
	if err := r.WithinTx(ctx, func(ctx context.Context) error {
		if err := r.SavePlan(ctx, []models.Batch{{ID: batchID, RunID: runID, Seq: 1, Stage: models.Cashflow, TaskID: taskID}},
			[]models.Task{{ID: taskID, RunID: runID, BatchID: batchID}}); err != nil {
			return err
		}
		return r.SaveRun(ctx, run)
	}); err != nil {
		t.Fatal(err)
	}
	if ok, err := r.ClaimVerification(ctx, taskID, "first", -time.Second); err != nil || !ok {
		t.Fatal("first verification claim", ok, err)
	}
	if ok, err := r.ClaimVerification(ctx, taskID, "second", time.Minute); err != nil || !ok {
		t.Fatal("recovered verification claim", ok, err)
	}
	if ok, err := r.ClaimVerification(ctx, taskID, "third", time.Minute); err != nil || ok {
		t.Fatal("duplicate verification claim", ok, err)
	}
	if err := r.ReleaseVerification(ctx, taskID, "first"); err != nil {
		t.Fatal(err)
	}
	if delivery, err := r.GetTask(ctx, taskID); err != nil || delivery.Verifier != "second" {
		t.Fatal("old verifier released new lease", delivery, err)
	}

	checkReportLease(t, ctx, r, run)
	checkImportLease(t, ctx, r, run)
}
func checkReportLease(t *testing.T, ctx context.Context, r *Repository, run *models.Run) {
	runID := run.ID
	run.State = models.Reporting
	if err := r.SaveRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	old, err := r.ClaimReport(ctx)
	if err != nil || old == nil {
		t.Fatal("claim report", old, err)
	}
	if _, err = r.db.ExecContext(ctx, `UPDATE cp_reports SET lease_until=now() WHERE run_id=$1`, runID); err != nil {
		t.Fatal(err)
	}
	fresh, err := r.ClaimReport(ctx)
	if err != nil || fresh == nil || fresh.Owner == old.Owner {
		t.Fatal("recover report", fresh, err)
	}
	if err = r.FinishReport(ctx, old, "stale", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err = r.FinishReport(ctx, fresh, "verified", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if got, err := r.GetRun(ctx, runID); err != nil || got.ReportRevision != "verified" || !got.ResultsReady {
		t.Fatal("unexpected report revision", got, err)
	}

}
func checkImportLease(t *testing.T, ctx context.Context, r *Repository, run *models.Run) {
	runID := run.ID
	first, err := r.ClaimImport(ctx)
	if err != nil || first == nil || first.Revision != "verified" {
		t.Fatal("claim import", first, err)
	}
	if _, err = r.db.ExecContext(ctx, `UPDATE cp_report_imports SET lease_until=now() WHERE run_id=$1`, runID); err != nil {
		t.Fatal(err)
	}
	second, err := r.ClaimImport(ctx)
	if err != nil || second == nil || second.Owner == first.Owner {
		t.Fatal("recover import", second, err)
	}
	if err = r.FinishImport(ctx, first, true); err != nil {
		t.Fatal(err)
	}
	run.ReportRevision = "verified"
	if status, generation := r.ImportState(ctx, run); status != "pending" || generation != "" {
		t.Fatal("stale import became active", status, generation)
	}
	if err = r.FinishImport(ctx, second, true); err != nil {
		t.Fatal(err)
	}
	if status, generation := r.ImportState(ctx, run); status != "active" || generation != second.Owner {
		t.Fatal("verified import not active", status, generation)
	}
}
