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
	applyMigrations(t, repo, "0001_simple_state_machine.sql", "0002_finish_on_pv.sql", "0003_single_cashflow_worker.sql")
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
	root, err := os.OpenRoot("../../../migrations")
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
		if _, execErr := repo.db.ExecContext(t.Context(), string(migration)); execErr != nil {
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

	applyMigrations(t, repo, "0003_single_cashflow_worker.sql")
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
	active, err := repo.ActiveRuns(ctx, 10)
	if err != nil || len(active) != 1 || active[0].ID != id || active[0].Ready {
		t.Fatal("expected to pick up the request before a prepared notification", active, err)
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
	claims := make(chan []models.Task, 2)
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
	count := 0
	for tasks := range claims {
		count += len(tasks)
	}
	if count != 1 {
		t.Fatal("double claim", count)
	}
	if err := r.FinishTask(ctx, taskID); err != nil {
		t.Fatal(err)
	}
	if err := r.MarkSent(ctx, taskID, time.Minute); err != nil {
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
	if remaining, err := r.RemainingBatches(ctx, runID); err != nil || remaining != 1 {
		t.Fatal(remaining, err)
	}
	batch.Stage = models.Done
	if err := r.SaveBatch(ctx, &batch); err != nil {
		t.Fatal(err)
	}
	if remaining, err := r.RemainingBatches(ctx, runID); err != nil || remaining != 0 {
		t.Fatal(remaining, err)
	}
	batches, err := r.ListBatches(ctx, runID)
	if err != nil || len(batches) != 1 {
		t.Fatal(batches, err)
	}
}
