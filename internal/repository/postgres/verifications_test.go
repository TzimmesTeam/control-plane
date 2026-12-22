package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func TestVerificationCheckpointSurvivesReclaim(t *testing.T) {
	repo := integrationRepo(t)
	ctx := t.Context()
	runID, taskID := uuid.NewString(), uuid.NewString()
	if err := repo.EnsureRun(ctx, runID, "native"); err != nil {
		t.Fatal(err)
	}
	run, err := repo.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	run.State, run.CurvesURI = models.Running, "s3://curated/curves.parquet"
	if saveErr := repo.SaveRun(ctx, run); saveErr != nil {
		t.Fatal(saveErr)
	}
	task := models.Task{ID: taskID, RunID: runID, Stage: models.Cashflow, Attempt: 1}
	if addErr := repo.AddTask(ctx, &task); addErr != nil {
		t.Fatal(addErr)
	}
	source := &models.ReportObject{Key: "original.pb", Version: "v1"}
	if enqueueErr := repo.EnqueueVerification(ctx, taskID, source); enqueueErr != nil {
		t.Fatal(enqueueErr)
	}
	if enqueueErr := repo.EnqueueVerification(ctx, taskID, &models.ReportObject{Key: "duplicate.pb"}); enqueueErr != nil {
		t.Fatal(enqueueErr)
	}
	checkVerificationResume(t, repo, taskID, source)
}

func checkVerificationResume(t *testing.T, repo *Repository, taskID string, source *models.ReportObject) {
	t.Helper()
	ctx := t.Context()
	first, err := repo.ClaimVerification(ctx, time.Minute)
	if err != nil || first == nil || first.Verification.Source != *source {
		t.Fatal("expected original result claim", first, err)
	}
	if duplicate, claimErr := repo.ClaimVerification(ctx, time.Minute); claimErr != nil || duplicate != nil {
		t.Fatal("job claimed twice", duplicate, claimErr)
	}
	part := &models.ReportObject{Key: "part/checkpoint.json", Version: "v2"}
	if saveErr := repo.SaveVerifiedPart(ctx, first, 3, part); saveErr != nil {
		t.Fatal(saveErr)
	}
	if progressErr := repo.RecordProgress(ctx, taskID, 1, -time.Second); progressErr != nil {
		t.Fatal(progressErr)
	}
	if expired, expiredErr := repo.ExpiredTasks(ctx, 10); expiredErr != nil || len(expired) != 0 {
		t.Fatal("verification became subject to the worker deadline", expired, expiredErr)
	}
	checkVerificationOwner(t, repo, first, part)
}

func checkVerificationOwner(t *testing.T, repo *Repository, first *models.VerificationJob, part *models.ReportObject) {
	t.Helper()
	ctx := t.Context()
	taskID := first.Task.ID
	if _, updateErr := repo.db.ExecContext(ctx, `UPDATE cp_tasks SET available_at=clock_timestamp()-interval '1 second' WHERE id=$1`, taskID); updateErr != nil {
		t.Fatal(updateErr)
	}
	second, err := repo.ClaimVerification(ctx, time.Minute)
	if err != nil || second == nil || first.Verification.Owner == second.Verification.Owner || second.Verification.Parts["3"] != *part {
		t.Fatal("expected the new owner to recover the saved part", second, err)
	}
	if saveErr := repo.SaveVerifiedPart(ctx, first, 4, part); !errors.Is(saveErr, models.ErrVerificationClaimLost) {
		t.Fatal("stale owner saved a part", saveErr)
	}
}
