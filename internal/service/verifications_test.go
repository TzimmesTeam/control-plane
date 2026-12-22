package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func TestNativeResultSurvivesWorkerDeadlineAndRedelivery(t *testing.T) {
	svc, repo, _, publisher := fixture(t, 1)
	svc.cfg.Native = true
	svc.cfg.ReportBucket = "reports"
	svc.cfg.MaxAttempts = 1
	ctx := t.Context()
	run := start(t, svc)
	task := &publisher.tasks[0]
	delivery := repo.data.Tasks[task.ID]
	delivery.LeaseUntil = time.Now().Add(-time.Second)
	input := &models.ReportObject{Key: "worker-manifest.pb", Version: "original"}
	output := &models.ReportObject{Key: "accepted.json", Version: "verified"}
	firstCall := true
	svc.cfg.Verify = func(_ context.Context, _ *models.Run, job *models.VerificationJob) (*models.ReportObject, error) {
		if job.Verification.Source != *input {
			t.Fatalf("unexpected verification source: %+v", job.Verification.Source)
		}
		if firstCall {
			firstCall = false
			return nil, errors.New("S3 temporarily unavailable")
		}
		return output, nil
	}
	event := &events.Result{TaskID: task.ID, Status: "success", Manifest: input}
	apply(t, svc, event)
	apply(t, svc, &events.Result{TaskID: task.ID, Status: "success", Manifest: &models.ReportObject{Key: "duplicate"}})
	if !firstCall || !delivery.Verifying || len(repo.data.Verifications) != 1 {
		t.Fatal("result must be queued before any verification I/O")
	}
	if err := svc.expire(ctx, task.ID); err != nil {
		t.Fatal(err)
	}
	svc.verifyNext(ctx)
	if repo.data.Runs[run.ID].State != models.Running || len(repo.data.Tasks) != 1 || len(repo.data.Accepted) != 0 {
		t.Fatal("transient verification failure affected the worker attempt")
	}
	svc.verifyNext(ctx)
	apply(t, svc, event)
	checkAcceptedResult(t, repo, task, output)
}

func checkAcceptedResult(t *testing.T, repo *memoryRepo, task *models.Task, output *models.ReportObject) {
	t.Helper()
	current := repo.data.Runs[task.RunID]
	batch := repo.data.Batches[task.BatchID]
	if current.State != models.Reporting || current.ResultsReady || batch.Manifest == nil || *batch.Manifest != *output ||
		repo.data.Accepted[task.BatchID] != task.ID || len(repo.data.Tasks) != 1 {
		t.Fatal("verification did not accept exactly the current worker result")
	}
}

func TestExpiredVerificationOwnerCannotAccept(t *testing.T) {
	svc, repo, _, publisher := fixture(t, 1)
	svc.cfg.Native = true
	svc.cfg.ReportBucket = "reports"
	svc.cfg.Verify = func(context.Context, *models.Run, *models.VerificationJob) (*models.ReportObject, error) {
		return nil, errors.New("test claims manually")
	}
	start(t, svc)
	task := &publisher.tasks[0]
	apply(t, svc, &events.Result{TaskID: task.ID, Status: "success", Manifest: &models.ReportObject{Key: "source.pb"}})
	expired, err := repo.ClaimVerification(t.Context(), -time.Second)
	if err != nil || expired == nil {
		t.Fatal("missing initial claim", err)
	}
	current, err := repo.ClaimVerification(t.Context(), time.Minute)
	if err != nil || current == nil {
		t.Fatal("missing recovered claim", err)
	}
	event := &events.Result{TaskID: task.ID, Status: "success", Manifest: &models.ReportObject{Key: "accepted.json"}}
	if err := svc.finishVerification(t.Context(), expired, event); err != nil || len(repo.data.Accepted) != 0 {
		t.Fatal("stale claim accepted a result", err)
	}
	if err := svc.finishVerification(t.Context(), current, event); err != nil || repo.data.Accepted[task.BatchID] != task.ID {
		t.Fatal("recovered claim could not complete", err)
	}
}
