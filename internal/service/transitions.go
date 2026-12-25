package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func (s *Service) HandleResult(ctx context.Context, event *events.Result) error {
	if _, err := uuid.Parse(event.TaskID); err != nil {
		return fmt.Errorf("%w: invalid task_id", models.ErrInvalid)
	}
	if event.Status == "success" && event.Manifest != nil {
		return s.acceptManifest(ctx, event)

	}
	if event.Status == "progress" {
		if err := validateProgress(event); err != nil {
			return err
		}
		return s.transition(ctx, event, false, "")
	}
	if event.Status != "success" && event.Status != "error" {
		return fmt.Errorf("%w: status must be success or error", models.ErrInvalid)
	}
	if event.Status == "error" &&
		(strings.TrimSpace(event.ErrorCode) == "" || strings.TrimSpace(event.Error) == "") {
		return fmt.Errorf("%w: error requires error_code and error", models.ErrInvalid)
	}
	return s.transition(ctx, event, false, "")
}
func (s *Service) expire(ctx context.Context, id string) error {
	return s.transition(ctx, &events.Result{TaskID: id, Status: "error", Error: "worker deadline exceeded"}, true, "")
}
func (s *Service) transition(ctx context.Context, event *events.Result, expired bool, verifier string) error {
	start := time.Now()
	var accepted *models.Task
	err := s.repo.WithinTx(ctx, func(ctx context.Context) error {
		return s.applyTransition(ctx, event, expired, verifier, &accepted)
	})
	if err == nil && accepted != nil {
		s.logTiming("accepted_s3", accepted)
		s.log.Info("accept_tx", "run_id", accepted.RunID, "task_id", accepted.ID, "tx_us", time.Since(start).Microseconds())
	}
	return err
}

func (s *Service) finishCurrentTask(ctx context.Context, run *models.Run, batch *models.Batch, task *models.Task, event *events.Result) error {
	if event.Status == "success" {
		if run.Native != (event.Manifest != nil) {
			return models.ErrInvalid
		}
		batch.Manifest = event.Manifest
		if err := s.repo.AcceptAttempt(ctx, batch); err != nil {
			return err
		}
	}
	if err := s.repo.FinishTask(ctx, task.ID); err != nil {
		return err
	}
	return s.applyResult(ctx, run, batch, task, event)
}

func (s *Service) applyResult(ctx context.Context, run *models.Run, batch *models.Batch, task *models.Task, event *events.Result) error {
	if event.Status == "error" {
		return s.retry(ctx, run, batch, task, event.Error, event.ErrorCode)
	}
	batch.Error = ""
	batch.Stage = models.Done
	if err := s.repo.SaveBatch(ctx, batch); err != nil {
		return err
	}
	remaining, err := s.repo.HasRemainingBatches(ctx, run.ID)
	if err != nil {
		return err
	}
	if !remaining {
		if run.ReportBucket != "" {
			run.State = models.Reporting
			run.ResultsReady = false
			return s.repo.SaveRun(ctx, run)
		}
		run.State = models.Succeeded
		run.ResultsReady = true
		run.Error = ""
		return s.repo.SaveRun(ctx, run)
	}
	return nil
}

func (s *Service) retry(ctx context.Context, run *models.Run, batch *models.Batch, task *models.Task, reason, code string) error {
	if reason == "" {
		reason = "worker reported error"
	}
	if task.Attempt >= s.cfg.MaxAttempts || code == "invalid_input" || code == "deal_too_large" {
		run.State = models.Failed
		run.Error = fmt.Sprintf("%s task %s failed after %d attempts: %s", task.Stage, task.ID, task.Attempt, reason)
		batch.Stage = models.Stage(models.Failed)
		batch.Error = reason
		if err := s.repo.SaveBatch(ctx, batch); err != nil {
			return err
		}
		return s.repo.SaveRun(ctx, run)
	}
	next := newTask(run, batch, task.Attempt+1)
	if err := s.repo.AddTask(ctx, &next); err != nil {
		return err
	}
	batch.TaskID = next.ID
	batch.Error = reason
	return s.repo.SaveBatch(ctx, batch)
}

func validateProgress(event *events.Result) error {
	if event.Processed == nil || *event.Processed < 0 {
		return fmt.Errorf("%w: invalid task progress", models.ErrInvalid)
	}
	return nil
}

func (s *Service) recordProgress(ctx context.Context, event *events.Result, task *models.Task) error {
	if *event.Processed > int64(task.DealCount) {
		return fmt.Errorf("%w: progress exceeds task size", models.ErrInvalid)
	}
	return s.repo.RecordProgress(ctx, event.TaskID, *event.Processed, 2*s.cfg.LeaseTTL)
}

func (s *Service) acceptManifest(ctx context.Context, event *events.Result) error {
	const verifyTimeout = 4 * time.Minute
	delivery, err := s.repo.GetTask(ctx, event.TaskID)
	if errors.Is(err, models.ErrNotFound) {
		return nil
	}
	if err != nil || delivery.State == "done" {
		return err
	}
	verifier := uuid.NewString()
	var run *models.Run
	claimed := false
	err = s.repo.WithinTx(ctx, func(ctx context.Context) error {
		var claimErr error
		run, claimErr = s.repo.LockRun(ctx, delivery.Task.RunID)
		if claimErr != nil || run.State != models.Running {
			return claimErr
		}
		delivery, claimErr = s.repo.GetTask(ctx, event.TaskID)
		if claimErr != nil || delivery.State == "done" {
			return claimErr
		}
		if !run.Native || s.cfg.Verify == nil {
			return models.ErrInvalid
		}
		claimed, claimErr = s.repo.ClaimVerification(ctx, event.TaskID, verifier, verifyTimeout+time.Minute)
		if claimErr == nil && !claimed {
			return errors.New("result verification already in progress")
		}
		return claimErr
	})
	if err != nil || !claimed {
		return err
	}
	defer s.releaseVerification(ctx, event.TaskID, verifier)

	started := time.Now()
	work, cancel := context.WithTimeout(ctx, verifyTimeout)
	defer cancel()
	verified, err := s.cfg.Verify(work, run, &delivery.Task, event.Manifest)
	s.log.Info("verify_s3", "run_id", run.ID, "task_id", event.TaskID, "verify_us", time.Since(started).Microseconds(), "success", err == nil)
	if err != nil {
		return err
	}
	copyEvent := *event
	copyEvent.Manifest = verified
	return s.transition(work, &copyEvent, false, verifier)
}

func (s *Service) applyTransition(ctx context.Context, event *events.Result, expired bool, verifier string, accepted **models.Task) error {
	run, delivery, err := s.lockDelivery(ctx, event.TaskID)
	if err != nil || delivery == nil {
		return err
	}
	if run.State != models.Running || delivery.State == "done" {
		return nil
	}
	if staleExpiry(delivery, expired) {
		return nil
	}
	if event.Status == "progress" {
		return s.recordProgress(ctx, event, &delivery.Task)
	}
	if delivery.Task.Stage != models.Cashflow {
		return nil
	}
	batch, err := s.repo.GetBatch(ctx, run.ID, delivery.Task.BatchID)
	if err != nil {
		return err
	}
	if batch.TaskID != delivery.Task.ID || batch.Stage != delivery.Task.Stage {
		return nil
	}
	if event.Manifest != nil && event.Status == "success" {
		if verifier == "" || verifier != delivery.Verifier {
			return errors.New("result verification lease lost")
		}
		*accepted = &delivery.Task
	}
	return s.finishCurrentTask(ctx, run, batch, &delivery.Task, event)
}

func (s *Service) lockDelivery(ctx context.Context, taskID string) (*models.Run, *models.Delivery, error) {
	delivery, err := s.repo.GetTask(ctx, taskID)
	if errors.Is(err, models.ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	run, err := s.repo.LockRun(ctx, delivery.Task.RunID)
	if err != nil {
		return nil, nil, err
	}
	delivery, err = s.repo.GetTask(ctx, taskID)
	if err != nil {
		return nil, nil, err
	}
	return run, delivery, nil
}

func (s *Service) releaseVerification(ctx context.Context, taskID, verifier string) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.repo.ReleaseVerification(cleanup, taskID, verifier); err != nil {
		s.log.Warn("release result verification", "task_id", taskID, "error", err)
	}
}

func staleExpiry(d *models.Delivery, expired bool) bool {
	return expired && (d.State != "sent" || !d.Expired || d.Verifier != "")
}
