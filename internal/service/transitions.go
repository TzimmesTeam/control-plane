package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func (s *Service) HandleResult(ctx context.Context, event *events.Result) error {
	if _, err := uuid.Parse(event.TaskID); err != nil {
		return fmt.Errorf("%w: invalid task_id", models.ErrInvalid)
	}
	if event.Status != "success" && event.Status != "error" {
		return fmt.Errorf("%w: status must be success or error", models.ErrInvalid)
	}
	if event.Status == "success" && len(event.OutputLinks) != 0 {
		return fmt.Errorf("%w: success must confirm a database write without output_links", models.ErrInvalid)
	}
	return s.transition(ctx, event, false)
}
func (s *Service) expire(ctx context.Context, id string) error {
	return s.transition(ctx, &events.Result{TaskID: id, Status: "error", Error: "worker deadline exceeded"}, true)
}
func (s *Service) transition(ctx context.Context, event *events.Result, expired bool) error {
	return s.repo.WithinTx(ctx, func(ctx context.Context) error {
		delivery, err := s.repo.GetTask(ctx, event.TaskID)
		if errors.Is(err, models.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		run, err := s.repo.LockRun(ctx, delivery.Task.RunID)
		if err != nil {
			return err
		}
		delivery, err = s.repo.GetTask(ctx, event.TaskID)
		if err != nil {
			return err
		}
		if run.State != models.Running || delivery.State == "done" {
			return nil
		}
		if expired && (delivery.State != "sent" || time.Now().Before(delivery.LeaseUntil)) {
			return nil
		}
		return s.finishCurrentTask(ctx, run, &delivery.Task, event)
	})
}

func (s *Service) finishCurrentTask(ctx context.Context, run *models.Run, task *models.Task, event *events.Result) error {
	if task.Stage != models.Cashflow {
		return nil
	}
	batch, err := s.repo.GetBatch(ctx, run.ID, task.BatchID)
	if err != nil {
		return err
	}
	if batch.TaskID != task.ID || batch.Stage != task.Stage {
		return nil
	}
	if err := s.repo.FinishTask(ctx, task.ID); err != nil {
		return err
	}
	return s.applyResult(ctx, run, batch, task, event)
}

func (s *Service) applyResult(ctx context.Context, run *models.Run, batch *models.Batch, task *models.Task, event *events.Result) error {
	if event.Status == "error" {
		return s.retry(ctx, run, batch, task, event.Error)
	}
	batch.Error = ""
	batch.Stage = models.Done
	if err := s.repo.SaveBatch(ctx, batch); err != nil {
		return err
	}
	remaining, err := s.repo.RemainingBatches(ctx, run.ID)
	if err != nil {
		return err
	}
	if remaining == 0 {
		run.State = models.Succeeded
		run.ResultsReady = true
		run.Error = ""
		return s.repo.SaveRun(ctx, run)
	}
	return nil
}

func (s *Service) retry(ctx context.Context, run *models.Run, batch *models.Batch, task *models.Task, reason string) error {
	if reason == "" {
		reason = "worker reported error"
	}
	if task.Attempt >= s.cfg.MaxAttempts {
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
