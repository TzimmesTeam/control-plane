package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
)

func (s *Service) HandleResult(ctx context.Context, stage models.Stage, event *events.Result) error {
	if _, err := uuid.Parse(event.TaskID); err != nil {
		return fmt.Errorf("%w: invalid task_id", models.ErrInvalid)
	}
	if event.Status != "success" && event.Status != "error" {
		return fmt.Errorf("%w: status must be success or error", models.ErrInvalid)
	}
	if event.Status == "success" {
		if err := validateSuccess(stage, event.OutputLinks); err != nil {
			return err
		}
	}
	return s.transition(ctx, stage, event, false)
}

func validateSuccess(stage models.Stage, links []models.OutputLink) error {
	switch stage {
	case models.PV:
		if len(links) != 0 {
			return fmt.Errorf("%w: PV success must confirm a database write without output_links", models.ErrInvalid)
		}
	case models.Cashflow:
		if len(links) == 0 {
			return fmt.Errorf("%w: missing output_links", models.ErrInvalid)
		}
		for _, link := range links {
			if _, _, err := s3.ParseURI(link.URI); err != nil {
				return fmt.Errorf("%w: invalid output link", models.ErrInvalid)
			}
		}
	default:
		return fmt.Errorf("%w: unknown worker stage", models.ErrInvalid)
	}
	return nil
}
func (s *Service) expire(ctx context.Context, id string) error {
	return s.transition(ctx, "", &events.Result{TaskID: id, Status: "error", Error: "worker deadline exceeded"}, true)
}
func (s *Service) transition(ctx context.Context, stage models.Stage, event *events.Result, expired bool) error {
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
		task := &delivery.Task
		if stage != "" && stage != task.Stage {
			return fmt.Errorf("%w: event subject does not match task stage", models.ErrInvalid)
		}
		if run.State.Terminal() || delivery.State == "done" {
			return nil
		}
		if expired && (delivery.State != "sent" || time.Now().Before(delivery.LeaseUntil)) {
			return nil
		}
		return s.finishCurrentTask(ctx, run, task, event)
	})
}

func (s *Service) finishCurrentTask(ctx context.Context, run *models.Run, task *models.Task, event *events.Result) error {
	if run.State != models.Running {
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
	if task.Stage == models.Cashflow {
		batch.CashflowLinks = event.OutputLinks
		batch.Stage = models.PV
		next := s.newTask(run, batch, models.PV, 1)
		batch.TaskID = next.ID
		if err := s.repo.AddTask(ctx, &next); err != nil {
			return err
		}
		return s.repo.SaveBatch(ctx, batch)
	}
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
	next := s.newTask(run, batch, task.Stage, task.Attempt+1)
	if err := s.repo.AddTask(ctx, &next); err != nil {
		return err
	}
	batch.TaskID = next.ID
	batch.Error = reason
	return s.repo.SaveBatch(ctx, batch)
}
