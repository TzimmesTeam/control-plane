package service

import (
	"context"
	"errors"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

const verificationLease = time.Minute

func (s *Service) verifyNext(ctx context.Context) {
	job, err := s.repo.ClaimVerification(ctx, verificationLease)
	if err != nil {
		s.log.ErrorContext(ctx, "claim result verification", "error", err)
		return
	}
	if job == nil {
		return
	}
	if err := s.verify(ctx, job); err != nil && ctx.Err() == nil {
		s.log.ErrorContext(ctx, "verify worker result", "task_id", job.Task.ID, "error", err)
		if retryErr := s.repo.RequeueVerification(ctx, job); retryErr != nil {
			s.log.ErrorContext(ctx, "reschedule verification", "task_id", job.Task.ID, "error", retryErr)
		}
	}
}

func (s *Service) verify(ctx context.Context, job *models.VerificationJob) error {
	run, err := s.repo.GetRun(ctx, job.Task.RunID)
	if err != nil || run.State != models.Running {
		return err
	}
	work, cancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		s.keepVerificationClaim(work, cancel, job)
	}()
	start := time.Now()
	manifest, err := s.cfg.Verify(work, run, job)
	claimErr := work.Err()
	cancel()
	<-stopped
	if claimErr != nil {
		return claimErr
	}
	if err != nil && !errors.Is(err, models.ErrInvalid) {
		return err
	}
	event := &events.Result{TaskID: job.Task.ID, Status: "success", Manifest: manifest}
	if err != nil {
		event.Status = "error"
		event.Error = "result verification: " + err.Error()
	}
	s.log.InfoContext(ctx, "verify_s3", "run_id", run.ID, "task_id", job.Task.ID, "verify_us", time.Since(start).Microseconds())
	return s.finishVerification(ctx, job, event)
}

func (s *Service) keepVerificationClaim(ctx context.Context, cancel context.CancelFunc, job *models.VerificationJob) {
	tick := time.NewTicker(verificationLease / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			owned, err := s.repo.RenewVerification(ctx, job, verificationLease)
			if err != nil && ctx.Err() == nil {
				s.log.WarnContext(ctx, "renew verification claim", "task_id", job.Task.ID, "error", err)
			}
			if !owned {
				cancel()
				return
			}
		}
	}
}

func (s *Service) finishVerification(ctx context.Context, job *models.VerificationJob, event *events.Result) error {
	start := time.Now()
	committed := false
	err := s.repo.WithinTx(ctx, func(ctx context.Context) error {
		run, err := s.repo.LockRun(ctx, job.Task.RunID)
		if err != nil || run.State != models.Running {
			return err
		}
		owned, err := s.repo.LockVerification(ctx, job)
		if err != nil || !owned {
			return err
		}
		batch, err := s.repo.GetBatch(ctx, run.ID, job.Task.BatchID)
		if err != nil || batch.TaskID != job.Task.ID || batch.Stage != models.Cashflow {
			return err
		}
		if err := s.finishCurrentTask(ctx, run, batch, &job.Task, event); err != nil {
			return err
		}
		committed = true
		return nil
	})
	if err == nil && committed && event.Status == "success" {
		s.logTiming("accepted_s3", &job.Task)
		s.log.InfoContext(ctx, "accept_tx", "run_id", job.Task.RunID, "task_id", job.Task.ID, "tx_us", time.Since(start).Microseconds())
	}
	return err
}
