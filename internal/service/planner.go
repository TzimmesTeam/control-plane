package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func (s *Service) claimPreparation(ctx context.Context, id string) (*models.Run, error) {
	var run *models.Run
	err := s.repo.WithinTx(ctx, func(ctx context.Context) error {
		current, err := s.repo.LockRun(ctx, id)
		if err != nil {
			return err
		}
		if current.PortfolioID == "" || current.State != models.Waiting && (current.State != models.Preparing || !time.Now().After(current.PlanningUntil)) {
			return nil
		}
		if current.ContractVersion == models.ContractV2 && (current.ReportDate == "" || slices.Contains(current.DefaultedFields, "report_dttm")) {
			if !current.Ready {
				return nil
			}
			current.State = models.Failed
			current.Error = "explicit report_dttm required for v2"
			return s.repo.SaveRun(ctx, current)
		}
		if current.PlanningAttempts >= s.cfg.MaxAttempts {
			current.State = models.Failed
			current.Error = "preparation attempts exhausted"
			return s.repo.SaveRun(ctx, current)
		}
		current.State = models.Preparing
		current.PlanningToken = uuid.NewString()
		current.PlanningAttempts++
		current.PlanningUntil = time.Now().Add(s.cfg.LeaseTTL)
		if err := s.repo.SaveRun(ctx, current); err != nil {
			return err
		}
		run = current
		return nil
	})
	return run, err
}

func (s *Service) prepare(ctx context.Context, id string) error {
	run, err := s.claimPreparation(ctx, id)
	if err != nil || run == nil {
		return err
	}
	planCtx, cancel := context.WithDeadline(ctx, run.PlanningUntil)
	defer cancel()
	uri := run.PreparedURI
	if uri == "" {
		uri, err = s.store.Resolve(planCtx, run.SnapshotID)
	}
	run.PreparedURI = uri
	var batches []models.Batch
	if err == nil {
		var source models.ObjectRevision
		batches, source, err = s.store.Plan(planCtx, run, s.cfg.BatchSize, s.cfg.MaxBatches)
		run.SourceVersion = source.VersionID
		run.SourceETag = source.ETag
		if run.ContractVersion == models.ContractV2 {
			run.SourceSize = source.Size
		}
	}
	if err == nil && len(batches) > 0 {
		err = s.prepareCurves(planCtx, run)
	}
	if err != nil {
		awaitingInput, saveErr := s.recordPreparationFailure(ctx, run, err)
		if saveErr != nil {
			return fmt.Errorf("prepare: %w; save failure: %w", err, saveErr)
		}
		if awaitingInput {
			return nil
		}
		return err
	}
	return s.savePreparedBatches(ctx, run, batches)
}

func (s *Service) prepareCurves(ctx context.Context, run *models.Run) error {
	snapshotDate := run.ReportDate
	if snapshotDate == defaultReportDate && slices.Contains(run.DefaultedFields, "report_dttm") {
		snapshotDate = ""
	}
	data, err := s.curves.Fetch(ctx, snapshotDate)
	if err != nil {
		return fmt.Errorf("download curves: %w", err)
	}
	uri, revision, err := s.store.SaveCurves(ctx, run, data)
	if err != nil {
		return fmt.Errorf("store curves: %w", err)
	}
	run.CurvesURI = uri
	if run.ContractVersion == models.ContractV2 {
		run.CurvesVersion = revision.VersionID
		run.CurvesETag = revision.ETag
	}
	return nil
}

func (s *Service) recordPreparationFailure(ctx context.Context, run *models.Run, cause error) (bool, error) {
	var awaitingInput bool
	err := s.repo.WithinTx(ctx, func(ctx context.Context) error {
		current, err := s.repo.LockRun(ctx, run.ID)
		if err != nil || current.State != models.Preparing || current.PlanningToken != run.PlanningToken {
			return err
		}
		current.State = models.Waiting
		current.PlanningToken = ""
		current.PlanningUntil = time.Time{}
		awaitingInput = !current.Ready && errors.Is(cause, models.ErrPreparedNotFound)
		if awaitingInput {
			// A registration can precede publication of its input.
			current.PlanningAttempts--
			current.Error = ""
			return s.repo.SaveRun(ctx, current)
		}
		current.Error = cause.Error()
		if current.PlanningAttempts >= s.cfg.MaxAttempts {
			current.State = models.Failed
		}
		return s.repo.SaveRun(ctx, current)
	})
	return awaitingInput, err
}

func (s *Service) savePreparedBatches(ctx context.Context, run *models.Run, batches []models.Batch) error {
	return s.repo.WithinTx(ctx, func(ctx context.Context) error {
		current, err := s.repo.LockRun(ctx, run.ID)
		if err != nil {
			return err
		}
		if current.State != models.Preparing || current.PlanningToken != run.PlanningToken {
			return nil
		}
		current.PreparedURI = run.PreparedURI
		current.Ready = true
		current.SourceVersion = run.SourceVersion
		current.SourceETag = run.SourceETag
		current.SourceSize = run.SourceSize
		current.CurvesURI = run.CurvesURI
		current.CurvesVersion = run.CurvesVersion
		current.CurvesETag = run.CurvesETag
		current.TotalBatches = len(batches)
		current.TotalDeals = 0
		current.State = models.Running
		current.Error = ""
		current.PlanningToken = ""
		current.PlanningUntil = time.Time{}
		for i := range batches {
			batch := &batches[i]
			batch.ContractVersion = current.ContractVersion
			current.TotalDeals += batch.DealCount
			task := newTask(current, batch, 1)
			batch.Stage = models.Cashflow
			batch.TaskID = task.ID
			if err := s.repo.SaveBatch(ctx, batch); err != nil {
				return err
			}
			if err := s.repo.AddTask(ctx, &task); err != nil {
				return err
			}
		}
		if len(batches) == 0 {
			current.State = models.Failed
			current.Error = "prepared snapshot contains no accepted deals"
		}
		return s.repo.SaveRun(ctx, current)
	})
}

func newTask(run *models.Run, batch *models.Batch, attempt int) models.Task {
	id := uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("%s/%s/%s/%d", run.ID, batch.ID, models.Cashflow, attempt))).String()
	task := models.Task{
		ID: id, RunID: run.ID, BatchID: batch.ID, Stage: models.Cashflow, Attempt: attempt,
		SnapshotID: run.SnapshotID, PortfolioID: run.PortfolioID, ReportDate: run.ReportDate,
		SourceURI: run.PreparedURI, SourceVersion: run.SourceVersion, SourceETag: run.SourceETag,
		IDsURI: batch.IDsURI, CurvesURI: run.CurvesURI, EngineVersion: run.EngineVersion,
	}
	if batch.ContractVersion == models.ContractV2 {
		task.ContractVersion = batch.ContractVersion
		task.SourceSize = run.SourceSize
		task.CurvesVersion = run.CurvesVersion
		task.CurvesETag = run.CurvesETag
		task.FirstRowGroup = batch.FirstRowGroup
		task.RowGroupCount = batch.RowGroupCount
		task.DealCount = batch.DealCount
	}
	return task
}
