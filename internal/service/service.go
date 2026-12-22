package service

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

type Repository interface {
	WithinTx(context.Context, func(context.Context) error) error
	EnsureRun(context.Context, string, string) error
	GetRun(context.Context, string) (*models.Run, error)
	LockRun(context.Context, string) (*models.Run, error)
	SaveRun(context.Context, *models.Run) error
	ActiveRuns(context.Context, int) ([]models.Run, error)
	SaveBatch(context.Context, *models.Batch) error
	GetBatch(context.Context, string, string) (*models.Batch, error)
	ListBatches(context.Context, string) ([]models.Batch, error)
	RemainingBatches(context.Context, string) (int, error)
	AddTask(context.Context, *models.Task) error
	GetTask(context.Context, string) (*models.Delivery, error)
	FinishTask(context.Context, string) error
	AcceptAttempt(context.Context, *models.Batch) error
	ClaimTasks(context.Context, int, time.Duration) ([]models.Task, error)
	RecordProgress(context.Context, string, int64, time.Duration) error
	MarkSent(context.Context, string, time.Duration) error
	ReleaseTask(context.Context, string) error
	ExpiredTasks(context.Context, int) ([]models.Task, error)
	EnqueueVerification(context.Context, string, *models.ReportObject) error
	ClaimVerification(context.Context, time.Duration) (*models.VerificationJob, error)
	RenewVerification(context.Context, *models.VerificationJob, time.Duration) (bool, error)
	LockVerification(context.Context, *models.VerificationJob) (bool, error)
	RequeueVerification(context.Context, *models.VerificationJob) error
}
type ObjectStore interface {
	Resolve(context.Context, string) (string, error)
	Plan(context.Context, *models.Run, int, int) ([]models.Batch, models.ObjectRevision, error)
	SaveCurves(context.Context, *models.Run, []byte) (string, models.ObjectRevision, error)
}
type CurveSource interface {
	Fetch(ctx context.Context, snapshotDate string) ([]byte, error)
}
type Publisher interface {
	PublishTask(context.Context, *models.Task) error
}
type Settings struct {
	Native             bool
	Verify             func(context.Context, *models.Run, *models.VerificationJob) (*models.ReportObject, error)
	ReportBucket       string
	BatchSize          int
	MaxBatches         int
	MaxAttempts        int
	ScanInterval       time.Duration
	QueueTTL           time.Duration
	LeaseTTL           time.Duration
	PublishTimeout     time.Duration
	DefaultPortfolioID string
}
type Service struct {
	repo   Repository
	store  ObjectStore
	curves CurveSource
	pub    Publisher
	cfg    Settings
	log    *slog.Logger
}

func NewService(log *slog.Logger, repo Repository, store ObjectStore, curves CurveSource, pub Publisher, cfg *Settings) (*Service, error) {
	if repo == nil || store == nil || curves == nil || pub == nil {
		return nil, fmt.Errorf("service: missing dependency")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	settings := *cfg
	settings.setDefaults()
	return &Service{repo: repo, store: store, curves: curves, pub: pub, cfg: settings, log: log}, nil
}

func (cfg *Settings) setDefaults() {
	if cfg.QueueTTL == 0 {
		cfg.QueueTTL = 30 * time.Minute
	}
	if cfg.DefaultPortfolioID == "" {
		cfg.DefaultPortfolioID = "{snapshot_id}"
	}
}

func (s *Service) Run(ctx context.Context) {
	// Source resolution may block for a full planning lease. Keep delivery independent.
	var workers sync.WaitGroup
	workers.Go(func() { s.poll(ctx, s.plan) })
	if s.cfg.Verify != nil {
		workers.Go(func() { s.poll(ctx, s.verifyNext) })
	}
	s.poll(ctx, s.deliver)
	workers.Wait()
}
func (s *Service) poll(ctx context.Context, tick func(context.Context)) {
	ticker := time.NewTicker(s.cfg.ScanInterval)
	defer ticker.Stop()
	for {
		tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (s *Service) Tick(ctx context.Context) {
	s.plan(ctx)
	s.deliver(ctx)
}
func (s *Service) plan(ctx context.Context) {
	runs, err := s.repo.ActiveRuns(ctx, 100)
	if err != nil {
		s.log.Error("load active runs", "error", err)
		return
	}
	for i := range runs {
		run := &runs[i]
		if ctx.Err() != nil {
			return
		}
		if run.PortfolioID != "" && (run.State == models.Waiting || run.State == models.Preparing && time.Now().After(run.PlanningUntil)) {
			if prepareErr := s.prepare(ctx, run.ID); prepareErr != nil {
				s.log.Error("prepare run", "run_id", run.ID, "error", prepareErr)
			}
		}
	}
}
func (s *Service) deliver(ctx context.Context) {
	expired, err := s.repo.ExpiredTasks(ctx, 100)
	if err != nil {
		s.log.Error("load expired tasks", "error", err)
	} else {
		for i := range expired {
			task := &expired[i]
			if err := s.expire(ctx, task.ID); err != nil {
				s.log.Error("expire task", "task_id", task.ID, "error", err)
			}
		}
	}
	s.dispatch(ctx)
}
func (s *Service) dispatch(ctx context.Context) {
	for i := 0; i < 100 && ctx.Err() == nil; i++ {
		tasks, err := s.repo.ClaimTasks(ctx, 1, s.cfg.PublishTimeout*2)
		if err != nil {
			s.log.Error("claim tasks", "error", err)
			return
		}
		if len(tasks) == 0 {
			return
		}
		task := tasks[0]
		publishCtx, cancel := context.WithTimeout(ctx, s.cfg.PublishTimeout)
		if task.ResultBucket != "" {
			s.logTiming("dispatch_s3", &task)
		}
		err = s.pub.PublishTask(publishCtx, &task)
		cancel()
		if err == nil {
			err = s.repo.MarkSent(ctx, task.ID, s.cfg.QueueTTL)
		} else {
			if releaseErr := s.repo.ReleaseTask(ctx, task.ID); releaseErr != nil {
				s.log.Error("release task", "task_id", task.ID, "error", releaseErr)
			}
		}
		if err != nil {
			s.log.Error("publish task; will retry", "task_id", task.ID, "error", err)
			return
		}
	}
}

func (cfg *Settings) validate() error {
	if cfg == nil || cfg.BatchSize < 1 || cfg.MaxBatches < 1 || cfg.MaxAttempts < 1 || cfg.ScanInterval <= 0 || cfg.QueueTTL < 0 || cfg.LeaseTTL > (1<<62-1) || cfg.LeaseTTL <= 0 || cfg.PublishTimeout <= 0 {
		return fmt.Errorf("service: invalid settings")
	}
	return nil
}
