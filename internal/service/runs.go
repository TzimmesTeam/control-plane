package service

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
)

var snapshotPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type CreateRunInput struct {
	Empty         bool   `json:"empty_snapshot,omitempty"`
	SnapshotID    string `json:"snapshot_id"`
	PortfolioID   string `json:"portfolio_id,omitempty"`
	ReportDate    string `json:"report_dttm,omitempty"`
	CurvesURI     string `json:"curves_uri,omitempty"` // Legacy request field. Curves are fetched during preparation.
	PreparedURI   string `json:"prepared_uri,omitempty"`
	SourceVersion string `json:"source_version_id,omitempty"`
	SourceETag    string `json:"source_etag,omitempty"`
	EngineVersion string `json:"engine_version,omitempty"`
}

func runID(snapshot string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("control-plane/snapshot/"+snapshot)).String()
}
func validSnapshot(snapshot string) error {
	if !snapshotPattern.MatchString(snapshot) || snapshot == "." || snapshot == ".." {
		return fmt.Errorf("%w: invalid snapshot_id", models.ErrInvalid)
	}
	return nil
}
func (s *Service) CreateRun(ctx context.Context, in *CreateRunInput) (*models.Run, error) {
	return s.saveInput(ctx, in, false)
}

// Prepared accepts both the existing snapshot-only callback and optional metadata.
func (s *Service) Prepared(ctx context.Context, in *CreateRunInput) (*models.Run, error) {
	return s.saveInput(ctx, in, true)
}

func validateInput(in *CreateRunInput) error {
	if err := validSnapshot(in.SnapshotID); err != nil {
		return err
	}
	if in.PortfolioID != "" && (strings.TrimSpace(in.PortfolioID) == "" || len(in.PortfolioID) > 128) {
		return fmt.Errorf("%w: portfolio_id must contain 1 to 128 characters", models.ErrInvalid)
	}
	if in.ReportDate != "" {
		if _, err := time.Parse("2006-01-02", in.ReportDate); err != nil {
			return fmt.Errorf("%w: report_dttm must be YYYY-MM-DD", models.ErrInvalid)
		}
	}
	if in.CurvesURI != "" {
		if _, _, err := s3.ParseURI(in.CurvesURI); err != nil {
			return fmt.Errorf("%w: curves_uri must be an S3 URI", models.ErrInvalid)
		}
	}
	if in.PreparedURI != "" {
		if _, _, err := s3.ParseURI(in.PreparedURI); err != nil || strings.HasSuffix(in.PreparedURI, "/") {
			return fmt.Errorf("%w: prepared_uri must be an S3 object URI", models.ErrInvalid)
		}
	}
	return nil
}

func (s *Service) saveInput(ctx context.Context, in *CreateRunInput, ready bool) (*models.Run, error) {
	if err := validateInput(in); err != nil {
		return nil, err
	}
	id := runID(in.SnapshotID)
	var version int
	if s.cfg.ContractV2 {
		version = models.ContractV2
	}
	var result *models.Run
	err := s.repo.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.repo.EnsureRun(ctx, id, in.SnapshotID, version); err != nil {
			return err
		}
		run, err := s.repo.LockRun(ctx, id)
		if err != nil {
			return err
		}
		if err := mergePreparedInput(run, in, ready); err != nil {
			return err
		}
		if run.State != models.Waiting {
			result = run
			if ready && run.State == models.Preparing && !run.Ready {
				run.Ready = true
				return s.repo.SaveRun(ctx, run)
			}
			return nil
		}
		if err := s.prepareWaitingRun(run, ready, in.Empty); err != nil {
			return err
		}
		if err := s.repo.SaveRun(ctx, run); err != nil {
			return err
		}
		result = run
		return nil
	})
	return result, err
}

func mergeRunInput(run *models.Run, in *CreateRunInput) error {
	fields := []struct {
		name        string
		provided    string
		current     *string
		sourceField bool
	}{
		{name: "portfolio_id", provided: in.PortfolioID, current: &run.PortfolioID},
		{name: "report_dttm", provided: in.ReportDate, current: &run.ReportDate},
		{name: "prepared_uri", provided: in.PreparedURI, current: &run.PreparedURI, sourceField: true},
		{name: "source_version_id", provided: in.SourceVersion, current: &run.SourceVersion, sourceField: true},
		{name: "source_etag", provided: strings.Trim(in.SourceETag, "\""), current: &run.SourceETag, sourceField: true},
		{name: "engine_version", provided: in.EngineVersion, current: &run.EngineVersion},
	}
	for _, field := range fields {
		if field.provided == "" {
			continue
		}
		mutable := run.State == models.Waiting || run.State == models.Preparing && field.sourceField && *field.current == ""
		if *field.current != field.provided && (!mutable || *field.current != "" && !slices.Contains(run.DefaultedFields, field.name)) {
			return fmt.Errorf("%w: %s differs from saved value", models.ErrConflict, field.name)
		}
		if mutable {
			*field.current = field.provided
			run.DefaultedFields = slices.DeleteFunc(run.DefaultedFields, func(name string) bool { return name == field.name })
		}
	}
	return nil
}

func (s *Service) applyDefaults(run *models.Run) {
	if run.ContractVersion == models.ContractV2 && run.EngineVersion == "" {
		run.EngineVersion = "v2.1"
	}
	if run.PortfolioID == "" {
		run.PortfolioID = strings.ReplaceAll(s.cfg.DefaultPortfolioID, "{snapshot_id}", run.SnapshotID)
		run.DefaultedFields = append(run.DefaultedFields, "portfolio_id")
	}
	if run.ReportDate == "" && run.ContractVersion != models.ContractV2 {
		run.ReportDate = s.cfg.DefaultReportDate
		run.DefaultedFields = append(run.DefaultedFields, "report_dttm")
	}
}
func (s *Service) GetRun(ctx context.Context, id string) (*models.Run, error) {
	return s.repo.GetRun(ctx, id)
}
func (s *Service) GetRunBySnapshot(ctx context.Context, snapshot string) (*models.Run, error) {
	if err := validSnapshot(snapshot); err != nil {
		return nil, err
	}
	return s.GetRun(ctx, runID(snapshot))
}
func (s *Service) ListRunBatches(ctx context.Context, id string) ([]models.Batch, error) {
	run, err := s.repo.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}
	return s.repo.ListBatches(ctx, run.ID)
}
func (s *Service) CancelRun(ctx context.Context, id string) (*models.Run, error) {
	var result *models.Run
	err := s.repo.WithinTx(ctx, func(ctx context.Context) error {
		run, err := s.repo.LockRun(ctx, id)
		if err != nil {
			return err
		}
		if !run.State.Terminal() {
			run.State = models.Canceled
			if err := s.repo.SaveRun(ctx, run); err != nil {
				return err
			}
		}
		result = run
		return nil
	})
	return result, err
}

func mergePreparedInput(run *models.Run, in *CreateRunInput, ready bool) error {
	previous := *run
	if err := mergeRunInput(run, in); err != nil {
		return err
	}
	if in.Empty && (!ready || in.PreparedURI == "") {
		return fmt.Errorf("%w: empty_snapshot requires a prepared callback with URI", models.ErrInvalid)
	}
	if ready && !in.Empty && run.ContractVersion == models.ContractV2 && (run.ReportDate == "" || slices.Contains(run.DefaultedFields, "report_dttm")) {
		return fmt.Errorf("%w: explicit report_dttm required for v2", models.ErrInvalid)
	}
	if run.State == models.Preparing &&
		(run.PreparedURI != previous.PreparedURI || run.SourceETag != previous.SourceETag || run.SourceVersion != previous.SourceVersion) {
		// A callback can supply missing source metadata after the scanner claims the run.
		// Fence that plan before persisting the more precise input.
		run.State = models.Waiting
		run.PlanningToken = ""
		run.PlanningUntil = time.Time{}
		if run.PlanningAttempts > 0 {
			run.PlanningAttempts--
		}
	}
	return nil
}

func (s *Service) prepareWaitingRun(run *models.Run, ready, empty bool) error {
	s.applyDefaults(run)
	if err := validateInput(&CreateRunInput{SnapshotID: run.SnapshotID, PortfolioID: run.PortfolioID, ReportDate: run.ReportDate}); err != nil {
		return err
	}
	if ready {
		run.Ready = true
		if empty {
			run.State = models.Failed
			run.Error = "prepared snapshot contains no accepted deals"
		}
	}
	return nil
}
