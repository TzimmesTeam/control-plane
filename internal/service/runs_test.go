package service

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func TestPreparedMetadataOverridesDefaults(t *testing.T) {
	s, _, _, pub := fixture(t, 1)
	in := CreateRunInput{SnapshotID: "ab12", PortfolioID: "real-portfolio", ReportDate: "2026-11-17"}
	run, err := s.Prepared(context.Background(), &in)
	if err != nil {
		t.Fatal(err)
	}
	if run.PortfolioID != in.PortfolioID || run.ReportDate != in.ReportDate || run.CurvesURI != "" || len(run.DefaultedFields) != 0 {
		t.Fatal("metadata lost", run)
	}
	s.Tick(context.Background())
	if len(pub.tasks) != 1 || pub.tasks[0].PortfolioID != in.PortfolioID || pub.tasks[0].ReportDate != in.ReportDate || pub.tasks[0].CurvesURI != testCurvesURI {
		t.Fatal("metadata not forwarded", pub.tasks)
	}
	if dates := s.curves.(*fakeCurveSource).dates; !slices.Equal(dates, []string{in.ReportDate}) {
		t.Fatal("requested wrong snapshot date", dates)
	}
}

func TestPartialMetadataAndConfiguredDefaults(t *testing.T) {
	s, _, _, _ := fixture(t, 1)
	s.cfg.DefaultPortfolioID = "portfolio-{snapshot_id}"
	run, err := s.Prepared(context.Background(), &CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-17"})
	if err != nil {
		t.Fatal(err)
	}
	if run.PortfolioID != "portfolio-ab12" || run.ReportDate != "2026-11-17" || len(run.DefaultedFields) != 1 || slices.Contains(run.DefaultedFields, "report_dttm") {
		t.Fatal("incorrect fallback", run)
	}
	duplicate, err := s.Prepared(context.Background(), &CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-17"})
	if err != nil || duplicate.ReportDate != run.ReportDate {
		t.Fatal("duplicate recalculated saved metadata", duplicate, err)
	}
}

func TestCallbackCanReplaceDefaultsBeforePlanning(t *testing.T) {
	s, _, _, _ := fixture(t, 1)
	run, err := s.CreateRun(context.Background(), &CreateRunInput{SnapshotID: "ab12"})
	if err != nil || run.Ready || len(run.DefaultedFields) != 1 {
		t.Fatal("optional registration failed", run, err)
	}
	in := CreateRunInput{SnapshotID: "ab12", PortfolioID: "p-real", ReportDate: "2026-11-17"}
	updated, err := s.Prepared(context.Background(), &in)
	if err != nil || updated.ID != run.ID || !updated.Ready || updated.PortfolioID != in.PortfolioID || updated.ReportDate != in.ReportDate || len(updated.DefaultedFields) != 0 {
		t.Fatal("callback did not replace fallback", updated, err)
	}
}

func TestStartedRunMetadataIsImmutable(t *testing.T) {
	s, r, _, _ := fixture(t, 1)
	run, err := s.Prepared(context.Background(), &CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-16"})
	if err != nil {
		t.Fatal(err)
	}
	s.Tick(context.Background())
	_, err = s.Prepared(context.Background(), &CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-17"})
	if !errors.Is(err, models.ErrConflict) || r.data.Runs[run.ID].ReportDate != run.ReportDate {
		t.Fatal("running parameters changed", err)
	}
	if _, err := s.Prepared(context.Background(), &CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-16"}); err != nil {
		t.Fatal("duplicate callback rejected", err)
	}
}

func TestPreparedRevisionFencesAPlanAndConflictsAfterPinning(t *testing.T) {
	s, _, _, publisher := fixture(t, 1)
	run := register(t, s)
	claimed, err := s.claimPreparation(t.Context(), run.ID)
	if err != nil || claimed == nil {
		t.Fatalf("claim preparation: %v, %v", claimed, err)
	}
	input := CreateRunInput{
		SnapshotID: run.SnapshotID, PreparedURI: "s3://curated/prepared.parquet",
		SourceVersion: "version-1", SourceETag: `"etag-1"`,
	}
	prepared, err := s.Prepared(t.Context(), &input)
	if err != nil || prepared.ID != run.ID || prepared.State != models.Waiting || prepared.SourceETag != "etag-1" {
		t.Fatalf("prepared callback: %v, %v", prepared, err)
	}
	if err := s.savePreparedBatches(t.Context(), claimed, nil); err != nil {
		t.Fatal(err)
	}
	s.Tick(t.Context())
	if len(publisher.tasks) != 1 || publisher.tasks[0].SourceURI != input.PreparedURI {
		t.Fatalf("superseded plan was used: %+v", publisher.tasks)
	}
	if duplicate, err := s.Prepared(t.Context(), &input); err != nil || duplicate.ID != run.ID {
		t.Fatalf("repeat callback: %v, %v", duplicate, err)
	}
	input.SourceVersion = "another-version"
	if _, err := s.Prepared(t.Context(), &input); !errors.Is(err, models.ErrConflict) {
		t.Fatalf("conflicting callback: %v", err)
	}
}

func TestPreregisteredRunWaitsForPublicationWithoutSpendingAttempts(t *testing.T) {
	for _, mode := range []string{"resolved by callback", "known URI without callback"} {
		t.Run(mode, func(t *testing.T) {
			checkPublication(t, mode)
		})
	}
}

func TestPreparedNotificationStillRequiresPublishedInput(t *testing.T) {
	s, repo, store, _ := fixture(t, 1)
	s.cfg.MaxAttempts = 1
	store.resolveErr = models.ErrPreparedNotFound
	run, err := s.Prepared(t.Context(), &CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-16"})
	if err != nil {
		t.Fatal(err)
	}
	s.Tick(t.Context())
	if current := repo.data.Runs[run.ID]; current.State != models.Failed || current.PlanningAttempts != 1 || current.Error == "" {
		t.Fatalf("missing published input did not consume an attempt: %+v", current)
	}
}

func TestInvalidOptionalMetadataRejectedWithoutCreatingRun(t *testing.T) {
	for _, in := range []CreateRunInput{
		{SnapshotID: "ab12", ReportDate: "bad-date"},
		{SnapshotID: "ab12", PreparedURI: "https://wrong.example/curves"},
		{SnapshotID: "ab12", PortfolioID: " "},
	} {
		s, r, _, _ := fixture(t, 1)
		if _, err := s.Prepared(context.Background(), &in); !errors.Is(err, models.ErrInvalid) {
			t.Fatal("invalid metadata accepted", in, err)
		}
		if len(r.data.Runs) != 0 {
			t.Fatal("invalid callback created a run")
		}
	}
}

func TestCallbackPreservesExplicitRegistration(t *testing.T) {
	s, _, _, _ := fixture(t, 1)
	registered := register(t, s)
	run, err := s.Prepared(context.Background(), &CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-16"})
	if err != nil || run.PortfolioID != registered.PortfolioID || run.ReportDate != registered.ReportDate || len(run.DefaultedFields) != 0 {
		t.Fatal("callback replaced registered parameters", run, err)
	}
}

func TestDateMustBeExplicit(t *testing.T) {
	s, _, _, pub := fixture(t, 1)
	in := CreateRunInput{SnapshotID: "undated"}
	if _, err := s.CreateRun(t.Context(), &in); err != nil {
		t.Fatal(err)
	}
	s.Tick(t.Context())
	if len(pub.tasks) != 0 {
		t.Fatal("scheduled without report date")
	}
	if _, err := s.Prepared(t.Context(), &in); !errors.Is(err, models.ErrInvalid) {
		t.Fatalf("missing date: %v", err)
	}
	in.ReportDate = "2024-02-29"
	if _, err := s.Prepared(t.Context(), &in); err != nil {
		t.Fatal(err)
	}
	in.ReportDate = "2024-03-01"
	if _, err := s.CreateRun(t.Context(), &in); !errors.Is(err, models.ErrConflict) {
		t.Fatalf("conflicting registration: %v", err)
	}
	s.Tick(t.Context())
	if len(pub.tasks) != 1 || pub.tasks[0].ReportDate != "2024-02-29" {
		t.Fatalf("tasks: %+v", pub.tasks)
	}
}

func TestEmptySnapshotIsTerminalWithoutInventingDate(t *testing.T) {
	s, _, _, pub := fixture(t, 1)
	in := CreateRunInput{SnapshotID: "empty", PreparedURI: "s3://curated/empty.parquet", Empty: true}
	for range 2 {
		run, err := s.Prepared(t.Context(), &in)
		if err != nil || run.State != models.Failed || run.ReportDate != "" {
			t.Fatalf("empty snapshot: %+v %v", run, err)
		}
	}
	s.Tick(t.Context())
	if len(pub.tasks) != 0 {
		t.Fatal("empty snapshot was scheduled")
	}
}

func checkPublication(t *testing.T, mode string) {
	s, repo, store, publisher := fixture(t, 1)
	s.cfg.MaxAttempts = 1
	input := CreateRunInput{SnapshotID: "ab12", ReportDate: "2026-11-16"}
	uri := "s3://curated/prepared.parquet"
	if mode == "known URI without callback" {
		input.PreparedURI = uri
		store.planErr = models.ErrPreparedNotFound
	} else {
		store.resolveErr = models.ErrPreparedNotFound
	}
	run, err := s.CreateRun(t.Context(), &input)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		s.Tick(t.Context())
	}
	if pending := repo.data.Runs[run.ID]; pending.State != models.Waiting || pending.PlanningAttempts != 0 || pending.Error != "" {
		t.Fatalf("waiting for publication spent the preparation budget: %+v", pending)
	}
	if mode == "resolved by callback" {
		input.PreparedURI, input.SourceETag = uri, "etag-1"
		if confirmed, err := s.Prepared(t.Context(), &input); err != nil || confirmed.ID != run.ID {
			t.Fatalf("callback after preregistration: %v, %v", confirmed, err)
		}
	}
	store.planErr = nil
	s.Tick(t.Context())
	if current := repo.data.Runs[run.ID]; current.State != models.Running || current.PlanningAttempts != 1 || len(publisher.tasks) != 1 {
		t.Fatalf("published source did not resume preregistered run: %+v", current)
	}
}

func TestCSVSnapshotCurveSelection(t *testing.T) {
	const date = "2022-08-31"
	for _, tc := range []struct{ name, snapshot, curveDate string }{
		{"new import", "ui-csv-latest-ab12", ""},
		{"legacy import", "ui-csv-ab12", date},
		{"generator", "ui-ordinary-ab12", date},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, _, pub := fixture(t, 1)
			ctx := context.Background()
			if _, err := s.Prepared(ctx, &CreateRunInput{SnapshotID: tc.snapshot, ReportDate: date}); err != nil {
				t.Fatal(err)
			}
			s.Tick(ctx)
			if dates := s.curves.(*fakeCurveSource).dates; !slices.Equal(dates, []string{tc.curveDate}) {
				t.Fatalf("curve dates %q", dates)
			}
			if len(pub.tasks) != 1 || pub.tasks[0].ReportDate != date {
				t.Fatal("valuation date not preserved")
			}
		})
	}
}
