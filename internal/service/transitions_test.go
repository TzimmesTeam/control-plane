package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func success(task *models.Task) *events.Result {
	return &events.Result{ContractVersion: task.ContractVersion, TaskID: task.ID, Status: "success"}
}
func apply(t *testing.T, s *Service, event *events.Result) {
	t.Helper()
	if err := s.HandleResult(t.Context(), event); err != nil {
		t.Fatal(err)
	}
}
func TestPreparedCallbackAloneStartsRunAndIsIdempotent(t *testing.T) {
	s, r, store, _ := fixture(t, 1)
	ctx := context.Background()
	first, err := s.Prepared(ctx, &CreateRunInput{SnapshotID: "ab12"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Prepared(ctx, &CreateRunInput{SnapshotID: "ab12"})
	if err != nil {
		t.Fatal(err)
	}
	s.Tick(ctx)
	if first.ID != second.ID || len(r.data.Runs) != 1 || store.plans != 1 {
		t.Fatal("callback did not start run exactly once")
	}
	if first.PortfolioID != "ab12" || first.ReportDate != "1970-01-01" || first.CurvesURI != "" || len(first.DefaultedFields) != 2 || r.data.Runs[first.ID].State != models.Running {
		t.Fatal("defaults not persisted", first)
	}
	if _, err := s.Prepared(ctx, &CreateRunInput{SnapshotID: "ab12"}); err != nil {
		t.Fatal(err)
	}
	s.Tick(ctx)
	if store.plans != 1 || !slices.Equal(s.curves.(*fakeCurveSource).dates, []string{""}) {
		t.Fatal("duplicate callback replanned snapshot")
	}
}
func TestSnapshotIDAloneStartsRun(t *testing.T) {
	s, repo, _, pub := fixture(t, 1)
	run, err := s.CreateRun(t.Context(), &CreateRunInput{SnapshotID: "ab12"})
	if err != nil || run.Ready {
		t.Fatal("expected a registered run with input preparation pending", run, err)
	}

	s.Tick(t.Context())
	current := repo.data.Runs[run.ID]
	if current.State != models.Running || !current.Ready || current.CurvesURI != testCurvesURI {
		t.Fatal("registration did not prepare input data and curves", current)
	}
	if len(pub.tasks) != 1 || pub.tasks[0].CurvesURI != testCurvesURI || !slices.Equal(s.curves.(*fakeCurveSource).dates, []string{""}) {
		t.Fatal("expected one task using the latest curves", pub.tasks)
	}
}
func TestBatchPipelineFinishesAfterAllCashflowWrites(t *testing.T) {
	s, r, store, pub := fixture(t, 2)
	run := start(t, s)
	if len(pub.tasks) != 2 || pub.subject != "calc.cashflow.tasks" || string(store.curves) != "curve parquet" {
		t.Fatal("cashflow tasks sent without prepared curves", pub.tasks)
	}
	for i := range pub.tasks {
		task := &pub.tasks[i]
		if task.Stage != models.Cashflow || task.CurvesURI != testCurvesURI || task.SourceVersion != "version-1" || task.SourceETag != "etag-1" {
			t.Fatal("incomplete task", task)
		}
	}
	apply(t, s, success(&pub.tasks[0]))
	if current := r.data.Runs[run.ID]; current.State != models.Running || current.ResultsReady {
		t.Fatal("partial results marked ready")
	}
	apply(t, s, success(&pub.tasks[1]))
	if current := r.data.Runs[run.ID]; current.State != models.Succeeded || !current.ResultsReady {
		t.Fatal("last cashflow confirmation did not make results ready")
	}
	s.Tick(context.Background())
	if len(pub.tasks) != 2 || len(r.data.Tasks) != 2 {
		t.Fatal("a new task was created after cashflow")
	}
}

func TestLegacyDatabaseResultRequiresMarker(t *testing.T) {
	s, repo, _, pub := fixture(t, 1)
	run := start(t, s)
	task := pub.tasks[0]
	event := success(&task)
	event.DatabaseResult = true
	if err := s.HandleResult(t.Context(), event); err == nil {
		t.Fatal("accepted a legacy database result without a marker")
	}
	repo.completed[task.ID] = repo.data.Batches[task.BatchID].DealCount
	apply(t, s, event)
	apply(t, s, event)
	if !repo.data.Runs[run.ID].ResultsReady || repo.data.Accepted[task.BatchID] != task.ID {
		t.Fatal("legacy result missing from accepted views")
	}
}

func TestCashflowRejectsLegacyS3Success(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	run := start(t, s)
	task := &pub.tasks[0]
	event := success(task)
	event.OutputLinks = []json.RawMessage{json.RawMessage(`{"uri":"s3://curated/legacy-cashflow.parquet"}`)}
	if err := s.HandleResult(t.Context(), event); !errors.Is(err, models.ErrInvalid) {
		t.Fatalf("old S3 result: %v", err)
	}
	if r.data.Runs[run.ID].ResultsReady || r.data.Batches[task.BatchID].Stage != models.Cashflow {
		t.Fatal("legacy event advanced the batch")
	}
}
func TestRetriesFenceLateResultsAndStopAtLimit(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	run := start(t, s)
	first := pub.tasks[0]
	task := first
	for attempt := 1; attempt <= 3; attempt++ {
		if task.Attempt != attempt {
			t.Fatal("incorrect attempt")
		}
		apply(t, s, &events.Result{TaskID: task.ID, Status: "error", Error: "boom"})
		apply(t, s, success(&first))
		s.Tick(context.Background())
		task = pub.tasks[len(pub.tasks)-1]
	}
	if r.data.Runs[run.ID].State != models.Failed || len(pub.tasks) != 3 {
		t.Fatal("retry limit or fencing failed")
	}
	if pub.tasks[0].ID == pub.tasks[1].ID || pub.tasks[0].CurvesURI != pub.tasks[1].CurvesURI || len(s.curves.(*fakeCurveSource).dates) != 1 {
		t.Fatal("retry did not get a new task ID and reuse curves")
	}
}
func TestV2AcceptanceRequiresTheCurrentCommittedAttempt(t *testing.T) {
	s, repo, store, publisher := fixture(t, 1)
	s.cfg.ContractV2 = true
	run := start(t, s)
	first := publisher.tasks[0]
	checkFirstTask(t, publisher.subject, &first)
	if err := s.HandleResult(t.Context(), &events.Result{TaskID: first.ID, Status: "success"}); !errors.Is(err, models.ErrInvalid) {
		t.Fatalf("legacy result for a v2 task: %v", err)
	}
	if err := s.HandleResult(t.Context(), &events.Result{ContractVersion: 2, TaskID: first.ID, Status: "error", Error: "worker failed"}); !errors.Is(err, models.ErrInvalid) {
		t.Fatalf("error without error_code was accepted: %v", err)
	}
	repo.data.Tasks[first.ID].LeaseUntil = time.Now().Add(-time.Minute)
	settings := s.cfg
	settings.ContractV2 = false
	restarted, err := NewService(s.log, repo, store, s.curves, publisher, &settings)
	if err != nil {
		t.Fatal(err)
	}
	restarted.Tick(t.Context())
	second := publisher.tasks[1]
	checkSecondTask(t, publisher.subject, &first, &second)
	repo.completed[first.ID] = first.DealCount
	apply(t, restarted, success(&first))
	if err := restarted.HandleResult(t.Context(), success(&second)); err == nil || errors.Is(err, models.ErrInvalid) {
		t.Fatalf("missing marker must be retriable: %v", err)
	}
	repo.completed[second.ID] = second.DealCount - 1
	if err := restarted.HandleResult(t.Context(), success(&second)); err == nil {
		t.Fatal("accepted a marker with a different deal count")
	}
	repo.completed[second.ID] = second.DealCount
	repo.failSaveBatch = true
	if err := restarted.HandleResult(t.Context(), success(&second)); err == nil {
		t.Fatal("expected a batch update error")
	}
	if len(repo.data.Accepted) != 0 || repo.data.Tasks[second.ID].State != "sent" || repo.data.Runs[run.ID].ResultsReady {
		t.Fatal("acceptance pointer escaped a failed state transaction")
	}
	repo.failSaveBatch = false
	apply(t, restarted, success(&second))
	apply(t, restarted, success(&second))
	apply(t, restarted, success(&first))
	if len(repo.data.Accepted) != 1 || repo.data.Accepted[first.BatchID] != second.ID || !repo.data.Runs[run.ID].ResultsReady {
		t.Fatal("acceptance did not publish exactly the current attempt")
	}
}
func TestStateAndOutboxRollbackTogether(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	start(t, s)
	task := pub.tasks[0]
	result := &events.Result{TaskID: task.ID, Status: "error"}
	r.failAdd = true
	if err := s.HandleResult(t.Context(), result); err == nil {
		t.Fatal("expected transaction failure")
	}
	if r.data.Tasks[task.ID].State != "sent" || r.data.Batches[task.BatchID].Stage != models.Cashflow {
		t.Fatal("partial state commit")
	}
	r.failAdd = false
	apply(t, s, result)
	if len(r.data.Tasks) != 2 {
		t.Fatal("redelivery did not recover")
	}
}
func TestDuplicateConcurrentFailuresCreateOneRetry(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	start(t, s)
	task := pub.tasks[0]
	result := &events.Result{TaskID: task.ID, Status: "error"}
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- s.HandleResult(t.Context(), result) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(r.data.Tasks) != 2 {
		t.Fatal("duplicate next tasks")
	}
}
func TestConcurrentLastCashflowResultsCompleteRun(t *testing.T) {
	s, r, _, pub := fixture(t, 2)
	run := start(t, s)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := range pub.tasks {
		task := &pub.tasks[i]
		wg.Add(1)
		go func(task *models.Task) {
			defer wg.Done()
			errs <- s.HandleResult(t.Context(), success(task))
		}(task)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if current := r.data.Runs[run.ID]; current.State != models.Succeeded || !current.ResultsReady {
		t.Fatal("last-batch completion lost")
	}
	s.Tick(context.Background())
	s.Tick(context.Background())
	if len(r.data.Tasks) != 2 || len(pub.tasks) != 2 {
		t.Fatal("unexpected tasks after last cashflow confirmations")
	}
}
func TestExecutionTimeoutAndRenewedLease(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	start(t, s)
	task := pub.tasks[0]
	if err := s.expire(context.Background(), task.ID); err != nil {
		t.Fatal(err)
	}
	if len(r.data.Tasks) != 1 {
		t.Fatal("unexpired task retried")
	}
	d := r.data.Tasks[task.ID]
	d.LeaseUntil = time.Now().Add(-time.Minute)
	if err := s.expire(context.Background(), task.ID); err != nil {
		t.Fatal(err)
	}
	if len(r.data.Tasks) != 2 {
		t.Fatal("expired task not retried")
	}
	apply(t, s, success(&task))
	if batch := r.data.Batches[task.BatchID]; batch.Stage != models.Cashflow || batch.TaskID == task.ID {
		t.Fatal("expired attempt accepted")
	}
}
func TestAmbiguousPublishFailureStillAcceptsWorkerResult(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	pub.err = errors.New("ack lost")
	start(t, s)
	task := pub.tasks[0]
	apply(t, s, success(&task))
	if r.data.Batches[task.BatchID].Stage != models.Done {
		t.Fatal("valid result after publish timeout lost")
	}
}
func TestFastResultBeforePublishAckIsNotReverted(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	pub.onPublish = func(task *models.Task) {
		apply(t, s, success(task))
	}
	start(t, s)
	if r.data.Tasks[pub.tasks[0].ID].State != "done" {
		t.Fatal("publish acknowledgement reverted completion")
	}
}
func TestRestartRepublishesSameTaskID(t *testing.T) {
	s, r, store, pub := fixture(t, 1)
	start(t, s)
	task := pub.tasks[0]
	d := r.data.Tasks[task.ID]
	d.State = "publishing"
	d.LeaseUntil = time.Now().Add(-time.Minute)
	restarted, err := NewService(s.log, r, store, s.curves, pub, &s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	restarted.Tick(context.Background())
	if len(pub.tasks) != 2 || pub.tasks[1].ID != task.ID || pub.tasks[1].Attempt != 1 {
		t.Fatal("restart changed identity or execution attempt")
	}
}
func TestCancellationPreventsFurtherTasksAndResults(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	run := start(t, s)
	task := pub.tasks[0]
	if _, err := s.CancelRun(context.Background(), run.ID); err != nil {
		t.Fatal(err)
	}
	apply(t, s, success(&task))
	s.Tick(context.Background())
	if r.data.Runs[run.ID].State != models.Canceled || len(pub.tasks) != 1 {
		t.Fatal("canceled run advanced")
	}
}
func TestInvalidResultCannotConsumeTask(t *testing.T) {
	s, r, _, pub := fixture(t, 1)
	start(t, s)
	task := pub.tasks[0]
	for _, result := range []events.Result{{TaskID: task.ID, Status: "weird"}, {TaskID: "bad", Status: "error"}} {
		if err := s.HandleResult(t.Context(), &result); !errors.Is(err, models.ErrInvalid) {
			t.Fatalf("expected invalid: %v", err)
		}
	}
	if r.data.Tasks[task.ID].State != "sent" {
		t.Fatal("invalid result consumed task")
	}
}
func TestEmptySnapshotAndPreparationRetryLimit(t *testing.T) {
	s, r, _, _ := fixture(t, 0)
	run := start(t, s)
	if r.data.Runs[run.ID].State != models.Failed {
		t.Fatal("empty snapshot succeeded")
	}
	s, r, store, _ := fixture(t, 1)
	store.planErr = errors.New("S3 unavailable")
	run = start(t, s)
	s.Tick(context.Background())
	s.Tick(context.Background())
	s.Tick(context.Background())
	if store.plans != 3 || r.data.Runs[run.ID].State != models.Failed {
		t.Fatal("preparation retry limit not respected")
	}
}
func TestCurvesMustBeStoredBeforeDispatch(t *testing.T) {
	s, repo, store, publisher := fixture(t, 1)
	source := &fakeCurveSource{err: errors.New("HTTP 503")}
	s.curves = source

	run := start(t, s)
	if len(repo.data.Tasks) != 0 || !slices.Equal(source.dates, []string{"2026-11-16"}) {
		t.Fatal("expected a curve fetch and no tasks after a download failure")
	}

	source.err = nil
	store.curvesErr = errors.New("S3 unavailable")
	s.Tick(t.Context())
	if len(repo.data.Tasks) != 0 || repo.data.Runs[run.ID].State != models.Waiting {
		t.Fatal("failed curve upload did not block dispatch")
	}

	store.curvesErr = nil
	s.Tick(t.Context())
	if len(publisher.tasks) != 1 || publisher.tasks[0].CurvesURI != testCurvesURI || repo.data.Runs[run.ID].CurvesURI != testCurvesURI {
		t.Fatal("successful preparation did not persist and publish the uploaded curve")
	}
}
func TestRegistrationConflictAndValidation(t *testing.T) {
	s, r, _, _ := fixture(t, 1)
	register(t, s)
	_, err := s.CreateRun(context.Background(), &CreateRunInput{SnapshotID: "ab12", PortfolioID: "other", ReportDate: "2026-11-16"})
	if !errors.Is(err, models.ErrConflict) || len(r.data.Runs) != 1 {
		t.Fatal("conflicting snapshot changed")
	}
	if _, err := s.Prepared(context.Background(), &CreateRunInput{SnapshotID: "../bad"}); !errors.Is(err, models.ErrInvalid) {
		t.Fatal("unsafe snapshot accepted")
	}
	if err := s.HandleResult(t.Context(), &events.Result{TaskID: uuid.NewString(), Status: "error"}); err != nil {
		t.Fatal("unknown task should be ignored")
	}
}

func TestPermanentErrorsStopFirstAttempt(t *testing.T) {
	for _, code := range []string{"deal_too_large", "invalid_input"} {
		s, repo, _, publisher := fixture(t, 1)
		s.cfg.ContractV2 = true
		run := start(t, s)
		apply(t, s, &events.Result{ContractVersion: 2, TaskID: publisher.tasks[0].ID, Status: "error", ErrorCode: code, Error: "bad deal"})
		s.Tick(t.Context())
		if len(publisher.tasks) != 1 || repo.data.Runs[run.ID].State != models.Failed {
			t.Fatalf("%s retried", code)
		}
	}
}

func checkFirstTask(t *testing.T, subject string, first *models.Task) {
	if first.ContractVersion != models.ContractV2 || subject != "calc.cashflow.v2.tasks" ||
		first.FirstRowGroup == nil || *first.FirstRowGroup != 0 || first.RowGroupCount != 1 ||
		first.DealCount != 2 || first.SourceSize != 100 || first.CurvesETag != "curves-etag-1" || first.IDsURI != "" {
		t.Fatalf("unexpected v2 task: %+v", first)
	}
}

func checkSecondTask(t *testing.T, subject string, first, second *models.Task) {
	if second.ID == first.ID || second.Attempt != 2 || subject != "calc.cashflow.v2.tasks" ||
		second.ContractVersion != first.ContractVersion || second.SourceVersion != first.SourceVersion ||
		second.CurvesETag != first.CurvesETag || *second.FirstRowGroup != *first.FirstRowGroup ||
		second.RowGroupCount != first.RowGroupCount || second.DealCount != first.DealCount {
		t.Fatalf("retry changed the pinned input: %+v", second)
	}
}
