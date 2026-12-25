package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

type memoryState struct {
	Runs        map[string]*models.Run
	Batches     map[string]*models.Batch
	Tasks       map[string]*models.Delivery
	Accepted    map[string]string
	Publishers  map[string]string
	VerifyUntil map[string]time.Time
}
type memoryRepo struct {
	mu            sync.Mutex
	data          memoryState
	failAdd       bool
	failSaveBatch bool
	completed     map[string]int
}

func clone[T any](in T) T {
	raw, _ := json.Marshal(in)
	var out T
	_ = json.Unmarshal(raw, &out)
	return out
}
func newMemory() *memoryRepo {
	return &memoryRepo{
		data:      memoryState{Runs: map[string]*models.Run{}, Batches: map[string]*models.Batch{}, Tasks: map[string]*models.Delivery{}, Accepted: map[string]string{}, Publishers: map[string]string{}, VerifyUntil: map[string]time.Time{}},
		completed: map[string]int{},
	}
}
func (r *memoryRepo) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	before := clone(r.data)
	if err := fn(ctx); err != nil {
		r.data = before
		return err
	}
	return nil
}
func (r *memoryRepo) EnsureRun(ctx context.Context, id, snapshot string) error {
	if _, ok := r.data.Runs[id]; !ok {
		r.data.Runs[id] = &models.Run{ID: id, SnapshotID: snapshot, State: models.Waiting}
	}
	return nil
}
func (r *memoryRepo) GetRun(ctx context.Context, id string) (*models.Run, error) {
	v, ok := r.data.Runs[id]
	if !ok {
		return nil, models.ErrNotFound
	}
	v = clone(v)
	return v, nil
}
func (r *memoryRepo) LockRun(ctx context.Context, id string) (*models.Run, error) {
	return r.GetRun(ctx, id)
}
func (r *memoryRepo) SaveRun(ctx context.Context, v *models.Run) error {
	r.data.Runs[v.ID] = clone(v)
	return nil
}
func (r *memoryRepo) ActiveRuns(ctx context.Context, limit int) ([]models.Run, error) {
	out := []models.Run{}
	for _, v := range r.data.Runs {
		if !v.State.Terminal() {
			out = append(out, *clone(v))
		}
	}
	return out, nil
}
func (r *memoryRepo) SaveBatch(ctx context.Context, v *models.Batch) error {
	if r.failSaveBatch {
		return errors.New("batch save failed")
	}
	r.data.Batches[v.ID] = clone(v)
	return nil
}
func (r *memoryRepo) GetBatch(ctx context.Context, run, id string) (*models.Batch, error) {
	v, ok := r.data.Batches[id]
	if !ok || v.RunID != run {
		return nil, models.ErrNotFound
	}
	v = clone(v)
	return v, nil
}
func (r *memoryRepo) ListBatches(ctx context.Context, run string) ([]models.Batch, error) {
	out := []models.Batch{}
	for _, v := range r.data.Batches {
		if v.RunID == run {
			out = append(out, *clone(v))
		}
	}
	return out, nil
}
func (r *memoryRepo) HasRemainingBatches(ctx context.Context, run string) (bool, error) {
	for _, v := range r.data.Batches {
		if v.RunID == run && v.Stage != models.Done {
			return true, nil
		}
	}
	return false, nil
}
func (r *memoryRepo) SavePlan(ctx context.Context, batches []models.Batch, tasks []models.Task) error {
	for i := range batches {
		if err := r.SaveBatch(ctx, &batches[i]); err != nil {
			return err
		}
		if err := r.AddTask(ctx, &tasks[i]); err != nil {
			return err
		}
	}
	return nil
}
func (r *memoryRepo) AddTask(ctx context.Context, v *models.Task) error {
	if r.failAdd {
		return errors.New("DB unavailable")
	}
	if _, ok := r.data.Tasks[v.ID]; !ok {
		r.data.Tasks[v.ID] = &models.Delivery{Task: *clone(v), State: "pending"}
	}
	return nil
}
func (r *memoryRepo) GetTask(ctx context.Context, id string) (*models.Delivery, error) {
	v, ok := r.data.Tasks[id]
	if !ok {
		return nil, models.ErrNotFound
	}
	v = clone(v)
	v.Expired = !time.Now().Before(v.LeaseUntil)
	if !time.Now().Before(r.data.VerifyUntil[id]) {
		v.Verifier = ""
	}
	return v, nil
}
func (r *memoryRepo) RecordProgress(ctx context.Context, id string, n int64, ttl time.Duration) error {
	v := r.data.Tasks[id]
	v.State = "sent"
	v.LeaseUntil = time.Now().Add(ttl)
	return nil
}
func (r *memoryRepo) FinishTask(ctx context.Context, id string) error {
	v := r.data.Tasks[id]
	v.State = "done"
	v.Verifier = ""
	delete(r.data.Publishers, id)
	delete(r.data.VerifyUntil, id)
	return nil
}
func (r *memoryRepo) AcceptAttempt(ctx context.Context, batch *models.Batch) error {
	if batch.Manifest == nil && r.completed[batch.TaskID] != batch.DealCount {
		return errors.New("missing marker for attempt")
	}
	if _, exists := r.data.Accepted[batch.ID]; exists {
		return errors.New("accepted attempt already exists")
	}
	r.data.Accepted[batch.ID] = batch.TaskID
	return nil
}
func (r *memoryRepo) ClaimTasks(ctx context.Context, limit int, lease time.Duration) ([]models.Publication, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := []models.Publication{}
	for _, v := range r.data.Tasks {
		run := r.data.Runs[v.Task.RunID]
		if run.State.Terminal() {
			continue
		}
		if v.State == "pending" || v.State == "publishing" && time.Now().After(v.LeaseUntil) {
			v.State = "publishing"
			v.LeaseUntil = time.Now().Add(lease)
			token := uuid.NewString()
			r.data.Publishers[v.Task.ID] = token
			out = append(out, models.Publication{Task: clone(v.Task), Token: token})
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}
func (r *memoryRepo) MarkSent(ctx context.Context, id, token string, lease time.Duration) error {
	v := r.data.Tasks[id]
	if v.State == "publishing" && r.data.Publishers[id] == token {
		v.State = "sent"
		v.LeaseUntil = time.Now().Add(lease)
	}
	return nil
}
func (r *memoryRepo) ReleaseTask(ctx context.Context, id, token string) error {
	v := r.data.Tasks[id]
	if v.State == "publishing" && r.data.Publishers[id] == token {
		v.State = "pending"
	}
	return nil
}
func (r *memoryRepo) ClaimVerification(ctx context.Context, id, token string, lease time.Duration) (bool, error) {
	task := r.data.Tasks[id]
	if task.State == "done" || time.Now().Before(r.data.VerifyUntil[id]) {
		return false, nil
	}
	task.Verifier = token
	r.data.VerifyUntil[id] = time.Now().Add(lease)
	return true, nil
}
func (r *memoryRepo) ReleaseVerification(ctx context.Context, id, token string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if task := r.data.Tasks[id]; task != nil && task.Verifier == token {
		task.Verifier = ""
		delete(r.data.VerifyUntil, id)
	}
	return nil
}
func (r *memoryRepo) ExpiredTasks(ctx context.Context, limit int) ([]models.Task, error) {
	out := []models.Task{}
	for _, v := range r.data.Tasks {
		if v.State == "sent" && time.Now().After(v.LeaseUntil) {
			out = append(out, clone(v.Task))
		}
	}
	return out, nil
}

type fakeStore struct {
	count      int
	resolveErr error
	planErr    error
	plans      int
	curvesErr  error
	curves     []byte
}

func (f *fakeStore) Resolve(context.Context, string) (string, error) {
	if f.resolveErr != nil {
		return "", f.resolveErr
	}
	return "s3://curated/source=x/ingest_date=2026-11-16/snapshot_id=ab12/deals.parquet", nil
}
func (f *fakeStore) Plan(ctx context.Context, run *models.Run, size, max int) ([]models.Batch, models.ObjectRevision, error) {
	f.plans++
	if f.planErr != nil {
		return nil, models.ObjectRevision{}, f.planErr
	}
	out := []models.Batch{}
	for i := 0; i < f.count; i++ {
		out = append(out, models.Batch{ID: uuid.NewSHA1(uuid.NameSpaceURL, []byte(run.ID+strconv.Itoa(i))).String(), RunID: run.ID, Seq: i + 1, DealCount: 2, FirstRowGroup: &i, RowGroupCount: 1})
	}
	return out, models.ObjectRevision{VersionID: "version-1", ETag: "etag-1", Size: 100}, nil
}

const testCurvesURI = "s3://curated/curve_snapshots/test/curves.parquet"

func (f *fakeStore) SaveCurves(_ context.Context, _ *models.Run, data []byte) (string, models.ObjectRevision, error) {
	if f.curvesErr != nil {
		return "", models.ObjectRevision{}, f.curvesErr
	}
	f.curves = data
	return testCurvesURI, models.ObjectRevision{ETag: "curves-etag-1"}, nil
}

type fakeCurveSource struct {
	dates []string
	err   error
}

func (f *fakeCurveSource) Fetch(_ context.Context, date string) ([]byte, error) {
	f.dates = append(f.dates, date)
	return []byte("curve parquet"), f.err
}

type fakePublisher struct {
	tasks     []models.Task
	err       error
	onPublish func(*models.Task)
}

func (f *fakePublisher) PublishTask(ctx context.Context, value *models.Task) error {
	task := *value
	f.tasks = append(f.tasks, clone(task))
	if f.onPublish != nil {
		f.onPublish(&task)
	}
	return f.err
}

func fixture(t *testing.T, count int) (*Service, *memoryRepo, *fakeStore, *fakePublisher) {
	t.Helper()
	repo := newMemory()
	store := &fakeStore{count: count}
	pub := &fakePublisher{}
	svc, err := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), repo, store, &fakeCurveSource{}, pub, &Settings{
		BatchSize: 2, MaxBatches: 100, MaxAttempts: 3, ScanInterval: time.Second,
		LeaseTTL: time.Minute, PublishTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, repo, store, pub
}
func register(t *testing.T, s *Service) *models.Run {
	t.Helper()
	run, err := s.CreateRun(context.Background(), &CreateRunInput{SnapshotID: "ab12", PortfolioID: "portfolio-1", ReportDate: "2026-11-16"})
	if err != nil {
		t.Fatal(err)
	}
	return run
}
func start(t *testing.T, s *Service) *models.Run {
	t.Helper()
	run := register(t, s)
	s.Tick(context.Background())
	return run
}
