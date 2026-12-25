package report

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
)

type testReportRepo struct {
	reportRepository
	run     models.Run
	pointer s3.Object
	gen     string
	retried bool
}

func (repo *testReportRepo) GetRun(context.Context, string) (*models.Run, error) {
	return &repo.run, nil
}
func (repo *testReportRepo) ReportPointer(context.Context, *models.Run) ([]byte, error) {
	return json.Marshal(repo.pointer)
}
func (repo *testReportRepo) ImportState(context.Context, *models.Run) (string, string) {
	return "active", repo.gen
}
func (repo *testReportRepo) RequeueMissing(_ context.Context, _ *models.Run, generation string) error {
	repo.retried = generation == repo.gen
	return nil
}
func setupReport(t *testing.T, data ...[]Payment) (*gin.Engine, *Reporter, *testReportRepo, *testObjects, *Manifest) {
	t.Helper()
	store := &testObjects{content: map[string][]byte{}, reads: map[string]int{}}
	repo := &testReportRepo{run: models.Run{ID: "test", State: models.Succeeded, ResultsReady: true, TotalDeals: len(data)}}
	worker := &Reporter{Repo: repo, Store: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	router := gin.New()
	worker.Register(router)
	manifest := &Manifest{Schema: 1, Summary: Summary{RunID: repo.run.ID, Deals: repo.run.TotalDeals}}
	for i, rows := range data {
		obj := store.put(fmt.Sprintf("runs/test/part-%d", i), parquetBytes(t, rows))
		manifest.Parts = append(manifest.Parts, Part{Object: obj, First: 1, Last: 10, Rows: len(rows)})
		manifest.Summary.Rows += int64(len(rows))
	}
	setReportRevision(t, repo, store, manifest)
	return router, worker, repo, store, manifest
}
func setReportRevision(t *testing.T, repo *testReportRepo, store *testObjects, manifest *Manifest) {
	t.Helper()
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	digest := s3.Digest(raw)
	repo.pointer = store.put("runs/test/"+digest, raw)
	repo.run.ReportRevision = digest
}

func TestReportHTTPRevisionFilterAndFallback(t *testing.T) {
	router, worker, repo, store, manifest := setupReport(t, []Payment{
		{Deal: "1", Currency: "643", Scenario: "base"}, {Deal: "2", Currency: "643", Scenario: "base"}, {Deal: "3", Currency: "840"},
	})
	get := func(path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/runs/test/"+path, nil))
		if w.Code != want {
			t.Fatalf("%s: HTTP %d, want %d: %s", path, w.Code, want, w.Body)
		}
		return w
	}
	repo.run.ResultsReady, repo.run.State = false, models.Reporting
	get("summary", http.StatusAccepted)
	repo.run.ResultsReady, repo.run.State = true, models.Succeeded
	summary := get("summary", http.StatusOK)
	if summary.Header().Get("ETag") != fmt.Sprintf("%q", repo.run.ReportRevision) {
		t.Fatal("summary revision missing")
	}
	repo.gen = "c85dbe30-6581-415a-bfc0-53b7ebcf7f7a"
	analytics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, "0")
	}))
	defer analytics.Close()
	worker.Analytics = analytics.URL
	page := get("details?currency=643&limit=1", http.StatusOK)
	var result struct {
		Rows []Payment
		Next string
	}
	if err := json.Unmarshal(page.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 || result.Rows[0].Deal != "1" || result.Next == "" || !repo.retried {
		t.Fatalf("unexpected fallback page: %+v", result)
	}
	if store.reads[repo.pointer.Key] != 1 {
		t.Fatal("verified manifest was fetched again")
	}
	get("details?currency=840&cursor="+result.Next, http.StatusBadRequest)
	old := repo.run.ReportRevision
	manifest.Summary.Totals = []Total{{NPV: "1.00000000"}}
	setReportRevision(t, repo, store, manifest)
	get("summary?revision="+old, http.StatusConflict)
	get("details?currency=643&cursor="+result.Next, http.StatusBadRequest)
	if store.reads[repo.pointer.Key] != 1 {
		t.Fatal("new revision reused cached manifest")
	}
}

func TestReportHTTPRejectsDuplicateObjects(t *testing.T) {
	router, _, repo, store, manifest := setupReport(t, []Payment{{Deal: "1"}})
	manifest.Parts = append(manifest.Parts, manifest.Parts[0])
	manifest.Summary.Rows++
	setReportRevision(t, repo, store, manifest)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/runs/test/summary", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("duplicate object delivered: %d", w.Code)
	}
}

func TestReportHTTPInterruptsFailedDownloads(t *testing.T) {
	rows := make([]Payment, 128)
	for i := range rows {
		rows[i] = Payment{Deal: "1", Event: strings.Repeat("record", 100)}
	}
	router, _, _, store, manifest := setupReport(t, rows, []Payment{{Deal: "2"}})
	delete(store.content, manifest.Parts[1].Key)
	server := httptest.NewServer(router)
	defer server.Close()
	for _, format := range []string{"csv", "xlsx"} {
		t.Run(format, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/v1/runs/test/export?format="+format, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			if format == "csv" {
				if resp.StatusCode != http.StatusOK || len(body) == 0 || err == nil {
					t.Fatalf("expected interrupted CSV stream: status=%d bytes=%d err=%v", resp.StatusCode, len(body), err)
				}
			} else if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Content-Disposition") != "" || len(body) != 0 || err != nil {
				t.Fatalf("failed XLSX was offered for download: status=%d bytes=%d err=%v", resp.StatusCode, len(body), err)
			}
		})
	}
}
