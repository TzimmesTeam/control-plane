package report

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
	"github.com/gin-gonic/gin"
)

func (worker *Reporter) Register(router gin.IRouter) {
	for _, route := range []string{"summary", "details", "export"} {
		router.GET("/v1/runs/:run_id/"+route, func(ctx *gin.Context) { worker.serve(ctx, route) })
	}
}

type filter struct {
	Deal, Currency, Scenario, Date, Event string
}

var label = regexp.MustCompile("^[a-zA-Z0-9_]{1,64}$")

func parseFilter(query url.Values) (*filter, error) {
	selection := &filter{query.Get("deal"), query.Get("currency"), query.Get("scenario"), query.Get("date"), query.Get("event")}
	if !validKeys(query) {
		return nil, models.ErrInvalid
	}
	if selection.Deal != "" {
		id, err := strconv.ParseInt(selection.Deal, 10, 64)
		if err != nil || strconv.FormatInt(id, 10) != selection.Deal {
			return selection, models.ErrInvalid
		}
	}
	if selection.Currency != "" {
		code, err := strconv.Atoi(selection.Currency)
		if err != nil || code < 1 || code > 999 || strconv.Itoa(code) != selection.Currency {
			return selection, models.ErrInvalid
		}
	}
	if selection.Date != "" {
		if _, err := time.Parse(time.DateOnly, selection.Date); err != nil {
			return selection, models.ErrInvalid
		}
	}
	for _, value := range []string{selection.Event, selection.Scenario} {
		if value != "" && !label.MatchString(value) {
			return selection, models.ErrInvalid
		}
	}
	return selection, nil
}

func (selection *filter) matches(row *Payment) bool {
	return (selection.Deal == "" || selection.Deal == row.Deal) && (selection.Currency == "" || selection.Currency == row.Currency) &&
		(selection.Scenario == "" || selection.Scenario == row.Scenario) && (selection.Event == "" || selection.Event == row.Event) &&
		(selection.Date == "" || selection.Date == row.Date)
}

func cursor(run *models.Run, selection *filter, offset int64) string {
	data, _ := json.Marshal(selection)
	token := fmt.Sprintf("%d:%s", offset, s3.Digest([]byte(fmt.Sprintf("%s:%s:%s:%d", run.ID, run.ReportRevision, data, offset))))
	return base64.RawURLEncoding.EncodeToString([]byte(token))
}
func start(run *models.Run, selection *filter, token string) (int64, error) {
	if token == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, models.ErrInvalid
	}
	number, _, _ := strings.Cut(string(raw), ":")
	offset, err := strconv.ParseInt(number, 10, 64)
	if err != nil || offset < 0 || cursor(run, selection, offset) != token {
		return 0, models.ErrInvalid
	}
	return offset, nil
}
func (worker *Reporter) load(ctx context.Context, run *models.Run) (*Manifest, error) {
	raw, err := worker.Repo.ReportPointer(ctx, run)
	if err != nil {
		return nil, err
	}
	var obj s3.Object
	if json.Unmarshal(raw, &obj) != nil || obj.SHA256 != run.ReportRevision {
		return nil, errors.New("report pointer mismatch")
	}
	if data := worker.cachedReport(run, obj); data != nil {
		return data, nil
	}
	data, err := worker.Store.ReadReport(ctx, run, obj)
	if err != nil {
		return nil, err
	}
	var manifest Manifest
	if json.Unmarshal(data, &manifest) != nil || manifest.Schema != 1 || manifest.Summary.RunID != run.ID || manifest.Summary.Deals != run.TotalDeals {
		return nil, errors.New("invalid report manifest")
	}
	if err := validateParts(&manifest); err != nil {
		return nil, err
	}
	if len(data) <= 1<<20 {
		worker.manifestMu.Lock()
		worker.cached = cachedManifest{object: obj, bucket: run.ReportBucket, data: &manifest}
		worker.manifestMu.Unlock()
	}
	return &manifest, nil
}

func validateParts(manifest *Manifest) error {
	keys := make(map[string]struct{}, len(manifest.Parts))
	var count int64
	for _, part := range manifest.Parts {
		if part.Key == "" || part.Rows < 1 || part.Rows > partSize || part.First > part.Last {
			return errors.New("invalid report part")
		}
		if _, exists := keys[part.Key]; exists {
			return errors.New("duplicate report object")
		}
		keys[part.Key] = struct{}{}
		count += int64(part.Rows)
	}
	if count != manifest.Summary.Rows {
		return errors.New("invalid report coverage")
	}
	return nil
}

type visit func(*Payment, int64) error

func (worker *Reporter) walkS3(ctx context.Context, run *models.Run, manifest *Manifest, selection *filter, offset int64, emit visit) error {
	deal, _ := strconv.ParseInt(selection.Deal, 10, 64)
	var index int64
	for _, part := range manifest.Parts {
		end := index + int64(part.Rows)
		if end <= offset || selection.Deal != "" && (deal < part.First || deal > part.Last) {
			index = end
			continue
		}
		data, err := worker.Store.ReadReport(ctx, run, part.Object)
		if err != nil {
			return err
		}
		rows, err := decodeRows[Payment](data, int64(part.Rows))
		if err != nil || len(rows) != part.Rows {
			return errors.New("invalid Parquet part")
		}
		if err = emitRows(ctx, rows, selection, index, offset, emit); err != nil {
			return err
		}
		index = end
	}
	return nil
}

func (worker *Reporter) serve(web *gin.Context, route string) {
	ctx := web.Request.Context()
	run, err := worker.Repo.GetRun(ctx, web.Param("run_id"))
	if errors.Is(err, models.ErrNotFound) {
		web.JSON(404, gin.H{"error": "run not found"})
		return
	}
	if err != nil {
		web.Status(503)
		return
	}
	web.Header("Cache-Control", "private, no-store")
	if !run.ResultsReady {
		status := 202
		if run.State.Terminal() {
			status = 409
		}
		web.JSON(status, gin.H{"state": run.State, "error": run.Error})
		return
	}
	if run.ReportRevision == "" {
		web.JSON(409, gin.H{"error": "legacy run without report"})
		return
	}
	if revision := web.Query("revision"); revision != "" && revision != run.ReportRevision {
		web.Status(409)
		return
	}
	selection, err := parseFilter(web.Request.URL.Query())
	if err != nil {
		web.JSON(400, gin.H{"error": "invalid filters"})
		return
	}
	manifest, err := worker.load(ctx, run)
	if err != nil {
		worker.Log.Error("load report", "error", err)
		web.JSON(503, gin.H{"error": "report unavailable"})
		return
	}
	web.Header("ETag", strconv.Quote(run.ReportRevision))
	if route == "summary" {
		status, _ := worker.state(ctx, run)
		web.JSON(200, gin.H{"revision": run.ReportRevision, "summary": manifest.Summary, "import_status": status})
		return
	}
	worker.servePayments(web, route, run, manifest, selection)
}
func (worker *Reporter) servePayments(web *gin.Context, route string, run *models.Run, manifest *Manifest, selection *filter) {
	ctx := web.Request.Context()
	var err error
	if route == "export" {
		format := web.DefaultQuery("format", "csv")
		if (format != "csv" && format != "xlsx") || web.Query("cursor") != "" {
			web.Status(400)
			return
		}
		controller := http.NewResponseController(web.Writer)
		_ = controller.SetWriteDeadline(time.Now().Add(30 * time.Minute))
		err = export(web.Writer, format, func(emit visit) error { return worker.walk(ctx, run, manifest, selection, 0, 0, emit) })
	} else {
		limit, limitErr := strconv.Atoi(web.DefaultQuery("limit", "100"))
		offset, cursorErr := start(run, selection, web.Query("cursor"))
		if limitErr != nil || limit < 1 || limit > 500 || cursorErr != nil || offset > manifest.Summary.Rows {
			web.Status(400)
			return
		}
		rows := make([]Payment, 0, limit)
		next := ""
		stop := errors.New("page complete")
		err = worker.walk(ctx, run, manifest, selection, offset, limit+1, func(row *Payment, index int64) error {
			if len(rows) == limit {
				next = cursor(run, selection, index)
				return stop
			}
			rows = append(rows, *row)
			return nil
		})
		if err == nil || errors.Is(err, stop) {
			web.JSON(200, gin.H{"revision": run.ReportRevision, "rows": rows, "next": next})
			return
		}
	}
	if err != nil {
		worker.Log.Error("read report", "error", err)
		if web.Writer.Written() {
			panic(http.ErrAbortHandler)
		}
		web.Writer.Header().Del("Content-Disposition")
		web.Writer.Header().Del("Content-Type")
		web.Status(503)
	}
}

func validKeys(query url.Values) bool {
	for key, items := range query {
		switch key {
		case "deal", "currency", "scenario", "date", "event", "cursor", "limit", "revision", "format":
		default:
			return false
		}
		if len(items) != 1 {
			return false
		}
	}
	return true
}

func emitRows(ctx context.Context, rows []Payment, selection *filter, index, offset int64, emit visit) error {
	for pos := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if index >= offset && selection.matches(&rows[pos]) {
			if err := emit(&rows[pos], index); err != nil {
				return err
			}
		}
		index++
	}
	return nil
}

func (worker *Reporter) cachedReport(run *models.Run, obj s3.Object) *Manifest {
	worker.manifestMu.Lock()
	cached := worker.cached
	worker.manifestMu.Unlock()
	if cached.data != nil && cached.object == obj && cached.bucket == run.ReportBucket &&
		cached.data.Summary.RunID == run.ID && cached.data.Summary.Deals == run.TotalDeals {
		return cached.data
	}

	return nil
}
