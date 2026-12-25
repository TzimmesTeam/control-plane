package report

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/repository/postgres"
)

type record struct {
	Generation string `json:"generation"`
	Ordinal    int64  `json:"ordinal"`
	Payment
}

var errMissing = errors.New("incomplete analytics generation")

var analyticsClient = &http.Client{Transport: &http.Transport{
	Proxy: http.ProxyFromEnvironment, ResponseHeaderTimeout: 10 * time.Second,
	IdleConnTimeout: 60 * time.Second,
}}

func (worker *Reporter) query(ctx context.Context, params url.Values, body io.Reader) (io.ReadCloser, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, worker.Analytics+"?"+params.Encode(), body)
	if err != nil {
		return nil, err
	}
	request.SetBasicAuth("reporter", worker.Password)
	resp, err := analyticsClient.Do(request)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("analytics status %d", resp.StatusCode)
	}
	return resp.Body, nil
}

func (worker *Reporter) scan(ctx context.Context, generation string, offset, count int64, maxRows int, selection *filter, emit visit) error {
	if err := worker.checkSize(ctx, generation, count); err != nil {
		return err
	}
	return worker.scanRows(ctx, generation, offset, count, maxRows, selection, emit)
}

func (worker *Reporter) scanRows(ctx context.Context, generation string, offset, count int64, maxRows int, selection *filter, emit visit) error {
	params, filtered := selection.scanParams(generation, offset, maxRows)
	body, err := worker.query(ctx, params, nil)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	decoder := json.NewDecoder(body)
	var row record
	for {
		row = record{} // Missing JSON fields must not inherit values from the previous row.
		err = decoder.Decode(&row)
		if errors.Is(err, io.EOF) {
			if !filtered && offset != count {
				return errors.New("incomplete analytics generation")
			}
			return nil
		}
		if err != nil {
			return err
		}
		if row.Generation != generation || row.Ordinal < offset || row.Ordinal >= count || (!filtered && row.Ordinal != offset) || !selection.matches(&row.Payment) {
			return errors.New("invalid analytics row")
		}
		if err = emit(&row.Payment, row.Ordinal); err != nil {
			return err
		}
		offset = row.Ordinal + 1
	}
}

func (worker *Reporter) importOne(ctx context.Context, claim *postgres.Claim) error {
	run, err := worker.Repo.GetRun(ctx, claim.RunID)
	if err != nil {
		return err
	}
	if !run.ResultsReady || run.ReportRevision != claim.Revision {
		return errors.New("report revision changed before import")
	}
	manifest, err := worker.load(ctx, run)
	if err != nil {
		return err
	}
	expected := sha256.New()
	var buffer bytes.Buffer
	encoder := json.NewEncoder(io.MultiWriter(&buffer, expected))
	flush := func() error {
		if buffer.Len() == 0 {
			return nil
		}
		body, queryErr := worker.query(ctx, url.Values{"query": {"INSERT INTO default.report_payments FORMAT JSONEachRow"}}, bytes.NewReader(buffer.Bytes()))
		if queryErr != nil {
			return queryErr
		}
		defer func() { _ = body.Close() }()
		size, readErr := io.Copy(io.Discard, body)
		if readErr != nil || size != 0 {
			return errors.New("analytics insert failed")
		}
		buffer.Reset()
		return nil
	}
	var rec record
	err = worker.walkS3(ctx, run, manifest, &filter{}, 0, func(row *Payment, index int64) error {
		rec = record{claim.Owner, index, *row}
		if encodeErr := encoder.Encode(&rec); encodeErr != nil {
			return encodeErr
		}
		if buffer.Len() >= 4<<20 {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err = flush(); err != nil {
		return err
	}
	return worker.verifyImport(ctx, claim.Owner, manifest, expected.Sum(nil))
}
func (worker *Reporter) verifyImport(ctx context.Context, generation string, manifest *Manifest, expected []byte) error {
	actual := sha256.New()
	values := totals{}
	check := json.NewEncoder(actual)
	var rec record
	err := worker.scanRows(ctx, generation, 0, manifest.Summary.Rows, 0, &filter{}, func(row *Payment, index int64) error {
		if err := values.add(row); err != nil {
			return err
		}
		rec = record{generation, index, *row}
		return check.Encode(&rec)
	})
	if err != nil {
		return err
	}
	computed, err := values.reduce()
	if err != nil || !slices.Equal(computed, manifest.Summary.Totals) {
		return errors.New("analytics financial totals mismatch")
	}
	if !bytes.Equal(expected, actual.Sum(nil)) {
		return errors.New("analytics readback mismatch")
	}
	return nil
}

func (worker *Reporter) Import(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			claim, err := worker.Repo.ClaimImport(ctx)
			if err != nil {
				worker.Log.Error("claim import", "error", err)
				continue
			}
			if claim == nil {
				continue
			}
			work, cancel := context.WithTimeout(ctx, 25*time.Minute)
			start := time.Now()
			err = worker.importOne(work, claim)
			worker.Log.Info("analytics_import", "run_id", claim.RunID, "duration_ms", time.Since(start).Milliseconds(), "success", err == nil)
			cancel()
			if err != nil {
				worker.Log.Error("analytics import", "run", claim.RunID, "error", err)
			}
			if err = worker.Repo.FinishImport(ctx, claim, err == nil); err != nil {
				worker.Log.Error("finish import", "error", err)
			}
		}
	}
}

func (worker *Reporter) state(ctx context.Context, run *models.Run) (string, string) {
	if worker.Analytics == "" {
		return "disabled", ""
	}
	return worker.Repo.ImportState(ctx, run)
}

func (worker *Reporter) walk(ctx context.Context, run *models.Run, manifest *Manifest, selection *filter, offset int64, maxRows int, emit visit) error {
	status, generation := worker.state(ctx, run)
	if status == "active" {
		started := false
		err := worker.scan(ctx, generation, offset, manifest.Summary.Rows, maxRows, selection, func(row *Payment, index int64) error {
			started = true
			return emit(row, index)
		})
		if started || err == nil {
			return err
		}
		if errors.Is(err, errMissing) {
			if resetErr := worker.Repo.RequeueMissing(ctx, run, generation); resetErr != nil {
				worker.Log.Error("requeue analytics", "error", resetErr)
			}
		}
		worker.Log.Warn("analytics unavailable; using S3", "run", run.ID, "error", err)
	}
	return worker.walkS3(ctx, run, manifest, selection, offset, emit)
}

func (worker *Reporter) checkSize(ctx context.Context, generation string, count int64) error {
	// A predicate on the payment rows cannot detect a completely lost generation,
	// especially when the requested filter itself has no matches.
	params := url.Values{"param_generation": {generation}, "query": {"SELECT count() FROM default.report_payments WHERE generation={generation:UUID} FORMAT TabSeparated"}}
	check, err := worker.query(ctx, params, nil)
	if err != nil {
		return err
	}
	raw, err := io.ReadAll(io.LimitReader(check, 64))
	_ = check.Close()
	if err != nil {
		return err
	}
	size, err := strconv.ParseInt(string(bytes.TrimSuffix(raw, []byte("\n"))), 10, 64)
	if err != nil {
		return err
	}
	if size != count {
		return errMissing
	}
	return nil
}

func (selection *filter) scanParams(generation string, offset int64, maxRows int) (url.Values, bool) {
	params := url.Values{"param_generation": {generation}}
	params.Set("param_start", fmt.Sprint(offset))
	query := `SELECT * FROM default.report_payments WHERE generation={generation:UUID} AND ordinal>={start:Int64}`
	filtered := false
	for _, item := range [...]struct{ field, value string }{
		{"deal", selection.Deal}, {"date", selection.Date}, {"currency", selection.Currency},
		{"scenario", selection.Scenario}, {"event", selection.Event},
	} {
		field, value := item.field, item.value
		if value != "" {
			filtered = true
			params.Set("param_"+field, value)
			query += " AND " + field + "={" + field + ":String}"
		}
	}
	query += " ORDER BY ordinal"
	if maxRows > 0 {
		query += " LIMIT {max_rows:UInt64}"
		params.Set("param_max_rows", strconv.Itoa(maxRows))
	}
	params.Set("query", query+" SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow")
	return params, filtered
}
