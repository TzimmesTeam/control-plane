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
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/repository/postgres"
)

type record struct {
	Generation string `json:"generation"`
	Ordinal    int64  `json:"ordinal"`
	Payment
}

func (worker *Reporter) query(ctx context.Context, params url.Values, body io.Reader) (io.ReadCloser, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, worker.Analytics+"?"+params.Encode(), body)
	if err != nil {
		return nil, err
	}
	request.SetBasicAuth("reporter", worker.Password)
	resp, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("analytics status %d", resp.StatusCode)
	}
	return resp.Body, nil
}

func (worker *Reporter) scan(ctx context.Context, generation string, offset, count int64, selection filter, emit visit) error {
	params := url.Values{"param_generation": {generation}, "param_start": {fmt.Sprint(offset)}, "param_count": {fmt.Sprint(count)}}
	query := `SELECT * FROM default.report_payments WHERE generation={generation:UUID} AND ordinal>={start:Int64}
 AND NOT throwIf((SELECT count() FROM default.report_payments WHERE generation={generation:UUID})!={count:Int64}, 'incomplete generation')`
	filtered := false
	for field, value := range map[string]string{"deal": selection.Deal, "date": selection.Date, "currency": selection.Currency, "scenario": selection.Scenario, "event": selection.Event} {
		if value != "" {
			filtered = true
			params.Set("param_"+field, value)
			query += " AND " + field + "={" + field + ":String}"
		}
	}
	params.Set("query", query+" ORDER BY ordinal SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow")
	body, err := worker.query(ctx, params, nil)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	decoder := json.NewDecoder(body)
	for {
		var row record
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
	manifest, err := worker.load(ctx, run)
	if err != nil {
		return err
	}
	expected, actual := sha256.New(), sha256.New()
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
	err = worker.walkS3(ctx, run, manifest, filter{}, 0, func(row *Payment, index int64) error {
		if encodeErr := encoder.Encode(record{claim.Owner, index, *row}); encodeErr != nil {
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
	check := json.NewEncoder(actual)
	err = worker.scan(ctx, claim.Owner, 0, manifest.Summary.Rows, filter{}, func(row *Payment, index int64) error {
		return check.Encode(record{claim.Owner, index, *row})
	})
	if err != nil {
		return err
	}
	if !bytes.Equal(expected.Sum(nil), actual.Sum(nil)) {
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
			err = worker.importOne(work, claim)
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

func (worker *Reporter) walk(ctx context.Context, run *models.Run, manifest *Manifest, selection filter, offset int64, emit visit) error {
	status, generation := worker.state(ctx, run)
	if status == "active" {
		started := false
		err := worker.scan(ctx, generation, offset, manifest.Summary.Rows, selection, func(row *Payment, index int64) error {
			started = true
			return emit(row, index)
		})
		if started || err == nil {
			return err
		}
		worker.Log.Warn("analytics unavailable; using S3", "run", run.ID, "error", err)
	}
	return worker.walkS3(ctx, run, manifest, selection, offset, emit)
}
