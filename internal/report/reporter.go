package report

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/repository/postgres"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
	"github.com/parquet-go/parquet-go"
)

type Reporter struct {
	Analytics, Password string
	Repo                reportRepository
	Store               reportStore
	Log                 *slog.Logger

	manifestMu sync.Mutex
	cached     cachedManifest
}
type reportRepository interface {
	GetRun(context.Context, string) (*models.Run, error)
	ReportPointer(context.Context, *models.Run) ([]byte, error)
	ListBatches(context.Context, string) ([]models.Batch, error)
	AcceptedPayments(context.Context, *models.Batch) (*sql.Rows, error)
	ClaimReport(context.Context) (*postgres.Claim, error)
	FinishReport(context.Context, *postgres.Claim, string, []byte) error
	ClaimImport(context.Context) (*postgres.Claim, error)
	FinishImport(context.Context, *postgres.Claim, bool) error
	ImportState(context.Context, *models.Run) (string, string)
	RequeueMissing(context.Context, *models.Run, string) error
}
type reportStore interface {
	ReadReport(context.Context, *models.Run, s3.Object) ([]byte, error)
	PutReport(context.Context, *models.Run, string, []byte) (s3.Object, error)
	Currencies(context.Context, *models.Run, *models.Batch) (map[int64]string, error)
}
type cachedManifest struct {
	object s3.Object
	bucket string
	data   *Manifest
}
type Payment struct {
	Deal     string `json:"deal" parquet:"deal"`
	Sequence int64  `json:"sequence" parquet:"sequence"`
	Date     string `json:"date" parquet:"date"`
	Event    string `json:"event" parquet:"event"`
	Amount   string `json:"amount" parquet:"amount"`
	Balance  string `json:"balance" parquet:"balance"`
	Days     int32  `json:"days" parquet:"days"`
	Currency string `json:"currency" parquet:"currency"`
	Scenario string `json:"scenario" parquet:"scenario"`
	Bucket   string `json:"bucket" parquet:"bucket"`
	PV       string `json:"pv" parquet:"pv"`
}
type Dimension struct {
	Currency string `json:"currency"`
	Scenario string `json:"scenario"`
	Bucket   string `json:"bucket"`
}
type Total struct {
	Dimension
	NPV   string `json:"npv"`
	Delta string `json:"delta"`
}
type Summary struct {
	RunID  string  `json:"run_id"`
	Deals  int     `json:"deals"`
	Rows   int64   `json:"rows"`
	Totals []Total `json:"totals"`
}
type Part struct {
	s3.Object
	Batch string `json:"batch"`
	Task  string `json:"task"`
	First int64  `json:"first"`
	Last  int64  `json:"last"`
	Rows  int    `json:"rows"`
}
type Manifest struct {
	Source  *s3.Object `json:"source,omitempty"`
	Schema  int        `json:"schema"`
	Summary Summary    `json:"summary"`
	Parts   []Part     `json:"parts"`
}
type totals map[Dimension]*big.Rat

func (values totals) add(row *Payment) error {
	if row.PV == "" {
		return nil
	}
	value, ok := new(big.Rat).SetString(row.PV)
	if !ok {
		return errors.New("invalid PV")
	}
	for _, label := range []string{"all", row.Bucket} {
		key := Dimension{row.Currency, row.Scenario, label}
		if values[key] == nil {
			values[key] = new(big.Rat)
		}
		values[key].Add(values[key], value)
	}
	return nil
}

func (values totals) reduce() ([]Total, error) {
	result := make([]Total, 0, len(values))
	for key, value := range values {
		base := values[Dimension{key.Currency, "base", key.Bucket}]
		if base == nil {
			return nil, errors.New("missing base")
		}
		delta := new(big.Rat).Sub(value, base)
		result = append(result, Total{key, value.FloatString(8), delta.FloatString(8)})
	}
	sort.Slice(result, func(left, right int) bool {
		first, second := result[left], result[right]
		if first.Currency != second.Currency {
			return first.Currency < second.Currency
		}
		if first.Scenario != second.Scenario {
			return first.Scenario < second.Scenario
		}
		return first.Bucket < second.Bucket
	})
	return result, nil
}

func bucket(report, date time.Time) string {
	if !date.After(report.AddDate(0, 0, 1)) {
		return "1d"
	}
	for _, months := range []int{1, 3, 6, 9, 12, 18, 24, 36, 48, 60, 72, 84, 96, 108, 120, 180, 240} {
		last := time.Date(report.Year(), report.Month()+time.Month(months)+1, 0, 0, 0, 0, 0, time.UTC)
		end := time.Date(last.Year(), last.Month(), min(report.Day(), last.Day()), 0, 0, 0, 0, time.UTC)
		if !date.After(end) {
			return strconv.Itoa(months) + "m"
		}
	}
	return "240m+"
}

func (worker *Reporter) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			job, err := worker.Repo.ClaimReport(ctx)
			if err != nil {
				worker.Log.Error("claim report", "error", err)
				continue
			}
			if job == nil {
				continue
			}
			work, cancel := context.WithTimeout(ctx, 4*time.Minute)
			start := time.Now()
			pointer, err := worker.publish(work, job)
			cancel()
			worker.Log.Info("publish_report", "run_id", job.RunID, "report_us", time.Since(start).Microseconds())
			var revision string
			var raw []byte
			if err == nil {
				revision = pointer.SHA256
				raw, err = json.Marshal(pointer)
			}
			if err != nil {
				worker.Log.Error("publish report", "run", job.RunID, "attempt", job.Owner, "error", err)
				revision = ""
			}
			if err = worker.Repo.FinishReport(ctx, job, revision, raw); err != nil {
				worker.Log.Error("commit report", "error", err)
			}
		}
	}
}

func (worker *Reporter) publish(ctx context.Context, job *postgres.Claim) (s3.Object, error) {
	run, err := worker.Repo.GetRun(ctx, job.RunID)
	if err != nil {
		return s3.Object{}, err
	}
	batches, err := worker.Repo.ListBatches(ctx, run.ID)
	if err != nil {
		return s3.Object{}, err
	}
	if len(batches) != run.TotalBatches || len(batches) == 0 {
		return s3.Object{}, errors.New("incomplete batch plan")
	}
	manifest := Manifest{Schema: 1, Summary: Summary{RunID: run.ID}}
	values := totals{}
	for index := range batches {
		batch := &batches[index]
		if batch.Stage != models.Done || batch.Seq != index+1 {
			return s3.Object{}, errors.New("unfinished or unordered batch plan")
		}
		if run.Native {
			err = worker.merge(ctx, run, batch, &manifest, values)
		} else {
			err = worker.writeBatch(ctx, run, batch, job.Owner, &manifest, values)
		}
		if err != nil {
			return s3.Object{}, err
		}
		manifest.Summary.Deals += batch.DealCount
	}
	if manifest.Summary.Deals != run.TotalDeals {
		return s3.Object{}, errors.New("report deal coverage mismatch")
	}
	manifest.Summary.Totals, err = values.reduce()
	if err != nil {
		return s3.Object{}, err
	}
	if err := validateParts(&manifest); err != nil {
		return s3.Object{}, err
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		return s3.Object{}, err
	}
	pointer, err := worker.Store.PutReport(ctx, run, job.Owner+"/manifest.json", data)
	if err != nil {
		return s3.Object{}, err
	}
	_, err = worker.Store.ReadReport(ctx, run, pointer)
	return pointer, err
}

const partSize = 16384

func (worker *Reporter) savePage(ctx context.Context, run *models.Run, batch *models.Batch, owner string, manifest *Manifest, page []Payment) error {
	if len(page) == 0 {
		return nil
	}
	start := time.Now()
	var buf bytes.Buffer
	if err := parquet.Write(&buf, page, parquet.Compression(&parquet.Zstd)); err != nil {
		return err
	}
	name := fmt.Sprintf("%s/%s/%s/%08d.parquet", owner, batch.ID, batch.TaskID, len(manifest.Parts))
	packed := time.Now()
	object, err := worker.Store.PutReport(ctx, run, name, buf.Bytes())
	if err != nil {
		return err
	}
	written := time.Now()
	if _, err = worker.Store.ReadReport(ctx, run, object); err != nil {
		return err
	}
	worker.Log.Info("report_part", "run_id", run.ID, "task_id", batch.TaskID, "parquet_us", packed.Sub(start).Microseconds(), "put_us", written.Sub(packed).Microseconds(), "readback_us", time.Since(written).Microseconds(), "part_bytes", buf.Len())
	first, last := int64(1<<63-1), int64(-1<<63)
	for index := range page {
		deal, parseErr := strconv.ParseInt(page[index].Deal, 10, 64)
		if parseErr != nil {
			return parseErr
		}
		first = min(first, deal)
		last = max(last, deal)
	}
	manifest.Parts = append(manifest.Parts, Part{object, batch.ID, batch.TaskID, first, last, len(page)})
	manifest.Summary.Rows += int64(len(page))
	return nil
}

func (worker *Reporter) writeBatch(ctx context.Context, run *models.Run, batch *models.Batch, owner string, manifest *Manifest, values totals) error {
	currencies, err := worker.Store.Currencies(ctx, run, batch)
	if err != nil {
		return err
	}
	report, err := time.Parse(time.DateOnly, run.ReportDate)
	if err != nil {
		return err
	}
	rows, err := worker.Repo.AcceptedPayments(ctx, batch)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	emit, flush := worker.pageWriter(ctx, run, batch, owner, manifest, values)
	var previous Payment
	count := 0
	for rows.Next() {
		var row Payment
		deal, scanErr := scanPayment(rows, &row)
		if scanErr != nil {
			return scanErr
		}
		if row.Deal != previous.Deal || row.Sequence != previous.Sequence {
			if count != 0 && count != 7 {
				return errors.New("incomplete legacy scenario coverage")
			}
			count = 0
		}
		count++
		if err = completePayment(&row, &previous, deal, currencies, report); err != nil {
			return err
		}
		if err = emit(row); err != nil {
			return err
		}
		previous = row
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if count != 7 || len(currencies) != 0 {
		return errors.New("missing payment coverage")
	}
	return flush()
}

func completePayment(row, previous *Payment, deal int64, currencies map[int64]string, report time.Time) error {
	if row.Deal != previous.Deal {
		row.Currency = currencies[deal]
		if row.Currency == "" {
			return errors.New("unexpected deal")
		}
		delete(currencies, deal)
	} else {
		row.Currency = previous.Currency
	}
	if row.Date != previous.Date {
		date, parseErr := time.Parse(time.DateOnly, row.Date)
		if parseErr != nil {
			return parseErr
		}
		row.Bucket = bucket(report, date)
	} else {
		row.Bucket = previous.Bucket
	}
	return nil
}

func scanPayment(rows *sql.Rows, row *Payment) (int64, error) {
	var deal int64
	var amount, balance, pv float64
	if err := rows.Scan(&deal, &row.Sequence, &row.Date, &row.Event, &amount, &balance, &row.Days, &row.Scenario, &pv); err != nil {
		return 0, err
	}
	row.Amount = strconv.FormatFloat(amount, 'f', 8, 64)
	row.Balance = strconv.FormatFloat(balance, 'f', 8, 64)
	if row.Event != "repricing" && row.Event != "subsidy_repricing" && row.Event != "time_bucket_end" {
		row.PV = strconv.FormatFloat(pv, 'f', 8, 64)
	}
	row.Deal = strconv.FormatInt(deal, 10)
	return deal, nil
}
