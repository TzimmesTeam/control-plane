package report

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
	"google.golang.org/protobuf/proto"

	broker "github.com/TzimmesTeam/control-plane/internal/brokers/nats"
	pb "github.com/TzimmesTeam/control-plane/internal/cashflowv3"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
)

type flow struct {
	Deal    int64   `parquet:"deal_id"`
	Seq     int64   `parquet:"flow_seq"`
	Date    int32   `parquet:"payment_date,date"`
	Kind    string  `parquet:"flow_type"`
	Amount  float64 `parquet:"amount"`
	Balance float64 `parquet:"balance_after"`
	Days    int32   `parquet:"accrual_days"`
}
type price struct {
	Deal     int64   `parquet:"deal_id"`
	Seq      int64   `parquet:"flow_seq"`
	Scenario string  `parquet:"scenario_code"`
	Value    float64 `parquet:"pv_amount"`
}
type identity struct {
	deal, sequence int64
	scenario       string
}

var uploadName = regexp.MustCompile("^[0-9a-f]{32}/manifest[.]pb$")

func readPart[Row any](ctx context.Context, worker *Reporter, run *models.Run, obj *pb.ResultObject, key string, limit int64) ([]Row, error) {
	if obj == nil || obj.Key != key || obj.Size <= 0 || obj.Size > 32<<20 {
		return nil, models.ErrInvalid
	}
	data, err := worker.Store.ReadReport(ctx, run, s3.Object{Key: obj.Key, Version: obj.Version, SHA256: obj.Sha256, Size: int(obj.Size)})
	if err != nil {
		return nil, err
	}
	return decodeRows[Row](data, limit)
}

func decodeRows[Row any](data []byte, limit int64) ([]Row, error) {
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil || file.NumRows() < 0 || file.NumRows() > limit {
		return nil, fmt.Errorf("%w: invalid parquet count", models.ErrInvalid)
	}
	var row Row
	schema := parquet.SchemaOf(row)
	for _, field := range schema.Fields() {
		column, ok := file.Schema().Lookup(field.Name())
		if !ok || column.MaxRepetitionLevel != 0 || column.Node.Type().Kind() != field.Type().Kind() {
			return nil, fmt.Errorf("%w: invalid parquet column %s", models.ErrInvalid, field.Name())
		}
	}
	rows := make([]Row, file.NumRows())
	reader := parquet.NewGenericReader[Row](file, schema)
	defer func() { _ = reader.Close() }()
	n, err := reader.Read(rows)
	if n != len(rows) || err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: incomplete parquet rows", models.ErrInvalid)
	}
	return rows, nil
}

func (worker *Reporter) Verify(ctx context.Context, run *models.Run, task *models.Task, pointer *models.ReportObject) (*models.ReportObject, error) {
	raw, err := worker.readManifest(ctx, run, task, pointer)
	if err != nil {
		return nil, err
	}
	batch := models.Batch{ID: task.BatchID, TaskID: task.ID, DealCount: task.DealCount, FirstRowGroup: task.FirstRowGroup, RowGroupCount: task.RowGroupCount}
	currencies, err := worker.Store.Currencies(ctx, run, &batch)
	if err != nil {
		return nil, err
	}
	reportDate, err := time.Parse(time.DateOnly, run.ReportDate)
	if err != nil {
		return nil, err
	}
	result := Manifest{Schema: 1, Source: pointer, Summary: Summary{RunID: run.ID, Deals: task.DealCount}}
	values := totals{}
	owner := uuid.NewString()
	path := strings.TrimSuffix(pointer.Key, "manifest.pb")
	emit, flush := worker.pageWriter(ctx, run, &batch, owner, &result, values)
	for index, pair := range raw.Parts {
		if pair == nil {
			return nil, models.ErrInvalid
		}
		name := path + strconv.Itoa(index)
		flows, readErr := readPart[flow](ctx, worker, run, pair.Cashflow, name+"-cf.parquet", 100000)
		if readErr != nil {
			return nil, readErr
		}
		prices, readErr := readPart[price](ctx, worker, run, pair.Valuation, name+"-pv.parquet", int64(len(flows)*len(task.Scenarios)))
		if readErr != nil {
			return nil, readErr
		}
		if err = join(flows, prices, task.Scenarios, currencies, reportDate, emit); err != nil {
			return nil, err
		}
	}
	if len(currencies) != 0 {
		return nil, fmt.Errorf("%w: missing deals", models.ErrInvalid)
	}
	if err = flush(); err != nil {
		return nil, err
	}
	result.Summary.Totals, err = values.reduce()
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	ref, err := worker.Store.PutReport(ctx, run, owner+"/accepted.json", data)
	if err != nil {
		return nil, err
	}
	_, err = worker.Store.ReadReport(ctx, run, ref)
	return &ref, err
}

func join(flows []flow, prices []price, scenarios []string, currencies map[int64]string, reportDate time.Time, emit func(Payment) error) error {
	if len(flows) == 0 {
		return models.ErrInvalid
	}
	amounts, err := indexPrices(prices)
	if err != nil {
		return err
	}
	var currency string
	var seq int64
	for index, item := range flows {
		if index == 0 || flows[index-1].Deal != item.Deal {
			currency = currencies[item.Deal]
			delete(currencies, item.Deal)
			seq = 0
		}
		if currency == "" || seq != item.Seq || math.IsNaN(item.Amount) || math.IsInf(item.Amount, 0) || math.IsNaN(item.Balance) || math.IsInf(item.Balance, 0) {
			return fmt.Errorf("%w: flow identity or value", models.ErrInvalid)
		}
		seq++
		date := time.Unix(int64(item.Date)*86400, 0).UTC()
		row := Payment{Deal: strconv.FormatInt(item.Deal, 10), Sequence: item.Seq, Date: date.Format(time.DateOnly), Currency: currency,
			Event: item.Kind, Days: item.Days, Amount: strconv.FormatFloat(item.Amount, 'f', 8, 64), Balance: strconv.FormatFloat(item.Balance, 'f', 8, 64), Bucket: bucket(reportDate, date)}
		if err = emitScenarios(&row, item.Deal, scenarios, amounts, emit); err != nil {
			return err
		}
	}
	if len(amounts) > 0 {
		return fmt.Errorf("%w: unexpected valuations", models.ErrInvalid)
	}
	return nil
}

func (worker *Reporter) merge(ctx context.Context, run *models.Run, batch *models.Batch, manifest *Manifest, values totals) error {
	if batch.Manifest == nil {
		return models.ErrInvalid
	}
	data, err := worker.Store.ReadReport(ctx, run, *batch.Manifest)
	if err != nil {
		return err
	}
	var accepted Manifest
	if json.Unmarshal(data, &accepted) != nil || accepted.Schema != 1 || accepted.Source == nil || accepted.Summary.RunID != run.ID || accepted.Summary.Deals != batch.DealCount {
		return models.ErrInvalid
	}
	if err := validateParts(&accepted); err != nil {
		return err
	}
	for _, part := range accepted.Parts {
		if part.Task != batch.TaskID || part.Batch != batch.ID {
			return models.ErrInvalid
		}
	}
	manifest.Parts = append(manifest.Parts, accepted.Parts...)
	manifest.Summary.Rows += accepted.Summary.Rows
	for _, total := range accepted.Summary.Totals {
		amount, ok := new(big.Rat).SetString(total.NPV)
		if !ok {
			return models.ErrInvalid
		}
		if values[total.Dimension] == nil {
			values[total.Dimension] = new(big.Rat)
		}
		values[total.Dimension].Add(values[total.Dimension], amount)
	}
	return nil
}

func indexPrices(prices []price) (map[identity]float64, error) {
	amounts := make(map[identity]float64, len(prices))
	for _, item := range prices {
		key := identity{item.Deal, item.Seq, item.Scenario}
		if _, exists := amounts[key]; exists || math.IsNaN(item.Value) || math.IsInf(item.Value, 0) {
			return nil, fmt.Errorf("%w: duplicate or invalid valuation", models.ErrInvalid)
		}
		amounts[key] = item.Value
	}
	return amounts, nil
}

func (worker *Reporter) pageWriter(ctx context.Context, run *models.Run, batch *models.Batch, owner string, result *Manifest, values totals) (func(Payment) error, func() error) {
	page := make([]Payment, 0, partSize)
	flush := func() error {
		saveErr := worker.savePage(ctx, run, batch, owner, result, page)
		page = page[:0]
		return saveErr
	}
	return func(row Payment) error {
		if err := values.add(&row); err != nil {
			return err
		}
		page = append(page, row)
		if len(page) == partSize {
			return flush()
		}
		return nil
	}, flush
}

func (worker *Reporter) readManifest(ctx context.Context, run *models.Run, task *models.Task, pointer *models.ReportObject) (*pb.ResultManifest, error) {
	prefix := "runs/" + run.ID + "/" + task.BatchID + "/" + task.ID + "/"
	if task.ResultBucket != run.ReportBucket || !strings.HasPrefix(pointer.Key, prefix) || !uploadName.MatchString(strings.TrimPrefix(pointer.Key, prefix)) {
		return nil, models.ErrInvalid
	}
	data, err := worker.Store.ReadReport(ctx, run, *pointer)
	if err != nil {
		return nil, err
	}
	var raw pb.ResultManifest
	expected, err := broker.WireTask(task)
	if err != nil || proto.Unmarshal(data, &raw) != nil || raw.SchemaVersion != 1 || !proto.Equal(raw.Input, expected) || raw.Deals != int64(task.DealCount) || len(raw.Parts) == 0 || len(raw.Parts) > task.DealCount {
		return nil, fmt.Errorf("%w: manifest input mismatch", models.ErrInvalid)
	}
	return &raw, nil
}

func emitScenarios(row *Payment, deal int64, scenarios []string, amounts map[identity]float64, emit func(Payment) error) error {
	for _, scenario := range scenarios {
		row.Scenario = scenario
		switch row.Event {
		case "repricing", "subsidy_repricing", "time_bucket_end":
		case "interest", "principal", "prepayment", "close", "subsidy":
			key := identity{deal, row.Sequence, scenario}
			value, ok := amounts[key]
			if !ok {
				return fmt.Errorf("%w: missing valuation", models.ErrInvalid)
			}
			delete(amounts, key)
			row.PV = strconv.FormatFloat(value, 'f', 8, 64)
		default:
			return fmt.Errorf("%w: unsupported flow", models.ErrInvalid)
		}
		if emitErr := emit(*row); emitErr != nil {
			return emitErr
		}
	}
	return nil
}
