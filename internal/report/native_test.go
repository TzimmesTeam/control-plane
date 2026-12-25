package report

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"google.golang.org/protobuf/proto"

	broker "github.com/TzimmesTeam/control-plane/internal/brokers/nats"
	pb "github.com/TzimmesTeam/control-plane/internal/cashflowv3"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
)

type testObjects struct {
	content map[string][]byte
	reads   map[string]int
}

func (store *testObjects) PutReport(_ context.Context, run *models.Run, name string, data []byte) (s3.Object, error) {
	return store.put("runs/"+run.ID+"/"+name, data), nil
}
func (store *testObjects) put(key string, data []byte) s3.Object {
	store.content[key] = bytes.Clone(data)
	return s3.Object{Key: key, Version: "1", SHA256: s3.Digest(data), Size: len(data)}
}
func (store *testObjects) ReadReport(_ context.Context, _ *models.Run, obj s3.Object) ([]byte, error) {
	store.reads[obj.Key]++
	data := store.content[obj.Key]
	if len(data) != obj.Size || s3.Digest(data) != obj.SHA256 || obj.Version != "1" {
		return nil, errors.New("invalid object")
	}
	return data, nil
}
func (*testObjects) Currencies(context.Context, *models.Run, *models.Batch) (map[int64]string, error) {
	return map[int64]string{1: "643", 2: "643"}, nil
}
func parquetBytes[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var data bytes.Buffer
	if err := parquet.Write(&data, rows); err != nil {
		t.Fatal(err)
	}
	return data.Bytes()
}

func TestVerifyNativePairs(t *testing.T) {
	for _, name := range []string{"ordered", "corrupt checksum", "short valuation", "missing price column", "wrong deal count"} {
		t.Run(name, func(t *testing.T) {
			store := &testObjects{content: map[string][]byte{}, reads: map[string]int{}}
			worker := Reporter{Store: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
			run := &models.Run{ID: "run", ReportBucket: "reports", ReportDate: "2026-12-01"}
			first := 0
			task := &models.Task{ID: "task", BatchID: "batch", Stage: models.Cashflow, FirstRowGroup: &first, DealCount: 2,
				ResultBucket: run.ReportBucket, ModelRevision: "v2.1-discount-only",
				Scenarios: []string{"base", "flattener", "parallel_down", "parallel_up", "short_down", "short_up", "steepener"}}
			input, err := broker.WireTask(task)
			if err != nil {
				t.Fatal(err)
			}
			raw := &pb.ResultManifest{Input: input, Deals: 2, SchemaVersion: 1}
			prefix := "runs/run/batch/task/" + strings.Repeat("a", 32) + "/"
			put := func(name string, data []byte) *pb.ResultObject {
				obj := store.put(prefix+name, data)
				return &pb.ResultObject{Key: obj.Key, Version: obj.Version, Sha256: obj.SHA256, Size: int64(obj.Size)}
			}
			addTestPairs(t, name, task, raw, store, put)

			data, err := proto.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			source := store.put(prefix+"manifest.pb", data)
			ref, err := worker.Verify(t.Context(), run, task, &source)
			if name != "ordered" {
				if ref != nil || err == nil {
					t.Fatalf("invalid result was accepted: %v, %v", ref, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			checkAccepted(t, store, ref.Key, raw)
		})
	}
}

func addTestPairs(t *testing.T, name string, task *models.Task, raw *pb.ResultManifest, store *testObjects, put func(string, []byte) *pb.ResultObject) {
	if name == "wrong deal count" {
		raw.Deals++
	}
	for i, filename := range []string{"0", "1"} {
		deal := int64(i + 1)
		flows := []flow{{Deal: deal, Date: 20789, Kind: "interest", Amount: 1}}
		prices := make([]price, 0, len(task.Scenarios))
		for _, scenario := range task.Scenarios {
			prices = append(prices, price{Deal: deal, Scenario: scenario, Value: 1.25})
		}
		if name == "short valuation" && i == 1 {
			prices = prices[:len(prices)-1]
		}
		cf := put(filename+"-cf.parquet", parquetBytes(t, flows))
		pricesData := parquetBytes(t, prices)
		if name == "missing price column" && i == 1 {
			type missingPrice struct {
				Deal     int64  `parquet:"deal_id"`
				Seq      int64  `parquet:"flow_seq"`
				Scenario string `parquet:"scenario_code"`
			}
			projected := make([]missingPrice, 0, len(prices))
			for _, row := range prices {
				projected = append(projected, missingPrice{row.Deal, row.Seq, row.Scenario})
			}
			pricesData = parquetBytes(t, projected)
		}
		pv := put(filename+"-pv.parquet", pricesData)
		if name == "corrupt checksum" && i == 1 {
			store.content[pv.Key][0] ^= 1
		}
		raw.Parts = append(raw.Parts, &pb.ResultPair{Cashflow: cf, Valuation: pv})
	}

}

func checkAccepted(t *testing.T, store *testObjects, key string, raw *pb.ResultManifest) {
	var accepted Manifest
	if err := json.Unmarshal(store.content[key], &accepted); err != nil {
		t.Fatal(err)
	}
	if len(accepted.Parts) != 1 || accepted.Parts[0].First != 1 || accepted.Parts[0].Last != 2 ||
		accepted.Summary.Rows != 14 || accepted.Summary.Totals[0].NPV != "2.50000000" {
		t.Fatalf("incorrect accepted report: %+v", accepted)
	}
	for _, pair := range raw.Parts {
		if store.reads[pair.Cashflow.Key] != 1 || store.reads[pair.Valuation.Key] != 1 {
			t.Fatal("verified pair read more than once")
		}
	}
}
