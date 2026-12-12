package nats

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/TzimmesTeam/control-plane/internal/cashflowv3"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func TestWireTask(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/task_v2.json")
	if err != nil {
		t.Fatal(err)
	}
	var task models.Task
	if decodeErr := json.Unmarshal(raw, &task); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	task.SourceVersion = "source"
	task.CurvesVersion = "curves"
	task.EngineVersion = "v2.1"
	data, err := marshalTask(RowGroupSubject("x", true), "x", &task)
	if err != nil {
		t.Fatal(err)
	}
	var got pb.Task
	if decodeErr := proto.Unmarshal(data, &got); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	if got.GetTaskId() != task.ID || got.FirstRowGroup == nil || got.GetFirstRowGroup() != 0 ||
		got.GetSource().GetVersionId() != task.SourceVersion || got.GetCurves().GetVersionId() != task.CurvesVersion || got.GetEngineVersion() != task.EngineVersion {
		t.Fatalf("invalid task %v", &got)
	}
	legacy, err := marshalTask(RowGroupSubject("x", false), "x", &task)
	if err != nil || !json.Valid(legacy) {
		t.Fatalf("expected JSON v2: %v", err)
	}
}

func TestWireEvents(t *testing.T) {
	b := &Broker{}
	f := &fakeHandler{}
	route := func(e *pb.WorkerEvent) error {
		data, err := proto.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		return b.route(t.Context(), f, wireV3, data)
	}
	e := &pb.WorkerEvent{TaskId: "task"}
	if !errors.Is(route(e), models.ErrInvalid) {
		t.Fatal("missing payload accepted")
	}
	progress := &pb.TaskProgress{}
	e.Payload = &pb.WorkerEvent_Progress{Progress: progress}
	if !errors.Is(route(e), models.ErrInvalid) {
		t.Fatal("missing progress accepted")
	}
	progress.ProcessedDeals = proto.Int64(0)
	if err := route(e); err != nil || f.result.Processed == nil || *f.result.Processed != 0 {
		t.Fatal("lost zero progress", err)
	}
	e.Payload = &pb.WorkerEvent_Success{Success: &pb.TaskSucceeded{}}
	if err := route(e); err != nil || f.result.Status != "success" || f.result.ContractVersion != models.ContractV2 {
		t.Fatal("invalid success", err)
	}
	e.Payload = &pb.WorkerEvent_Failure{Failure: &pb.TaskFailed{Code: pb.ErrorCode_ERROR_CODE_INVALID_INPUT, Message: "changed"}}
	if err := route(e); err != nil || f.result.ErrorCode != "invalid_input" || f.result.Error != "changed" {
		t.Fatal("invalid failure", err)
	}
}
