package nats

import (
	"context"
	"errors"
	pb "github.com/TzimmesTeam/control-plane/internal/cashflowv3"
	"google.golang.org/protobuf/proto"
	"io"
	"log/slog"
	"testing"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

type fakeHandler struct {
	panic  bool
	result events.Result
}

func (f *fakeHandler) HandleResult(_ context.Context, result *events.Result) error {
	if f.panic {
		panic("failure")
	}
	f.result = *result
	return nil
}
func TestResultRoutingAndRecovery(t *testing.T) {
	broker := &Broker{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	handler := &fakeHandler{}
	data, err := proto.Marshal(&pb.WorkerEvent{TaskId: "task", Payload: &pb.WorkerEvent_Success{Success: &pb.TaskSucceeded{}}})
	if err != nil {
		t.Fatal(err)
	}
	if routeErr := broker.route(t.Context(), handler, data); routeErr != nil || handler.result.TaskID != "task" {
		t.Fatal("not routed", routeErr)
	}
	if routeErr := broker.route(t.Context(), handler, []byte(`{"task_id":"task","status":"success"}`)); !errors.Is(routeErr, models.ErrInvalid) {
		t.Fatal("accepted JSON")
	}
	handler.panic = true
	if routeErr := broker.route(t.Context(), handler, data); routeErr == nil || errors.Is(routeErr, models.ErrInvalid) {
		t.Fatal("panic must be retriable")
	}
}
