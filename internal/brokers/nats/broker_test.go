package nats

import (
	"context"
	"errors"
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
	if err := broker.route(context.Background(), handler, 0, []byte(`{"task_id":"task","status":"success"}`)); err != nil || handler.result.TaskID != "task" {
		t.Fatal("result not routed", err)
	}
	if err := broker.route(context.Background(), handler, 0, []byte(`{`)); !errors.Is(err, models.ErrInvalid) {
		t.Fatal("malformed JSON must be terminated")
	}
	handler.panic = true
	if err := broker.route(context.Background(), handler, 0, []byte(`{}`)); err == nil || errors.Is(err, models.ErrInvalid) {
		t.Fatal("panic must be contained and retriable")
	}
}

func TestRouteRequiresVersionMatchingSubject(t *testing.T) {
	broker := &Broker{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	handler := &fakeHandler{}
	v2 := []byte(`{"contract_version":2,"task_id":"task","status":"error","error_code":"input","error":"source changed"}`)
	if err := broker.route(t.Context(), handler, models.ContractV2, v2); err != nil || handler.result.ErrorCode != "input" {
		t.Fatalf("v2 result not routed: %+v, %v", handler.result, err)
	}
	if err := broker.route(t.Context(), handler, 0, v2); !errors.Is(err, models.ErrInvalid) {
		t.Fatalf("v2 result accepted on legacy route: %v", err)
	}
	if err := broker.route(t.Context(), handler, models.ContractV2, []byte(`{"task_id":"task","status":"success"}`)); !errors.Is(err, models.ErrInvalid) {
		t.Fatalf("legacy result accepted on v2 route: %v", err)
	}
}
