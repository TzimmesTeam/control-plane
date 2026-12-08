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
	if err := broker.route(context.Background(), handler, []byte(`{"task_id":"task","status":"success"}`)); err != nil || handler.result.TaskID != "task" {
		t.Fatal("result not routed", err)
	}
	if err := broker.route(context.Background(), handler, []byte(`{`)); !errors.Is(err, models.ErrInvalid) {
		t.Fatal("malformed JSON must be terminated")
	}
	handler.panic = true
	if err := broker.route(context.Background(), handler, []byte(`{}`)); err == nil || errors.Is(err, models.ErrInvalid) {
		t.Fatal("panic must be contained and retriable")
	}
}
