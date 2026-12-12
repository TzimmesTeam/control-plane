package snapshotgrpc

import (
	"context"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/service"
	pb "github.com/TzimmesTeam/control-plane/internal/snapshotv1"
)

type fakePreparer struct {
	input service.CreateRunInput
	err   error
}

func (f *fakePreparer) Prepared(_ context.Context, in *service.CreateRunInput) (*models.Run, error) {
	f.input = *in
	return &models.Run{ID: "run"}, f.err
}
func TestNotifyPrepared(t *testing.T) {
	f := &fakePreparer{}
	h := &handler{svc: f, log: slog.Default()}
	req := &pb.NotifyPreparedRequest{SnapshotId: "abc", PreparedUri: "s3://bucket/key", SourceVersionId: "v1", SourceEtag: "tag", ReportDttm: "2026-01-02", EmptySnapshot: true}
	got, err := h.NotifyPrepared(t.Context(), req)
	want := service.CreateRunInput{SnapshotID: "abc", PreparedURI: "s3://bucket/key", SourceVersion: "v1", SourceETag: "tag", ReportDate: "2026-01-02", Empty: true}
	if err != nil || got.GetRunId() != "run" || f.input != want {
		t.Fatalf("input=%+v reply=%v err=%v", f.input, got, err)
	}
	for failure, code := range map[error]codes.Code{models.ErrConflict: codes.FailedPrecondition, models.ErrInvalid: codes.InvalidArgument, models.ErrNotFound: codes.NotFound, context.Canceled: codes.Canceled, context.DeadlineExceeded: codes.DeadlineExceeded} {
		f.err = failure
		if _, rpcErr := h.NotifyPrepared(t.Context(), req); status.Code(rpcErr) != code {
			t.Errorf("%v mapped to %v", failure, rpcErr)
		}
	}
}

func TestRejectIncompleteNotification(t *testing.T) {
	f := &fakePreparer{}
	h := &handler{svc: f, log: slog.Default()}
	for _, req := range []*pb.NotifyPreparedRequest{{SnapshotId: "abc"}, {SnapshotId: "abc", PreparedUri: "s3://bucket/key"}} {
		if _, err := h.NotifyPrepared(t.Context(), req); status.Code(err) != codes.InvalidArgument || f.input.SnapshotID != "" {
			t.Fatalf("incomplete notification reached service: %v", err)
		}
	}
}
