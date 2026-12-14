package snapshotgrpc

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
	"github.com/TzimmesTeam/control-plane/internal/service"
	pb "github.com/TzimmesTeam/control-plane/internal/snapshotv1"
)

type Preparer interface {
	Prepared(context.Context, *service.CreateRunInput) (*models.Run, error)
}

type handler struct {
	pb.UnimplementedSnapshotServiceServer
	svc Preparer
	log *slog.Logger
}

func New(svc Preparer, log *slog.Logger) *grpc.Server {
	server := grpc.NewServer(grpc.MaxRecvMsgSize(1 << 20))
	pb.RegisterSnapshotServiceServer(server, &handler{svc: svc, log: log})
	return server
}

func (h *handler) NotifyPrepared(ctx context.Context, r *pb.NotifyPreparedRequest) (*pb.NotifyPreparedResponse, error) {
	if r.GetPreparedUri() == "" || (!r.GetEmptySnapshot() && r.GetReportDttm() == "") {
		return nil, status.Error(codes.InvalidArgument, "prepared_uri and a report date for nonempty snapshots are required")
	}
	run, err := h.svc.Prepared(ctx, &service.CreateRunInput{
		SnapshotID: r.GetSnapshotId(), PreparedURI: r.GetPreparedUri(), ReportDate: r.GetReportDttm(),
		SourceETag: r.GetSourceEtag(), SourceVersion: r.GetSourceVersionId(), Empty: r.GetEmptySnapshot(),
	})
	switch {
	case err == nil:
		return &pb.NotifyPreparedResponse{RunId: run.ID}, nil
	case errors.Is(err, models.ErrInvalid):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, models.ErrConflict):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, models.ErrNotFound):
		return nil, status.Error(codes.NotFound, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return nil, status.FromContextError(err).Err()
	default:
		h.log.ErrorContext(ctx, "snapshot notification failed", "error", err)
		return nil, status.Error(codes.Internal, "snapshot notification failed")
	}
}
