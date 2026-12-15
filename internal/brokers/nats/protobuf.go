package nats

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	pb "github.com/TzimmesTeam/control-plane/internal/cashflowv3"
	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

func marshalTask(t *models.Task) ([]byte, error) {
	task, err := WireTask(t)
	if err != nil {
		return nil, err
	}
	return proto.Marshal(task)
}

func WireTask(t *models.Task) (*pb.Task, error) {
	if t.Stage != models.Cashflow || t.FirstRowGroup == nil {
		return nil, fmt.Errorf("%w: expected a cashflow row-group task", models.ErrInvalid)
	}
	mode := ""
	if t.ResultBucket != "" {
		if t.ModelRevision != "v2.1-discount-only" || len(t.Scenarios) != 7 {
			return nil, models.ErrInvalid
		}
		mode = "s3-v1"
	} else if t.ModelRevision != "" || len(t.Scenarios) != 0 {
		return nil, models.ErrInvalid
	}
	return &pb.Task{
		StorageMode: mode, ResultBucket: t.ResultBucket, ModelRevision: t.ModelRevision, Scenarios: t.Scenarios,
		TaskId: t.ID, RunId: t.RunID, BatchId: t.BatchID, Attempt: int64(t.Attempt),
		SnapshotId: t.SnapshotID, PortfolioId: t.PortfolioID, ReportDttm: t.ReportDate, EngineVersion: t.EngineVersion,
		Source:          &pb.ObjectRevision{Uri: t.SourceURI, VersionId: t.SourceVersion, Etag: t.SourceETag},
		Curves:          &pb.ObjectRevision{Uri: t.CurvesURI, VersionId: t.CurvesVersion, Etag: t.CurvesETag},
		SourceSizeBytes: t.SourceSize, FirstRowGroup: proto.Int64(int64(*t.FirstRowGroup)),
		RowGroupCount: int64(t.RowGroupCount), DealCount: int64(t.DealCount),
	}, nil
}

func decodeEvent(data []byte) (*events.Result, error) {
	var event pb.WorkerEvent
	if err := proto.Unmarshal(data, &event); err != nil {
		return nil, fmt.Errorf("%w: malformed protobuf event", models.ErrInvalid)
	}
	result := &events.Result{TaskID: event.GetTaskId()}
	switch payload := event.GetPayload().(type) {
	case *pb.WorkerEvent_Progress:
		result.Status = "progress"
		result.Processed = payload.Progress.ProcessedDeals
		if result.Processed == nil {
			return nil, fmt.Errorf("%w: missing progress count", models.ErrInvalid)
		}
	case *pb.WorkerEvent_Success:
		result.Status = "success"
		if obj := payload.Success.GetManifest(); obj != nil {
			if obj.Key == "" || obj.Version == "" || obj.Size <= 0 || obj.Size > 4<<20 || len(obj.Sha256) != 64 {
				return nil, models.ErrInvalid
			}
			result.Manifest = &models.ReportObject{Key: obj.Key, Version: obj.Version, SHA256: obj.Sha256, Size: int(obj.Size)}
		}
	case *pb.WorkerEvent_Failure:
		result.Status = "error"
		result.Error = payload.Failure.GetMessage()
		switch payload.Failure.GetCode() {
		case pb.ErrorCode_ERROR_CODE_INVALID_INPUT:
			result.ErrorCode = "invalid_input"
		case pb.ErrorCode_ERROR_CODE_DEAL_TOO_LARGE:
			result.ErrorCode = "deal_too_large"
		default:
			return nil, fmt.Errorf("%w: unknown worker failure", models.ErrInvalid)
		}
	default:
		return nil, fmt.Errorf("%w: missing event payload", models.ErrInvalid)
	}
	return result, nil
}
