package nats

import (
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/proto"

	pb "github.com/TzimmesTeam/control-plane/internal/cashflowv3"
	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

// Wire v3 transports the same pinned row-group plan stored as ContractV2.
const wireV3 = 3

func RowGroupSubject(prefix string, protobuf bool) string {
	if protobuf {
		return prefix + ".cashflow.v3.tasks"
	}
	return prefix + ".cashflow.v2.tasks"
}

func marshalTask(subject, prefix string, t *models.Task) ([]byte, error) {
	if subject != RowGroupSubject(prefix, true) {
		return json.Marshal(t)
	}
	if t.ContractVersion != models.ContractV2 || t.Stage != models.Cashflow || t.FirstRowGroup == nil {
		return nil, fmt.Errorf("%w: expected a cashflow row-group task", models.ErrInvalid)
	}
	return proto.Marshal(&pb.Task{
		TaskId: t.ID, RunId: t.RunID, BatchId: t.BatchID, Attempt: int64(t.Attempt),
		SnapshotId: t.SnapshotID, PortfolioId: t.PortfolioID, ReportDttm: t.ReportDate, EngineVersion: t.EngineVersion,
		Source:          &pb.ObjectRevision{Uri: t.SourceURI, VersionId: t.SourceVersion, Etag: t.SourceETag},
		Curves:          &pb.ObjectRevision{Uri: t.CurvesURI, VersionId: t.CurvesVersion, Etag: t.CurvesETag},
		SourceSizeBytes: t.SourceSize, FirstRowGroup: proto.Int64(int64(*t.FirstRowGroup)),
		RowGroupCount: int64(t.RowGroupCount), DealCount: int64(t.DealCount),
	})
}

func decodeEvent(data []byte) (*events.Result, error) {
	var event pb.WorkerEvent
	if err := proto.Unmarshal(data, &event); err != nil {
		return nil, fmt.Errorf("%w: malformed protobuf event", models.ErrInvalid)
	}
	result := &events.Result{TaskID: event.GetTaskId(), ContractVersion: models.ContractV2}
	switch payload := event.GetPayload().(type) {
	case *pb.WorkerEvent_Progress:
		result.Status = "progress"
		result.Processed = payload.Progress.ProcessedDeals
		if result.Processed == nil {
			return nil, fmt.Errorf("%w: missing progress count", models.ErrInvalid)
		}
	case *pb.WorkerEvent_Success:
		result.Status = "success"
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
