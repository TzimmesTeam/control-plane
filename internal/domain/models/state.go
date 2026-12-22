package models

import (
	"errors"
	"time"
)

var (
	ErrVerificationClaimLost = errors.New("verification claim lost")
	ErrNotFound              = errors.New("not found")
	ErrPreparedNotFound      = errors.New("prepared object not found")
	ErrConflict              = errors.New("snapshot already registered with different parameters")
	ErrInvalid               = errors.New("invalid input")
)

type State string

const (
	Waiting   State = "waiting"
	Preparing State = "preparing"
	Running   State = "running"
	Reporting State = "reporting"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Canceled  State = "canceled"
)

func (s State) Terminal() bool { return s == Succeeded || s == Failed || s == Canceled }

type Stage string

const (
	Cashflow Stage = "cashflow"
	Done     Stage = "done"
)

type ObjectRevision struct {
	VersionID string
	ETag      string
	Size      int64
}

type ReportObject struct {
	Key     string `json:"key"`
	Version string `json:"version"`
	SHA256  string `json:"sha256"`
	Size    int    `json:"size"`
}
type Run struct {
	Native           bool      `json:"native_s3,omitempty"`
	ReportBucket     string    `json:"report_bucket,omitempty"`
	ReportRevision   string    `json:"report_revision,omitempty"`
	ID               string    `json:"run_id"`
	SnapshotID       string    `json:"snapshot_id"`
	PortfolioID      string    `json:"portfolio_id,omitempty"`
	ReportDate       string    `json:"report_dttm,omitempty"`
	CurvesURI        string    `json:"curves_uri,omitempty"`
	PreparedURI      string    `json:"prepared_uri,omitempty"`
	SourceVersion    string    `json:"source_version_id,omitempty"`
	SourceETag       string    `json:"source_etag,omitempty"`
	SourceSize       int64     `json:"source_size_bytes,omitempty"`
	CurvesVersion    string    `json:"curves_version_id,omitempty"`
	CurvesETag       string    `json:"curves_etag,omitempty"`
	EngineVersion    string    `json:"engine_version,omitempty"`
	DefaultedFields  []string  `json:"defaulted_fields,omitempty"`
	Ready            bool      `json:"prepared"`
	State            State     `json:"state"`
	TotalDeals       int       `json:"total_deals"`
	TotalBatches     int       `json:"total_batches"`
	PlanningToken    string    `json:"planning_token,omitempty"`
	PlanningAttempts int       `json:"planning_attempts,omitempty"`
	PlanningUntil    time.Time `json:"planning_until,omitempty"`
	ResultsReady     bool      `json:"results_ready"`
	Error            string    `json:"error,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}
type Batch struct {
	Manifest      *ReportObject `json:"manifest,omitempty"`
	ID            string        `json:"batch_id"`
	RunID         string        `json:"run_id"`
	Seq           int           `json:"seq"`
	DealCount     int           `json:"deal_count"`
	FirstRowGroup *int          `json:"first_row_group,omitempty"`
	RowGroupCount int           `json:"row_group_count,omitempty"`
	Stage         Stage         `json:"stage"`
	TaskID        string        `json:"task_id"`
	Error         string        `json:"error,omitempty"`
}
type Task struct {
	ResultBucket  string   `json:"result_bucket,omitempty"`
	ModelRevision string   `json:"model_revision,omitempty"`
	Scenarios     []string `json:"scenarios,omitempty"`
	ID            string   `json:"task_id"`
	RunID         string   `json:"run_id"`
	BatchID       string   `json:"batch_id"`
	SnapshotID    string   `json:"snapshot_id"`
	Stage         Stage    `json:"stage"`
	Attempt       int      `json:"attempt"`
	PortfolioID   string   `json:"portfolio_id"`
	ReportDate    string   `json:"report_dttm"`
	SourceURI     string   `json:"source_uri"`
	SourceVersion string   `json:"source_version_id,omitempty"`
	SourceETag    string   `json:"source_etag,omitempty"`
	CurvesURI     string   `json:"curves_uri"`
	EngineVersion string   `json:"engine_version,omitempty"`
	SourceSize    int64    `json:"source_size_bytes,omitempty"`
	CurvesVersion string   `json:"curves_version_id,omitempty"`
	CurvesETag    string   `json:"curves_etag,omitempty"`
	FirstRowGroup *int     `json:"first_row_group,omitempty"`
	RowGroupCount int      `json:"row_group_count,omitempty"`
	DealCount     int      `json:"deal_count,omitempty"`
}
type Delivery struct {
	Task       Task
	State      string
	LeaseUntil time.Time
	Expired    bool
	Verifying  bool
}

type VerificationJob struct {
	Task         Task         `json:"task"`
	Verification Verification `json:"verification"`
}

type Verification struct {
	Source ReportObject            `json:"source"`
	Owner  string                  `json:"owner"`
	Parts  map[string]ReportObject `json:"parts"`
}
