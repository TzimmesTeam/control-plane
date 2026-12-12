package models

import (
	"errors"
	"time"
)

var (
	ErrNotFound         = errors.New("not found")
	ErrPreparedNotFound = errors.New("prepared object not found")
	ErrConflict         = errors.New("snapshot already registered with different parameters")
	ErrInvalid          = errors.New("invalid input")
)

type State string

const (
	Waiting   State = "waiting"
	Preparing State = "preparing"
	Running   State = "running"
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

const ContractV2 = 2

type ObjectRevision struct {
	VersionID string
	ETag      string
	Size      int64
}

type Run struct {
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
	ContractVersion  int       `json:"contract_version,omitempty"`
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
	ID              string `json:"batch_id"`
	RunID           string `json:"run_id"`
	Seq             int    `json:"seq"`
	DealCount       int    `json:"deal_count"`
	IDsURI          string `json:"deal_ids_link,omitempty"`
	ContractVersion int    `json:"contract_version,omitempty"`
	FirstRowGroup   *int   `json:"first_row_group,omitempty"`
	RowGroupCount   int    `json:"row_group_count,omitempty"`
	Stage           Stage  `json:"stage"`
	TaskID          string `json:"task_id"`
	Error           string `json:"error,omitempty"`
}
type Task struct {
	ID              string `json:"task_id"`
	RunID           string `json:"run_id"`
	BatchID         string `json:"batch_id"`
	SnapshotID      string `json:"snapshot_id"`
	Stage           Stage  `json:"stage"`
	Attempt         int    `json:"attempt"`
	PortfolioID     string `json:"portfolio_id"`
	ReportDate      string `json:"report_dttm"`
	SourceURI       string `json:"source_uri"`
	SourceVersion   string `json:"source_version_id,omitempty"`
	SourceETag      string `json:"source_etag,omitempty"`
	CurvesURI       string `json:"curves_uri"`
	EngineVersion   string `json:"engine_version,omitempty"`
	IDsURI          string `json:"deal_ids_link,omitempty"`
	ContractVersion int    `json:"contract_version,omitempty"`
	SourceSize      int64  `json:"source_size_bytes,omitempty"`
	CurvesVersion   string `json:"curves_version_id,omitempty"`
	CurvesETag      string `json:"curves_etag,omitempty"`
	FirstRowGroup   *int   `json:"first_row_group,omitempty"`
	RowGroupCount   int    `json:"row_group_count,omitempty"`
	DealCount       int    `json:"deal_count,omitempty"`
}
type Delivery struct {
	Task       Task
	State      string
	LeaseUntil time.Time
	Expired    bool
}
