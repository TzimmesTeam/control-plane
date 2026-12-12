package events

import "encoding/json"

type Result struct {
	Processed       *int64 `json:"processed_deals,omitempty"`
	ContractVersion int    `json:"contract_version,omitempty"`
	TaskID          string `json:"task_id"`
	Status          string `json:"status"`
	Error           string `json:"error,omitempty"`
	ErrorCode       string `json:"error_code,omitempty"`
	// Legacy cashflow success messages contain links to intermediate results.
	DatabaseResult bool              `json:"database_result,omitempty"`
	OutputLinks    []json.RawMessage `json:"output_links,omitempty"`
}
