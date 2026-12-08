package events

import "encoding/json"

type Result struct {
	TaskID string `json:"task_id"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
	// Legacy cashflow success messages contain links to intermediate results.
	OutputLinks []json.RawMessage `json:"output_links,omitempty"`
}
