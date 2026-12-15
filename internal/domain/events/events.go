package events

import "github.com/TzimmesTeam/control-plane/internal/domain/models"

type Result struct {
	Manifest  *models.ReportObject
	Processed *int64
	TaskID    string
	Status    string
	Error     string
	ErrorCode string
}
