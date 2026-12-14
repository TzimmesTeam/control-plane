package events

type Result struct {
	Processed *int64
	TaskID    string
	Status    string
	Error     string
	ErrorCode string
}
