package service

import (
	"golang.org/x/sys/unix"

	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

// The UI probe shares the Compose host's Linux CLOCK_MONOTONIC.
func (s *Service) logTiming(event string, task *models.Task) {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		s.log.Error("read benchmark clock", "error", err)
		return
	}
	s.log.Info(event, "run_id", task.RunID, "task_id", task.ID, "batch_id", task.BatchID, "mono_ns", ts.Nano())
}
