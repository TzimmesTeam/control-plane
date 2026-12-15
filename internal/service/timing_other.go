//go:build !linux

package service

import "github.com/TzimmesTeam/control-plane/internal/domain/models"

func (s *Service) logTiming(string, *models.Task) {}
