package service

import (
	"context"
	"errors"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
)

const usageHours = 24

type UsageService struct {
	usage *repository.UsageRepository
}

func NewUsageService(usage *repository.UsageRepository) *UsageService {
	return &UsageService{usage: usage}
}

// Get returns the usage of the caller's own tenant.
func (s *UsageService) Get(ctx context.Context, who auth.Identity) (model.Quota, model.Usage, []model.HourlyUsage, error) {
	if who.Role != auth.RoleOperator {
		return model.Quota{}, model.Usage{}, nil, errs.Forbidden()
	}
	q, u, hours, err := s.usage.Get(ctx, who.TenantID, usageHours)
	if errors.Is(err, repository.ErrUnknownTenant) {
		err = errs.Forbidden()
	}
	return q, u, hours, err
}
