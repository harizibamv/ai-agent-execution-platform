package handler

import (
	"time"

	"github.com/labstack/echo/v4"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/middleware"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
)

type UsageHandler struct {
	usage *service.UsageService
}

func NewUsageHandler(usage *service.UsageService) *UsageHandler { return &UsageHandler{usage: usage} }

type usageRequest struct{}

func (*usageRequest) Validate() error { return nil }

type usageAmount struct {
	ModelCalls  int64 `json:"model_calls"`
	Tokens      int64 `json:"tokens"`
	CostNanoUSD int64 `json:"cost_nano_usd"`
}

type hourlyUsage struct {
	Hour time.Time `json:"hour"`
	usageAmount
}

type tenantUsageResponse struct {
	Quota struct {
		MaxActiveRuns       int   `json:"max_active_runs"`
		MaxDailyCostNanoUSD int64 `json:"max_daily_cost_nano_usd"`
	} `json:"quota"`
	ActiveRuns int           `json:"active_runs"`
	Today      usageAmount   `json:"today"`
	Hours      []hourlyUsage `json:"hours"`
	UpdatedAt  *time.Time    `json:"updated_at"`
}

func (h *UsageHandler) Get(c echo.Context, _ *usageRequest) (*tenantUsageResponse, error) {
	q, u, hours, err := h.usage.Get(c.Request().Context(), middleware.Identity(c))
	if err != nil {
		return nil, err
	}
	res := &tenantUsageResponse{
		ActiveRuns: u.ActiveRuns, Today: usageAmount{u.ModelCalls, u.Tokens, u.CostNanoUSD}, Hours: make([]hourlyUsage, len(hours)), UpdatedAt: u.UpdatedAt,
	}
	res.Quota.MaxActiveRuns, res.Quota.MaxDailyCostNanoUSD = q.MaxActiveRuns, q.MaxDailyCostNanoUSD
	for i, x := range hours {
		res.Hours[i] = hourlyUsage{x.Hour.UTC(), usageAmount{x.ModelCalls, x.Tokens, x.CostNanoUSD}}
	}
	return res, nil
}
