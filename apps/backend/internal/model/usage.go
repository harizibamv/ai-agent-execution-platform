package model

import "time"

// Quota bounds what one tenant can use.
type Quota struct {
	MaxActiveRuns       int
	MaxDailyCostNanoUSD int64
}

// Usage is what a tenant uses now and has used today (UTC). It may be a few seconds old.
type Usage struct {
	ActiveRuns int
	ModelCalls int64
	Budget
	UpdatedAt *time.Time // nil before the first count
}

// Exceeded returns the quota that leaves no room for another run, or an empty string.
func (q Quota) Exceeded(u Usage) string {
	switch {
	case u.ActiveRuns >= q.MaxActiveRuns:
		return QuotaActiveRuns
	case u.CostNanoUSD >= q.MaxDailyCostNanoUSD:
		return QuotaDailyCost
	}
	return ""
}

const (
	QuotaActiveRuns = "active_runs"
	QuotaDailyCost  = "daily_cost"
)

// HourlyUsage is a tenant's model use in one hour.
type HourlyUsage struct {
	Hour        time.Time
	ModelCalls  int64
	Tokens      int64
	CostNanoUSD int64
}

// PurposeLost marks the record of a model call whose answer never arrived. It holds the whole reservation,
// so that the records of a run always add up to its usage.
const PurposeLost = "lost"
