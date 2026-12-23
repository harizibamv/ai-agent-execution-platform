// Package policy decides what a refund may be. It uses only facts from the platform's own services, so
// nothing that a customer or a model writes can change the answer.
package policy

import (
	"fmt"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/external"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

const (
	CodeNotEligible = "NOT_ELIGIBLE"
	CodeAboveLimit  = "ABOVE_LIMIT"
)

// RefundRules are business settings. Amounts are in paise.
type RefundRules struct {
	LateMinutes       int   `koanf:"late_minutes" validate:"min=1"`
	LatePercent       int64 `koanf:"late_percent" validate:"min=0,max=100"`
	VeryLateMinutes   int   `koanf:"very_late_minutes" validate:"gtfield=LateMinutes"`
	VeryLatePercent   int64 `koanf:"very_late_percent" validate:"min=0,max=100"`
	MaxPaise          int64 `koanf:"max_paise" validate:"min=1"`           // for one refund, whoever approves it
	ApprovalOverPaise int64 `koanf:"approval_over_paise" validate:"min=0"` // for all refunds of the order
}

func Default() RefundRules {
	return RefundRules{
		LateMinutes: 30, LatePercent: 25, VeryLateMinutes: 60, VeryLatePercent: 50,
		MaxPaise: 200_000, ApprovalOverPaise: 50_000,
	}
}

type Facts struct {
	Order    *external.Order
	Delivery *external.Delivery
}

// Evidence is what the decision was based on. A reviewer sees it.
type Evidence struct {
	PaidPaise     int64 `json:"paid_paise"`
	LateMinutes   int   `json:"late_minutes"`
	MissingPaise  int64 `json:"missing_items_paise"`
	RefundedPaise int64 `json:"already_refunded_paise"`
	LimitPaise    int64 `json:"limit_paise"`
}

type Decision struct {
	Denied        string // a code, or empty when the refund is allowed
	Message       string // tells the model what is possible
	NeedsApproval bool
	Evidence      Evidence
}

// Refund checks one amount. refunded includes refunds in flight. One delay or missing item is compensated
// once, so earlier refunds for the same reason lower the limit.
func (r RefundRules) Refund(f Facts, refunded model.Refunded, reason model.RefundReason, amount int64) Decision {
	e := Evidence{PaidPaise: f.Order.PaidPaise, LateMinutes: f.Delivery.LateMinutes(), RefundedPaise: refunded.Total()}
	for _, item := range f.Order.Items {
		if item.Missing {
			e.MissingPaise += item.PricePaise
		}
	}
	var entitled int64
	switch reason {
	case model.ReasonLateDelivery:
		switch {
		case e.LateMinutes >= r.VeryLateMinutes:
			entitled = e.PaidPaise * r.VeryLatePercent / 100
		case e.LateMinutes >= r.LateMinutes:
			entitled = e.PaidPaise * r.LatePercent / 100
		}
	case model.ReasonMissingItem:
		entitled = e.MissingPaise
	}
	if entitled <= 0 {
		return Decision{Denied: CodeNotEligible, Message: "The order does not qualify for a refund for this reason", Evidence: e}
	}
	e.LimitPaise = max(0, min(entitled-refunded.For(reason), e.PaidPaise-refunded.Total(), r.MaxPaise))
	if amount <= 0 || amount > e.LimitPaise {
		return Decision{Denied: CodeAboveLimit, Message: fmt.Sprintf("At most %d paise can be refunded for this reason", e.LimitPaise), Evidence: e}
	}
	return Decision{NeedsApproval: refunded.Total()+amount > r.ApprovalOverPaise, Evidence: e}
}
