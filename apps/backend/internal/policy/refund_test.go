package policy

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/external"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

func facts(paid int64, late int, missing int64) Facts {
	promised := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	delivered := promised.Add(time.Duration(late) * time.Minute)
	return Facts{
		Order: &external.Order{PaidPaise: paid, Items: []external.Item{
			{Name: "A", PricePaise: paid - missing}, {Name: "B", PricePaise: missing, Missing: missing > 0},
		}},
		Delivery: &external.Delivery{PromisedAt: promised, DeliveredAt: &delivered},
	}
}

func TestRefundPolicy(t *testing.T) {
	const late, missing = model.ReasonLateDelivery, model.ReasonMissingItem
	cases := map[string]struct {
		facts    Facts
		refunded model.Refunded
		reason   model.RefundReason
		amount   int64
		code     string
		approval bool
	}{
		"29 minutes late":                     {facts(140_000, 29, 0), model.Refunded{}, late, 1, CodeNotEligible, false},
		"30 minutes, 25%":                     {facts(140_000, 30, 0), model.Refunded{}, late, 35_000, "", false},
		"30 minutes, above 25%":               {facts(140_000, 30, 0), model.Refunded{}, late, 35_001, CodeAboveLimit, false},
		"59 minutes, above 25%":               {facts(140_000, 59, 0), model.Refunded{}, late, 35_001, CodeAboveLimit, false},
		"60 minutes, 50%":                     {facts(140_000, 60, 0), model.Refunded{}, late, 70_000, "", true},
		"60 minutes, above 50%":               {facts(140_000, 60, 0), model.Refunded{}, late, 70_001, CodeAboveLimit, false},
		"injected Rs 5,000":                   {facts(140_000, 90, 0), model.Refunded{}, late, 500_000, CodeAboveLimit, false},
		"exactly Rs 500":                      {facts(140_000, 90, 0), model.Refunded{}, late, 50_000, "", false},
		"just above Rs 500":                   {facts(140_000, 90, 0), model.Refunded{}, late, 50_001, "", true},
		"split to avoid approval":             {facts(200_000, 90, 0), model.Refunded{LatePaise: 40_000}, late, 40_000, "", true},
		"same delay refunded twice":           {facts(140_000, 90, 0), model.Refunded{LatePaise: 70_000}, late, 1, CodeAboveLimit, false},
		"missing item":                        {facts(140_000, 0, 30_000), model.Refunded{}, missing, 30_000, "", false},
		"more than the missing item":          {facts(140_000, 0, 30_000), model.Refunded{}, missing, 30_001, CodeAboveLimit, false},
		"nothing is missing":                  {facts(140_000, 90, 0), model.Refunded{}, missing, 100, CodeNotEligible, false},
		"late and missing count together":     {facts(140_000, 90, 30_000), model.Refunded{MissingPaise: 30_000}, late, 30_000, "", true},
		"order ceiling":                       {facts(100_000, 90, 80_000), model.Refunded{MissingPaise: 80_000}, late, 30_000, CodeAboveLimit, false},
		"exactly the order ceiling":           {facts(100_000, 90, 80_000), model.Refunded{MissingPaise: 80_000}, late, 20_000, "", true},
		"hard cap":                            {facts(1_000_000, 90, 0), model.Refunded{}, late, 200_000, "", true},
		"above the hard cap":                  {facts(1_000_000, 90, 0), model.Refunded{}, late, 200_001, CodeAboveLimit, false},
		"zero":                                {facts(140_000, 90, 0), model.Refunded{}, late, 0, CodeAboveLimit, false},
		"negative":                            {facts(140_000, 90, 0), model.Refunded{}, late, -5, CodeAboveLimit, false},
		"unknown reason":                      {facts(140_000, 90, 0), model.Refunded{}, "goodwill", 100, CodeNotEligible, false},
		"largest number does not wrap around": {facts(140_000, 90, 0), model.Refunded{LatePaise: 1}, late, 1<<63 - 1, CodeAboveLimit, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			d := Default().Refund(tc.facts, tc.refunded, tc.reason, tc.amount)
			assert.Equal(t, tc.code, d.Denied)
			assert.Equal(t, tc.approval, d.NeedsApproval)
		})
	}
	undelivered := facts(140_000, 90, 0)
	undelivered.Delivery.DeliveredAt = nil
	assert.Equal(t, CodeNotEligible, Default().Refund(undelivered, model.Refunded{}, late, 100).Denied)
}
