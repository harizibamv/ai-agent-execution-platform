package llm

import "fmt"

// Price is in nano-USD per token, which equals USD per million tokens times 1,000.
type Price struct {
	Input, CacheRead, CacheWrite, Output int64
}

// Checked against the Anthropic price list on 2026-12-29. A cache write costs 1.25 times the input price.
var prices = map[string]Price{
	"claude-opus-5-6": {Input: 4_000, CacheRead: 200, CacheWrite: 5_000, Output: 20_000},
	FakeModel:         {Input: 4_000, CacheRead: 200, CacheWrite: 5_000, Output: 20_000}, // so that cost limits can be tested
}

// FakeModel is the name that the fake provider reports.
const FakeModel = "fake"

// PriceOf fails for an unknown model, because its cost limit could not be enforced.
func PriceOf(model string) (Price, error) {
	p, ok := prices[model]
	if !ok {
		return Price{}, fmt.Errorf("no price is known for model %q", model)
	}
	return p, nil
}

func (p Price) Cost(u Usage) int64 {
	return u.Input*p.Input + u.CacheRead*p.CacheRead + u.CacheWrite*p.CacheWrite + u.Output*p.Output
}

// WorstCase is the highest cost of a call with this many tokens.
func (p Price) WorstCase(input, output int64) int64 {
	return input*max(p.Input, p.CacheWrite) + output*p.Output
}
