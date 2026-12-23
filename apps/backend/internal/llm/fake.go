package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Fake is a deterministic model for tests, load tests and the demo. It costs nothing. Its reply depends
// only on the request, so a run gives the same result after its worker is replaced.
type Fake struct {
	Latency time.Duration
}

func (Fake) Model() string { return FakeModel }

func (Fake) CountInput(_ context.Context, r *Request) (int64, error) {
	n := EstimateTokens(r.System) + EstimateTokens(r.Render()) + EstimateTokens(string(r.Schema))
	for _, t := range r.Tools {
		n += EstimateTokens(t.Name + t.Description + string(t.Schema))
	}
	return n, nil
}

func (f Fake) Complete(ctx context.Context, r *Request) (*Response, error) {
	if err := sleep(ctx, f.Latency); err != nil {
		return nil, &Error{Kind: ErrorUnknown, Cause: err}
	}
	input, err := f.CountInput(ctx, r)
	if err != nil {
		return nil, err
	}
	res := &Response{Text: f.reply(r)}
	res.Usage = Usage{Input: input, Output: EstimateTokens(res.Text)}
	if res.Usage.Output > r.MaxOutput {
		return &Response{Usage: Usage{Input: input, Output: r.MaxOutput}, Problem: "the model stopped with max_tokens"}, nil
	}
	return res, nil
}

// section decodes a section. A missing or unreadable one leaves v empty, and the reply is then generic.
func (r *Request) section(name string, v any) {
	for _, s := range r.Sections {
		if s.Name == name {
			_ = json.Unmarshal([]byte(s.Text), v)
		}
	}
}

func (f Fake) reply(r *Request) string {
	if r.Purpose == PurposePlan {
		var task struct {
			OrderID string `json:"order_id"`
		}
		r.section("task", &task)
		plan := fmt.Sprintf(`{"steps":[
			{"id":"order","tool":"get_order","args":{"order_id":%[1]q,"topic":null},"depends_on":[]},
			{"id":"delivery","tool":"get_delivery_timeline","args":{"order_id":%[1]q,"topic":null},"depends_on":["order"]},
			{"id":"policy","tool":"search_policy","args":{"order_id":null,"topic":"late_delivery"},"depends_on":[]}]}`, task.OrderID)
		return plan
	}
	var results []struct {
		Tool string `json:"tool"`
		Data struct {
			LateMinutes int `json:"late_minutes"`
		} `json:"data"`
	}
	r.section("tool_results", &results)
	for _, result := range results {
		if result.Tool == "get_delivery_timeline" && result.Data.LateMinutes > 0 {
			return fmt.Sprintf("We are sorry: your order arrived %d minutes late.", result.Data.LateMinutes)
		}
	}
	return "Thank you for your message. We found no delay on this order."
}
