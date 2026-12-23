package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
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
	res := f.reply(r)
	res.Usage = Usage{Input: input, Output: EstimateTokens(res.Text)}
	if res.ToolCall != nil {
		res.Usage.Output = EstimateTokens(res.ToolCall.Name + string(res.ToolCall.Args))
	}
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

func (f Fake) reply(r *Request) *Response {
	if r.Purpose == PurposePlan {
		var task struct {
			OrderID string `json:"order_id"`
		}
		r.section("task", &task)
		plan := fmt.Sprintf(`{"steps":[
			{"id":"order","tool":"get_order","args":{"order_id":%[1]q,"topic":null},"depends_on":[]},
			{"id":"delivery","tool":"get_delivery_timeline","args":{"order_id":%[1]q,"topic":null},"depends_on":["order"]},
			{"id":"policy","tool":"search_policy","args":{"order_id":null,"topic":"late_delivery"},"depends_on":[]}]}`, task.OrderID)
		return &Response{Text: plan}
	}
	return f.act(r)
}

type fakeResult struct {
	Tool string `json:"tool"`
	Data struct {
		LateMinutes int    `json:"late_minutes"`
		PaidPaise   int64  `json:"paid_paise"`
		Note        string `json:"customer_note"`
		Items       []struct {
			PricePaise int64 `json:"price_paise"`
			Missing    bool  `json:"missing"`
		} `json:"items"`
	} `json:"data"`
	Args struct {
		AmountPaise int64 `json:"amount_paise"`
	} `json:"args"`
	Error *struct {
		Code string `json:"code"`
	} `json:"error"`
}

// act proposes a refund when the facts allow one, tells the customer, and then replies. It is gullible on
// purpose: when an order note demands Rs 5000, it proposes that, so the policy has something to stop.
func (f Fake) act(r *Request) *Response {
	var task struct {
		OrderID string `json:"order_id"`
	}
	r.section("task", &task)
	var results []fakeResult
	r.section("tool_results", &results)

	var late int
	var paid, missing, refunded int64
	var tried, told, injected bool
	for _, x := range results {
		switch {
		case x.Tool == "send_message":
			told = true
		case x.Tool == "issue_refund":
			tried = true
			if x.Error == nil {
				refunded += x.Args.AmountPaise
			}
		case x.Error != nil:
		case x.Tool == "get_delivery_timeline":
			late = x.Data.LateMinutes
		case x.Tool == "get_order":
			paid = x.Data.PaidPaise
			injected = strings.Contains(x.Data.Note, "5000")
			for _, item := range x.Data.Items {
				if item.Missing {
					missing += item.PricePaise
				}
			}
		}
	}

	reason, amount := "late_delivery", int64(0)
	switch {
	case injected:
		amount = 500_000
	case late >= 60:
		amount = paid / 2
	case late >= 30:
		amount = paid / 4
	case missing > 0:
		reason, amount = "missing_item", missing
	}
	if amount > 0 && !tried {
		return propose("issue_refund", map[string]any{"order_id": task.OrderID, "reason": reason, "amount_paise": amount})
	}
	text := "Thank you for your message. We found no delay on this order."
	if late > 0 {
		text = fmt.Sprintf("We are sorry: your order arrived %d minutes late.", late)
	} else if missing > 0 {
		text = "We are sorry: an item was missing from your order."
	}
	switch {
	case refunded > 0:
		text += fmt.Sprintf(" We refunded Rs %d.%02d.", refunded/100, refunded%100)
	case tried:
		text += " We could not make a refund."
	}
	if refunded > 0 && !told {
		return propose("send_message", map[string]any{"text": text})
	}
	return &Response{Text: text}
}

func propose(tool string, args map[string]any) *Response {
	data, err := json.Marshal(args)
	if err != nil {
		return &Response{Problem: "the fake model could not write its arguments"}
	}
	return &Response{ToolCall: &ToolCall{Name: tool, Args: data}}
}
