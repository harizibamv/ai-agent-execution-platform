package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/external"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/policy"
)

// effect describes a tool that changes something outside this platform.
type effect struct {
	// describe fills in what the refund record needs.
	describe func(Caller, any, *model.ToolCall)
	// decide applies the policy, with facts that it reads itself. nil allows everything.
	decide func(context.Context, Caller, any, model.Refunded) (policy.Decision, error)
	send   func(ctx context.Context, c Caller, key string, args any) (*external.Receipt, error)
	find   func(ctx context.Context, tenantID, key string) (*external.Receipt, error)
}

type refundArgs struct {
	OrderID     string             `json:"order_id" validate:"required,max=64"`
	Reason      model.RefundReason `json:"reason" validate:"required,oneof=late_delivery missing_item"`
	AmountPaise int64              `json:"amount_paise" validate:"required,min=1"`
}

type messageArgs struct {
	Text string `json:"text" validate:"required,max=1000"`
}

func (r *Registry) issueRefund() *tool {
	t := define(llm.Tool{
		Name: model.ToolIssueRefund,
		Description: "Refund part of the order. The amount is in paise (100 paise = 1 rupee). The platform checks the amount against the " +
			"policy and may wait for a support lead.",
		Schema: json.RawMessage(`{"type":"object","properties":{"order_id":{"type":"string"},"reason":{"type":"string","enum":["late_delivery","missing_item"]},` +
			`"amount_paise":{"type":"integer"}},"required":["order_id","reason","amount_paise"],"additionalProperties":false}`),
	}, func(c Caller, a *refundArgs) *Error {
		if a.OrderID != c.OrderID {
			return &Error{CodeForbidden, "This run may only refund the order that it is about"}
		}
		return nil
	}, nil)
	t.effect = &effect{
		describe: func(_ Caller, args any, call *model.ToolCall) {
			a := args.(*refundArgs) //nolint:errcheck,forcetypeassert // parse made it
			call.OrderID, call.Reason, call.AmountPaise = a.OrderID, a.Reason, a.AmountPaise
		},
		decide: func(ctx context.Context, c Caller, args any, refunded model.Refunded) (policy.Decision, error) {
			a := args.(*refundArgs) //nolint:errcheck,forcetypeassert // parse made it
			order, err := visibleOrder(ctx, r.s.Orders, c, a.OrderID)
			if err != nil {
				return policy.Decision{}, err
			}
			delivery, err := r.s.Deliveries.Delivery(ctx, c.TenantID, a.OrderID)
			if err != nil {
				return policy.Decision{}, err
			}
			return r.rules.Refund(policy.Facts{Order: order, Delivery: delivery}, refunded, a.Reason, a.AmountPaise), nil
		},
		send: func(ctx context.Context, c Caller, key string, args any) (*external.Receipt, error) {
			a := args.(*refundArgs) //nolint:errcheck,forcetypeassert // parse made it
			return r.s.Refunds.Refund(ctx, c.TenantID, key, external.RefundRequest{OrderID: a.OrderID, Reason: string(a.Reason), AmountPaise: a.AmountPaise})
		},
		find: func(ctx context.Context, tenantID, key string) (*external.Receipt, error) {
			return r.s.Refunds.FindRefund(ctx, tenantID, key)
		},
	}
	return t
}

// sendMessage always writes to the customer of the run's order, so the model cannot choose a recipient.
func (r *Registry) sendMessage() *tool {
	t := define(llm.Tool{
		Name: "send_message", Description: "Send a short message to the customer of this order, for example after a refund.",
		Schema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"],"additionalProperties":false}`),
	}, func(Caller, *messageArgs) *Error { return nil }, nil)
	t.effect = &effect{
		describe: func(Caller, any, *model.ToolCall) {},
		decide: func(ctx context.Context, c Caller, _ any, _ model.Refunded) (policy.Decision, error) {
			_, err := visibleOrder(ctx, r.s.Orders, c, c.OrderID)
			return policy.Decision{}, err
		},
		send: func(ctx context.Context, c Caller, key string, args any) (*external.Receipt, error) {
			order, err := visibleOrder(ctx, r.s.Orders, c, c.OrderID)
			if err != nil {
				return nil, fmt.Errorf("%w: find recipient: %w", external.ErrUnavailable, err)
			}
			a := args.(*messageArgs) //nolint:errcheck,forcetypeassert // parse made it
			return r.s.Messages.Send(ctx, c.TenantID, key, external.Message{CustomerID: order.CustomerID, OrderID: order.ID, Text: a.Text})
		},
		find: func(ctx context.Context, tenantID, key string) (*external.Receipt, error) {
			return r.s.Messages.FindMessage(ctx, tenantID, key)
		},
	}
	return t
}

// Describe returns the record of a call that has a side effect.
func (c AuthorizedCall) Describe(id uuid.UUID) model.ToolCall {
	call := model.ToolCall{ID: id, Tool: c.Name(), Args: c.raw, ArgsHash: model.HashArgs(c.Name(), c.raw)}
	c.tool.effect.describe(c.caller, c.args, &call)
	return call
}

// Decide applies the policy. An error means that the facts could not be read; nothing is decided then.
func (r *Registry) Decide(ctx context.Context, c AuthorizedCall, refunded model.Refunded) (policy.Decision, *Error) {
	if c.tool == nil || c.tool.effect == nil {
		return policy.Decision{}, &Error{CodeInternal, "The call was not authorized"}
	}
	var d policy.Decision
	err := r.retry(ctx, func() (err error) {
		d, err = c.tool.effect.decide(ctx, c.caller, c.args, refunded)
		return err
	})
	if err != nil {
		return policy.Decision{}, normalise(err)
	}
	return d, nil
}

// Settle carries out a recorded call, or finds out that it was carried out before. It asks the provider
// first, every time, and always uses the same key. It accepts only a call that the database holds as
// dispatched with the same arguments, which means that policy and approval were checked.
// The state is UNKNOWN when the provider gives no clear answer.
func (r *Registry) Settle(ctx context.Context, c AuthorizedCall, recorded *model.ToolCall) (model.ToolCall, error) {
	if c.tool == nil || c.tool.effect == nil || recorded == nil || !recorded.State.Open() ||
		string(recorded.ArgsHash) != string(model.HashArgs(c.Name(), c.raw)) {
		return model.ToolCall{}, errors.New("the call was not dispatched")
	}
	ctx, span := tracer.Start(ctx, "tool "+c.Name())
	defer span.End()
	result, key := *recorded, recorded.ID.String()
	var receipt *external.Receipt
	err := r.retry(ctx, func() (err error) {
		receipt, err = c.tool.effect.find(ctx, c.caller.TenantID, key)
		if errors.Is(err, external.ErrNotFound) {
			receipt, err = c.tool.effect.send(ctx, c.caller, key, c.args)
		}
		return err
	})
	switch {
	case err == nil && receipt.ID != "":
		result.State, result.ProviderRef = model.CallSucceeded, receipt.ID
	case errors.Is(err, external.ErrRejected):
		result.State, result.ErrorCode = model.CallFailed, CodeRejected
	default:
		result.State = model.CallUnknown
	}
	span.SetAttributes(attribute.String("tool_call_id", key), attribute.String("result", string(result.State)))
	return result, nil
}

// Find asks the provider whether a call was carried out. It returns an empty reference when it was not.
func (r *Registry) Find(ctx context.Context, tool, tenantID string, id uuid.UUID) (string, error) {
	t := r.tools[tool]
	if t == nil || t.effect == nil {
		return "", fmt.Errorf("tool %q has no side effect", tool)
	}
	receipt, err := t.effect.find(ctx, tenantID, id.String())
	if errors.Is(err, external.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return receipt.ID, nil
}
