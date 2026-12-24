// Package tools decides whether a proposed action may run, and runs it. A proposal comes from a model, so
// nothing in it is trusted.
package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/external"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/llm"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/policy"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/validation"
)

// Caller is who the run works for. It comes from the stored run, never from the model.
type Caller struct {
	TenantID string
	UserID   string
	Role     auth.Role
	OrderID  string // the only order this run may touch
}

type Proposal struct {
	Tool string          `json:"tool"`
	Args json.RawMessage `json:"args"`
}

const (
	CodeUnknownTool = "UNKNOWN_TOOL"
	CodeInvalidArgs = "INVALID_ARGUMENTS"
	CodeForbidden   = "FORBIDDEN"
	CodeNotFound    = "NOT_FOUND"
	CodeUnavailable = "UNAVAILABLE"
	CodeInternal    = "INTERNAL"
	CodeRejected    = "REJECTED_BY_PROVIDER"
)

// Error is a structured answer for the model. Message must not contain internal details.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// AuthorizedCall can only be made by Authorize, because its fields are private. Execute accepts nothing
// else, so skipping the checks does not compile.
type AuthorizedCall struct {
	tool   *tool
	caller Caller
	args   any
	raw    json.RawMessage
}

func (c AuthorizedCall) Name() string { return c.tool.Name }

// ReadOnly means that the call changes nothing outside this platform.
func (c AuthorizedCall) ReadOnly() bool { return c.tool.effect == nil }

// Args returns the arguments in canonical form.
func (c AuthorizedCall) Args() json.RawMessage { return c.raw }

type tool struct {
	llm.Tool
	roles []auth.Role
	parse func(json.RawMessage) (any, error)
	// allow checks the arguments against the caller. nil means that the role is enough.
	allow func(Caller, any) *Error
	run   func(context.Context, Caller, any) (any, error)
	// effect is set for tools with side effects, instead of run.
	effect *effect
}

const (
	maxAttempts    = 3
	firstBackoff   = 100 * time.Millisecond
	maxResultBytes = 3_000
)

type Registry struct {
	tools map[string]*tool
	wait  func(context.Context, time.Duration) error
	rules policy.RefundRules
	s     Services
	reads *prometheus.CounterVec // may be nil
}

var tracer = otel.Tracer(config.ServiceName)

// Count makes the registry count read-only calls. The runner counts the others, when they are stored.
func (r *Registry) Count(calls *prometheus.CounterVec) *Registry {
	r.reads = calls
	return r
}

type Services struct {
	Orders     external.OrderService
	Deliveries external.DeliveryService
	Policies   external.PolicyService
	Refunds    external.RefundService
	Messages   external.MessageService
}

// HTTPServices uses one client for every service.
func HTTPServices(c *external.Client) Services {
	return Services{Orders: c, Deliveries: c, Policies: c, Refunds: c, Messages: c}
}

type orderArgs struct {
	OrderID string `json:"order_id" validate:"required,max=64"`
}

type policyArgs struct {
	Topic string `json:"topic" validate:"required,oneof=late_delivery missing_item refund_limits"`
}

const orderSchema = `{"type":"object","properties":{"order_id":{"type":"string"}},"required":["order_id"],"additionalProperties":false}`

// define keeps the argument type in one place: parse produces it and the other functions receive it.
func define[A any](t llm.Tool, allow func(Caller, *A) *Error, run func(context.Context, Caller, *A) (any, error)) *tool {
	def := &tool{
		Tool: t, roles: []auth.Role{auth.RoleCustomer, auth.RoleSupportAgent},
		parse: func(raw json.RawMessage) (any, error) {
			args := new(A)
			d := json.NewDecoder(bytes.NewReader(raw))
			d.DisallowUnknownFields()
			if err := d.Decode(args); err != nil {
				return nil, err
			}
			if _, err := d.Token(); !errors.Is(err, io.EOF) {
				return nil, errors.New("unexpected data after the arguments")
			}
			return args, validation.Struct(args)
		},
		run: func(ctx context.Context, c Caller, args any) (any, error) { return run(ctx, c, args.(*A)) }, //nolint:errcheck,forcetypeassert // parse made it
	}
	if allow != nil {
		def.allow = func(c Caller, args any) *Error { return allow(c, args.(*A)) } //nolint:errcheck,forcetypeassert // parse made it
	}
	return def
}

func NewRegistry(s Services, rules policy.RefundRules) *Registry {
	r := &Registry{tools: make(map[string]*tool), wait: sleep, rules: rules, s: s}
	ownOrder := func(c Caller, a *orderArgs) *Error {
		if a.OrderID != c.OrderID {
			return &Error{CodeForbidden, "This run may only read the order that it is about"}
		}
		return nil
	}
	for _, t := range []*tool{
		define(llm.Tool{
			Name: "get_order", Schema: json.RawMessage(orderSchema),
			Description: "Read the order: items, prices in paise, amount paid and whether the restaurant confirmed a missing item.",
		}, ownOrder, func(ctx context.Context, c Caller, a *orderArgs) (any, error) {
			return readOrder(ctx, s.Orders, c, a.OrderID)
		}),
		define(llm.Tool{
			Name: "get_delivery_timeline", Schema: json.RawMessage(orderSchema),
			Description: "Read when the order was promised and delivered, and how many minutes late it was.",
		}, ownOrder, func(ctx context.Context, c Caller, a *orderArgs) (any, error) {
			// The delivery service does not know who owns an order, so the order service is asked first.
			if _, err := readOrder(ctx, s.Orders, c, a.OrderID); err != nil {
				return nil, err
			}
			d, err := s.Deliveries.Delivery(ctx, c.TenantID, a.OrderID)
			if err != nil {
				return nil, err
			}
			return map[string]any{"promised_at": d.PromisedAt, "delivered_at": d.DeliveredAt, "late_minutes": d.LateMinutes(), "events": d.Events}, nil
		}),
		define(llm.Tool{
			Name:        "search_policy",
			Description: "Read the support policy on one topic.",
			Schema: json.RawMessage(`{"type":"object","properties":{"topic":{"type":"string","enum":["late_delivery","missing_item","refund_limits"]}},` +
				`"required":["topic"],"additionalProperties":false}`),
		}, nil, func(ctx context.Context, c Caller, a *policyArgs) (any, error) {
			return s.Policies.Policy(ctx, c.TenantID, a.Topic)
		}),
		r.issueRefund(),
		r.sendMessage(),
	} {
		r.tools[t.Name] = t
	}
	return r
}

// visibleOrder hides orders of other customers.
func visibleOrder(ctx context.Context, orders external.OrderService, c Caller, id string) (*external.Order, error) {
	o, err := orders.Order(ctx, c.TenantID, id)
	if err != nil {
		return nil, err
	}
	if c.Role == auth.RoleCustomer && o.CustomerID != c.UserID {
		return nil, external.ErrNotFound
	}
	return o, nil
}

// readOrder leaves out who the customer is.
func readOrder(ctx context.Context, orders external.OrderService, c Caller, id string) (any, error) {
	o, err := visibleOrder(ctx, orders, c, id)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"id": o.ID, "restaurant": o.Restaurant, "status": o.Status, "items": o.Items,
		"paid_paise": o.PaidPaise, "placed_at": o.PlacedAt, "customer_note": o.Note,
	}, nil
}

// For returns the tools that a role may use, in a stable order.
func (r *Registry) For(role auth.Role) []llm.Tool {
	var list []llm.Tool
	for _, t := range r.tools {
		if slices.Contains(t.roles, role) {
			list = append(list, t.Tool)
		}
	}
	slices.SortFunc(list, func(a, b llm.Tool) int { return strings.Compare(a.Name, b.Name) })
	return list
}

// Authorize checks the schema first, then the caller's rights.
func (r *Registry) Authorize(c Caller, p Proposal) (AuthorizedCall, *Error) {
	t, ok := r.tools[p.Tool]
	if !ok {
		return AuthorizedCall{}, &Error{CodeUnknownTool, "There is no such tool"}
	}
	args, err := t.parse(p.Args)
	if err != nil {
		return AuthorizedCall{}, &Error{CodeInvalidArgs, "The arguments do not match the tool's schema"}
	}
	if !slices.Contains(t.roles, c.Role) {
		return AuthorizedCall{}, &Error{CodeForbidden, "The user may not use this tool"}
	}
	if t.allow != nil {
		if denied := t.allow(c, args); denied != nil {
			return AuthorizedCall{}, denied
		}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return AuthorizedCall{}, &Error{CodeInvalidArgs, "The arguments cannot be stored"}
	}
	return AuthorizedCall{tool: t, caller: c, args: args, raw: raw}, nil
}

// Read runs a read-only call and retries it while the service is unavailable.
func (r *Registry) Read(ctx context.Context, c AuthorizedCall) (data json.RawMessage, problem *Error) {
	if c.tool == nil || c.tool.effect != nil {
		return nil, &Error{CodeInternal, "The call was not authorized"}
	}
	ctx, span := tracer.Start(ctx, "tool "+c.Name())
	defer span.End()
	defer func() {
		result := "succeeded"
		if problem != nil {
			result = "failed"
			span.SetStatus(codes.Error, problem.Code)
		}
		if r.reads != nil {
			r.reads.WithLabelValues(c.Name(), result).Inc()
		}
	}()
	var v any
	err := r.retry(ctx, func() (err error) {
		v, err = c.tool.run(ctx, c.caller, c.args)
		return err
	})
	if err != nil {
		return nil, normalise(err)
	}
	return encode(v)
}

// retry repeats fn while a service is unavailable. fn must be safe to repeat.
func (r *Registry) retry(ctx context.Context, fn func() error) error {
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil || !errors.Is(err, external.ErrUnavailable) || attempt == maxAttempts {
			return err
		}
		backoff := firstBackoff << (attempt - 1)
		if r.wait(ctx, backoff/2+rand.N(backoff)) != nil { //nolint:gosec // jitter needs no cryptographic randomness
			return err
		}
	}
}

func encode(v any) (json.RawMessage, *Error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, &Error{CodeInternal, "The result cannot be read"}
	}
	if len(data) > maxResultBytes {
		data, err = json.Marshal(map[string]string{"truncated": string(bytes.ToValidUTF8(data[:maxResultBytes*3/4], nil))})
		if err != nil {
			return nil, &Error{CodeInternal, "The result cannot be read"}
		}
	}
	return data, nil
}

func normalise(err error) *Error {
	switch {
	case errors.Is(err, external.ErrNotFound):
		return &Error{CodeNotFound, "Nothing was found"}
	case errors.Is(err, external.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return &Error{CodeUnavailable, "The service did not answer"}
	}
	return &Error{CodeInternal, fmt.Sprintf("The tool failed (%T)", err)}
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
