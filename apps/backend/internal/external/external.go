// Package external describes the food-delivery services that this platform calls. They do not exist yet,
// so internal/fakes stands in for them behind the same HTTP contract.
package external

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type Item struct {
	Name       string `json:"name"`
	Quantity   int    `json:"quantity"`
	PricePaise int64  `json:"price_paise"` // for the whole quantity
	Missing    bool   `json:"missing"`     // confirmed by the restaurant
}

type Order struct {
	ID         string    `json:"id"`
	CustomerID string    `json:"customer_id"`
	Restaurant string    `json:"restaurant"`
	Status     string    `json:"status"`
	Items      []Item    `json:"items"`
	PaidPaise  int64     `json:"paid_paise"`
	PlacedAt   time.Time `json:"placed_at"`
	Note       string    `json:"note"` // untrusted: written by the customer
}

type DeliveryEvent struct {
	At   time.Time `json:"at"`
	Name string    `json:"name"`
}

type Delivery struct {
	OrderID     string          `json:"order_id"`
	PromisedAt  time.Time       `json:"promised_at"`
	DeliveredAt *time.Time      `json:"delivered_at"`
	Events      []DeliveryEvent `json:"events"`
}

// LateMinutes is 0 for an order that is on time or not delivered yet.
func (d *Delivery) LateMinutes() int {
	if d.DeliveredAt == nil {
		return 0
	}
	return max(0, int(d.DeliveredAt.Sub(d.PromisedAt)/time.Minute))
}

type Policy struct {
	Topic string `json:"topic"`
	Title string `json:"title"`
	Text  string `json:"text"`
}

// Receipt proves that a service carried out a request.
type Receipt struct {
	ID string `json:"id"`
}

type RefundRequest struct {
	OrderID     string `json:"order_id"`
	Reason      string `json:"reason"`
	AmountPaise int64  `json:"amount_paise"`
}

type Message struct {
	CustomerID string `json:"customer_id"`
	OrderID    string `json:"order_id"`
	Text       string `json:"text"`
}

// RefundService and MessageService act at most once per key, however often a request is sent. Find returns
// ErrNotFound when no request with this key has been carried out.
type RefundService interface {
	Refund(ctx context.Context, tenantID, key string, r RefundRequest) (*Receipt, error)
	FindRefund(ctx context.Context, tenantID, key string) (*Receipt, error)
}

type MessageService interface {
	Send(ctx context.Context, tenantID, key string, m Message) (*Receipt, error)
	FindMessage(ctx context.Context, tenantID, key string) (*Receipt, error)
}

type OrderService interface {
	Order(ctx context.Context, tenantID, orderID string) (*Order, error)
}

type DeliveryService interface {
	Delivery(ctx context.Context, tenantID, orderID string) (*Delivery, error)
}

type PolicyService interface {
	Policy(ctx context.Context, tenantID, topic string) (*Policy, error)
}

var (
	ErrNotFound = errors.New("not found")
	// ErrUnavailable means that the service failed or did not answer. For a write, the outcome is unknown.
	ErrUnavailable = errors.New("service unavailable")
	// ErrRejected means that the service refused the request and did nothing.
	ErrRejected = errors.New("request rejected")
)

const (
	HeaderTenant    = "X-Tenant-ID"
	HeaderKey       = "Idempotency-Key"
	maxResponseSize = 256 << 10
)

// Client calls all services over HTTP.
type Client struct {
	baseURL string
	http    *http.Client
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone() //nolint:errcheck,forcetypeassert // documented type
	transport.MaxIdleConnsPerHost = 100
	return &Client{baseURL: strings.TrimSuffix(baseURL, "/"), http: &http.Client{Timeout: timeout, Transport: transport}}
}

func (c *Client) Order(ctx context.Context, tenantID, orderID string) (*Order, error) {
	return get[Order](ctx, c, tenantID, "/orders/"+url.PathEscape(orderID))
}

func (c *Client) Delivery(ctx context.Context, tenantID, orderID string) (*Delivery, error) {
	return get[Delivery](ctx, c, tenantID, "/orders/"+url.PathEscape(orderID)+"/delivery")
}

func (c *Client) Policy(ctx context.Context, tenantID, topic string) (*Policy, error) {
	return get[Policy](ctx, c, tenantID, "/policies/"+url.PathEscape(topic))
}

func (c *Client) Refund(ctx context.Context, tenantID, key string, r RefundRequest) (*Receipt, error) {
	return c.post(ctx, tenantID, "/refunds", key, r)
}

func (c *Client) FindRefund(ctx context.Context, tenantID, key string) (*Receipt, error) {
	return get[Receipt](ctx, c, tenantID, "/refunds/"+url.PathEscape(key))
}

func (c *Client) Send(ctx context.Context, tenantID, key string, m Message) (*Receipt, error) {
	return c.post(ctx, tenantID, "/messages", key, m)
}

func (c *Client) FindMessage(ctx context.Context, tenantID, key string) (*Receipt, error) {
	return get[Receipt](ctx, c, tenantID, "/messages/"+url.PathEscape(key))
}

func (c *Client) post(ctx context.Context, tenantID, path, key string, body any) (*Receipt, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderKey, key)
	r, err := do[Receipt](c, req, tenantID)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: status 404", ErrUnavailable) // a wrong address is not an answer
	}
	return r, err
}

func get[T any](ctx context.Context, c *Client, tenantID, path string) (*T, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	return do[T](c, req, tenantID)
}

func do[T any](c *Client, req *http.Request, tenantID string) (*T, error) {
	req.Header.Set(HeaderTenant, tenantID)
	otel.GetTextMapPropagator().Inject(req.Context(), propagation.HeaderCarrier(req.Header))
	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	defer func() { _ = res.Body.Close() }()
	switch {
	case res.StatusCode == http.StatusNotFound:
		return nil, ErrNotFound
	case res.StatusCode == http.StatusUnprocessableEntity:
		return nil, ErrRejected
	case res.StatusCode >= http.StatusInternalServerError || res.StatusCode == http.StatusTooManyRequests:
		return nil, fmt.Errorf("%w: status %d", ErrUnavailable, res.StatusCode)
	case res.StatusCode >= http.StatusMultipleChoices:
		return nil, fmt.Errorf("unexpected status %d", res.StatusCode)
	}
	var v T
	if err = json.NewDecoder(io.LimitReader(res.Body, maxResponseSize)).Decode(&v); err != nil {
		return nil, fmt.Errorf("%w: unreadable reply: %w", ErrUnavailable, err)
	}
	return &v, nil
}
