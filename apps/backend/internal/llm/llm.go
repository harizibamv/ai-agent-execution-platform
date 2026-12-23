// Package llm is the only way to reach a model. Everything a model returns is untrusted input.
package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"
)

type Purpose string

const (
	PurposePlan Purpose = "plan"
	PurposeAct  Purpose = "act"
)

// Tool describes a tool to the model. Go code checks every call again.
type Tool struct {
	Name        string
	Description string
	Schema      json.RawMessage // a closed JSON object schema
}

// Section is one part of the prompt. Untrusted text is marked as data for the model.
type Section struct {
	Name      string
	Text      string
	Untrusted bool
}

type Request struct {
	Purpose   Purpose
	System    string
	Tools     []Tool
	Sections  []Section
	Schema    json.RawMessage // if set, the reply is JSON of this shape instead of text or a tool call
	MaxOutput int64
}

// Render builds the user message. Angle brackets in untrusted text are escaped, so it cannot close its
// own section and pretend to be another one.
func (r *Request) Render() string {
	var b strings.Builder
	for _, s := range r.Sections {
		text, note := s.Text, ""
		if s.Untrusted {
			text, note = strings.NewReplacer("<", "&lt;", ">", "&gt;").Replace(text), ` trust="none"`
		}
		fmt.Fprintf(&b, "<%s%s>\n%s\n</%s>\n", s.Name, note, text, s.Name)
	}
	return b.String()
}

type ToolCall struct {
	Name string
	Args json.RawMessage
}

type Usage struct {
	Input      int64 // not read from or written to the cache
	CacheRead  int64
	CacheWrite int64
	Output     int64
}

func (u Usage) Total() int64 { return u.Input + u.CacheRead + u.CacheWrite + u.Output }

// Response is one billed reply. If Problem is set, the reply is unusable, but its usage still counts.
type Response struct {
	Text     string
	ToolCall *ToolCall
	Usage    Usage
	Problem  string
}

type Provider interface {
	Model() string
	// CountInput returns the input tokens that the request will use.
	CountInput(ctx context.Context, r *Request) (int64, error)
	Complete(ctx context.Context, r *Request) (*Response, error)
}

type ErrorKind string

const (
	// ErrorRejected means that the provider refused to start, so nothing was billed and a retry is safe.
	ErrorRejected ErrorKind = "rejected"
	// ErrorUnknown means that the reply was lost. The call may have been billed.
	ErrorUnknown ErrorKind = "unknown"
	// ErrorPermanent means that the same request will fail again.
	ErrorPermanent ErrorKind = "permanent"
)

// Error never contains prompt or reply text.
type Error struct {
	Kind       ErrorKind
	Status     int
	RetryAfter time.Duration
	Cause      error
}

func (e *Error) Error() string { return fmt.Sprintf("model call %s (status %d)", e.Kind, e.Status) }
func (e *Error) Unwrap() error { return e.Cause }

// EstimateTokens is deliberately high: English text has about four bytes per token.
func EstimateTokens(s string) int64 { return int64(len(s)+2) / 3 }

const (
	maxAttempts   = 3
	firstBackoff  = 500 * time.Millisecond
	maxRetryAfter = 20 * time.Second
)

// Retrying repeats calls that were rejected before any billing. Other errors go to the caller, which must
// count a lost reply as spent.
type Retrying struct {
	Provider
	Wait func(ctx context.Context, d time.Duration) error // nil means a real timer
}

func (p Retrying) Complete(ctx context.Context, r *Request) (*Response, error) {
	return retry(ctx, p.Wait, func() (*Response, error) { return p.Provider.Complete(ctx, r) })
}

func (p Retrying) CountInput(ctx context.Context, r *Request) (int64, error) {
	return retry(ctx, p.Wait, func() (int64, error) { return p.Provider.CountInput(ctx, r) })
}

func retry[T any](ctx context.Context, wait func(context.Context, time.Duration) error, call func() (T, error)) (T, error) {
	if wait == nil {
		wait = sleep
	}
	for attempt := 1; ; attempt++ {
		result, err := call()
		e, ok := err.(*Error) //nolint:errorlint // providers return this type directly
		if !ok || e.Kind != ErrorRejected || attempt == maxAttempts || e.RetryAfter > maxRetryAfter {
			return result, err
		}
		backoff := firstBackoff << (attempt - 1)
		backoff = backoff/2 + rand.N(backoff/2+1) //nolint:gosec // jitter needs no cryptographic randomness
		if waitErr := wait(ctx, max(backoff, e.RetryAfter)); waitErr != nil {
			return result, err
		}
	}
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
