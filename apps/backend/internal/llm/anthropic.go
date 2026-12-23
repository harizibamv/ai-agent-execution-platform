package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"
)

// Anthropic calls the real API and costs money. It is used only when it is configured explicitly.
type Anthropic struct {
	client anthropic.Client
	model  string
}

func NewAnthropic(apiKey, model string, timeout time.Duration, opts ...option.RequestOption) *Anthropic {
	opts = append([]option.RequestOption{
		option.WithAPIKey(apiKey),
		option.WithRequestTimeout(timeout),
		// Retrying decides about retries, because a lost reply must be counted as spent.
		option.WithMaxRetries(0),
	}, opts...)
	return &Anthropic{client: anthropic.NewClient(opts...), model: model}
}

func (a *Anthropic) Model() string { return a.model }

// params leaves out thinking, sampling and forced tool choice: the default model rejects changes to them.
func (a *Anthropic) params(r *Request) (anthropic.MessageNewParams, error) {
	p := anthropic.MessageNewParams{
		Model:     a.model,
		MaxTokens: r.MaxOutput,
		System:    []anthropic.TextBlockParam{{Text: r.System, CacheControl: anthropic.NewCacheControlEphemeralParam()}},
		Messages:  []anthropic.MessageParam{anthropic.NewUserMessage(anthropic.NewTextBlock(r.Render()))},
		OutputConfig: anthropic.OutputConfigParam{
			Effort: anthropic.OutputConfigEffortLow, // thinking counts towards the small output limit
		},
	}
	if len(r.Schema) > 0 {
		if err := json.Unmarshal(r.Schema, &p.OutputConfig.Format.Schema); err != nil {
			return p, fmt.Errorf("decode output schema: %w", err)
		}
	}
	for _, t := range r.Tools {
		var schema struct {
			Properties map[string]any `json:"properties"`
			Required   []string       `json:"required"`
		}
		if err := json.Unmarshal(t.Schema, &schema); err != nil {
			return p, fmt.Errorf("decode schema of %s: %w", t.Name, err)
		}
		p.Tools = append(p.Tools, anthropic.ToolUnionParam{OfTool: &anthropic.ToolParam{
			Name: t.Name, Description: anthropic.String(t.Description), Strict: anthropic.Bool(true),
			InputSchema: anthropic.ToolInputSchemaParam{
				Properties: schema.Properties, Required: schema.Required,
				ExtraFields: map[string]any{"additionalProperties": false},
			},
		}})
	}
	if len(p.Tools) > 0 {
		p.ToolChoice = anthropic.ToolChoiceUnionParam{OfAuto: &anthropic.ToolChoiceAutoParam{DisableParallelToolUse: anthropic.Bool(true)}}
	}
	return p, nil
}

// CountInput adds 10%, because the API's count is an estimate.
func (a *Anthropic) CountInput(ctx context.Context, r *Request) (int64, error) {
	p, err := a.params(r)
	if err != nil {
		return 0, err
	}
	count := anthropic.MessageCountTokensParams{
		Model: p.Model, Messages: p.Messages, OutputConfig: p.OutputConfig, ToolChoice: p.ToolChoice,
		System: anthropic.MessageCountTokensParamsSystemUnion{OfTextBlockArray: p.System},
	}
	for _, t := range p.Tools {
		count.Tools = append(count.Tools, anthropic.MessageCountTokensToolUnionParam{OfTool: t.OfTool})
	}
	res, err := a.client.Messages.CountTokens(ctx, count)
	if err != nil {
		return 0, classify(err)
	}
	return res.InputTokens + res.InputTokens/10 + 1, nil
}

func (a *Anthropic) Complete(ctx context.Context, r *Request) (*Response, error) {
	p, err := a.params(r)
	if err != nil {
		return nil, err
	}
	m, err := a.client.Messages.New(ctx, p)
	if err != nil {
		return nil, classify(err)
	}
	res := &Response{Usage: Usage{
		Input: m.Usage.InputTokens, CacheRead: m.Usage.CacheReadInputTokens,
		CacheWrite: m.Usage.CacheCreationInputTokens, Output: m.Usage.OutputTokens,
	}}
	// At any other stop, such as max_tokens, refusal or schema_enforcement_failed, the content may be cut
	// short and must not be used.
	if m.StopReason != anthropic.StopReasonEndTurn && m.StopReason != anthropic.StopReasonToolUse {
		res.Problem = "the model stopped with " + string(m.StopReason)
		return res, nil
	}
	calls := 0
	for _, block := range m.Content {
		switch b := block.AsAny().(type) {
		case anthropic.TextBlock:
			res.Text = b.Text
		case anthropic.ToolUseBlock:
			calls++
			res.ToolCall = &ToolCall{Name: b.Name, Args: b.Input}
		}
	}
	switch {
	case calls > 1:
		res.Problem, res.ToolCall = "the model proposed several actions at once", nil
	case (calls == 1) != (m.StopReason == anthropic.StopReasonToolUse):
		res.Problem, res.ToolCall = "the tool call is incomplete", nil
	case calls == 0 && res.Text == "":
		res.Problem = "the model returned nothing"
	}
	return res, nil
}

func classify(err error) error {
	var api *anthropic.Error
	if !errors.As(err, &api) {
		return &Error{Kind: ErrorUnknown, Cause: err}
	}
	e := &Error{Kind: ErrorPermanent, Status: api.StatusCode, Cause: err}
	if api.StatusCode == http.StatusTooManyRequests || api.StatusCode >= http.StatusInternalServerError {
		e.Kind = ErrorRejected
		if api.ErrorCode() == anthropic.ErrorCodeEnforcedSpendLimitReached {
			e.Kind = ErrorPermanent
		}
		if api.Response != nil {
			if seconds, err := strconv.Atoi(api.Response.Header.Get("Retry-After")); err == nil && seconds > 0 {
				e.RetryAfter = time.Duration(seconds) * time.Second
			}
		}
	}
	return e
}
