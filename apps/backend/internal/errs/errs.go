// Package errs defines the errors returned to API clients.
package errs

import (
	"net/http"
	"strings"
)

const (
	CodeIdempotencyConflict = "IDEMPOTENCY_CONFLICT"
	CodeRateLimited         = "RATE_LIMITED"
	CodeQuotaExceeded       = "QUOTA_EXCEEDED"
	CodeInvalidState        = "INVALID_STATE"
	CodeSelfApproval        = "SELF_APPROVAL_FORBIDDEN"
	CodeApprovalExpired     = "APPROVAL_EXPIRED"
	CodeApprovalDecided     = "APPROVAL_ALREADY_DECIDED"
	CodeApprovalMismatch    = "APPROVAL_ARGS_MISMATCH"
)

type FieldError struct {
	Field string `json:"field"`
	Error string `json:"error"`
}

type HTTPError struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Status  int          `json:"status"`
	Errors  []FieldError `json:"errors,omitempty"`
}

func (e *HTTPError) Error() string { return e.Code + ": " + e.Message }

// New builds an error whose code is derived from the status, such as NOT_FOUND.
func New(status int, message string) *HTTPError {
	return &HTTPError{Code: CodeFor(status), Message: message, Status: status}
}

func WithCode(status int, code, message string) *HTTPError {
	return &HTTPError{Code: code, Message: message, Status: status}
}

func CodeFor(status int) string {
	return strings.ToUpper(strings.ReplaceAll(http.StatusText(status), " ", "_"))
}

func BadRequest(message string, fields ...FieldError) *HTTPError {
	e := New(http.StatusBadRequest, message)
	e.Errors = fields
	return e
}

func Unauthorized() *HTTPError { return New(http.StatusUnauthorized, "Authentication is required") }

func Forbidden() *HTTPError {
	return New(http.StatusForbidden, "You are not allowed to do this")
}

// NotFound is also returned for another tenant's resource, so its existence is not revealed.
func NotFound() *HTTPError { return New(http.StatusNotFound, "Resource not found") }

func Internal() *HTTPError {
	return New(http.StatusInternalServerError, http.StatusText(http.StatusInternalServerError))
}

func Unavailable() *HTTPError {
	return New(http.StatusServiceUnavailable, "The service is temporarily unavailable")
}
