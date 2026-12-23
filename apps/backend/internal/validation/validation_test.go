package validation

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
)

type sample struct {
	OrderID string `json:"order_id" validate:"required,max=5"`
	Count   int    `json:"count"`
	Limit   int    `json:"-" query:"limit"`
	fail    error
}

func (s *sample) Validate() error {
	if s.fail != nil {
		return s.fail
	}
	return Struct(s)
}

func bind(t *testing.T, target, body string, into *sample) error {
	t.Helper()
	e := echo.New()
	e.JSONSerializer = StrictJSON{}
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	return BindAndValidate(e.NewContext(req, httptest.NewRecorder()), into)
}

func TestBindAndValidateReturnsTypedErrors(t *testing.T) {
	cases := []struct{ name, target, body, field string }{
		{"malformed JSON", "/", `{"order_id":`, ""},
		{"empty comma-free message", "/", `nonsense`, ""},
		{"wrong type", "/", `{"order_id":"a","count":"x"}`, "count"},
		{"unknown field", "/", `{"order_id":"a","tenant_id":"other"}`, ""},
		{"trailing data", "/", `{"order_id":"a"} {"order_id":"b"}`, ""},
		{"missing field uses JSON name", "/", `{}`, "order_id"},
		{"too long", "/", `{"order_id":"abcdef"}`, "order_id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := bind(t, tc.target, tc.body, &sample{})
			var httpErr *errs.HTTPError
			require.ErrorAs(t, err, &httpErr)
			assert.Equal(t, http.StatusBadRequest, httpErr.Status)
			if tc.field != "" {
				require.Len(t, httpErr.Errors, 1)
				assert.Equal(t, tc.field, httpErr.Errors[0].Field)
			}
		})
	}
}

// The boilerplate panicked when Validate returned an error of an unexpected type.
func TestUnexpectedValidationErrorDoesNotPanic(t *testing.T) {
	err := bind(t, "/", `{"order_id":"a"}`, &sample{fail: errors.New("anything")})
	var httpErr *errs.HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusBadRequest, httpErr.Status)
}
