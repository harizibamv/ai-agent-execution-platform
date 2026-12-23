// Package validation binds requests and reports problems using the field names clients send.
package validation

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"

	"github.com/go-playground/validator/v10"
	"github.com/labstack/echo/v4"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
)

type Validatable interface {
	Validate() error
}

type FieldErrors []errs.FieldError

func (FieldErrors) Error() string { return "validation failed" }

var validate = newValidator()

func newValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(f reflect.StructField) string {
		for _, tag := range []string{"json", "query", "param", "header"} {
			name, _, _ := strings.Cut(f.Tag.Get(tag), ",")
			if name != "" && name != "-" {
				return name
			}
		}
		return f.Name
	})
	return v
}

// Struct checks the `validate` tags of a request.
func Struct(v any) error { return validate.Struct(v) }

// BindAndValidate fills payload from the request and validates it. All failures are typed.
func BindAndValidate(c echo.Context, payload Validatable) error {
	if err := c.Bind(payload); err != nil {
		return bindError(err)
	}
	if err := payload.Validate(); err != nil {
		return validationError(err)
	}
	return nil
}

func bindError(err error) error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return errs.New(http.StatusRequestEntityTooLarge, "The request body is too large")
	}
	var bindingErr *echo.BindingError
	if errors.As(err, &bindingErr) {
		return errs.BadRequest("Validation failed", errs.FieldError{Field: bindingErr.Field, Error: "has an invalid value"})
	}
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		return errs.BadRequest("Validation failed", errs.FieldError{Field: typeErr.Field, Error: "must be a " + typeErr.Type.String()})
	}
	var httpErr *echo.HTTPError
	if errors.As(err, &httpErr) {
		if httpErr.Code == http.StatusUnsupportedMediaType || httpErr.Code == http.StatusRequestEntityTooLarge {
			return errs.New(httpErr.Code, http.StatusText(httpErr.Code))
		}
	}
	return errs.BadRequest("The request could not be read. Check that it is valid JSON with known fields only")
}

func validationError(err error) error {
	var custom FieldErrors
	if errors.As(err, &custom) {
		return errs.BadRequest("Validation failed", custom...)
	}
	var tagged validator.ValidationErrors
	if errors.As(err, &tagged) {
		fields := make([]errs.FieldError, 0, len(tagged))
		for _, fe := range tagged {
			_, path, _ := strings.Cut(fe.Namespace(), ".")
			fields = append(fields, errs.FieldError{Field: path, Error: describe(fe)})
		}
		return errs.BadRequest("Validation failed", fields...)
	}
	return errs.BadRequest("Validation failed")
}

func describe(fe validator.FieldError) string {
	unit := ""
	if fe.Kind() == reflect.String {
		unit = " characters"
	}
	switch fe.Tag() {
	case "required":
		return "is required"
	case "min":
		return "must be at least " + fe.Param() + unit
	case "max":
		return "must be at most " + fe.Param() + unit
	case "oneof":
		return "must be one of: " + fe.Param()
	case "uuid":
		return "must be a valid UUID"
	default:
		return "is invalid"
	}
}

// StrictJSON rejects unknown fields and trailing data, so a client cannot believe that a field
// such as tenant_id had an effect.
type StrictJSON struct{ echo.DefaultJSONSerializer }

func (StrictJSON) Deserialize(c echo.Context, target any) error {
	dec := json.NewDecoder(c.Request().Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	rest, err := io.ReadAll(dec.Buffered())
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(rest)) > 0 || dec.More() {
		return errors.New("unexpected data after the JSON body")
	}
	return nil
}
