package handler

import (
	"github.com/labstack/echo/v4"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/validation"
)

// request ties a request type to its pointer, which implements Validatable.
type request[T any] interface {
	*T
	validation.Validatable
}

// Handle binds, validates and answers with JSON. Every call gets a new request object. The boilerplate
// shared one object between all calls of a route, which raced and leaked fields between users.
func Handle[T any, P request[T], Res any](status int, fn func(c echo.Context, req P) (Res, error)) echo.HandlerFunc {
	return func(c echo.Context) error {
		req := P(new(T))
		if err := validation.BindAndValidate(c, req); err != nil {
			return err
		}
		res, err := fn(c, req)
		if err != nil {
			return err
		}
		return c.JSON(status, res)
	}
}
