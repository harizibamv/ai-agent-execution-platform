package sqlerr

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
)

func TestToHTTP(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"no rows", fmt.Errorf("get: %w", pgx.ErrNoRows), http.StatusNotFound},
		{"unique violation is a conflict", &pgconn.PgError{Code: "23505"}, http.StatusConflict},
		{"check violation", &pgconn.PgError{Code: "23514"}, http.StatusBadRequest},
		{"shutdown", &pgconn.PgError{Code: "57P01"}, http.StatusServiceUnavailable},
		{"timeout", context.DeadlineExceeded, http.StatusServiceUnavailable},
		{"unknown", errors.New("secret detail"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ToHTTP(tc.err)
			assert.Equal(t, tc.want, got.Status)
			assert.NotContains(t, got.Message, "secret")
		})
	}
}
