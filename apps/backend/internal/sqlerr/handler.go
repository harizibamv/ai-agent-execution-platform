package sqlerr

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
)

// ConvertPgError converts a pgconn.PgError to our own Error type.
func ConvertPgError(src *pgconn.PgError) *Error {
	return &Error{
		Code:           MapCode(src.Code),
		Severity:       MapSeverity(src.Severity),
		DatabaseCode:   src.Code,
		Message:        src.Message,
		SchemaName:     src.SchemaName,
		TableName:      src.TableName,
		ColumnName:     src.ColumnName,
		DataTypeName:   src.DataTypeName,
		ConstraintName: src.ConstraintName,
		driverErr:      src,
	}
}

// ToHTTP maps a database error to a client error. Database details never reach the client.
func ToHTTP(err error) *errs.HTTPError {
	if errors.Is(err, pgx.ErrNoRows) {
		return errs.NotFound()
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		converted := ConvertPgError(pgErr)
		switch converted.Code {
		case UniqueViolation:
			return errs.New(http.StatusConflict, "This record already exists")
		case ForeignKeyViolation, NotNullViolation, CheckViolation:
			return errs.BadRequest("The request refers to missing or invalid data")
		case TooManyConnections:
			return errs.Unavailable()
		default:
			// Class 57 is operator intervention, such as a shutdown; class 08 is a connection failure.
			if strings.HasPrefix(pgErr.Code, "57P") || strings.HasPrefix(pgErr.Code, "08") {
				return errs.Unavailable()
			}
			return errs.Internal()
		}
	}
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	if errors.As(err, &connectErr) || errors.As(err, &netErr) || errors.Is(err, context.DeadlineExceeded) {
		return errs.Unavailable()
	}
	return errs.Internal()
}
