package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

// ErrConflict means that something changed between the policy check and the commit, such as another refund
// for the same order. Nothing was written, and the step must check again.
var ErrConflict = errors.New("the action is no longer valid")

const refundedColumns = `
	coalesce(sum(amount_paise) FILTER (WHERE reason = 'late_delivery'), 0)::bigint,
	coalesce(sum(amount_paise) FILTER (WHERE reason = 'missing_item'), 0)::bigint`

// refunded counts refunds that were made or may have been made.
func refunded(ctx context.Context, tx pgx.Tx, tenantID, orderID string) (model.Refunded, error) {
	var r model.Refunded
	err := tx.QueryRow(ctx, `SELECT `+refundedColumns+` FROM tool_calls
		WHERE tenant_id = $1 AND order_id = $2 AND tool = 'issue_refund' AND state IN ('DISPATCHED', 'UNKNOWN', 'SUCCEEDED')`,
		tenantID, orderID).Scan(&r.LatePaise, &r.MissingPaise)
	if err != nil {
		return r, fmt.Errorf("sum refunds: %w", err)
	}
	return r, nil
}

// storeAction runs inside a worker's commit, after the fence. The lock on the order makes the check of
// earlier refunds and the new refund one step, for all workers.
func storeAction(ctx context.Context, tx pgx.Tx, run *model.Run, a *model.Action, now time.Time) error {
	c := &a.Call
	if c.State == model.CallDispatched && c.Tool == model.ToolIssueRefund {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))`, run.TenantID, c.OrderID); err != nil {
			return fmt.Errorf("lock order: %w", err)
		}
		actual, err := refunded(ctx, tx, run.TenantID, c.OrderID)
		if err != nil {
			return err
		}
		if actual != a.Expected {
			return ErrConflict
		}
	}
	if a.ApprovalID != nil {
		tag, err := tx.Exec(ctx, `UPDATE approvals SET state = 'CONSUMED'
			WHERE tenant_id = $1 AND id = $2 AND tool_call_id = $3 AND execution_id = $4 AND state = 'APPROVED' AND args_hash = $5 AND expires_at > $6`,
			run.TenantID, *a.ApprovalID, c.ID, run.ID, c.ArgsHash, now)
		if err != nil {
			return fmt.Errorf("use approval: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return ErrConflict
		}
	}
	// A call only moves forward. In particular, one that was dispatched is never dispatched again here.
	tag, err := tx.Exec(ctx, `
		INSERT INTO tool_calls AS t (id, tenant_id, execution_id, tool, args, args_hash, state, order_id, reason, amount_paise,
			provider_ref, error_code, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $13)
		ON CONFLICT (id) DO UPDATE SET state = excluded.state, provider_ref = excluded.provider_ref,
			error_code = excluded.error_code, updated_at = excluded.updated_at
		WHERE t.tenant_id = excluded.tenant_id AND t.execution_id = excluded.execution_id AND t.args_hash = excluded.args_hash
			AND ((t.state = 'PROPOSED' AND excluded.state IN ('DISPATCHED', 'DENIED'))
				OR (t.state IN ('DISPATCHED', 'UNKNOWN') AND excluded.state IN ('UNKNOWN', 'SUCCEEDED', 'FAILED')))`,
		c.ID, run.TenantID, run.ID, c.Tool, c.Args, c.ArgsHash, string(c.State), c.OrderID, string(c.Reason), c.AmountPaise,
		c.ProviderRef, c.ErrorCode, now)
	if err != nil {
		return fmt.Errorf("store tool call: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrConflict
	}
	if ask := a.Ask; ask != nil {
		_, err = tx.Exec(ctx, `INSERT INTO approvals (id, tenant_id, execution_id, tool_call_id, tool, args, args_hash, evidence,
				required_role, requested_by, state, expires_at, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'REQUESTED', $11, $12)`,
			ask.ID, run.TenantID, run.ID, c.ID, c.Tool, c.Args, c.ArgsHash, ask.Evidence, ask.RequiredRole, run.UserID, ask.ExpiresAt, now)
		if err != nil {
			return fmt.Errorf("store approval: %w", err)
		}
	}
	return nil
}

// ActionRepository reads what a worker needs to know before it acts.
type ActionRepository struct {
	db *database.Database
}

func NewActionRepository(db *database.Database) *ActionRepository {
	return &ActionRepository{db: db}
}

const toolCallColumns = `id, tool, args, args_hash, state, order_id, reason, amount_paise, provider_ref, error_code`

func scanToolCall(row pgx.CollectableRow) (*model.ToolCall, error) {
	var c model.ToolCall
	err := row.Scan(&c.ID, &c.Tool, &c.Args, &c.ArgsHash, &c.State, &c.OrderID, &c.Reason, &c.AmountPaise, &c.ProviderRef, &c.ErrorCode)
	return &c, err
}

// Known is what the database holds about a proposed action. Call and Approval are nil when there is none.
type Known struct {
	Call     *model.ToolCall
	Approval *model.Approval
	Refunded model.Refunded
}

func (r *ActionRepository) Load(ctx context.Context, tenantID string, callID uuid.UUID, orderID string) (*Known, error) {
	k := &Known{}
	err := r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) error {
		calls, err := queryToolCalls(ctx, tx, `WHERE tenant_id = $1 AND id = $2`, tenantID, callID)
		if err != nil {
			return err
		}
		if len(calls) == 1 {
			k.Call = calls[0]
		}
		approvals, err := queryApprovals(ctx, tx, `WHERE tenant_id = $1 AND tool_call_id = $2`, tenantID, callID)
		if err != nil {
			return err
		}
		if len(approvals) == 1 {
			k.Approval = approvals[0]
		}
		k.Refunded, err = refunded(ctx, tx, tenantID, orderID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return k, nil
}

// List returns the actions of one run, oldest first.
func (r *ActionRepository) List(ctx context.Context, tenantID string, executionID uuid.UUID) (calls []*model.ToolCall, err error) {
	err = r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) (err error) {
		calls, err = queryToolCalls(ctx, tx, `WHERE tenant_id = $1 AND execution_id = $2 ORDER BY id`, tenantID, executionID)
		return err
	})
	return calls, err
}

func queryToolCalls(ctx context.Context, tx pgx.Tx, where string, args ...any) ([]*model.ToolCall, error) {
	rows, err := tx.Query(ctx, `SELECT `+toolCallColumns+` FROM tool_calls `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read tool calls: %w", err)
	}
	list, err := pgx.CollectRows(rows, scanToolCall)
	if err != nil {
		return nil, fmt.Errorf("read tool calls: %w", err)
	}
	return list, nil
}
