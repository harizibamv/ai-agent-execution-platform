package repository

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/database"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
)

var (
	ErrSelfApproval    = errors.New("the requester cannot decide")
	ErrAlreadyDecided  = errors.New("the approval was already decided")
	ErrApprovalExpired = errors.New("the approval expired")
	ErrArgsMismatch    = errors.New("the arguments are not the ones that were shown")
)

type ApprovalRepository struct {
	db    *database.Database
	clock clock.Clock
	ids   idgen.Generator
}

func NewApprovalRepository(db *database.Database, clk clock.Clock, ids idgen.Generator) *ApprovalRepository {
	return &ApprovalRepository{db: db, clock: clk, ids: ids}
}

const approvalColumns = `id, execution_id, tool_call_id, tool, args, args_hash, evidence, required_role, requested_by,
	state, decided_by, reason, decided_at, expires_at, created_at`

func queryApprovals(ctx context.Context, tx pgx.Tx, where string, args ...any) ([]*model.Approval, error) {
	rows, err := tx.Query(ctx, `SELECT `+approvalColumns+` FROM approvals `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read approvals: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*model.Approval, error) {
		var a model.Approval
		err := row.Scan(&a.ID, &a.ExecutionID, &a.ToolCallID, &a.Tool, &a.Args, &a.ArgsHash, &a.Evidence, &a.RequiredRole, &a.RequestedBy,
			&a.State, &a.DecidedBy, &a.Reason, &a.DecidedAt, &a.ExpiresAt, &a.CreatedAt)
		return &a, err
	})
	if err != nil {
		return nil, fmt.Errorf("read approvals: %w", err)
	}
	return list, nil
}

// getApproval hides approvals that another role decides.
func getApproval(ctx context.Context, tx pgx.Tx, tenantID, role string, id uuid.UUID) (*model.Approval, error) {
	list, err := queryApprovals(ctx, tx, `WHERE tenant_id = $1 AND required_role = $2 AND id = $3`, tenantID, role, id)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, fmt.Errorf("read approval: %w", pgx.ErrNoRows)
	}
	return list[0], nil
}

func (r *ApprovalRepository) Get(ctx context.Context, tenantID, role string, id uuid.UUID) (a *model.Approval, err error) {
	err = r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) (err error) {
		a, err = getApproval(ctx, tx, tenantID, role, id)
		return err
	})
	return a, err
}

// List returns approvals from newest to oldest. An empty state means all, uuid.Nil means from the newest.
func (r *ApprovalRepository) List(
	ctx context.Context, tenantID, role string, state model.ApprovalState, before uuid.UUID, limit int,
) (list []*model.Approval, err error) {
	err = r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) (err error) {
		list, err = queryApprovals(ctx, tx, `WHERE tenant_id = $1 AND required_role = $2 AND ($3 = '' OR state = $3)
			AND ($4 = '00000000-0000-0000-0000-000000000000'::uuid OR id < $4) ORDER BY id DESC LIMIT $5`,
			tenantID, role, string(state), before, limit)
		return err
	})
	return list, err
}

type Decision struct {
	TenantID   string
	UserID     string
	Role       string
	ApprovalID uuid.UUID
	Approve    bool
	ArgsHash   []byte // what the reviewer was shown
	Reason     string
}

// Decide records the decision and queues the run in one transaction. The run is locked before the
// approval, as everywhere else, so that a cancel or an expiry cannot happen in between.
func (r *ApprovalRepository) Decide(ctx context.Context, d *Decision) (*model.Approval, error) {
	var a *model.Approval
	err := r.db.WithTenant(ctx, d.TenantID, func(tx pgx.Tx) error {
		now := r.clock.Now()
		found, err := getApproval(ctx, tx, d.TenantID, d.Role, d.ApprovalID)
		if err != nil {
			return err
		}
		var run parkedRun
		err = tx.QueryRow(ctx, `SELECT id, tenant_id, state, last_event_seq FROM executions WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
			d.TenantID, found.ExecutionID).Scan(&run.ID, &run.TenantID, &run.State, &run.LastEventSeq)
		if err != nil {
			return fmt.Errorf("lock run: %w", err)
		}
		if a, err = getApproval(ctx, tx, d.TenantID, d.Role, d.ApprovalID); err != nil { // again, now that nobody can change it
			return err
		}
		switch {
		case a.RequestedBy == d.UserID:
			return ErrSelfApproval
		case a.State == model.ApprovalExpired || (a.State == model.ApprovalRequested && !now.Before(a.ExpiresAt)):
			return ErrApprovalExpired
		case a.State != model.ApprovalRequested || run.State != model.StateWaitingForApproval:
			return ErrAlreadyDecided
		case !bytes.Equal(a.ArgsHash, d.ArgsHash):
			return ErrArgsMismatch
		}
		state, decision := model.ApprovalRejected, "reject"
		if d.Approve {
			state, decision = model.ApprovalApproved, "approve"
		}
		tag, err := tx.Exec(ctx, `UPDATE approvals SET state = $3, decided_by = $4, reason = $5, decided_at = $6
			WHERE tenant_id = $1 AND id = $2 AND state = 'REQUESTED' AND requested_by <> $4 AND required_role = $7 AND args_hash = $8 AND expires_at > $6`,
			d.TenantID, a.ID, string(state), d.UserID, d.Reason, now, d.Role, d.ArgsHash)
		if err != nil {
			return fmt.Errorf("decide approval: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return ErrAlreadyDecided
		}
		outboxID, err := r.ids.New()
		if err != nil {
			return fmt.Errorf("create outbox id: %w", err)
		}
		batch := &pgx.Batch{}
		event := model.NewEvent{Type: model.EventApprovalDecided, Data: map[string]any{"approval_id": a.ID, "decision": decision}}
		if err = queueMove(batch, run, model.StateQueued, "", outboxID, now, event); err != nil {
			return err
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("queue run: %w", err)
		}
		a, err = getApproval(ctx, tx, d.TenantID, d.Role, d.ApprovalID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return a, nil
}

// ExpireApprovals closes approvals that nobody decided in time and lets their runs continue. It needs the
// system role.
func (r *RecoveryRepository) ExpireApprovals(ctx context.Context, limit int) (int, error) {
	now := r.clock.Now()
	var expired int
	err := pgx.BeginFunc(ctx, r.db.Pool, func(tx pgx.Tx) error {
		// If a decision wins the race, the run is no longer waiting when it is locked, and is left out.
		rows, err := tx.Query(ctx, `
			SELECT e.id, e.tenant_id, e.state, e.last_event_seq, a.id FROM approvals a JOIN executions e ON e.id = a.execution_id
			WHERE a.state = 'REQUESTED' AND a.expires_at <= $1 AND e.state = 'WAITING_FOR_APPROVAL'
			LIMIT $2 FOR UPDATE OF e SKIP LOCKED`, now, limit)
		if err != nil {
			return fmt.Errorf("find expired approvals: %w", err)
		}
		type waiting struct {
			parkedRun
			ApprovalID uuid.UUID
		}
		list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[waiting])
		if err != nil {
			return fmt.Errorf("find expired approvals: %w", err)
		}
		batch := &pgx.Batch{}
		for _, w := range list {
			outboxID, err := r.ids.New()
			if err != nil {
				return fmt.Errorf("create outbox id: %w", err)
			}
			batch.Queue(`UPDATE approvals SET state = 'EXPIRED' WHERE id = $1 AND state = 'REQUESTED'`, w.ApprovalID)
			event := model.NewEvent{Type: model.EventApprovalExpired, Data: map[string]any{"approval_id": w.ApprovalID}}
			if err = queueMove(batch, w.parkedRun, model.StateQueued, "", outboxID, now, event); err != nil {
				return err
			}
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("expire approvals: %w", err)
		}
		expired = len(list)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return expired, nil
}

// UnresolvedCall is an action whose run ended before the outcome was known.
type UnresolvedCall struct {
	ID          uuid.UUID
	TenantID    string
	ExecutionID uuid.UUID
	Tool        string
}

// Unresolved returns actions of failed runs that were not checked since checkedBefore, and marks them as
// checked now, so that several schedulers share the work.
func (r *RecoveryRepository) Unresolved(ctx context.Context, checkedBefore time.Time, limit int) ([]UnresolvedCall, error) {
	rows, err := r.db.Pool.Query(ctx, `
		UPDATE tool_calls SET updated_at = $1, state = 'UNKNOWN' WHERE id IN (
			SELECT t.id FROM tool_calls t JOIN executions e ON e.id = t.execution_id
			WHERE t.state IN ('DISPATCHED', 'UNKNOWN') AND t.updated_at < $2 AND e.state = 'FAILED'
			LIMIT $3 FOR UPDATE OF t SKIP LOCKED)
		RETURNING id, tenant_id, execution_id, tool`, r.clock.Now(), checkedBefore, limit)
	if err != nil {
		return nil, fmt.Errorf("find unresolved actions: %w", err)
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[UnresolvedCall])
	if err != nil {
		return nil, fmt.Errorf("find unresolved actions: %w", err)
	}
	return list, nil
}

// CountUnresolved is for the alert.
func (r *RecoveryRepository) CountUnresolved(ctx context.Context) (n int, err error) {
	err = r.db.Pool.QueryRow(ctx, `SELECT count(*) FROM tool_calls t JOIN executions e ON e.id = t.execution_id
		WHERE t.state IN ('DISPATCHED', 'UNKNOWN') AND e.state = 'FAILED'`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count unresolved actions: %w", err)
	}
	return n, nil
}

// Resolve records that the provider did carry out an action. The run stays FAILED.
func (r *RecoveryRepository) Resolve(ctx context.Context, c UnresolvedCall, providerRef string) error {
	now := r.clock.Now()
	return pgx.BeginFunc(ctx, r.db.Pool, func(tx pgx.Tx) error {
		var seq int64
		err := tx.QueryRow(ctx, `UPDATE executions SET open_operation = NULL, last_event_seq = last_event_seq + 1, version = version + 1, updated_at = $3
			WHERE id = $1 AND open_operation = $2 AND state = 'FAILED' RETURNING last_event_seq`, c.ExecutionID, c.ID, now).Scan(&seq)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // another scheduler was faster
		}
		if err != nil {
			return fmt.Errorf("resolve action: %w", err)
		}
		batch := &pgx.Batch{}
		batch.Queue(`UPDATE tool_calls SET state = 'SUCCEEDED', provider_ref = $2, updated_at = $3 WHERE id = $1 AND state = 'UNKNOWN'`, c.ID, providerRef, now)
		event := []model.NewEvent{{Type: model.EventToolSucceeded, Data: map[string]string{"tool": c.Tool}}}
		if err = queueEvents(batch, &model.Execution{ID: c.ExecutionID, TenantID: c.TenantID}, event, seq, now); err != nil {
			return err
		}
		if err = tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("resolve action: %w", err)
		}
		return nil
	})
}
