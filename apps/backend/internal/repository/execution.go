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

type ExecutionRepository struct {
	db *database.Database
}

func NewExecutionRepository(db *database.Database) *ExecutionRepository {
	return &ExecutionRepository{db: db}
}

// ErrUnknownTenant means that the identity names a tenant this platform does not know.
var ErrUnknownTenant = errors.New("unknown tenant")

// IdempotencyMismatchError means that the key was already used with a different request.
type IdempotencyMismatchError struct{}

func (IdempotencyMismatchError) Error() string {
	return "idempotency key reused with a different request"
}

type SubmitParams struct {
	Execution      model.Execution
	IdempotencyKey string
	RequestHash    []byte
	KeyExpiresAt   time.Time
	OutboxID       uuid.UUID
}

const executionColumns = `id, tenant_id, user_id, user_role, agent, state, version, input, limits,
	last_event_seq, traceparent, created_at, updated_at`

// Columns that are only set after submission.
const progressColumns = `, steps, failures, cancel_requested, pause_requested, result, error_code, finished_at,
	model_calls, tokens_used, cost_used_nano_usd, open_operation`

func executionFields(e *model.Execution) []any {
	return []any{
		&e.ID, &e.TenantID, &e.UserID, &e.UserRole, &e.Agent, &e.State, &e.Version, &e.Input, &e.Limits,
		&e.LastEventSeq, &e.Traceparent, &e.CreatedAt, &e.UpdatedAt,
		&e.Steps, &e.Failures, &e.CancelRequested, &e.PauseRequested, &e.Result, &e.ErrorCode, &e.FinishedAt,
		&e.ModelCalls, &e.Used.Tokens, &e.Used.CostNanoUSD, &e.OpenOperation,
	}
}

func scanExecution(row pgx.CollectableRow) (*model.Execution, error) {
	var e model.Execution
	err := row.Scan(executionFields(&e)...)
	return &e, err
}

// Submit stores the run, its first event and its dispatch message in one transaction.
// For a repeated key it returns the original run and replayed = true.
func (r *ExecutionRepository) Submit(ctx context.Context, p *SubmitParams) (run *model.Execution, replayed bool, err error) {
	e := &p.Execution
	err = r.db.WithTenant(ctx, e.TenantID, func(tx pgx.Tx) error {
		quota, usage, err := tenantUsage(ctx, tx, e.TenantID, e.CreatedAt)
		if err != nil {
			return err
		}

		// Claiming the key comes first: a concurrent request with the same key waits here until this
		// transaction ends. An expired key can be claimed again.
		tag, err := tx.Exec(ctx, `
			INSERT INTO idempotency_keys (tenant_id, user_id, key, request_hash, execution_id, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (tenant_id, user_id, key) DO UPDATE
			SET request_hash = excluded.request_hash, execution_id = excluded.execution_id, expires_at = excluded.expires_at
			WHERE idempotency_keys.expires_at <= $7`,
			e.TenantID, e.UserID, p.IdempotencyKey, p.RequestHash, e.ID, p.KeyExpiresAt, e.CreatedAt)
		if err != nil {
			return fmt.Errorf("claim idempotency key: %w", err)
		}
		if tag.RowsAffected() == 0 {
			replayed = true
			run, err = replay(ctx, tx, p)
			return err
		}
		if exceeded := quota.Exceeded(usage); exceeded != "" { // a repeated request is still answered above
			return QuotaError{Quota: exceeded}
		}

		if err = insertExecution(ctx, tx, p); err != nil {
			return err
		}
		run = e
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return run, replayed, nil
}

func replay(ctx context.Context, tx pgx.Tx, p *SubmitParams) (*model.Execution, error) {
	e := &p.Execution
	var id uuid.UUID
	var sameRequest bool
	err := tx.QueryRow(ctx, `
		SELECT execution_id, request_hash = $4 FROM idempotency_keys
		WHERE tenant_id = $1 AND user_id = $2 AND key = $3`,
		e.TenantID, e.UserID, p.IdempotencyKey, p.RequestHash).Scan(&id, &sameRequest)
	if err != nil {
		return nil, fmt.Errorf("read idempotency key: %w", err)
	}
	if !sameRequest {
		return nil, IdempotencyMismatchError{}
	}
	return getExecution(ctx, tx, e.TenantID, e.UserID, id)
}

func insertExecution(ctx context.Context, tx pgx.Tx, p *SubmitParams) error {
	e := &p.Execution
	e.LastEventSeq = 1
	batch := &pgx.Batch{}
	batch.Queue(`INSERT INTO executions (`+executionColumns+`, queued_at, redispatch_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $13, $14)`,
		e.ID, e.TenantID, e.UserID, e.UserRole, e.Agent, e.State, e.Version, e.Input, e.Limits,
		e.LastEventSeq, e.Traceparent, e.CreatedAt, e.UpdatedAt, e.CreatedAt.Add(redispatchAfter))
	if err := queueEvents(batch, e, []model.NewEvent{{Type: model.EventExecutionQueued}}, 1, e.CreatedAt); err != nil {
		return err
	}
	if err := queueDispatch(batch, e.TenantID, e.ID, p.OutboxID, e.CreatedAt); err != nil {
		return err
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("store execution: %w", err)
	}
	return nil
}

// Get returns one run. A non-empty userID limits the search to that user's runs.
func (r *ExecutionRepository) Get(ctx context.Context, tenantID, userID string, id uuid.UUID) (*model.Execution, error) {
	var e *model.Execution
	err := r.db.WithTenant(ctx, tenantID, func(tx pgx.Tx) (err error) {
		e, err = getExecution(ctx, tx, tenantID, userID, id)
		return err
	})
	return e, err
}

func getExecution(ctx context.Context, tx pgx.Tx, tenantID, userID string, id uuid.UUID) (*model.Execution, error) {
	rows, err := tx.Query(ctx, `SELECT `+executionColumns+progressColumns+` FROM executions
		WHERE tenant_id = $1 AND id = $2 AND ($3 = '' OR user_id = $3)`, tenantID, id, userID)
	if err != nil {
		return nil, fmt.Errorf("get execution: %w", err)
	}
	e, err := pgx.CollectExactlyOneRow(rows, scanExecution)
	if err != nil {
		return nil, fmt.Errorf("get execution: %w", err)
	}
	return e, nil
}

type ListParams struct {
	TenantID string
	UserID   string // empty means the whole tenant
	State    model.State
	Before   uuid.UUID // uuid.Nil means from the newest
	Limit    int
}

// List returns runs from newest to oldest.
func (r *ExecutionRepository) List(ctx context.Context, p ListParams) ([]*model.Execution, error) {
	query := `SELECT ` + executionColumns + progressColumns + ` FROM executions WHERE tenant_id = $1`
	args := []any{p.TenantID}
	add := func(condition string, value any) {
		args = append(args, value)
		query += fmt.Sprintf(condition, len(args))
	}
	if p.UserID != "" {
		add(" AND user_id = $%d", p.UserID)
	}
	if p.State != "" {
		add(" AND state = $%d", p.State)
	}
	if p.Before != uuid.Nil {
		add(" AND id < $%d", p.Before)
	}
	add(" ORDER BY id DESC LIMIT $%d", p.Limit)

	var list []*model.Execution
	err := r.db.WithTenant(ctx, p.TenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, scanExecution)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list executions: %w", err)
	}
	return list, nil
}
