package task

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control/task/metadata"
	"github.com/starsrc/bowl/internal/control/task/metadata/sqlcgen"
)

type Options struct {
	DB          *pgxpool.Pool
	SkipMigrate bool
}

type Store interface {
	Enqueue(ctx context.Context, req EnqueueRequest) (Task, error)
	EnqueueTx(ctx context.Context, tx pgx.Tx, req EnqueueRequest) (Task, error)
	CancelPendingTx(ctx context.Context, tx pgx.Tx, ids []TaskID, reason string) (map[TaskID]Status, error)
	Get(ctx context.Context, id TaskID) (Task, error)
	List(ctx context.Context, filter ListFilter) ([]Task, error)
	ListLogs(ctx context.Context, id TaskID, limit int) ([]TaskLog, error)
	Retry(ctx context.Context, id TaskID, opts RetryOptions) (Task, error)
	RetryTx(ctx context.Context, tx pgx.Tx, id TaskID, opts RetryOptions) (Task, error)
	CountByStatus(ctx context.Context) (map[Status]int64, error)
}

type pgStore struct {
	db      *pgxpool.Pool
	queries *sqlcgen.Queries
	now     func() time.Time
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func New(ctx context.Context, opts Options) (Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !opts.SkipMigrate {
		if err := Migrate(ctx, opts.DB); err != nil {
			return nil, err
		}
	}
	return &pgStore{
		db:      opts.DB,
		queries: sqlcgen.New(opts.DB),
		now:     time.Now,
	}, nil
}

func (s *pgStore) nowNS() int64 {
	return s.now().UTC().UnixNano()
}

func (s *pgStore) withWriteTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *pgStore) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	return fn(sqlcgen.New(tx))
}

func (s *pgStore) Enqueue(ctx context.Context, req EnqueueRequest) (Task, error) {
	if ctx == nil {
		return Task{}, ErrNilContext
	}
	var out Task
	err := s.withWriteTx(ctx, func(tx pgx.Tx) error {
		var txErr error
		out, txErr = s.EnqueueTx(ctx, tx, req)
		return txErr
	})
	if err != nil {
		return Task{}, err
	}
	return out, nil
}

func (s *pgStore) EnqueueTx(ctx context.Context, tx pgx.Tx, req EnqueueRequest) (Task, error) {
	if ctx == nil {
		return Task{}, ErrNilContext
	}
	if tx == nil {
		return Task{}, fmt.Errorf("%w: tx must not be nil", ErrInvalidInput)
	}
	if err := validateName("module", req.Module); err != nil {
		return Task{}, err
	}
	if err := validateName("kind", req.Kind); err != nil {
		return Task{}, err
	}
	if err := validateOptionalText("dedupe_key", req.DedupeKey); err != nil {
		return Task{}, err
	}
	if req.DependsOnTaskID != "" {
		if err := ValidateTaskID(req.DependsOnTaskID); err != nil {
			return Task{}, err
		}
	}

	dependsMode := req.DependsOnMode
	if dependsMode == "" {
		dependsMode = DependsOnSuccess
	}
	if err := validateDependsOnMode(dependsMode); err != nil {
		return Task{}, err
	}

	maxAttempts := req.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = DefaultMaxAttempts
	}
	if maxAttempts < 1 {
		return Task{}, fmt.Errorf("%w: max_attempts must be >= 1", ErrInvalidInput)
	}

	payload := []byte(req.Payload)
	if len(payload) == 0 {
		payload = []byte("{}")
	} else if !json.Valid(payload) {
		return Task{}, fmt.Errorf("%w: payload is not valid JSON", ErrInvalidInput)
	}

	id, err := GenerateTaskID()
	if err != nil {
		return Task{}, err
	}

	nowNS := s.nowNS()
	q := sqlcgen.New(tx)

	for attempt := 0; attempt < 2; attempt++ {
		row, err := q.InsertTask(ctx, sqlcgen.InsertTaskParams{
			ID:              string(id),
			Module:          req.Module,
			Kind:            req.Kind,
			DedupeKey:       req.DedupeKey,
			DependsOnTaskID: string(req.DependsOnTaskID),
			DependsOnMode:   string(dependsMode),
			Payload:         payload,
			MaxAttempts:     int32(maxAttempts),
			NextRunAtNs:     0,
			CreatedAtNs:     nowNS,
			UpdatedAtNs:     nowNS,
		})
		if err == nil {
			if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
				TaskID:      row.ID,
				Attempt:     0,
				Status:      string(StatusPending),
				WorkerID:    "",
				Message:     "enqueued",
				Detail:      nil,
				DurationMs:  0,
				CreatedAtNs: nowNS,
			}); err != nil {
				return Task{}, err
			}
			if err := q.NotifyTaskReady(ctx, row.ID); err != nil {
				return Task{}, err
			}
			return taskRowToTask(row), nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			if isForeignKeyViolation(err) {
				return Task{}, fmt.Errorf("%w: depends_on_task_id %q does not exist", ErrNotFound, req.DependsOnTaskID)
			}
			return Task{}, err
		}
		if req.DedupeKey == "" {
			return Task{}, err
		}

		existing, err := q.GetTaskByActiveDedupeKey(ctx, pgtype.Text{
			String: req.DedupeKey,
			Valid:  true,
		})
		if err == nil {
			return taskRowToTask(existing), nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Task{}, err
		}
	}

	return Task{}, fmt.Errorf("%w: active dedupe conflict for %q", ErrConflict, req.DedupeKey)
}

func (s *pgStore) CancelPendingTx(ctx context.Context, tx pgx.Tx, ids []TaskID, reason string) (map[TaskID]Status, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if tx == nil {
		return nil, fmt.Errorf("%w: tx must not be nil", ErrInvalidInput)
	}
	if err := validateOptionalText("reason", reason); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return map[TaskID]Status{}, nil
	}

	uniqueIDs := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if err := ValidateTaskID(id); err != nil {
			return nil, err
		}
		raw := string(id)
		if _, ok := seen[raw]; ok {
			continue
		}
		seen[raw] = struct{}{}
		uniqueIDs = append(uniqueIDs, raw)
	}
	if len(uniqueIDs) == 0 {
		return map[TaskID]Status{}, nil
	}
	slices.Sort(uniqueIDs)

	if reason == "" {
		reason = "canceled"
	}
	resultBytes, err := json.Marshal(struct {
		Skipped bool   `json:"skipped"`
		Reason  string `json:"reason"`
	}{
		Skipped: true,
		Reason:  reason,
	})
	if err != nil {
		return nil, err
	}

	nowNS := s.nowNS()
	q := sqlcgen.New(tx)
	rows, err := q.CancelPendingTasks(ctx, sqlcgen.CancelPendingTasksParams{
		Ids:    uniqueIDs,
		Result: resultBytes,
		NowNs:  nowNS,
	})
	if err != nil {
		return nil, err
	}

	statuses := make(map[TaskID]Status, len(rows))
	var firstCanceledID string
	for _, row := range rows {
		statuses[TaskID(row.ID)] = Status(row.Status)
		if !row.Canceled {
			continue
		}
		if firstCanceledID == "" {
			firstCanceledID = row.ID
		}
		if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
			TaskID:      row.ID,
			Attempt:     row.Attempt,
			Status:      string(StatusSuccess),
			WorkerID:    "",
			Message:     "canceled: " + reason,
			Detail:      resultBytes,
			DurationMs:  0,
			CreatedAtNs: nowNS,
		}); err != nil {
			return nil, err
		}
	}
	if firstCanceledID != "" {
		if err := q.NotifyTaskReady(ctx, firstCanceledID); err != nil {
			return nil, err
		}
	}
	return statuses, nil
}

func (s *pgStore) Get(ctx context.Context, id TaskID) (Task, error) {
	if ctx == nil {
		return Task{}, ErrNilContext
	}
	if err := ValidateTaskID(id); err != nil {
		return Task{}, err
	}
	row, err := s.queries.GetTask(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Task{}, ErrNotFound
		}
		return Task{}, err
	}
	return taskRowToTask(row), nil
}

func (s *pgStore) List(ctx context.Context, filter ListFilter) ([]Task, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := validateOptionalText("module", filter.Module); err != nil {
		return nil, err
	}
	if err := validateOptionalText("kind", filter.Kind); err != nil {
		return nil, err
	}
	if filter.Status != "" {
		if err := validateStatus(filter.Status); err != nil {
			return nil, err
		}
	}
	if filter.Limit < 0 {
		return nil, fmt.Errorf("%w: limit must not be negative", ErrInvalidInput)
	}
	if filter.Offset < 0 {
		return nil, fmt.Errorf("%w: offset must not be negative", ErrInvalidInput)
	}

	limit := filter.Limit
	if limit == 0 {
		limit = DefaultListLimit
	}

	rows, err := s.queries.ListTasks(ctx, sqlcgen.ListTasksParams{
		Module:      filter.Module,
		Kind:        filter.Kind,
		Status:      string(filter.Status),
		OffsetCount: int32(filter.Offset),
		LimitCount:  int32(limit),
	})
	if err != nil {
		return nil, err
	}

	out := make([]Task, len(rows))
	for i, row := range rows {
		out[i] = taskRowToTask(row)
	}
	return out, nil
}

func (s *pgStore) ListLogs(ctx context.Context, id TaskID, limit int) ([]TaskLog, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateTaskID(id); err != nil {
		return nil, err
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must not be negative", ErrInvalidInput)
	}
	if limit == 0 {
		limit = DefaultListLimit
	}

	var out []TaskLog
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetTask(ctx, string(id)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		rows, err := q.ListTaskLogs(ctx, sqlcgen.ListTaskLogsParams{
			TaskID:     string(id),
			LimitCount: int32(limit),
		})
		if err != nil {
			return err
		}
		out = make([]TaskLog, len(rows))
		for i, row := range rows {
			out[i] = logRowToTaskLog(row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *pgStore) Retry(ctx context.Context, id TaskID, opts RetryOptions) (Task, error) {
	if ctx == nil {
		return Task{}, ErrNilContext
	}
	var out Task
	err := s.withWriteTx(ctx, func(tx pgx.Tx) error {
		var txErr error
		out, txErr = s.RetryTx(ctx, tx, id, opts)
		return txErr
	})
	if err != nil {
		return Task{}, err
	}
	return out, nil
}

func (s *pgStore) RetryTx(ctx context.Context, tx pgx.Tx, id TaskID, opts RetryOptions) (Task, error) {
	if ctx == nil {
		return Task{}, ErrNilContext
	}
	if tx == nil {
		return Task{}, fmt.Errorf("%w: tx must not be nil", ErrInvalidInput)
	}
	if err := ValidateTaskID(id); err != nil {
		return Task{}, err
	}

	q := sqlcgen.New(tx)
	existing, err := q.GetTaskForUpdate(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Task{}, ErrNotFound
		}
		return Task{}, err
	}

	canRetry := existing.Status == string(StatusFailed) ||
		(opts.BypassDependency && existing.Status == string(StatusPending) && existing.DependsOnTaskID.Valid)
	if !canRetry {
		return Task{}, fmt.Errorf("%w: task %s in status %s cannot be retried", ErrConflict, id, existing.Status)
	}

	nowNS := s.nowNS()
	updated, err := q.ResetTaskForRetry(ctx, sqlcgen.ResetTaskForRetryParams{
		BypassDependency: opts.BypassDependency,
		ResetAttempts:    opts.ResetAttempts,
		NowNs:            nowNS,
		ID:               string(id),
	})
	if err != nil {
		if isUniqueViolation(err) {
			return Task{}, fmt.Errorf("%w: active task already exists for dedupe_key", ErrConflict)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return Task{}, fmt.Errorf("%w: task %s cannot be retried", ErrConflict, id)
		}
		return Task{}, err
	}

	msg := "retried"
	if opts.BypassDependency && existing.DependsOnTaskID.Valid {
		msg = "retried (dependency bypassed)"
	}
	if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
		TaskID:      updated.ID,
		Attempt:     updated.Attempt,
		Status:      string(StatusPending),
		WorkerID:    "",
		Message:     msg,
		Detail:      nil,
		DurationMs:  0,
		CreatedAtNs: nowNS,
	}); err != nil {
		return Task{}, err
	}
	if err := q.NotifyTaskReady(ctx, updated.ID); err != nil {
		return Task{}, err
	}
	return taskRowToTask(updated), nil
}

func (s *pgStore) CountByStatus(ctx context.Context) (map[Status]int64, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	rows, err := s.db.Query(ctx, `SELECT status, COUNT(*) FROM task.tasks GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	counts := make(map[Status]int64)
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, err
		}
		counts[Status(status)] = count
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return counts, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}
