package task

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control/task/metadata/sqlcgen"
)

const (
	defaultConcurrency    = 4
	defaultPollInterval   = time.Second
	defaultLeaseTTL       = 30 * time.Second
	defaultBaseBackoff    = time.Second
	defaultMaxBackoff     = 60 * time.Second
	minHeartbeatInterval  = 10 * time.Millisecond
	minReclaimInterval    = 10 * time.Millisecond
	reclaimBatchLimit     = 64
	maxTerminalShortLease = 10 * time.Second
	dbOpTimeout           = 5 * time.Second
)

type Handler struct {
	Run               func(ctx context.Context, t Task) (json.RawMessage, error)
	OnTerminalFailure func(ctx context.Context, t Task, err error) error
}

type RunnerOptions struct {
	DB              *pgxpool.Pool
	WorkerID        string
	Concurrency     int
	PollInterval    time.Duration
	LeaseTTL        time.Duration
	ReclaimInterval time.Duration
	BaseBackoff     time.Duration
	MaxBackoff      time.Duration
	Logger          *slog.Logger
}

type handlerKey struct {
	module string
	kind   string
}

type Runner struct {
	db              *pgxpool.Pool
	workerID        string
	concurrency     int
	pollInterval    time.Duration
	leaseTTL        time.Duration
	reclaimInterval time.Duration
	baseBackoff     time.Duration
	maxBackoff      time.Duration
	logger          *slog.Logger
	stats           *runnerStats
	now             func() time.Time

	mu          sync.Mutex
	handlers    map[handlerKey]Handler
	started     bool
	stopped     bool
	claimCancel context.CancelFunc
	runCancel   context.CancelFunc
	wakeCh      chan struct{}
	wg          sync.WaitGroup
}

func NewRunner(opts RunnerOptions) (*Runner, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Concurrency < 0 {
		return nil, fmt.Errorf("%w: concurrency must not be negative", ErrInvalidInput)
	}
	if opts.PollInterval < 0 {
		return nil, fmt.Errorf("%w: poll interval must not be negative", ErrInvalidInput)
	}
	if opts.LeaseTTL < 0 {
		return nil, fmt.Errorf("%w: lease TTL must not be negative", ErrInvalidInput)
	}
	if opts.ReclaimInterval < 0 {
		return nil, fmt.Errorf("%w: reclaim interval must not be negative", ErrInvalidInput)
	}
	if opts.BaseBackoff < 0 {
		return nil, fmt.Errorf("%w: base backoff must not be negative", ErrInvalidInput)
	}
	if opts.MaxBackoff < 0 {
		return nil, fmt.Errorf("%w: max backoff must not be negative", ErrInvalidInput)
	}

	workerID := opts.WorkerID
	if workerID == "" {
		workerID = "worker-" + uuid.NewString()
	}
	if err := validateOptionalText("worker_id", workerID); err != nil {
		return nil, err
	}

	concurrency := opts.Concurrency
	if concurrency == 0 {
		concurrency = defaultConcurrency
	}
	pollInterval := opts.PollInterval
	if pollInterval == 0 {
		pollInterval = defaultPollInterval
	}
	leaseTTL := opts.LeaseTTL
	if leaseTTL == 0 {
		leaseTTL = defaultLeaseTTL
	}
	reclaimInterval := opts.ReclaimInterval
	if reclaimInterval == 0 {
		reclaimInterval = leaseTTL / 3
		if reclaimInterval < minReclaimInterval {
			reclaimInterval = minReclaimInterval
		}
	}
	baseBackoff := opts.BaseBackoff
	if baseBackoff == 0 {
		baseBackoff = defaultBaseBackoff
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff == 0 {
		maxBackoff = defaultMaxBackoff
	}
	if maxBackoff < baseBackoff {
		maxBackoff = baseBackoff
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &Runner{
		db:              opts.DB,
		workerID:        workerID,
		concurrency:     concurrency,
		pollInterval:    pollInterval,
		leaseTTL:        leaseTTL,
		reclaimInterval: reclaimInterval,
		baseBackoff:     baseBackoff,
		maxBackoff:      maxBackoff,
		logger:          logger,
		stats:           newRunnerStats(),
		now:             time.Now,
		handlers:        make(map[handlerKey]Handler),
		wakeCh:          make(chan struct{}, concurrency),
	}, nil
}

func (r *Runner) Stats() RunnerStatsSnapshot {
	if r == nil || r.stats == nil {
		return RunnerStatsSnapshot{}
	}
	return r.stats.snapshot()
}

func (r *Runner) RegisterHandler(module, kind string, h Handler) error {
	if err := validateName("module", module); err != nil {
		return err
	}
	if err := validateName("kind", kind); err != nil {
		return err
	}
	if h.Run == nil {
		return fmt.Errorf("%w: handler Run must not be nil", ErrInvalidInput)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started {
		return fmt.Errorf("%w: cannot register handler after runner started", ErrConflict)
	}
	key := handlerKey{module: module, kind: kind}
	if _, exists := r.handlers[key]; exists {
		return fmt.Errorf("%w: handler already registered for %s/%s", ErrConflict, module, kind)
	}
	r.handlers[key] = h
	return nil
}

func (r *Runner) Start(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return fmt.Errorf("%w: runner already started", ErrConflict)
	}
	if r.stopped {
		r.mu.Unlock()
		return fmt.Errorf("%w: runner already stopped", ErrConflict)
	}
	if len(r.handlers) == 0 {
		r.mu.Unlock()
		return fmt.Errorf("%w: at least one handler must be registered", ErrInvalidInput)
	}

	modules := make([]string, 0, len(r.handlers))
	kinds := make([]string, 0, len(r.handlers))
	handlers := make(map[handlerKey]Handler, len(r.handlers))
	for k, h := range r.handlers {
		modules = append(modules, k.module)
		kinds = append(kinds, k.kind)
		handlers[k] = h
	}

	claimCtx, claimCancel := context.WithCancel(ctx)
	runCtx, runCancel := context.WithCancel(ctx)
	r.claimCancel = claimCancel
	r.runCancel = runCancel
	r.started = true

	r.wg.Add(2 + r.concurrency)
	r.mu.Unlock()

	go func() {
		defer r.wg.Done()
		r.listenLoop(claimCtx)
	}()
	go func() {
		defer r.wg.Done()
		r.reclaimLoop(claimCtx, runCtx, modules, kinds, handlers)
	}()
	for range r.concurrency {
		go func() {
			defer r.wg.Done()
			r.workerLoop(claimCtx, runCtx, modules, kinds, handlers)
		}()
	}

	r.triggerWake()
	return nil
}

func (r *Runner) Stop(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}

	r.mu.Lock()
	if !r.started {
		r.stopped = true
		r.mu.Unlock()
		return nil
	}
	if r.stopped {
		r.mu.Unlock()
		return nil
	}
	r.stopped = true
	claimCancel := r.claimCancel
	runCancel := r.runCancel
	r.mu.Unlock()

	claimCancel()

	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		runCancel()
		return nil
	case <-ctx.Done():
		runCancel()
		<-done
		return ctx.Err()
	}
}

func (r *Runner) nowNS() int64 {
	return r.now().UTC().UnixNano()
}

func (r *Runner) triggerWake() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

func (r *Runner) listenLoop(ctx context.Context) {
	retryWait := r.pollInterval
	if retryWait > 500*time.Millisecond {
		retryWait = 500 * time.Millisecond
	}
	if retryWait < 10*time.Millisecond {
		retryWait = 10 * time.Millisecond
	}

	for {
		if ctx.Err() != nil {
			return
		}
		if err := r.listenOnce(ctx); err != nil && ctx.Err() == nil {
			r.logger.Warn("task.listen_error", "worker_id", r.workerID, "error", err)
			timer := time.NewTimer(retryWait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			r.triggerWake()
		}
	}
}

func (r *Runner) listenOnce(ctx context.Context) error {
	conn, err := r.db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer func() {
		unlistenCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, uerr := conn.Conn().Exec(unlistenCtx, "UNLISTEN "+NotifyChannel)
		cancel()
		if uerr != nil {
			r.logger.Warn("task.unlisten_error", "worker_id", r.workerID, "error", uerr)
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = conn.Conn().Close(closeCtx)
			closeCancel()
		}
		conn.Release()
	}()

	if _, err := conn.Conn().Exec(ctx, "LISTEN "+NotifyChannel); err != nil {
		return err
	}
	r.triggerWake()

	for {
		if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
			return err
		}
		r.triggerWake()
	}
}

func (r *Runner) workerLoop(
	claimCtx context.Context,
	runCtx context.Context,
	modules []string,
	kinds []string,
	handlers map[handlerKey]Handler,
) {
	timer := time.NewTimer(r.pollInterval)
	defer timer.Stop()

	for {
		if claimCtx.Err() != nil {
			return
		}

		t, ok, err := r.claimNext(claimCtx, modules, kinds)
		if err != nil && claimCtx.Err() == nil {
			r.logger.Warn("task.claim_error", "worker_id", r.workerID, "error", err)
		}
		if err == nil && ok {
			r.triggerWake()
			h := handlers[handlerKey{module: t.Module, kind: t.Kind}]
			r.executeTask(runCtx, t, h)
			continue
		}
		if claimCtx.Err() != nil {
			return
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(r.pollInterval)

		select {
		case <-claimCtx.Done():
			return
		case <-r.wakeCh:
		case <-timer.C:
		}
	}
}

func (r *Runner) claimNext(ctx context.Context, modules, kinds []string) (Task, bool, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return Task{}, false, err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	nowNS := r.nowNS()
	leaseExpiresAtNS := nowNS + r.leaseTTL.Nanoseconds()
	q := sqlcgen.New(tx)
	row, err := q.ClaimNextTask(ctx, sqlcgen.ClaimNextTaskParams{
		WorkerID:         r.workerID,
		LeaseExpiresAtNs: leaseExpiresAtNS,
		NowNs:            nowNS,
		Modules:          modules,
		Kinds:            kinds,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Task{}, false, nil
		}
		return Task{}, false, err
	}

	if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
		TaskID:      row.ID,
		Attempt:     row.Attempt,
		Status:      string(StatusProcessing),
		WorkerID:    r.workerID,
		Message:     "claimed",
		Detail:      nil,
		DurationMs:  0,
		CreatedAtNs: nowNS,
	}); err != nil {
		return Task{}, false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return Task{}, false, err
	}
	return taskRowToTask(row), true, nil
}

func (r *Runner) executeTask(runCtx context.Context, t Task, h Handler) {
	execCtx, execCancel := context.WithCancel(runCtx)
	defer execCancel()

	hbCtx, hbCancel := context.WithCancel(execCtx)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		r.heartbeatLoop(hbCtx, execCancel, t.ID, r.workerID, t.Attempt)
	}()

	start := r.now()
	res, runErr := h.Run(execCtx, t)
	dur := r.now().Sub(start)
	if dur < 0 {
		dur = 0
	}
	durMS := dur.Milliseconds()

	hbCancel()
	<-hbDone

	if runErr != nil && runCtx.Err() != nil {
		r.logger.Warn("task.run_canceled",
			"task_id", string(t.ID),
			"module", t.Module,
			"kind", t.Kind,
			"attempt", t.Attempt,
			"max_attempts", t.MaxAttempts,
			"duration_ms", durMS,
			"error", runErr,
		)
		return
	}

	opCtx, opCancel := context.WithTimeout(context.Background(), dbOpTimeout)
	defer opCancel()

	if runErr == nil {
		resultBytes := normalizeResultBytes(res)
		if resultBytes != nil && !json.Valid(resultBytes) {
			runErr = fmt.Errorf("task: handler returned invalid JSON result")
		} else {
			if err := r.markSuccess(opCtx, t, r.workerID, resultBytes, durMS); err != nil {
				r.logger.Error("task.mark_success_error",
					"task_id", string(t.ID),
					"module", t.Module,
					"kind", t.Kind,
					"attempt", t.Attempt,
					"error", err,
				)
			}
			r.stats.recordSuccess(t.Kind, dur)
			r.emitTaskRunEvent(t, "success", durMS, nil)
			return
		}
	}

	isTerminal := errors.Is(runErr, ErrPermanent) || t.Attempt >= t.MaxAttempts
	if !isTerminal {
		backoff := r.computeBackoff(t.Attempt)
		nextRunNS := r.nowNS() + backoff.Nanoseconds()
		if err := r.markRetryPending(opCtx, t, r.workerID, runErr.Error(), nextRunNS, durMS); err != nil {
			r.logger.Error("task.mark_retry_pending_error",
				"task_id", string(t.ID),
				"module", t.Module,
				"kind", t.Kind,
				"attempt", t.Attempt,
				"error", err,
			)
		} else {
			if backoff == 0 {
				r.triggerWake()
			} else {
				time.AfterFunc(backoff, r.triggerWake)
			}
		}
		r.stats.recordRetry(t.Kind, dur)
		r.emitTaskRunEvent(t, "retry", durMS, runErr)
		return
	}

	r.finalizeTerminalFailure(runCtx, t, r.workerID, h, runErr, durMS)
	r.stats.recordFailed(t.Kind, dur)
	r.emitTaskRunEvent(t, "failed", durMS, runErr)
}

func (r *Runner) emitTaskRunEvent(t Task, status string, durMS int64, runErr error) {
	attrs := []any{
		slog.String("event", "task.run"),
		slog.String("task_id", string(t.ID)),
		slog.String("module", t.Module),
		slog.String("kind", t.Kind),
		slog.Int("attempt", t.Attempt),
		slog.Int("max_attempts", t.MaxAttempts),
		slog.String("status", status),
		slog.Int64("duration_ms", durMS),
	}
	if traceID := extractPayloadTraceID(t.Payload); traceID != "" {
		attrs = append(attrs, slog.String("trace_id", traceID))
	}
	if runErr != nil {
		attrs = append(attrs, slog.String("error", runErr.Error()))
	}
	switch status {
	case "failed":
		r.logger.Error("task.run", attrs...)
	case "retry":
		r.logger.Warn("task.run", attrs...)
	default:
		r.logger.Info("task.run", attrs...)
	}
}

func extractPayloadTraceID(payload json.RawMessage) string {
	if len(payload) == 0 {
		return ""
	}
	var meta struct {
		TraceID string `json:"trace_id"`
	}
	if err := json.Unmarshal(payload, &meta); err != nil {
		return ""
	}
	return meta.TraceID
}

func (r *Runner) heartbeatLoop(
	hbCtx context.Context,
	cancelExec context.CancelFunc,
	id TaskID,
	workerID string,
	attempt int,
) {
	interval := r.leaseTTL / 3
	if interval < minHeartbeatInterval {
		interval = minHeartbeatInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-hbCtx.Done():
			return
		case <-ticker.C:
			opTimeout := interval
			if opTimeout < time.Second {
				opTimeout = time.Second
			}
			opCtx, cancel := context.WithTimeout(hbCtx, opTimeout)
			err := r.extendLease(opCtx, id, workerID, attempt, r.leaseTTL)
			cancel()
			if errors.Is(err, ErrLeaseLost) {
				r.logger.Warn("task.lease_lost",
					"task_id", string(id),
					"worker_id", workerID,
					"attempt", attempt,
				)
				cancelExec()
				return
			}
			if err != nil && hbCtx.Err() == nil {
				r.logger.Warn("task.heartbeat_error",
					"task_id", string(id),
					"worker_id", workerID,
					"attempt", attempt,
					"error", err,
				)
			}
		}
	}
}

func (r *Runner) extendLease(ctx context.Context, id TaskID, workerID string, attempt int, ttl time.Duration) error {
	nowNS := r.nowNS()
	q := sqlcgen.New(r.db)
	rows, err := q.ExtendTaskLease(ctx, sqlcgen.ExtendTaskLeaseParams{
		LeaseExpiresAtNs: nowNS + ttl.Nanoseconds(),
		NowNs:            nowNS,
		ID:               string(id),
		WorkerID:         workerID,
		Attempt:          int32(attempt),
	})
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrLeaseLost
	}
	return nil
}

func (r *Runner) finalizeTerminalFailure(
	runCtx context.Context,
	t Task,
	workerID string,
	h Handler,
	cause error,
	durMS int64,
) {
	leaseCtx, leaseCancel := context.WithTimeout(context.Background(), dbOpTimeout)
	err := r.extendLease(leaseCtx, t.ID, workerID, t.Attempt, r.terminalLeaseTTL())
	leaseCancel()
	if err != nil {
		r.logger.Warn("task.terminal_lease_extend_error",
			"task_id", string(t.ID),
			"module", t.Module,
			"kind", t.Kind,
			"worker_id", workerID,
			"attempt", t.Attempt,
			"error", err,
		)
		return
	}

	if h.OnTerminalFailure != nil {
		cbErr := h.OnTerminalFailure(runCtx, t, cause)
		if cbErr != nil {
			r.logger.Error("task.on_terminal_failure_error",
				"task_id", string(t.ID),
				"module", t.Module,
				"kind", t.Kind,
				"attempt", t.Attempt,
				"error", cbErr,
			)
			logCtx, logCancel := context.WithTimeout(context.Background(), dbOpTimeout)
			if logErr := r.appendLog(logCtx, t.ID, t.Attempt, StatusProcessing, workerID, "on_terminal_failure error: "+cbErr.Error(), nil, 0); logErr != nil {
				r.logger.Error("task.append_log_error",
					"task_id", string(t.ID),
					"attempt", t.Attempt,
					"error", logErr,
				)
			}
			logCancel()
			return
		}
	}

	failCtx, failCancel := context.WithTimeout(context.Background(), dbOpTimeout)
	defer failCancel()
	if err := r.markFailed(failCtx, t, workerID, cause.Error(), durMS); err != nil {
		r.logger.Error("task.mark_failed_error",
			"task_id", string(t.ID),
			"module", t.Module,
			"kind", t.Kind,
			"attempt", t.Attempt,
			"error", err,
		)
	}
}

func (r *Runner) terminalLeaseTTL() time.Duration {
	if r.leaseTTL < maxTerminalShortLease {
		return r.leaseTTL
	}
	return maxTerminalShortLease
}

func (r *Runner) markSuccess(ctx context.Context, t Task, workerID string, result []byte, durMS int64) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	nowNS := r.nowNS()
	q := sqlcgen.New(tx)
	rows, err := q.MarkTaskSuccess(ctx, sqlcgen.MarkTaskSuccessParams{
		Result:   result,
		NowNs:    nowNS,
		ID:       string(t.ID),
		WorkerID: workerID,
		Attempt:  int32(t.Attempt),
	})
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrLeaseLost
	}

	if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
		TaskID:      string(t.ID),
		Attempt:     int32(t.Attempt),
		Status:      string(StatusSuccess),
		WorkerID:    workerID,
		Message:     "succeeded",
		Detail:      result,
		DurationMs:  durMS,
		CreatedAtNs: nowNS,
	}); err != nil {
		return err
	}
	if err := q.NotifyTaskReady(ctx, string(t.ID)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Runner) markRetryPending(ctx context.Context, t Task, workerID, errMsg string, nextRunNS, durMS int64) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	nowNS := r.nowNS()
	q := sqlcgen.New(tx)
	rows, err := q.MarkTaskRetryPending(ctx, sqlcgen.MarkTaskRetryPendingParams{
		LastError:   errMsg,
		NextRunAtNs: nextRunNS,
		NowNs:       nowNS,
		ID:          string(t.ID),
		WorkerID:    workerID,
		Attempt:     int32(t.Attempt),
	})
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrLeaseLost
	}

	if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
		TaskID:      string(t.ID),
		Attempt:     int32(t.Attempt),
		Status:      string(StatusPending),
		WorkerID:    workerID,
		Message:     errMsg,
		Detail:      nil,
		DurationMs:  durMS,
		CreatedAtNs: nowNS,
	}); err != nil {
		return err
	}
	if nextRunNS <= nowNS {
		if err := q.NotifyTaskReady(ctx, string(t.ID)); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (r *Runner) markFailed(ctx context.Context, t Task, workerID, errMsg string, durMS int64) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	nowNS := r.nowNS()
	q := sqlcgen.New(tx)
	rows, err := q.MarkTaskFailed(ctx, sqlcgen.MarkTaskFailedParams{
		LastError: errMsg,
		NowNs:     nowNS,
		ID:        string(t.ID),
		WorkerID:  workerID,
		Attempt:   int32(t.Attempt),
	})
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrLeaseLost
	}

	if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
		TaskID:      string(t.ID),
		Attempt:     int32(t.Attempt),
		Status:      string(StatusFailed),
		WorkerID:    workerID,
		Message:     errMsg,
		Detail:      nil,
		DurationMs:  durMS,
		CreatedAtNs: nowNS,
	}); err != nil {
		return err
	}
	if err := q.NotifyTaskReady(ctx, string(t.ID)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Runner) appendLog(ctx context.Context, id TaskID, attempt int, status Status, workerID, msg string, detail []byte, durMS int64) error {
	q := sqlcgen.New(r.db)
	_, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
		TaskID:      string(id),
		Attempt:     int32(attempt),
		Status:      string(status),
		WorkerID:    workerID,
		Message:     msg,
		Detail:      detail,
		DurationMs:  durMS,
		CreatedAtNs: r.nowNS(),
	})
	return err
}

func (r *Runner) reclaimLoop(
	claimCtx context.Context,
	runCtx context.Context,
	modules []string,
	kinds []string,
	handlers map[handlerKey]Handler,
) {
	ticker := time.NewTicker(r.reclaimInterval)
	defer ticker.Stop()

	for {
		select {
		case <-claimCtx.Done():
			return
		case <-ticker.C:
			r.reclaimOnce(claimCtx, runCtx, modules, kinds, handlers)
		}
	}
}

func (r *Runner) reclaimOnce(
	claimCtx context.Context,
	runCtx context.Context,
	modules []string,
	kinds []string,
	handlers map[handlerKey]Handler,
) {
	requeued, err := r.reclaimRetryable(claimCtx, modules, kinds)
	if err != nil && claimCtx.Err() == nil {
		r.logger.Warn("task.reclaim_retryable_error", "worker_id", r.workerID, "error", err)
	} else if err == nil && requeued > 0 {
		r.logger.Warn("task.reclaimed_expired", "worker_id", r.workerID, "count", requeued)
		r.triggerWake()
	}

	reclaimerID := r.workerID + ":reclaim:" + uuid.NewString()
	terminalTasks, err := r.claimExpiredTerminal(claimCtx, reclaimerID, modules, kinds)
	if err != nil {
		if claimCtx.Err() == nil {
			r.logger.Warn("task.reclaim_terminal_error", "worker_id", r.workerID, "error", err)
		}
		return
	}
	for _, t := range terminalTasks {
		if runCtx.Err() != nil {
			return
		}
		h := handlers[handlerKey{module: t.Module, kind: t.Kind}]
		cause := errors.New(t.LastError)
		if t.LastError == "" {
			cause = errors.New("lease expired after max attempts")
		}
		r.logger.Warn("task.reclaimed_terminal",
			"task_id", string(t.ID),
			"module", t.Module,
			"kind", t.Kind,
			"attempt", t.Attempt,
			"max_attempts", t.MaxAttempts,
		)
		r.finalizeTerminalFailure(runCtx, t, reclaimerID, h, cause, 0)
	}
}

func (r *Runner) reclaimRetryable(ctx context.Context, modules, kinds []string) (int, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	nowNS := r.nowNS()
	q := sqlcgen.New(tx)
	rows, err := q.ReclaimExpiredRetryableTasks(ctx, sqlcgen.ReclaimExpiredRetryableTasksParams{
		NowNs:    nowNS,
		Modules:  modules,
		Kinds:    kinds,
		MaxCount: reclaimBatchLimit,
	})
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}

	for _, row := range rows {
		if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
			TaskID:      row.ID,
			Attempt:     row.Attempt,
			Status:      string(StatusPending),
			WorkerID:    row.PrevWorkerID,
			Message:     "lease expired; requeued",
			Detail:      nil,
			DurationMs:  0,
			CreatedAtNs: nowNS,
		}); err != nil {
			return 0, err
		}
	}
	if err := q.NotifyTaskReady(ctx, rows[0].ID); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(rows), nil
}

func (r *Runner) claimExpiredTerminal(ctx context.Context, reclaimerID string, modules, kinds []string) ([]Task, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	nowNS := r.nowNS()
	shortLease := r.terminalLeaseTTL()
	q := sqlcgen.New(tx)
	rows, err := q.ClaimExpiredTerminalTasks(ctx, sqlcgen.ClaimExpiredTerminalTasksParams{
		ReclaimerID:      reclaimerID,
		LeaseExpiresAtNs: nowNS + shortLease.Nanoseconds(),
		NowNs:            nowNS,
		Modules:          modules,
		Kinds:            kinds,
		MaxCount:         reclaimBatchLimit,
	})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}

	out := make([]Task, len(rows))
	for i, row := range rows {
		if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
			TaskID:      row.ID,
			Attempt:     row.Attempt,
			Status:      string(StatusProcessing),
			WorkerID:    reclaimerID,
			Message:     "lease expired at max attempts; finalizing terminal failure",
			Detail:      nil,
			DurationMs:  0,
			CreatedAtNs: nowNS,
		}); err != nil {
			return nil, err
		}
		out[i] = taskRowToTask(row)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *Runner) computeBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return r.baseBackoff
	}
	d := r.baseBackoff
	for i := 1; i < attempt; i++ {
		if d >= r.maxBackoff/2 {
			return r.maxBackoff
		}
		d *= 2
	}
	if d > r.maxBackoff {
		return r.maxBackoff
	}
	return d
}

func normalizeResultBytes(res json.RawMessage) []byte {
	if len(res) == 0 {
		return nil
	}
	return []byte(res)
}
