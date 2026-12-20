package task_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/control/task/metadata/sqlcgen"
)

func openTestStore(t *testing.T) (*pgxpool.Pool, task.Store) {
	t.Helper()
	pool := pgtest.OpenPool(t)
	store, err := task.New(context.Background(), task.Options{DB: pool})
	if err != nil {
		t.Fatalf("task.New: %v", err)
	}
	return pool, store
}

func waitForStatus(t *testing.T, store task.Store, id task.TaskID, want task.Status, timeout time.Duration) task.Task {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got, err := store.Get(context.Background(), id)
		if err != nil {
			t.Fatalf("store.Get(%s): %v", id, err)
		}
		if got.Status == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for task %s status=%s (last=%+v)", id, want, got)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestStoreValidationAndCRUD(t *testing.T) {
	_, store := openTestStore(t)
	ctx := context.Background()

	if _, err := task.New(nil, task.Options{}); !errors.Is(err, task.ErrNilContext) {
		t.Fatalf("New(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := task.New(ctx, task.Options{}); !errors.Is(err, task.ErrInvalidInput) {
		t.Fatalf("New(nil DB) = %v, want ErrInvalidInput", err)
	}
	if _, err := store.Enqueue(ctx, task.EnqueueRequest{Kind: "k"}); !errors.Is(err, task.ErrInvalidInput) {
		t.Fatalf("Enqueue empty module = %v, want ErrInvalidInput", err)
	}
	if _, err := store.Enqueue(ctx, task.EnqueueRequest{Module: "m", Kind: "k", Payload: json.RawMessage(`{bad`)}); !errors.Is(err, task.ErrInvalidInput) {
		t.Fatalf("Enqueue invalid json = %v, want ErrInvalidInput", err)
	}
	if _, err := store.Enqueue(ctx, task.EnqueueRequest{Module: "m", Kind: "k", DependsOnMode: "bad"}); !errors.Is(err, task.ErrInvalidInput) {
		t.Fatalf("Enqueue invalid mode = %v, want ErrInvalidInput", err)
	}
	if _, err := store.Get(ctx, "missing-id"); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("Get missing = %v, want ErrNotFound", err)
	}
	if _, err := store.ListLogs(ctx, "missing-id", 10); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("ListLogs missing = %v, want ErrNotFound", err)
	}

	t1, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:  "layercache",
		Kind:    "build",
		Payload: json.RawMessage(`{"n":1}`),
	})
	if err != nil {
		t.Fatalf("Enqueue t1: %v", err)
	}
	if t1.Status != task.StatusPending || t1.MaxAttempts != task.DefaultMaxAttempts || t1.DependsOnMode != task.DependsOnSuccess {
		t.Fatalf("unexpected t1: %+v", t1)
	}

	t2, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "volume",
		Kind:        "reclaim",
		MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("Enqueue t2: %v", err)
	}
	if string(t2.Payload) != "{}" || t2.MaxAttempts != 5 {
		t.Fatalf("unexpected t2: %+v", t2)
	}

	all, err := store.List(ctx, task.ListFilter{})
	if err != nil || len(all) != 2 {
		t.Fatalf("List all = (%d, %v), want 2", len(all), err)
	}
	filtered, err := store.List(ctx, task.ListFilter{Module: "layercache", Status: task.StatusPending})
	if err != nil || len(filtered) != 1 || filtered[0].ID != t1.ID {
		t.Fatalf("List filtered = (%+v, %v)", filtered, err)
	}
	paged, err := store.List(ctx, task.ListFilter{Limit: 1, Offset: 1})
	if err != nil || len(paged) != 1 {
		t.Fatalf("List paged = (%+v, %v)", paged, err)
	}

	logs, err := store.ListLogs(ctx, t1.ID, 10)
	if err != nil || len(logs) != 1 || logs[0].Message != "enqueued" || logs[0].Status != task.StatusPending {
		t.Fatalf("ListLogs t1 = (%+v, %v)", logs, err)
	}
}

func TestTransactionalOutboxRollbackZeroResidue(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	rolledBack, err := store.EnqueueTx(ctx, tx, task.EnqueueRequest{
		Module:    "layercache",
		Kind:      "build",
		DedupeKey: "rollback-key",
	})
	if err != nil {
		t.Fatalf("EnqueueTx: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if _, err := store.Get(ctx, rolledBack.ID); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("Get after rollback = %v, want ErrNotFound", err)
	}
	var logCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM task.task_logs WHERE task_id = $1`, string(rolledBack.ID)).Scan(&logCount); err != nil {
		t.Fatalf("count task_logs: %v", err)
	}
	if logCount != 0 {
		t.Fatalf("task_logs count after rollback = %d, want 0", logCount)
	}

	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	committed, err := store.EnqueueTx(ctx, tx2, task.EnqueueRequest{
		Module:    "layercache",
		Kind:      "build",
		DedupeKey: "rollback-key",
	})
	if err != nil {
		t.Fatalf("EnqueueTx tx2: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("Commit tx2: %v", err)
	}

	got, err := store.Get(ctx, committed.ID)
	if err != nil || got.DedupeKey != "rollback-key" {
		t.Fatalf("Get committed = (%+v, %v)", got, err)
	}
}

func TestDedupeConcurrentEnqueueAndReuseAfterFinish(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	const n = 12
	ids := make([]task.TaskID, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			got, err := store.Enqueue(ctx, task.EnqueueRequest{
				Module:    "layercache",
				Kind:      "build",
				DedupeKey: "same-layer-1",
				Payload:   json.RawMessage(`{"idx":1}`),
			})
			ids[idx] = got.ID
			errs[idx] = err
		}(i)
	}
	close(start)
	wg.Wait()

	var canonical task.TaskID
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("concurrent Enqueue[%d] failed: %v", i, errs[i])
		}
		if canonical == "" {
			canonical = ids[i]
		} else if ids[i] != canonical {
			t.Fatalf("concurrent Enqueue[%d] returned %s, want %s", i, ids[i], canonical)
		}
	}

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           pool,
		Concurrency:  2,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.RegisterHandler("layercache", "build", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			return json.RawMessage(`{"done":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = runner.Stop(context.Background())
	}()

	waitForStatus(t, store, canonical, task.StatusSuccess, 5*time.Second)

	second, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:    "layercache",
		Kind:      "build",
		DedupeKey: "same-layer-1",
	})
	if err != nil {
		t.Fatalf("Enqueue after finish: %v", err)
	}
	if second.ID == canonical {
		t.Fatalf("expected new task ID after prior finished, got same %s", second.ID)
	}
	waitForStatus(t, store, second.ID, task.StatusSuccess, 5*time.Second)
}

func TestFourStateLifecycleRetriesBackoffAndLogs(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           pool,
		WorkerID:     "worker-lifecycle",
		Concurrency:  2,
		PollInterval: 30 * time.Millisecond,
		LeaseTTL:     500 * time.Millisecond,
		BaseBackoff:  25 * time.Millisecond,
		MaxBackoff:   100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	var flakyCalls atomic.Int32
	if err := runner.RegisterHandler("mod", "flaky", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			c := flakyCalls.Add(1)
			if c < 3 {
				return nil, fmt.Errorf("transient error %d", c)
			}
			return json.RawMessage(`{"ok":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler flaky: %v", err)
	}

	var permCalls atomic.Int32
	var permTermCalls atomic.Int32
	if err := runner.RegisterHandler("mod", "perm", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			permCalls.Add(1)
			return nil, task.Permanent(errors.New("fatal input"))
		},
		OnTerminalFailure: func(ctx context.Context, tk task.Task, err error) error {
			permTermCalls.Add(1)
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler perm: %v", err)
	}

	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = runner.Stop(context.Background())
	}()

	flaky, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "mod",
		Kind:        "flaky",
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue flaky: %v", err)
	}
	gotFlaky := waitForStatus(t, store, flaky.ID, task.StatusSuccess, 5*time.Second)
	if gotFlaky.Attempt != 3 || string(gotFlaky.Result) != `{"ok": true}` && string(gotFlaky.Result) != `{"ok":true}` {
		t.Fatalf("unexpected flaky result: %+v", gotFlaky)
	}
	if gotFlaky.StartedAt.IsZero() || gotFlaky.FinishedAt.IsZero() || gotFlaky.LastError != "" {
		t.Fatalf("unexpected flaky timestamps/error: %+v", gotFlaky)
	}

	flakyLogs, err := store.ListLogs(ctx, flaky.ID, 20)
	if err != nil {
		t.Fatalf("ListLogs flaky: %v", err)
	}
	if len(flakyLogs) < 6 {
		t.Fatalf("expected >= 6 audit logs for 3-attempt flaky task, got %d: %+v", len(flakyLogs), flakyLogs)
	}
	if flakyLogs[0].Status != task.StatusSuccess || flakyLogs[len(flakyLogs)-1].Message != "enqueued" {
		t.Fatalf("unexpected log order/entries: %+v", flakyLogs)
	}

	perm, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "mod",
		Kind:        "perm",
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue perm: %v", err)
	}
	gotPerm := waitForStatus(t, store, perm.ID, task.StatusFailed, 5*time.Second)
	if gotPerm.Attempt != 1 || permCalls.Load() != 1 || permTermCalls.Load() != 1 {
		t.Fatalf("permanent error should fail on attempt 1: task=%+v calls=%d term=%d", gotPerm, permCalls.Load(), permTermCalls.Load())
	}
}

func TestDependenciesSuccessTerminalCancelAndBypassRetry(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	var failParent atomic.Bool
	failParent.Store(true)

	var orderMu sync.Mutex
	var execOrder []task.TaskID

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           pool,
		Concurrency:  4,
		PollInterval: 30 * time.Millisecond,
		LeaseTTL:     500 * time.Millisecond,
		BaseBackoff:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.RegisterHandler("pipe", "step", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			var p struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal(tk.Payload, &p)
			if p.Name == "parent" && failParent.Load() {
				return nil, errors.New("parent boom")
			}
			orderMu.Lock()
			execOrder = append(execOrder, tk.ID)
			orderMu.Unlock()
			return json.RawMessage(`{"step":"done"}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = runner.Stop(context.Background())
	}()

	parent, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "pipe",
		Kind:        "step",
		Payload:     json.RawMessage(`{"name":"parent"}`),
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("Enqueue parent: %v", err)
	}

	childSuccess, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:          "pipe",
		Kind:            "step",
		DependsOnTaskID: parent.ID,
		DependsOnMode:   task.DependsOnSuccess,
		Payload:         json.RawMessage(`{"name":"child-success"}`),
	})
	if err != nil {
		t.Fatalf("Enqueue childSuccess: %v", err)
	}

	childTerminal, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:          "pipe",
		Kind:            "step",
		DependsOnTaskID: parent.ID,
		DependsOnMode:   task.DependsOnTerminal,
		Payload:         json.RawMessage(`{"name":"child-terminal"}`),
	})
	if err != nil {
		t.Fatalf("Enqueue childTerminal: %v", err)
	}

	childBypass, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:          "pipe",
		Kind:            "step",
		DependsOnTaskID: parent.ID,
		DependsOnMode:   task.DependsOnSuccess,
		Payload:         json.RawMessage(`{"name":"child-bypass"}`),
	})
	if err != nil {
		t.Fatalf("Enqueue childBypass: %v", err)
	}

	waitForStatus(t, store, parent.ID, task.StatusFailed, 5*time.Second)
	waitForStatus(t, store, childTerminal.ID, task.StatusSuccess, 5*time.Second)

	time.Sleep(120 * time.Millisecond)
	cs, err := store.Get(ctx, childSuccess.ID)
	if err != nil || cs.Status != task.StatusPending {
		t.Fatalf("childSuccess should remain pending while parent failed: %+v, err=%v", cs, err)
	}
	cb, err := store.Get(ctx, childBypass.ID)
	if err != nil || cb.Status != task.StatusPending {
		t.Fatalf("childBypass should remain pending while parent failed: %+v, err=%v", cb, err)
	}

	if _, err := store.Retry(ctx, childBypass.ID, task.RetryOptions{}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("Retry pending without BypassDependency = %v, want ErrConflict", err)
	}

	bypassed, err := store.Retry(ctx, childBypass.ID, task.RetryOptions{BypassDependency: true})
	if err != nil {
		t.Fatalf("Retry BypassDependency: %v", err)
	}
	if bypassed.DependsOnTaskID != "" {
		t.Fatalf("expected DependsOnTaskID cleared, got %q", bypassed.DependsOnTaskID)
	}
	waitForStatus(t, store, childBypass.ID, task.StatusSuccess, 5*time.Second)

	failParent.Store(false)
	retriedParent, err := store.Retry(ctx, parent.ID, task.RetryOptions{})
	if err != nil {
		t.Fatalf("Retry parent: %v", err)
	}
	if retriedParent.Status != task.StatusPending || retriedParent.Attempt != 1 || retriedParent.MaxAttempts != 2 {
		t.Fatalf("unexpected retriedParent: %+v", retriedParent)
	}

	waitForStatus(t, store, parent.ID, task.StatusSuccess, 5*time.Second)
	waitForStatus(t, store, childSuccess.ID, task.StatusSuccess, 5*time.Second)

	if _, err := store.Retry(ctx, parent.ID, task.RetryOptions{}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("Retry succeeded task = %v, want ErrConflict", err)
	}
}

func TestCancelPendingTxAndUnblockDependent(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	blockProcessing := make(chan struct{})
	inProcessing := make(chan struct{})

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           pool,
		Concurrency:  2,
		PollInterval: 30 * time.Millisecond,
		LeaseTTL:     2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.RegisterHandler("cancelmod", "hold", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			close(inProcessing)
			<-blockProcessing
			return json.RawMessage(`{"held":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler hold: %v", err)
	}
	if err := runner.RegisterHandler("cancelmod", "after", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			return json.RawMessage(`{"after":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler after: %v", err)
	}

	pendingUnregistered, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module: "other",
		Kind:   "noop",
	})
	if err != nil {
		t.Fatalf("Enqueue pendingUnregistered: %v", err)
	}
	dependentOnCanceled, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:          "cancelmod",
		Kind:            "after",
		DependsOnTaskID: pendingUnregistered.ID,
		DependsOnMode:   task.DependsOnSuccess,
	})
	if err != nil {
		t.Fatalf("Enqueue dependentOnCanceled: %v", err)
	}
	processingTask, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module: "cancelmod",
		Kind:   "hold",
	})
	if err != nil {
		t.Fatalf("Enqueue processingTask: %v", err)
	}

	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		select {
		case <-blockProcessing:
		default:
			close(blockProcessing)
		}
		_ = runner.Stop(context.Background())
	}()

	select {
	case <-inProcessing:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for hold task to enter processing")
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	statuses, err := store.CancelPendingTx(ctx, tx, []task.TaskID{pendingUnregistered.ID, processingTask.ID, "nonexistent"}, "commit_deleted")
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("CancelPendingTx: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if statuses[pendingUnregistered.ID] != task.StatusSuccess {
		t.Fatalf("statuses[pending] = %s, want success", statuses[pendingUnregistered.ID])
	}
	if statuses[processingTask.ID] != task.StatusProcessing {
		t.Fatalf("statuses[processing] = %s, want processing", statuses[processingTask.ID])
	}
	if _, ok := statuses["nonexistent"]; ok {
		t.Fatalf("unexpected nonexistent key in statuses: %+v", statuses)
	}

	canceled, err := store.Get(ctx, pendingUnregistered.ID)
	if err != nil || canceled.Status != task.StatusSuccess {
		t.Fatalf("Get canceled = (%+v, %v)", canceled, err)
	}
	var res struct {
		Skipped bool   `json:"skipped"`
		Reason  string `json:"reason"`
	}
	if err := json.Unmarshal(canceled.Result, &res); err != nil || !res.Skipped || res.Reason != "commit_deleted" {
		t.Fatalf("unexpected canceled result: %s (%v)", string(canceled.Result), err)
	}

	waitForStatus(t, store, dependentOnCanceled.ID, task.StatusSuccess, 5*time.Second)

	close(blockProcessing)
	waitForStatus(t, store, processingTask.ID, task.StatusSuccess, 5*time.Second)
}

func TestZombieWorkerFencingPreventsOnTerminalFailureAndOverwrite(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	zombieStarted := make(chan struct{})
	releaseZombie := make(chan struct{})
	zombieFinished := make(chan struct{})
	var zombieTermCalled atomic.Int32
	var zombieCtxCanceled atomic.Bool

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:              pool,
		WorkerID:        "zombie-worker",
		Concurrency:     1,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        300 * time.Millisecond,
		ReclaimInterval: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.RegisterHandler("fence", "job", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			defer close(zombieFinished)
			close(zombieStarted)
			<-releaseZombie
			if ctx.Err() != nil {
				zombieCtxCanceled.Store(true)
			}
			return nil, errors.New("zombie terminal failure")
		},
		OnTerminalFailure: func(ctx context.Context, tk task.Task, err error) error {
			zombieTermCalled.Add(1)
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}

	tk, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "fence",
		Kind:        "job",
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = runner.Stop(context.Background())
	}()

	select {
	case <-zombieStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for zombie worker to start")
	}

	nowNS := time.Now().UTC().UnixNano()
	if _, err := pool.Exec(ctx, `
		UPDATE task.tasks
		SET worker_id = 'new-owner', attempt = attempt + 1, lease_expires_at_ns = $2, updated_at_ns = $3
		WHERE id = $1
	`, string(tk.ID), nowNS+int64(time.Minute), nowNS); err != nil {
		t.Fatalf("steal lease in DB: %v", err)
	}

	time.Sleep(180 * time.Millisecond)
	close(releaseZombie)

	select {
	case <-zombieFinished:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for zombie worker to finish")
	}
	time.Sleep(100 * time.Millisecond)

	if zombieTermCalled.Load() != 0 {
		t.Fatalf("zombie OnTerminalFailure was called %d times, want 0", zombieTermCalled.Load())
	}
	if !zombieCtxCanceled.Load() {
		t.Fatalf("expected heartbeat ErrLeaseLost to cancel zombie execCtx")
	}

	got, err := store.Get(ctx, tk.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Status != task.StatusProcessing || got.WorkerID != "new-owner" || got.Attempt != 2 {
		t.Fatalf("zombie overwrote task state: %+v", got)
	}
}

func TestLeaseExpiryReclaimRetryableAndTerminalCallbackRecovery(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	retryableTask, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "reclaim",
		Kind:        "retryable",
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("Enqueue retryable: %v", err)
	}
	terminalTask, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "reclaim",
		Kind:        "terminal",
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("Enqueue terminal: %v", err)
	}

	expiredNS := time.Now().UTC().Add(-time.Second).UnixNano()
	if _, err := pool.Exec(ctx, `
		UPDATE task.tasks
		SET status = 'processing', attempt = 1, worker_id = 'crashed-w1', lease_expires_at_ns = $2, started_at_ns = $2, updated_at_ns = $2
		WHERE id = ANY($1::text[])
	`, []string{string(retryableTask.ID), string(terminalTask.ID)}, expiredNS); err != nil {
		t.Fatalf("simulate crashed workers: %v", err)
	}

	var terminalCbAttempts atomic.Int32
	var terminalCbSawProcessing atomic.Bool
	var terminalRunCalled atomic.Int32

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:              pool,
		WorkerID:        "healthy-runner",
		Concurrency:     2,
		PollInterval:    25 * time.Millisecond,
		LeaseTTL:        150 * time.Millisecond,
		ReclaimInterval: 30 * time.Millisecond,
		BaseBackoff:     10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.RegisterHandler("reclaim", "retryable", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			return json.RawMessage(`{"recovered":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler retryable: %v", err)
	}
	if err := runner.RegisterHandler("reclaim", "terminal", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			terminalRunCalled.Add(1)
			return nil, nil
		},
		OnTerminalFailure: func(ctx context.Context, tk task.Task, cause error) error {
			n := terminalCbAttempts.Add(1)
			cur, gerr := store.Get(ctx, tk.ID)
			if gerr == nil && cur.Status == task.StatusProcessing {
				terminalCbSawProcessing.Store(true)
			}
			if n == 1 {
				return errors.New("transient commit update error")
			}
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler terminal: %v", err)
	}

	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = runner.Stop(context.Background())
	}()

	gotRetryable := waitForStatus(t, store, retryableTask.ID, task.StatusSuccess, 5*time.Second)
	if gotRetryable.Attempt != 2 {
		t.Fatalf("retryable attempt = %d, want 2", gotRetryable.Attempt)
	}

	gotTerminal := waitForStatus(t, store, terminalTask.ID, task.StatusFailed, 5*time.Second)
	if gotTerminal.Attempt != 1 {
		t.Fatalf("terminal attempt = %d, want 1", gotTerminal.Attempt)
	}
	if terminalRunCalled.Load() != 0 {
		t.Fatalf("terminal Run should not be called after max_attempts expired, got %d", terminalRunCalled.Load())
	}
	if terminalCbAttempts.Load() < 2 {
		t.Fatalf("expected OnTerminalFailure to be retried after transient callback error, got %d calls", terminalCbAttempts.Load())
	}
	if !terminalCbSawProcessing.Load() {
		t.Fatalf("expected task to remain in processing state while OnTerminalFailure runs before MarkTaskFailed")
	}

	q := sqlcgen.New(pool)
	logs, err := q.ListTaskLogs(ctx, sqlcgen.ListTaskLogsParams{TaskID: string(terminalTask.ID), LimitCount: 20})
	if err != nil || len(logs) < 3 {
		t.Fatalf("expected reclaim + callback + failed logs for terminal task, got %+v (err=%v)", logs, err)
	}
}

func TestRunnerPartialRegistrationGracefulStopAndRetryResetAttempts(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	unhandled, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module: "other-module",
		Kind:   "other-kind",
	})
	if err != nil {
		t.Fatalf("Enqueue unhandled: %v", err)
	}

	inFlightStarted := make(chan struct{})
	inFlightDone := atomic.Bool{}

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           pool,
		Concurrency:  2,
		PollInterval: 30 * time.Millisecond,
		LeaseTTL:     500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.RegisterHandler("grace", "slow", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			close(inFlightStarted)
			time.Sleep(120 * time.Millisecond)
			inFlightDone.Store(true)
			return json.RawMessage(`{"graceful":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}

	slow, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module: "grace",
		Kind:   "slow",
	})
	if err != nil {
		t.Fatalf("Enqueue slow: %v", err)
	}

	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	select {
	case <-inFlightStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for slow task to start")
	}

	stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := runner.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if !inFlightDone.Load() {
		t.Fatal("expected graceful Stop to wait for in-flight task to finish")
	}

	gotSlow, err := store.Get(ctx, slow.ID)
	if err != nil || gotSlow.Status != task.StatusSuccess {
		t.Fatalf("slow task after graceful Stop = (%+v, %v), want success", gotSlow, err)
	}
	gotUnhandled, err := store.Get(ctx, unhandled.ID)
	if err != nil || gotUnhandled.Status != task.StatusPending {
		t.Fatalf("unhandled task should stay pending: (%+v, %v)", gotUnhandled, err)
	}

	failedTask, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "resetmod",
		Kind:        "k",
		DedupeKey:   "dk-retry-conflict",
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("Enqueue failedTask: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE task.tasks SET status = 'failed', attempt = 2 WHERE id = $1`, string(failedTask.ID)); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	activeDup, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:    "resetmod",
		Kind:      "k",
		DedupeKey: "dk-retry-conflict",
	})
	if err != nil {
		t.Fatalf("Enqueue activeDup: %v", err)
	}
	if _, err := store.Retry(ctx, failedTask.ID, task.RetryOptions{ResetAttempts: true}); !errors.Is(err, task.ErrConflict) {
		t.Fatalf("Retry with active dedupe conflict = %v, want ErrConflict", err)
	}

	if _, err := pool.Exec(ctx, `UPDATE task.tasks SET status = 'success' WHERE id = $1`, string(activeDup.ID)); err != nil {
		t.Fatalf("mark activeDup success: %v", err)
	}
	resetTask, err := store.Retry(ctx, failedTask.ID, task.RetryOptions{ResetAttempts: true})
	if err != nil {
		t.Fatalf("Retry ResetAttempts: %v", err)
	}
	if resetTask.Status != task.StatusPending || resetTask.Attempt != 0 || resetTask.MaxAttempts != 2 {
		t.Fatalf("unexpected resetTask: %+v", resetTask)
	}
}
