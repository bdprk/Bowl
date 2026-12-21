package task_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/task"
)

type safeBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestRunnerObservabilityStatsWideEventAndCountByStatus(t *testing.T) {
	pool, store := openTestStore(t)
	ctx := context.Background()

	var logBuf safeBuf
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	runner, err := task.NewRunner(task.RunnerOptions{
		DB:           pool,
		WorkerID:     "obs-worker",
		Concurrency:  1,
		PollInterval: 15 * time.Millisecond,
		LeaseTTL:     2 * time.Second,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   20 * time.Millisecond,
		Logger:       logger,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	var retryAttempts atomic.Int32
	if err := runner.RegisterHandler("obs", "flaky", task.Handler{
		Run: func(_ context.Context, _ task.Task) (json.RawMessage, error) {
			if retryAttempts.Add(1) == 1 {
				return nil, errors.New("transient error")
			}
			return json.RawMessage(`{"ok":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler flaky: %v", err)
	}
	if err := runner.RegisterHandler("obs", "fail", task.Handler{
		Run: func(_ context.Context, _ task.Task) (json.RawMessage, error) {
			return nil, task.Permanent(errors.New("permanent boom"))
		},
	}); err != nil {
		t.Fatalf("RegisterHandler fail: %v", err)
	}

	t1, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "obs",
		Kind:        "flaky",
		MaxAttempts: 3,
		Payload:     json.RawMessage(`{"trace_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`),
	})
	if err != nil {
		t.Fatalf("Enqueue t1: %v", err)
	}
	t2, err := store.Enqueue(ctx, task.EnqueueRequest{
		Module:      "obs",
		Kind:        "fail",
		MaxAttempts: 2,
		Payload:     json.RawMessage(`{"trace_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}`),
	})
	if err != nil {
		t.Fatalf("Enqueue t2: %v", err)
	}

	countsBefore, err := store.CountByStatus(ctx)
	if err != nil {
		t.Fatalf("CountByStatus before: %v", err)
	}
	if countsBefore[task.StatusPending] != 2 {
		t.Fatalf("pending count before = %d, want 2", countsBefore[task.StatusPending])
	}

	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	t.Cleanup(func() { _ = runner.Stop(context.Background()) })

	waitForStatus(t, store, t1.ID, task.StatusSuccess, 5*time.Second)
	waitForStatus(t, store, t2.ID, task.StatusFailed, 5*time.Second)

	if err := runner.Stop(context.Background()); err != nil {
		t.Fatalf("runner.Stop: %v", err)
	}

	countsAfter, err := store.CountByStatus(ctx)
	if err != nil {
		t.Fatalf("CountByStatus after: %v", err)
	}
	if countsAfter[task.StatusSuccess] != 1 || countsAfter[task.StatusFailed] != 1 {
		t.Fatalf("countsAfter = %+v, want success=1 failed=1", countsAfter)
	}

	stats := runner.Stats()
	if stats.RunsSuccess != 1 || stats.RunsRetry != 1 || stats.RunsFailed != 1 {
		t.Fatalf("stats = %+v, want success=1 retry=1 failed=1", stats)
	}
	if len(stats.ByKind) != 2 {
		t.Fatalf("ByKind = %+v, want 2 kinds", stats.ByKind)
	}
	if stats.ByKind[0].Kind != "fail" || stats.ByKind[0].Failed != 1 || stats.ByKind[0].Duration.Count != 1 {
		t.Fatalf("ByKind[0] = %+v, want fail=1", stats.ByKind[0])
	}
	if stats.ByKind[1].Kind != "flaky" || stats.ByKind[1].Success != 1 || stats.ByKind[1].Retry != 1 || stats.ByKind[1].Duration.Count != 2 {
		t.Fatalf("ByKind[1] = %+v, want flaky success=1 retry=1 count=2", stats.ByKind[1])
	}

	var sawRetry, sawSuccess, sawFailed bool
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var ev map[string]any
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("invalid json log %q: %v", line, err)
		}
		if ev["event"] != "task.run" {
			continue
		}
		switch ev["status"] {
		case "retry":
			if ev["kind"] == "flaky" && ev["trace_id"] == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" && ev["level"] == "WARN" {
				sawRetry = true
			}
		case "success":
			if ev["kind"] == "flaky" && ev["trace_id"] == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" && ev["level"] == "INFO" {
				sawSuccess = true
			}
		case "failed":
			if ev["kind"] == "fail" && ev["trace_id"] == "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" && ev["level"] == "ERROR" {
				sawFailed = true
			}
		}
	}
	if !sawRetry || !sawSuccess || !sawFailed {
		t.Fatalf("missing expected task.run wide events (retry=%v success=%v failed=%v):\n%s", sawRetry, sawSuccess, sawFailed, logBuf.String())
	}
}
