package metadata_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/control/task/metadata"
	"github.com/starsrc/bowl/internal/control/task/metadata/sqlcgen"
)

func TestMigrateInvalidInputs(t *testing.T) {
	if err := metadata.Migrate(nil, nil); !errors.Is(err, metadata.ErrNilContext) {
		t.Fatalf("Migrate(nil ctx, nil pool) = %v, want ErrNilContext", err)
	}
	if err := metadata.Migrate(context.Background(), nil); !errors.Is(err, metadata.ErrInvalidInput) {
		t.Fatalf("Migrate(nil pool) = %v, want ErrInvalidInput", err)
	}
}

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	pool := pgtest.OpenPool(t)

	const workers = 8
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- metadata.Migrate(context.Background(), pool)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Migrate failed: %v", err)
		}
	}

	if err := metadata.Migrate(nil, pool); !errors.Is(err, metadata.ErrNilContext) {
		t.Fatalf("Migrate(nil ctx) = %v, want ErrNilContext", err)
	}
	if err := metadata.Migrate(context.Background(), pool); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	var count int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM task.schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("schema_migrations count = %d, want 1", count)
	}
}

func TestQueriesAndConstraints(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	q := sqlcgen.New(pool)

	t1, err := q.InsertTask(ctx, sqlcgen.InsertTaskParams{
		ID:              "task-1",
		Module:          "layercache",
		Kind:            "build_layer_cache",
		DedupeKey:       "dk-1",
		DependsOnTaskID: "",
		DependsOnMode:   "success",
		Payload:         []byte(`{"layer":"l1"}`),
		MaxAttempts:     3,
		NextRunAtNs:     0,
		CreatedAtNs:     100,
		UpdatedAtNs:     100,
	})
	if err != nil {
		t.Fatalf("InsertTask task-1: %v", err)
	}
	if t1.ID != "task-1" || !t1.DedupeKey.Valid || t1.DedupeKey.String != "dk-1" || t1.DependsOnTaskID.Valid {
		t.Fatalf("unexpected task-1: %+v", t1)
	}

	dup, err := q.GetTaskByActiveDedupeKey(ctx, pgtype.Text{String: "dk-1", Valid: true})
	if err != nil || dup.ID != "task-1" {
		t.Fatalf("GetTaskByActiveDedupeKey = (%+v, %v)", dup, err)
	}

	t2, err := q.InsertTask(ctx, sqlcgen.InsertTaskParams{
		ID:              "task-2",
		Module:          "volume",
		Kind:            "reclaim_layer",
		DedupeKey:       "",
		DependsOnTaskID: "task-1",
		DependsOnMode:   "terminal",
		Payload:         []byte(`{"layer":"l1"}`),
		MaxAttempts:     2,
		NextRunAtNs:     0,
		CreatedAtNs:     200,
		UpdatedAtNs:     200,
	})
	if err != nil {
		t.Fatalf("InsertTask task-2: %v", err)
	}
	if t2.DedupeKey.Valid || !t2.DependsOnTaskID.Valid || t2.DependsOnTaskID.String != "task-1" {
		t.Fatalf("unexpected task-2: %+v", t2)
	}

	claimed, err := q.ClaimNextTask(ctx, sqlcgen.ClaimNextTaskParams{
		WorkerID:         "w1",
		LeaseExpiresAtNs: 500,
		NowNs:            300,
		Modules:          []string{"layercache", "volume"},
		Kinds:            []string{"build_layer_cache", "reclaim_layer"},
	})
	if err != nil {
		t.Fatalf("ClaimNextTask: %v", err)
	}
	if claimed.ID != "task-1" || claimed.Status != "processing" || claimed.Attempt != 1 {
		t.Fatalf("unexpected claimed: %+v", claimed)
	}

	rows, err := q.MarkTaskFailed(ctx, sqlcgen.MarkTaskFailedParams{
		LastError: "boom",
		NowNs:     400,
		ID:        "task-1",
		WorkerID:  "wrong-worker",
		Attempt:   1,
	})
	if err != nil || rows != 0 {
		t.Fatalf("fenced MarkTaskFailed wrong worker = (%d, %v), want (0, nil)", rows, err)
	}

	rows, err = q.MarkTaskFailed(ctx, sqlcgen.MarkTaskFailedParams{
		LastError: "boom",
		NowNs:     400,
		ID:        "task-1",
		WorkerID:  "w1",
		Attempt:   1,
	})
	if err != nil || rows != 1 {
		t.Fatalf("MarkTaskFailed = (%d, %v), want (1, nil)", rows, err)
	}

	claimed2, err := q.ClaimNextTask(ctx, sqlcgen.ClaimNextTaskParams{
		WorkerID:         "w2",
		LeaseExpiresAtNs: 900,
		NowNs:            450,
		Modules:          []string{"volume"},
		Kinds:            []string{"reclaim_layer"},
	})
	if err != nil {
		t.Fatalf("ClaimNextTask task-2 after terminal parent: %v", err)
	}
	if claimed2.ID != "task-2" || claimed2.Attempt != 1 {
		t.Fatalf("unexpected claimed2: %+v", claimed2)
	}

	if _, err := q.InsertTaskLog(ctx, sqlcgen.InsertTaskLogParams{
		TaskID:      "task-2",
		Attempt:     1,
		Status:      "processing",
		WorkerID:    "w2",
		Message:     "claimed",
		Detail:      []byte(`{"ok":true}`),
		DurationMs:  5,
		CreatedAtNs: 450,
	}); err != nil {
		t.Fatalf("InsertTaskLog: %v", err)
	}
	logs, err := q.ListTaskLogs(ctx, sqlcgen.ListTaskLogsParams{
		TaskID:     "task-2",
		LimitCount: 10,
	})
	if err != nil || len(logs) != 1 || logs[0].Message != "claimed" {
		t.Fatalf("ListTaskLogs = (%+v, %v)", logs, err)
	}
}
