package metadata_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/sandbox/metadata"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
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

	if err := metadata.Migrate(context.Background(), pool); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	var count int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM sandbox.schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("schema_migrations count = %d, want 1", count)
	}
}

func TestSandboxMetadataQueries(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	q := sqlcgen.New(pool)

	sb1, err := q.InsertSandbox(ctx, sqlcgen.InsertSandboxParams{
		ID:                    "sb-1",
		Status:                "running",
		VolumeID:              "vol-1",
		Branch:                "main",
		BaseCommitID:          "commit-1",
		BaseLayerID:           "layer-1",
		MountID:               "mount-1",
		ReadOnly:              false,
		VcpuCount:             2,
		MemSizeMib:            512,
		EgressPolicyID:        "pol-1",
		ExposedPorts:          []int32{3000, 8080},
		IngressPublic:         false,
		IngressMaxConns:       32,
		IngressMaxBytesPerSec: 1024,
		WorkDir:               "/tmp/sb-1",
		VhostSocket:           "/tmp/sb-1/blk.sock",
		CreatedAtNs:           100,
		StoppedAtNs:           0,
	})
	if err != nil {
		t.Fatalf("InsertSandbox sb-1: %v", err)
	}
	if sb1.ID != "sb-1" || !slices.Equal(sb1.ExposedPorts, []int32{3000, 8080}) {
		t.Fatalf("unexpected sb1: %+v", sb1)
	}

	if _, err := q.InsertSandbox(ctx, sqlcgen.InsertSandboxParams{
		ID:           "sb-2",
		Status:       "running",
		VolumeID:     "vol-2",
		Branch:       "dev",
		BaseCommitID: "commit-2",
		BaseLayerID:  "layer-2",
		ExposedPorts: []int32{},
		CreatedAtNs:  200,
	}); err != nil {
		t.Fatalf("InsertSandbox sb-2: %v", err)
	}

	got, err := q.GetSandbox(ctx, "sb-1")
	if err != nil || got.VcpuCount != 2 || got.MemSizeMib != 512 || got.EgressPolicyID != "pol-1" {
		t.Fatalf("GetSandbox = (%+v, %v)", got, err)
	}

	updated, err := q.MarkSandboxStopped(ctx, sqlcgen.MarkSandboxStoppedParams{
		ID:          "sb-1",
		StoppedAtNs: 150,
	})
	if err != nil || updated != 1 {
		t.Fatalf("MarkSandboxStopped = (%d, %v), want (1, nil)", updated, err)
	}

	runningOnly, err := q.ListSandboxes(ctx, false)
	if err != nil || len(runningOnly) != 1 || runningOnly[0].ID != "sb-2" {
		t.Fatalf("ListSandboxes(false) = (%+v, %v)", runningOnly, err)
	}

	all, err := q.ListSandboxes(ctx, true)
	if err != nil || len(all) != 2 || all[0].ID != "sb-2" || all[1].ID != "sb-1" {
		t.Fatalf("ListSandboxes(true) = (%+v, %v)", all, err)
	}

	reconciled, err := q.ReconcileRunningSandboxes(ctx, 300)
	if err != nil || reconciled != 1 {
		t.Fatalf("ReconcileRunningSandboxes = (%d, %v), want (1, nil)", reconciled, err)
	}

	got2, err := q.GetSandbox(ctx, "sb-2")
	if err != nil || got2.Status != "stopped" || got2.StoppedAtNs != 300 {
		t.Fatalf("GetSandbox(sb-2) after reconcile = (%+v, %v)", got2, err)
	}

	deleted, err := q.DeleteSandbox(ctx, "sb-1")
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteSandbox = (%d, %v), want (1, nil)", deleted, err)
	}
}
