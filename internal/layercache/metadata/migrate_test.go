package metadata_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/layercache/metadata"
	"github.com/starsrc/bowl/internal/layercache/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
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
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM layercache.schema_migrations`).Scan(&count); err != nil {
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

	rows, err := q.InsertEntry(ctx, sqlcgen.InsertEntryParams{
		LayerID:                 "layer-1",
		ParentLayerID:           "",
		FormatVersion:           1,
		Ext4DiskSizeBytes:       128 << 20,
		RawMetaExtents:          []byte(`[{"Key":"k1","Offset":0,"Length":10}]`),
		RawMetaBytes:            100,
		RawMetaCompressedBytes:  10,
		Ext4MetaExtents:         []byte(`[{"Key":"k2","Offset":0,"Length":20}]`),
		Ext4MetaBytes:           200,
		Ext4MetaCompressedBytes: 20,
		InodeCount:              3,
		CreatedAtNs:             1000,
	})
	if err != nil || rows != 1 {
		t.Fatalf("InsertEntry = (%d, %v), want (1, nil)", rows, err)
	}

	dupRows, err := q.InsertEntry(ctx, sqlcgen.InsertEntryParams{
		LayerID:                 "layer-1",
		ParentLayerID:           "",
		FormatVersion:           1,
		Ext4DiskSizeBytes:       128 << 20,
		RawMetaExtents:          []byte(`[]`),
		RawMetaBytes:            0,
		RawMetaCompressedBytes:  0,
		Ext4MetaExtents:         []byte(`[]`),
		Ext4MetaBytes:           0,
		Ext4MetaCompressedBytes: 0,
		InodeCount:              0,
		CreatedAtNs:             2000,
	})
	if err != nil || dupRows != 0 {
		t.Fatalf("duplicate InsertEntry = (%d, %v), want (0, nil)", dupRows, err)
	}

	got, err := q.GetEntry(ctx, "layer-1")
	if err != nil {
		t.Fatalf("GetEntry: %v", err)
	}
	if got.LayerID != "layer-1" || got.InodeCount != 3 || got.Ext4DiskSizeBytes != 128<<20 {
		t.Fatalf("unexpected entry: %+v", got)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	tq := sqlcgen.New(tx)
	if _, err := tq.GetEntryForShare(ctx, "layer-1"); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("GetEntryForShare: %v", err)
	}
	if _, err := tq.GetEntryForUpdate(ctx, "layer-1"); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("GetEntryForUpdate: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := q.IncObjectRefs(ctx, sqlcgen.IncObjectRefsParams{
		ObjectKeys: []string{"k1", "k2"},
		Deltas:     []int64{2, 1},
	}); err != nil {
		t.Fatalf("IncObjectRefs: %v", err)
	}

	zeroed, err := q.DecObjectRefs(ctx, sqlcgen.DecObjectRefsParams{
		ObjectKeys: []string{"k1", "k2"},
		Deltas:     []int64{1, 1},
	})
	if err != nil {
		t.Fatalf("DecObjectRefs: %v", err)
	}
	if len(zeroed) != 1 || zeroed[0] != "k2" {
		t.Fatalf("zeroed = %v, want [k2]", zeroed)
	}

	if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
		CreatedAtNs: 5000,
		ObjectKeys:  zeroed,
	}); err != nil {
		t.Fatalf("InsertPendingObjectDeletes: %v", err)
	}
	pending, err := q.ListPendingObjectDeletes(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].ObjectKey != "k2" {
		t.Fatalf("ListPendingObjectDeletes = (%+v, %v)", pending, err)
	}
	if err := q.DeletePendingObjectDeletes(ctx, []string{"k2"}); err != nil {
		t.Fatalf("DeletePendingObjectDeletes: %v", err)
	}
	pending, err = q.ListPendingObjectDeletes(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("ListPendingObjectDeletes after delete = (%+v, %v)", pending, err)
	}

	delRows, err := q.DeleteEntry(ctx, "layer-1")
	if err != nil || delRows != 1 {
		t.Fatalf("DeleteEntry = (%d, %v), want (1, nil)", delRows, err)
	}
}
