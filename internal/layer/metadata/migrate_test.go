package metadata_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/starsrc/bowl/internal/layer/metadata"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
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

	if err := metadata.Migrate(nil, pool); !errors.Is(err, metadata.ErrNilContext) {
		t.Fatalf("Migrate(nil ctx) = %v, want ErrNilContext", err)
	}
	if err := metadata.Migrate(context.Background(), pool); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}

	var count int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM layer.schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("schema_migrations count = %d, want 1", count)
	}
}

func TestQueriesRefCountAndRecursiveLookups(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	q := sqlcgen.New(pool)

	leaf1, err := q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
		RefCount: 1,
		Level:    0,
		Entries:  []byte(`{"a":2}`),
	})
	if err != nil {
		t.Fatalf("InsertDirNode leaf1: %v", err)
	}
	if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
		Ids:    []int64{leaf1.ID},
		Deltas: []int64{1},
	}); err != nil {
		t.Fatalf("IncDirNodeRefs: %v", err)
	}
	leaf2, err := q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
		RefCount: 1,
		Level:    0,
		Entries:  []byte(`{"b":3}`),
	})
	if err != nil {
		t.Fatalf("InsertDirNode leaf2: %v", err)
	}
	dirChildren := make([]int64, 64)
	dirChildren[0] = leaf1.ID
	dirChildren[63] = leaf2.ID
	dirRoot, err := q.InsertDirNode(ctx, sqlcgen.InsertDirNodeParams{
		RefCount: 1,
		Level:    1,
		Children: dirChildren,
	})
	if err != nil {
		t.Fatalf("InsertDirNode dirRoot: %v", err)
	}

	collected, err := q.CollectDirLeafEntries(ctx, dirRoot.ID)
	if err != nil {
		t.Fatalf("CollectDirLeafEntries: %v", err)
	}
	if len(collected) != 2 {
		t.Fatalf("CollectDirLeafEntries len = %d, want 2", len(collected))
	}

	deletedDirs, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
		Ids:    []int64{leaf2.ID, leaf1.ID},
		Deltas: []int64{1, 1},
	})
	if err != nil {
		t.Fatalf("DecDirNodeRefs: %v", err)
	}
	if len(deletedDirs) != 1 || deletedDirs[0].ID != leaf2.ID {
		t.Fatalf("DecDirNodeRefs deleted = %+v, want only leaf2 (%d)", deletedDirs, leaf2.ID)
	}
	gotLeaf1, err := q.GetDirNode(ctx, leaf1.ID)
	if err != nil {
		t.Fatalf("GetDirNode leaf1 after dec: %v", err)
	}
	if gotLeaf1.RefCount != 1 {
		t.Fatalf("leaf1 RefCount = %d, want 1", gotLeaf1.RefCount)
	}

	inode1, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
		RefCount:   1,
		Ino:        65,
		Kind:       2,
		Mode:       0o644,
		Nlink:      1,
		AtimeNs:    100,
		MtimeNs:    100,
		CtimeNs:    100,
		DirRootID:  pgtype.Int8{Int64: dirRoot.ID, Valid: true},
		Xattrs:     []byte(`{}`),
		Extents:    []byte(`[]`),
		ObjectKeys: []string{"obj-a", "obj-b"},
	})
	if err != nil {
		t.Fatalf("InsertInode: %v", err)
	}
	if err := q.IncInodeRefs(ctx, sqlcgen.IncInodeRefsParams{
		Ids:    []int64{inode1.ID},
		Deltas: []int64{1},
	}); err != nil {
		t.Fatalf("IncInodeRefs: %v", err)
	}

	leafChildren := make([]int64, 64)
	leafChildren[65&63] = inode1.ID
	treeLeaf, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
		RefCount: 1,
		Level:    0,
		Children: leafChildren,
	})
	if err != nil {
		t.Fatalf("InsertInodeTreeNode leaf: %v", err)
	}

	rootChildren := make([]int64, 64)
	rootChildren[(65>>6)&63] = treeLeaf.ID
	treeRoot, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
		RefCount: 1,
		Level:    1,
		Children: rootChildren,
	})
	if err != nil {
		t.Fatalf("InsertInodeTreeNode root: %v", err)
	}
	if err := q.IncInodeTreeNodeRefs(ctx, sqlcgen.IncInodeTreeNodeRefsParams{
		Ids:    []int64{treeRoot.ID},
		Deltas: []int64{1},
	}); err != nil {
		t.Fatalf("IncInodeTreeNodeRefs: %v", err)
	}

	gotID, err := q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{RootID: treeRoot.ID, Ino: 65})
	if err != nil || gotID != inode1.ID {
		t.Fatalf("LookupInodeID(65) = (%d, %v), want (%d, nil)", gotID, err, inode1.ID)
	}
	gotID, err = q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{RootID: treeRoot.ID, Ino: 66})
	if err != nil || gotID != 0 {
		t.Fatalf("LookupInodeID(66) = (%d, %v), want (0, nil)", gotID, err)
	}
	gotID, err = q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{RootID: treeRoot.ID, Ino: 4096 + 65})
	if err != nil || gotID != 0 {
		t.Fatalf("LookupInodeID(4161) = (%d, %v), want (0, nil)", gotID, err)
	}

	if err := q.InsertLayer(ctx, sqlcgen.InsertLayerParams{
		ID:            "layer-1",
		State:         "writable",
		InodeTreeRoot: treeRoot.ID,
		NextIno:       66,
		CreatedAtNs:   1000,
	}); err != nil {
		t.Fatalf("InsertLayer: %v", err)
	}
	if err := q.UpsertDirtyFile(ctx, sqlcgen.UpsertDirtyFileParams{LayerID: "layer-1", Ino: 65}); err != nil {
		t.Fatalf("UpsertDirtyFile: %v", err)
	}
	if err := q.UpsertCreatedObject(ctx, sqlcgen.UpsertCreatedObjectParams{LayerID: "layer-1", ObjectKey: "obj-a", Size: 4096}); err != nil {
		t.Fatalf("UpsertCreatedObject: %v", err)
	}
	if err := q.MarkLayerSealing(ctx, "layer-1"); err != nil {
		t.Fatalf("MarkLayerSealing: %v", err)
	}
	sealed, err := q.SealLayer(ctx, sqlcgen.SealLayerParams{ID: "layer-1", SealedAtNs: 2000})
	if err != nil {
		t.Fatalf("SealLayer: %v", err)
	}
	if sealed.State != "sealed" || !sealed.SealedAtNs.Valid || sealed.SealedAtNs.Int64 != 2000 {
		t.Fatalf("SealLayer got %+v", sealed)
	}
	if err := q.DeleteLayer(ctx, "layer-1"); err != nil {
		t.Fatalf("DeleteLayer: %v", err)
	}
	dirtyAfterDel, err := q.ListDirtyFiles(ctx, "layer-1")
	if err != nil || len(dirtyAfterDel) != 0 {
		t.Fatalf("ListDirtyFiles after DeleteLayer = (%v, %v), want empty", dirtyAfterDel, err)
	}
	createdAfterDel, err := q.ListCreatedObjects(ctx, "layer-1")
	if err != nil || len(createdAfterDel) != 0 {
		t.Fatalf("ListCreatedObjects after DeleteLayer = (%v, %v), want empty", createdAfterDel, err)
	}

	deletedTrees, err := q.DecInodeTreeNodeRefs(ctx, sqlcgen.DecInodeTreeNodeRefsParams{
		Ids:    []int64{treeRoot.ID, treeLeaf.ID},
		Deltas: []int64{1, 1},
	})
	if err != nil {
		t.Fatalf("DecInodeTreeNodeRefs: %v", err)
	}
	if len(deletedTrees) != 1 || deletedTrees[0].ID != treeLeaf.ID {
		t.Fatalf("DecInodeTreeNodeRefs deleted = %+v, want only treeLeaf (%d)", deletedTrees, treeLeaf.ID)
	}
	deletedInodes, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
		Ids:    []int64{inode1.ID},
		Deltas: []int64{2},
	})
	if err != nil {
		t.Fatalf("DecInodeRefs: %v", err)
	}
	if len(deletedInodes) != 1 || deletedInodes[0].ID != inode1.ID || !deletedInodes[0].DirRootID.Valid || deletedInodes[0].DirRootID.Int64 != dirRoot.ID {
		t.Fatalf("DecInodeRefs deleted = %+v", deletedInodes)
	}

	if err := q.IncObjectRefs(ctx, sqlcgen.IncObjectRefsParams{
		ObjectKeys: []string{"obj-b", "obj-a", "obj-a"},
		Deltas:     []int64{1, 1, 1},
	}); err != nil {
		t.Fatalf("IncObjectRefs: %v", err)
	}
	deletedObjs, err := q.DecObjectRefs(ctx, sqlcgen.DecObjectRefsParams{
		ObjectKeys: []string{"obj-b", "obj-a"},
		Deltas:     []int64{1, 1},
	})
	if err != nil {
		t.Fatalf("DecObjectRefs: %v", err)
	}
	if len(deletedObjs) != 1 || deletedObjs[0] != "obj-b" {
		t.Fatalf("DecObjectRefs deleted = %v, want [obj-b]", deletedObjs)
	}
	if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
		ObjectKeys:  deletedObjs,
		CreatedAtNs: 3000,
	}); err != nil {
		t.Fatalf("InsertPendingObjectDeletes: %v", err)
	}
	pending, err := q.ListPendingObjectDeletes(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].ObjectKey != "obj-b" {
		t.Fatalf("ListPendingObjectDeletes = (%+v, %v)", pending, err)
	}
	if err := q.DeletePendingObjectDelete(ctx, "obj-b"); err != nil {
		t.Fatalf("DeletePendingObjectDelete: %v", err)
	}
}
