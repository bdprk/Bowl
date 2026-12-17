package metadata_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/volume/metadata"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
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
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM volume.schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("schema_migrations count = %d, want 1", count)
	}
}

func TestQueriesAndDeleteUnreachableCommits(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	q := sqlcgen.New(pool)

	v1, err := q.InsertVolume(ctx, sqlcgen.InsertVolumeParams{
		ID:            "vol-1",
		Name:          "primary",
		DefaultBranch: "main",
		MaxBytes:      1024,
		MaxFiles:      10,
		CreatedAtNs:   100,
		UpdatedAtNs:   100,
	})
	if err != nil {
		t.Fatalf("InsertVolume vol-1: %v", err)
	}
	if v1.ID != "vol-1" || v1.DefaultBranch != "main" || v1.MaxBytes != 1024 || v1.MaxFiles != 10 {
		t.Fatalf("unexpected v1: %+v", v1)
	}

	_, err = q.InsertVolume(ctx, sqlcgen.InsertVolumeParams{
		ID:            "vol-2",
		Name:          "secondary",
		DefaultBranch: "main",
		MaxBytes:      0,
		MaxFiles:      0,
		CreatedAtNs:   200,
		UpdatedAtNs:   200,
	})
	if err != nil {
		t.Fatalf("InsertVolume vol-2: %v", err)
	}

	gotV1, err := q.GetVolume(ctx, "vol-1")
	if err != nil || gotV1.ID != "vol-1" {
		t.Fatalf("GetVolume vol-1 = (%+v, %v)", gotV1, err)
	}

	vols, err := q.ListVolumes(ctx)
	if err != nil || len(vols) != 2 || vols[0].ID != "vol-1" || vols[1].ID != "vol-2" {
		t.Fatalf("ListVolumes = (%+v, %v)", vols, err)
	}

	updatedV1, err := q.UpdateVolumeQuota(ctx, sqlcgen.UpdateVolumeQuotaParams{
		ID:          "vol-1",
		MaxBytes:    2048,
		MaxFiles:    20,
		UpdatedAtNs: 150,
	})
	if err != nil || updatedV1.MaxBytes != 2048 || updatedV1.MaxFiles != 20 || updatedV1.UpdatedAtNs != 150 {
		t.Fatalf("UpdateVolumeQuota = (%+v, %v)", updatedV1, err)
	}

	insertCommit := func(volID, id, layerID string, parents []string, mergedSubpath string, ts int64) {
		t.Helper()
		_, err := q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            id,
			VolumeID:      volID,
			LayerID:       layerID,
			ParentIds:     parents,
			MergedSubpath: mergedSubpath,
			Message:       "msg-" + id,
			Author:        "tester",
			SnapshotBytes: ts,
			SnapshotFiles: 1,
			CreatedAtNs:   ts,
		})
		if err != nil {
			t.Fatalf("InsertCommit %s: %v", id, err)
		}
	}

	insertCommit("vol-1", "c0", "layer-c0", []string{}, "", 1)
	insertCommit("vol-1", "c1", "layer-c1", []string{"c0"}, "", 2)
	insertCommit("vol-1", "f1", "layer-f1", []string{"c0"}, "", 3)
	insertCommit("vol-1", "m1", "layer-m1", []string{"c1", "f1"}, "/sub", 4)
	insertCommit("vol-1", "f2", "layer-f2", []string{"f1"}, "", 5)
	insertCommit("vol-1", "t1", "layer-t1", []string{"c0"}, "", 6)
	insertCommit("vol-1", "o1", "layer-o1", []string{"c0"}, "", 7)
	insertCommit("vol-1", "o2", "layer-o2", []string{"o1"}, "", 8)

	insertCommit("vol-2", "v2-c0", "layer-v2-c0", []string{}, "", 1)

	gotM1, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{VolumeID: "vol-1", ID: "m1"})
	if err != nil || gotM1.MergedSubpath != "/sub" || !slices.Equal(gotM1.ParentIds, []string{"c1", "f1"}) {
		t.Fatalf("GetCommit m1 = (%+v, %v)", gotM1, err)
	}

	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-1", Name: "main", CommitID: "m1", CreatedAtNs: 10, UpdatedAtNs: 10,
	}); err != nil {
		t.Fatalf("InsertBranch main: %v", err)
	}
	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-1", Name: "feature", CommitID: "f2", CreatedAtNs: 11, UpdatedAtNs: 11,
	}); err != nil {
		t.Fatalf("InsertBranch feature: %v", err)
	}
	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-2", Name: "main", CommitID: "v2-c0", CreatedAtNs: 12, UpdatedAtNs: 12,
	}); err != nil {
		t.Fatalf("InsertBranch vol-2 main: %v", err)
	}
	if _, err := q.InsertTag(ctx, sqlcgen.InsertTagParams{
		VolumeID: "vol-1", Name: "v1", CommitID: "t1", Message: "release 1", CreatedAtNs: 13,
	}); err != nil {
		t.Fatalf("InsertTag v1: %v", err)
	}

	branches, err := q.ListBranches(ctx, "vol-1")
	if err != nil || len(branches) != 2 || branches[0].Name != "feature" || branches[1].Name != "main" {
		t.Fatalf("ListBranches = (%+v, %v)", branches, err)
	}
	tags, err := q.ListTags(ctx, "vol-1")
	if err != nil || len(tags) != 1 || tags[0].Name != "v1" {
		t.Fatalf("ListTags = (%+v, %v)", tags, err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx: %v", err)
	}
	qtx := q.WithTx(tx)
	if _, err := qtx.GetVolumeForUpdate(ctx, "vol-1"); err != nil {
		t.Fatalf("GetVolumeForUpdate: %v", err)
	}
	if _, err := qtx.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{VolumeID: "vol-1", Name: "main"}); err != nil {
		t.Fatalf("GetBranchForUpdate: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit tx: %v", err)
	}

	reclaimed, err := q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits: %v", err)
	}
	slices.Sort(reclaimed)
	if !slices.Equal(reclaimed, []string{"layer-o1", "layer-o2"}) {
		t.Fatalf("DeleteUnreachableCommits = %v, want [layer-o1 layer-o2]", reclaimed)
	}

	n, err := q.DeleteBranch(ctx, sqlcgen.DeleteBranchParams{VolumeID: "vol-1", Name: "feature"})
	if err != nil || n != 1 {
		t.Fatalf("DeleteBranch feature = (%d, %v), want (1, nil)", n, err)
	}
	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits after deleting feature: %v", err)
	}
	if !slices.Equal(reclaimed, []string{"layer-f2"}) {
		t.Fatalf("reclaimed after feature delete = %v, want [layer-f2]", reclaimed)
	}

	n, err = q.DeleteTag(ctx, sqlcgen.DeleteTagParams{VolumeID: "vol-1", Name: "v1"})
	if err != nil || n != 1 {
		t.Fatalf("DeleteTag v1 = (%d, %v), want (1, nil)", n, err)
	}
	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits after deleting tag: %v", err)
	}
	if !slices.Equal(reclaimed, []string{"layer-t1"}) {
		t.Fatalf("reclaimed after tag delete = %v, want [layer-t1]", reclaimed)
	}

	updatedBranch, err := q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
		VolumeID:    "vol-1",
		Name:        "main",
		CommitID:    "c0",
		UpdatedAtNs: 20,
	})
	if err != nil || updatedBranch.CommitID != "c0" {
		t.Fatalf("UpdateBranchHead = (%+v, %v)", updatedBranch, err)
	}
	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits after reset: %v", err)
	}
	slices.Sort(reclaimed)
	if !slices.Equal(reclaimed, []string{"layer-c1", "layer-f1", "layer-m1"}) {
		t.Fatalf("reclaimed after reset = %v, want [layer-c1 layer-f1 layer-m1]", reclaimed)
	}

	remainingLayers, err := q.ListVolumeLayerIDs(ctx, "vol-1")
	if err != nil || !slices.Equal(remainingLayers, []string{"layer-c0"}) {
		t.Fatalf("ListVolumeLayerIDs vol-1 = (%v, %v), want [layer-c0]", remainingLayers, err)
	}
	remainingCommits, err := q.ListVolumeCommits(ctx, "vol-1")
	if err != nil || len(remainingCommits) != 1 || remainingCommits[0].ID != "c0" {
		t.Fatalf("ListVolumeCommits vol-1 = (%+v, %v)", remainingCommits, err)
	}

	v2Layers, err := q.ListVolumeLayerIDs(ctx, "vol-2")
	if err != nil || !slices.Equal(v2Layers, []string{"layer-v2-c0"}) {
		t.Fatalf("ListVolumeLayerIDs vol-2 = (%v, %v), want [layer-v2-c0]", v2Layers, err)
	}

	if _, err := q.InsertTag(ctx, sqlcgen.InsertTagParams{
		VolumeID: "vol-1", Name: "v0", CommitID: "c0", Message: "root", CreatedAtNs: 25,
	}); err != nil {
		t.Fatalf("InsertTag v0: %v", err)
	}
	deletedVols, err := q.DeleteVolume(ctx, "vol-1")
	if err != nil || deletedVols != 1 {
		t.Fatalf("DeleteVolume vol-1 = (%d, %v), want (1, nil)", deletedVols, err)
	}
	afterDelCommits, err := q.ListVolumeCommits(ctx, "vol-1")
	if err != nil || len(afterDelCommits) != 0 {
		t.Fatalf("ListVolumeCommits after DeleteVolume = (%+v, %v), want empty", afterDelCommits, err)
	}
}
