package metadata_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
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
	if count != 5 {
		t.Fatalf("schema_migrations count = %d, want 5", count)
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
		Kind:          "data",
		ImageRef:      "",
	})
	if err != nil {
		t.Fatalf("InsertVolume vol-1: %v", err)
	}
	if v1.ID != "vol-1" || v1.DefaultBranch != "main" || v1.MaxBytes != 1024 || v1.MaxFiles != 10 || v1.Kind != "data" {
		t.Fatalf("unexpected v1: %+v", v1)
	}

	v2, err := q.InsertVolume(ctx, sqlcgen.InsertVolumeParams{
		ID:            "vol-2",
		Name:          "secondary",
		DefaultBranch: "main",
		MaxBytes:      0,
		MaxFiles:      0,
		CreatedAtNs:   200,
		UpdatedAtNs:   200,
		Kind:          "rootfs",
		ImageRef:      "alpine:3.20",
	})
	if err != nil {
		t.Fatalf("InsertVolume vol-2: %v", err)
	}
	if v2.Kind != "rootfs" || v2.ImageRef != "alpine:3.20" {
		t.Fatalf("unexpected v2: %+v", v2)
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
			Status:        "processing",
			CacheTaskID:   "task-" + id,
			StatusError:   "",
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
	if err != nil || gotM1.MergedSubpath != "/sub" || !slices.Equal(gotM1.ParentIds, []string{"c1", "f1"}) || gotM1.Status != "processing" || gotM1.CacheTaskID != "task-m1" {
		t.Fatalf("GetCommit m1 = (%+v, %v)", gotM1, err)
	}

	n, err := q.MarkCommitFailed(ctx, sqlcgen.MarkCommitFailedParams{VolumeID: "vol-1", ID: "c0", StatusError: "boom"})
	if err != nil || n != 1 {
		t.Fatalf("MarkCommitFailed(c0) = (%d, %v), want (1, nil)", n, err)
	}
	resetC0, err := q.ResetCommitProcessing(ctx, sqlcgen.ResetCommitProcessingParams{VolumeID: "vol-1", ID: "c0"})
	if err != nil || resetC0.Status != "processing" || resetC0.StatusError != "" {
		t.Fatalf("ResetCommitProcessing(c0) = (%+v, %v)", resetC0, err)
	}
	n, err = q.MarkCommitReady(ctx, sqlcgen.MarkCommitReadyParams{VolumeID: "vol-1", ID: "c0"})
	if err != nil || n != 1 {
		t.Fatalf("MarkCommitReady(c0) = (%d, %v), want (1, nil)", n, err)
	}
	n, err = q.MarkCommitFailed(ctx, sqlcgen.MarkCommitFailedParams{VolumeID: "vol-1", ID: "c0", StatusError: "stale"})
	if err != nil || n != 0 {
		t.Fatalf("MarkCommitFailed on success commit = (%d, %v), want (0, nil)", n, err)
	}

	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-1", Name: "main", CommitID: "m1", CreatedAtNs: 10, UpdatedAtNs: 10,
		UpperLayerID: "upper-vol1-main", UpperBytes: 4, UpperFiles: 1, UpperDirty: false,
	}); err != nil {
		t.Fatalf("InsertBranch main: %v", err)
	}
	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-1", Name: "feature", CommitID: "f2", CreatedAtNs: 11, UpdatedAtNs: 11,
		UpperLayerID: "upper-vol1-feature", UpperBytes: 5, UpperFiles: 1, UpperDirty: false,
	}); err != nil {
		t.Fatalf("InsertBranch feature: %v", err)
	}
	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-2", Name: "main", CommitID: "v2-c0", CreatedAtNs: 12, UpdatedAtNs: 12,
		UpperLayerID: "upper-vol2-main", UpperBytes: 1, UpperFiles: 1, UpperDirty: false,
	}); err != nil {
		t.Fatalf("InsertBranch vol-2 main: %v", err)
	}

	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-2", Name: "dup-upper", CommitID: "v2-c0", CreatedAtNs: 12, UpdatedAtNs: 12,
		UpperLayerID: "upper-vol1-main",
	}); err == nil {
		t.Fatalf("expected unique violation on duplicate upper_layer_id")
	} else {
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("duplicate upper_layer_id err = %v, want 23505", err)
		}
	}

	n, err = q.UpdateBranchUpperUsage(ctx, sqlcgen.UpdateBranchUpperUsageParams{
		VolumeID: "vol-1", Name: "main", UpperLayerID: "wrong-upper",
		UpperBytes: 99, UpperFiles: 9, UpperDirty: true, UpdatedAtNs: 14,
	})
	if err != nil || n != 0 {
		t.Fatalf("UpdateBranchUpperUsage(mismatch) = (%d, %v), want (0, nil)", n, err)
	}
	n, err = q.UpdateBranchUpperUsage(ctx, sqlcgen.UpdateBranchUpperUsageParams{
		VolumeID: "vol-1", Name: "main", UpperLayerID: "upper-vol1-main",
		UpperBytes: 42, UpperFiles: 3, UpperDirty: true, UpdatedAtNs: 15,
	})
	if err != nil || n != 1 {
		t.Fatalf("UpdateBranchUpperUsage(match) = (%d, %v), want (1, nil)", n, err)
	}
	gotMainBranch, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{VolumeID: "vol-1", Name: "main"})
	if err != nil || gotMainBranch.UpperBytes != 42 || gotMainBranch.UpperFiles != 3 || !gotMainBranch.UpperDirty {
		t.Fatalf("GetBranch(main) after UpdateBranchUpperUsage = (%+v, %v)", gotMainBranch, err)
	}
	swapped, err := q.SwapBranchUpper(ctx, sqlcgen.SwapBranchUpperParams{
		VolumeID: "vol-1", Name: "main", UpperLayerID: "upper-vol1-main-2",
		UpperBytes: 4, UpperFiles: 1, UpperDirty: false, UpdatedAtNs: 16,
	})
	if err != nil || swapped.UpperLayerID != "upper-vol1-main-2" || swapped.UpperDirty {
		t.Fatalf("SwapBranchUpper = (%+v, %v)", swapped, err)
	}
	n, err = q.MarkBranchUpperDirty(ctx, sqlcgen.MarkBranchUpperDirtyParams{
		VolumeID: "vol-1", Name: "main", UpdatedAtNs: 17,
	})
	if err != nil || n != 1 {
		t.Fatalf("MarkBranchUpperDirty = (%d, %v), want (1, nil)", n, err)
	}
	uppers, err := q.ListVolumeBranchUppersForReclaim(ctx, "vol-1")
	if err != nil || !slices.Equal(uppers, []string{"upper-vol1-feature", "upper-vol1-main-2"}) {
		t.Fatalf("ListVolumeBranchUppersForReclaim(vol-1) = (%v, %v)", uppers, err)
	}
	if _, err := q.InsertTag(ctx, sqlcgen.InsertTagParams{
		VolumeID: "vol-1", Name: "v1", CommitID: "t1", Message: "release 1", CreatedAtNs: 13,
	}); err != nil {
		t.Fatalf("InsertTag v1: %v", err)
	}

	mRW, err := q.InsertMount(ctx, sqlcgen.InsertMountParams{
		ID:            "mnt-rw-1",
		VolumeID:      "vol-1",
		Branch:        "main",
		Mode:          "rw",
		HolderKind:    "sandbox",
		HolderID:      "sb-1",
		Subpath:       "/",
		CreatedAtNs:   100,
		HeartbeatAtNs: 100,
		ExpiresAtNs:   500,
	})
	if err != nil || mRW.ID != "mnt-rw-1" || mRW.Subpath != "/" {
		t.Fatalf("InsertMount rw = (%+v, %v)", mRW, err)
	}
	if _, err := q.InsertMount(ctx, sqlcgen.InsertMountParams{
		ID:            "mnt-rw-2",
		VolumeID:      "vol-1",
		Branch:        "main",
		Mode:          "rw",
		HolderKind:    "sandbox",
		HolderID:      "sb-2",
		Subpath:       "/",
		CreatedAtNs:   101,
		HeartbeatAtNs: 101,
		ExpiresAtNs:   500,
	}); err == nil {
		t.Fatalf("expected unique violation on second rw mount")
	} else {
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("second rw mount err = %v, want 23505", err)
		}
	}
	if _, err := q.InsertMount(ctx, sqlcgen.InsertMountParams{
		ID:            "mnt-ro-1",
		VolumeID:      "vol-1",
		Branch:        "main",
		Mode:          "ro",
		HolderKind:    "fuse",
		HolderID:      "fuse-1",
		Subpath:       "/app",
		CreatedAtNs:   102,
		HeartbeatAtNs: 102,
		ExpiresAtNs:   200,
	}); err != nil {
		t.Fatalf("InsertMount ro = %v", err)
	}

	gotMount, err := q.GetMount(ctx, "mnt-rw-1")
	if err != nil || gotMount.HolderID != "sb-1" || gotMount.Subpath != "/" {
		t.Fatalf("GetMount = (%+v, %v)", gotMount, err)
	}
	gotRO, err := q.GetMount(ctx, "mnt-ro-1")
	if err != nil || gotRO.Subpath != "/app" {
		t.Fatalf("GetMount ro = (%+v, %v)", gotRO, err)
	}
	otherKindCount, err := q.CountActiveBranchMountsOtherKind(ctx, sqlcgen.CountActiveBranchMountsOtherKindParams{
		VolumeID:    "vol-1",
		Branch:      "main",
		HolderKind:  "fuse",
		ExpiresAtNs: 150,
	})
	if err != nil || otherKindCount != 1 {
		t.Fatalf("CountActiveBranchMountsOtherKind(fuse) = (%d, %v), want (1, nil)", otherKindCount, err)
	}
	otherKindCountAfterExp, err := q.CountActiveBranchMountsOtherKind(ctx, sqlcgen.CountActiveBranchMountsOtherKindParams{
		VolumeID:    "vol-1",
		Branch:      "main",
		HolderKind:  "sandbox",
		ExpiresAtNs: 250,
	})
	if err != nil || otherKindCountAfterExp != 0 {
		t.Fatalf("CountActiveBranchMountsOtherKind(sandbox after ro exp) = (%d, %v), want (0, nil)", otherKindCountAfterExp, err)
	}
	hbMount, err := q.HeartbeatMount(ctx, sqlcgen.HeartbeatMountParams{
		ID:            "mnt-rw-1",
		HeartbeatAtNs: 250,
		ExpiresAtNs:   800,
	})
	if err != nil || hbMount.ExpiresAtNs != 800 {
		t.Fatalf("HeartbeatMount = (%+v, %v)", hbMount, err)
	}
	volMountCount, err := q.CountActiveVolumeMounts(ctx, sqlcgen.CountActiveVolumeMountsParams{VolumeID: "vol-1", ExpiresAtNs: 250})
	if err != nil || volMountCount != 1 {
		t.Fatalf("CountActiveVolumeMounts = (%d, %v), want (1, nil)", volMountCount, err)
	}
	branchMountCount, err := q.CountActiveBranchMounts(ctx, sqlcgen.CountActiveBranchMountsParams{VolumeID: "vol-1", Branch: "main", ExpiresAtNs: 250})
	if err != nil || branchMountCount != 1 {
		t.Fatalf("CountActiveBranchMounts = (%d, %v), want (1, nil)", branchMountCount, err)
	}
	activeMounts, err := q.ListVolumeMounts(ctx, sqlcgen.ListVolumeMountsParams{VolumeID: "vol-1", ExpiresAtNs: 250})
	if err != nil || len(activeMounts) != 1 || activeMounts[0].ID != "mnt-rw-1" {
		t.Fatalf("ListVolumeMounts = (%+v, %v)", activeMounts, err)
	}
	deletedExpired, err := q.DeleteExpiredMounts(ctx, 250)
	if err != nil || deletedExpired != 1 {
		t.Fatalf("DeleteExpiredMounts = (%d, %v), want (1, nil)", deletedExpired, err)
	}
	deletedMount, err := q.DeleteMount(ctx, "mnt-rw-1")
	if err != nil || deletedMount != 1 {
		t.Fatalf("DeleteMount = (%d, %v), want (1, nil)", deletedMount, err)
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
	if _, err := qtx.GetCommitForUpdate(ctx, sqlcgen.GetCommitForUpdateParams{VolumeID: "vol-1", ID: "c0"}); err != nil {
		t.Fatalf("GetCommitForUpdate: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit tx: %v", err)
	}

	collectLayerIDs := func(rows []sqlcgen.DeleteUnreachableCommitsRow) []string {
		out := make([]string, len(rows))
		for i, r := range rows {
			out[i] = r.LayerID
		}
		slices.Sort(out)
		return out
	}

	reclaimed, err := q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits: %v", err)
	}
	if got := collectLayerIDs(reclaimed); !slices.Equal(got, []string{"layer-o1", "layer-o2"}) {
		t.Fatalf("DeleteUnreachableCommits = %v, want [layer-o1 layer-o2]", got)
	}

	n, err = q.DeleteBranch(ctx, sqlcgen.DeleteBranchParams{VolumeID: "vol-1", Name: "feature"})
	if err != nil || n != 1 {
		t.Fatalf("DeleteBranch feature = (%d, %v), want (1, nil)", n, err)
	}
	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits after deleting feature: %v", err)
	}
	if got := collectLayerIDs(reclaimed); !slices.Equal(got, []string{"layer-f2"}) {
		t.Fatalf("reclaimed after feature delete = %v, want [layer-f2]", got)
	}

	n, err = q.DeleteTag(ctx, sqlcgen.DeleteTagParams{VolumeID: "vol-1", Name: "v1"})
	if err != nil || n != 1 {
		t.Fatalf("DeleteTag v1 = (%d, %v), want (1, nil)", n, err)
	}
	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits after deleting tag: %v", err)
	}
	if got := collectLayerIDs(reclaimed); !slices.Equal(got, []string{"layer-t1"}) {
		t.Fatalf("reclaimed after tag delete = %v, want [layer-t1]", got)
	}

	updatedBranch, err := q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
		VolumeID:     "vol-1",
		Name:         "main",
		CommitID:     "c0",
		UpperLayerID: "upper-vol1-main-3",
		UpperBytes:   1,
		UpperFiles:   1,
		UpperDirty:   false,
		UpdatedAtNs:  20,
	})
	if err != nil || updatedBranch.CommitID != "c0" || updatedBranch.UpperLayerID != "upper-vol1-main-3" {
		t.Fatalf("UpdateBranchHead = (%+v, %v)", updatedBranch, err)
	}
	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits after reset: %v", err)
	}
	if got := collectLayerIDs(reclaimed); !slices.Equal(got, []string{"layer-c1", "layer-f1", "layer-m1"}) {
		t.Fatalf("reclaimed after reset = %v, want [layer-c1 layer-f1 layer-m1]", got)
	}

	remainingLayers, err := q.ListVolumeLayersForReclaim(ctx, "vol-1")
	if err != nil || len(remainingLayers) != 1 || remainingLayers[0].LayerID != "layer-c0" || remainingLayers[0].CacheTaskID != "task-c0" {
		t.Fatalf("ListVolumeLayersForReclaim vol-1 = (%+v, %v)", remainingLayers, err)
	}
	remainingCommits, err := q.ListVolumeCommits(ctx, "vol-1")
	if err != nil || len(remainingCommits) != 1 || remainingCommits[0].ID != "c0" {
		t.Fatalf("ListVolumeCommits vol-1 = (%+v, %v)", remainingCommits, err)
	}

	v2Layers, err := q.ListVolumeLayersForReclaim(ctx, "vol-2")
	if err != nil || len(v2Layers) != 1 || v2Layers[0].LayerID != "layer-v2-c0" {
		t.Fatalf("ListVolumeLayersForReclaim vol-2 = (%+v, %v)", v2Layers, err)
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

func TestLayerCacheQueriesAndConstraints(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	q := sqlcgen.New(pool)

	rows, err := q.InsertLayerCacheEntry(ctx, sqlcgen.InsertLayerCacheEntryParams{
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
		t.Fatalf("InsertLayerCacheEntry = (%d, %v), want (1, nil)", rows, err)
	}

	dupRows, err := q.InsertLayerCacheEntry(ctx, sqlcgen.InsertLayerCacheEntryParams{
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
		t.Fatalf("duplicate InsertLayerCacheEntry = (%d, %v), want (0, nil)", dupRows, err)
	}

	got, err := q.GetLayerCacheEntry(ctx, "layer-1")
	if err != nil {
		t.Fatalf("GetLayerCacheEntry: %v", err)
	}
	if got.LayerID != "layer-1" || got.InodeCount != 3 || got.Ext4DiskSizeBytes != 128<<20 {
		t.Fatalf("unexpected entry: %+v", got)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	tq := sqlcgen.New(tx)
	if _, err := tq.GetLayerCacheEntryForShare(ctx, "layer-1"); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("GetLayerCacheEntryForShare: %v", err)
	}
	if _, err := tq.GetLayerCacheEntryForUpdate(ctx, "layer-1"); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("GetLayerCacheEntryForUpdate: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := q.IncLayerCacheObjectRefs(ctx, sqlcgen.IncLayerCacheObjectRefsParams{
		ObjectKeys: []string{"k1", "k2"},
		Deltas:     []int64{2, 1},
	}); err != nil {
		t.Fatalf("IncLayerCacheObjectRefs: %v", err)
	}

	zeroed, err := q.DecLayerCacheObjectRefs(ctx, sqlcgen.DecLayerCacheObjectRefsParams{
		ObjectKeys: []string{"k1", "k2"},
		Deltas:     []int64{1, 1},
	})
	if err != nil {
		t.Fatalf("DecLayerCacheObjectRefs: %v", err)
	}
	if len(zeroed) != 1 || zeroed[0] != "k2" {
		t.Fatalf("zeroed = %v, want [k2]", zeroed)
	}

	if err := q.InsertLayerCachePendingObjectDeletes(ctx, sqlcgen.InsertLayerCachePendingObjectDeletesParams{
		CreatedAtNs: 5000,
		ObjectKeys:  zeroed,
	}); err != nil {
		t.Fatalf("InsertLayerCachePendingObjectDeletes: %v", err)
	}
	pending, err := q.ListLayerCachePendingObjectDeletes(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].ObjectKey != "k2" {
		t.Fatalf("ListLayerCachePendingObjectDeletes = (%+v, %v)", pending, err)
	}
	if err := q.DeleteLayerCachePendingObjectDeletes(ctx, []string{"k2"}); err != nil {
		t.Fatalf("DeleteLayerCachePendingObjectDeletes: %v", err)
	}
	pending, err = q.ListLayerCachePendingObjectDeletes(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("ListLayerCachePendingObjectDeletes after delete = (%+v, %v)", pending, err)
	}

	delRows, err := q.DeleteLayerCacheEntry(ctx, "layer-1")
	if err != nil || delRows != 1 {
		t.Fatalf("DeleteLayerCacheEntry = (%d, %v), want (1, nil)", delRows, err)
	}
}
