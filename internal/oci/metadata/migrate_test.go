package metadata_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/oci/metadata"
	"github.com/starsrc/bowl/internal/oci/metadata/sqlcgen"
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
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM oci.schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("schema_migrations count = %d, want 1", count)
	}
}

func TestQueriesCatalogAndGC(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	q := sqlcgen.New(pool)

	insertChain := func(chainID, parentID, diffID, layerID string, bytes, files, ts int64) sqlcgen.OciChainLayer {
		t.Helper()
		var parent pgtype.Text
		if parentID != "" {
			parent = pgtype.Text{String: parentID, Valid: true}
		}
		row, err := q.InsertChainLayer(ctx, sqlcgen.InsertChainLayerParams{
			ChainID:       chainID,
			ParentChainID: parent,
			DiffID:        diffID,
			LayerID:       layerID,
			UsageBytes:    bytes,
			UsageFiles:    files,
			CreatedAtNs:   ts,
		})
		if err != nil {
			t.Fatalf("InsertChainLayer %s: %v", chainID, err)
		}
		return row
	}

	c0 := insertChain("sha256:c0", "", "sha256:d0", "layer-c0", 100, 2, 10)
	if c0.ParentChainID.Valid || c0.LayerID != "layer-c0" {
		t.Fatalf("unexpected c0: %+v", c0)
	}
	if _, err := q.InsertChainLayer(ctx, sqlcgen.InsertChainLayerParams{
		ChainID:     "sha256:c0",
		DiffID:      "sha256:d0",
		LayerID:     "layer-c0-dup",
		UsageBytes:  100,
		UsageFiles:  2,
		CreatedAtNs: 11,
	}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("duplicate InsertChainLayer err = %v, want pgx.ErrNoRows", err)
	}

	if _, err := q.InsertChainLayer(ctx, sqlcgen.InsertChainLayerParams{
		ChainID:     "sha256:neg",
		DiffID:      "sha256:dneg",
		LayerID:     "layer-neg",
		UsageBytes:  -1,
		UsageFiles:  0,
		CreatedAtNs: 11,
	}); err == nil {
		t.Fatalf("expected CHECK violation for negative usage_bytes")
	}

	insertChain("sha256:c1", "sha256:c0", "sha256:d1", "layer-c1", 250, 5, 20)
	insertChain("sha256:c2", "sha256:c1", "sha256:d2", "layer-c2", 400, 9, 30)
	insertChain("sha256:c1b", "sha256:c0", "sha256:d1b", "layer-c1b", 220, 4, 25)

	insertChain("sha256:o0", "", "sha256:do0", "layer-o0", 50, 1, 40)
	insertChain("sha256:o1", "sha256:o0", "sha256:do1", "layer-o1", 60, 2, 41)
	insertChain("sha256:o2", "sha256:o1", "sha256:do2", "layer-o2", 70, 3, 42)

	insertChain("sha256:p0", "", "sha256:dp0", "layer-p0", 80, 1, 50)
	insertChain("sha256:p1", "sha256:p0", "sha256:dp1", "layer-p1", 90, 2, 51)

	gotC2, err := q.GetChainLayer(ctx, "sha256:c2")
	if err != nil || !gotC2.ParentChainID.Valid || gotC2.ParentChainID.String != "sha256:c1" || gotC2.UsageBytes != 400 || gotC2.UsageFiles != 9 {
		t.Fatalf("GetChainLayer c2 = (%+v, %v)", gotC2, err)
	}

	upsertImage := func(digest, topChain string, diffIDs, chainIDs []string, arch string, pulledAt int64) sqlcgen.OciImage {
		t.Helper()
		img, err := q.UpsertImage(ctx, sqlcgen.UpsertImageParams{
			Digest:       digest,
			ConfigDigest: "sha256:cfg-" + digest,
			MediaType:    "application/vnd.oci.image.manifest.v1+json",
			Os:           "linux",
			Arch:         arch,
			Variant:      "",
			TopChainID:   topChain,
			DiffIds:      diffIDs,
			ChainIds:     chainIDs,
			ConfigJson:   []byte(`{"Env":["PATH=/usr/bin"]}`),
			ManifestSize: 512,
			CreatedAtNs:  100,
			PulledAtNs:   pulledAt,
		})
		if err != nil {
			t.Fatalf("UpsertImage %s: %v", digest, err)
		}
		return img
	}

	upsertImage("sha256:img-a", "sha256:c2", []string{"sha256:d0", "sha256:d1", "sha256:d2"}, []string{"sha256:c0", "sha256:c1", "sha256:c2"}, "amd64", 100)
	upsertImage("sha256:img-b", "sha256:c1b", []string{"sha256:d0", "sha256:d1b"}, []string{"sha256:c0", "sha256:c1b"}, "arm64", 200)
	upsertImage("sha256:img-c", "sha256:c2", []string{"sha256:d0", "sha256:d1", "sha256:d2"}, []string{"sha256:c0", "sha256:c1", "sha256:c2"}, "amd64", 200)

	updatedImgA := upsertImage("sha256:img-a", "sha256:c2", []string{"sha256:d0", "sha256:d1", "sha256:d2"}, []string{"sha256:c0", "sha256:c1", "sha256:c2"}, "amd64", 300)
	if updatedImgA.PulledAtNs != 300 {
		t.Fatalf("UpsertImage updated PulledAtNs = %d, want 300", updatedImgA.PulledAtNs)
	}

	gotImgA, err := q.GetImage(ctx, "sha256:img-a")
	if err != nil || gotImgA.LayerID != "layer-c2" || gotImgA.UsageBytes != 400 || gotImgA.UsageFiles != 9 || gotImgA.PulledAtNs != 300 {
		t.Fatalf("GetImage img-a = (%+v, %v)", gotImgA, err)
	}

	imgs, err := q.ListImages(ctx)
	if err != nil || len(imgs) != 3 {
		t.Fatalf("ListImages = (%+v, %v)", imgs, err)
	}
	if imgs[0].Digest != "sha256:img-a" || imgs[1].Digest != "sha256:img-b" || imgs[2].Digest != "sha256:img-c" {
		t.Fatalf("ListImages order = [%s, %s, %s], want [sha256:img-a, sha256:img-b, sha256:img-c]", imgs[0].Digest, imgs[1].Digest, imgs[2].Digest)
	}

	if _, err := q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
		Ref:         "index.docker.io/library/alpine:latest",
		Os:          "linux",
		Arch:        "amd64",
		Variant:     "",
		ImageDigest: "sha256:img-c",
		UpdatedAtNs: 10,
	}); err != nil {
		t.Fatalf("UpsertTag alpine amd64: %v", err)
	}
	tagUpdated, err := q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
		Ref:         "index.docker.io/library/alpine:latest",
		Os:          "linux",
		Arch:        "amd64",
		Variant:     "",
		ImageDigest: "sha256:img-a",
		UpdatedAtNs: 20,
	})
	if err != nil || tagUpdated.ImageDigest != "sha256:img-a" || tagUpdated.UpdatedAtNs != 20 {
		t.Fatalf("UpsertTag update = (%+v, %v)", tagUpdated, err)
	}
	if _, err := q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
		Ref:         "index.docker.io/library/alpine:latest",
		Os:          "linux",
		Arch:        "arm64",
		Variant:     "",
		ImageDigest: "sha256:img-a",
		UpdatedAtNs: 25,
	}); err != nil {
		t.Fatalf("UpsertTag alpine arm64: %v", err)
	}
	if _, err := q.UpsertTag(ctx, sqlcgen.UpsertTagParams{
		Ref:         "ghcr.io/bowl/app:v1",
		Os:          "linux",
		Arch:        "amd64",
		Variant:     "",
		ImageDigest: "sha256:img-b",
		UpdatedAtNs: 30,
	}); err != nil {
		t.Fatalf("UpsertTag app v1: %v", err)
	}

	gotTag, err := q.GetTag(ctx, sqlcgen.GetTagParams{
		Ref:     "index.docker.io/library/alpine:latest",
		Os:      "linux",
		Arch:    "amd64",
		Variant: "",
	})
	if err != nil || gotTag.ImageDigest != "sha256:img-a" {
		t.Fatalf("GetTag = (%+v, %v)", gotTag, err)
	}

	allTags, err := q.ListTags(ctx)
	if err != nil || len(allTags) != 3 {
		t.Fatalf("ListTags = (%+v, %v)", allTags, err)
	}
	if allTags[0].Ref != "ghcr.io/bowl/app:v1" || allTags[1].Arch != "amd64" || allTags[2].Arch != "arm64" {
		t.Fatalf("ListTags order unexpected: %+v", allTags)
	}

	imgATags, err := q.ListTagsByImage(ctx, "sha256:img-a")
	if err != nil || len(imgATags) != 2 {
		t.Fatalf("ListTagsByImage img-a = (%+v, %v)", imgATags, err)
	}

	cntA, err := q.CountTagsByImage(ctx, "sha256:img-a")
	if err != nil || cntA != 2 {
		t.Fatalf("CountTagsByImage img-a = (%d, %v), want 2", cntA, err)
	}

	if _, err := q.DeleteImage(ctx, "sha256:img-a"); err == nil {
		t.Fatalf("DeleteImage on tagged image should fail FK constraint")
	}

	deletedTagRows, err := q.DeleteTag(ctx, sqlcgen.DeleteTagParams{
		Ref:     "ghcr.io/bowl/app:v1",
		Os:      "linux",
		Arch:    "amd64",
		Variant: "",
	})
	if err != nil || deletedTagRows != 1 {
		t.Fatalf("DeleteTag = (%d, %v), want (1, nil)", deletedTagRows, err)
	}
	deletedMissing, err := q.DeleteTag(ctx, sqlcgen.DeleteTagParams{
		Ref:     "ghcr.io/bowl/app:v1",
		Os:      "linux",
		Arch:    "amd64",
		Variant: "",
	})
	if err != nil || deletedMissing != 0 {
		t.Fatalf("DeleteTag missing = (%d, %v), want (0, nil)", deletedMissing, err)
	}

	deletedImgs, err := q.DeleteUnreferencedImages(ctx, []string{"sha256:img-b"})
	if err != nil || !slices.Equal(deletedImgs, []string{"sha256:img-c"}) {
		t.Fatalf("DeleteUnreferencedImages with pin = (%v, %v), want [sha256:img-c]", deletedImgs, err)
	}

	deletedImgs, err = q.DeleteUnreferencedImages(ctx, nil)
	if err != nil || !slices.Equal(deletedImgs, []string{"sha256:img-b"}) {
		t.Fatalf("DeleteUnreferencedImages nil pins = (%v, %v), want [sha256:img-b]", deletedImgs, err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx: %v", err)
	}
	reclaimedLayers, err := q.WithTx(tx).DeleteOrphanChainLayers(ctx, []string{"sha256:p1"})
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("DeleteOrphanChainLayers with pin: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit DeleteOrphanChainLayers tx: %v", err)
	}
	slices.Sort(reclaimedLayers)
	wantReclaimed := []string{"layer-c1b", "layer-o0", "layer-o1", "layer-o2"}
	if !slices.Equal(reclaimedLayers, wantReclaimed) {
		t.Fatalf("DeleteOrphanChainLayers = %v, want %v", reclaimedLayers, wantReclaimed)
	}

	for _, kept := range []string{"sha256:c0", "sha256:c1", "sha256:c2", "sha256:p0", "sha256:p1"} {
		if _, err := q.GetChainLayer(ctx, kept); err != nil {
			t.Fatalf("expected kept chain layer %s, got err: %v", kept, err)
		}
	}

	reclaimedPinned, err := q.DeleteOrphanChainLayers(ctx, nil)
	if err != nil {
		t.Fatalf("DeleteOrphanChainLayers nil pins: %v", err)
	}
	slices.Sort(reclaimedPinned)
	if !slices.Equal(reclaimedPinned, []string{"layer-p0", "layer-p1"}) {
		t.Fatalf("DeleteOrphanChainLayers nil pins = %v, want [layer-p0 layer-p1]", reclaimedPinned)
	}

	deletedByImg, err := q.DeleteTagsByImage(ctx, "sha256:img-a")
	if err != nil || deletedByImg != 2 {
		t.Fatalf("DeleteTagsByImage img-a = (%d, %v), want (2, nil)", deletedByImg, err)
	}
	deletedImgRows, err := q.DeleteImage(ctx, "sha256:img-a")
	if err != nil || deletedImgRows != 1 {
		t.Fatalf("DeleteImage img-a = (%d, %v), want (1, nil)", deletedImgRows, err)
	}
	reclaimedAll, err := q.DeleteOrphanChainLayers(ctx, []string{})
	if err != nil {
		t.Fatalf("DeleteOrphanChainLayers all: %v", err)
	}
	slices.Sort(reclaimedAll)
	if !slices.Equal(reclaimedAll, []string{"layer-c0", "layer-c1", "layer-c2"}) {
		t.Fatalf("DeleteOrphanChainLayers all = %v, want [layer-c0 layer-c1 layer-c2]", reclaimedAll)
	}

	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-active-own", OwnerID: "owner-1", CreatedAtNs: 50}); err != nil {
		t.Fatalf("InsertInflightLayer inf-active-own: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-active-own", OwnerID: "owner-1", CreatedAtNs: 99}); err != nil {
		t.Fatalf("InsertInflightLayer duplicate should be no-op: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-stale-own", OwnerID: "owner-1", CreatedAtNs: 9999}); err != nil {
		t.Fatalf("InsertInflightLayer inf-stale-own: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-stale-old", OwnerID: "owner-2", CreatedAtNs: 100}); err != nil {
		t.Fatalf("InsertInflightLayer inf-stale-old: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-fresh-other", OwnerID: "owner-2", CreatedAtNs: 200}); err != nil {
		t.Fatalf("InsertInflightLayer inf-fresh-other: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-explicit", OwnerID: "owner-2", CreatedAtNs: 50}); err != nil {
		t.Fatalf("InsertInflightLayer inf-explicit: %v", err)
	}
	if err := q.DeleteInflightLayer(ctx, "inf-explicit"); err != nil {
		t.Fatalf("DeleteInflightLayer: %v", err)
	}

	stale, err := q.DeleteStaleInflightLayers(ctx, sqlcgen.DeleteStaleInflightLayersParams{
		ActiveLayerIds: []string{"inf-active-own"},
		OwnerID:        "owner-1",
		CutoffNs:       100,
	})
	if err != nil {
		t.Fatalf("DeleteStaleInflightLayers: %v", err)
	}
	slices.Sort(stale)
	if !slices.Equal(stale, []string{"inf-stale-old", "inf-stale-own"}) {
		t.Fatalf("DeleteStaleInflightLayers = %v, want [inf-stale-old inf-stale-own]", stale)
	}

	staleRest, err := q.DeleteStaleInflightLayers(ctx, sqlcgen.DeleteStaleInflightLayersParams{
		ActiveLayerIds: nil,
		OwnerID:        "owner-1",
		CutoffNs:       500,
	})
	if err != nil {
		t.Fatalf("DeleteStaleInflightLayers nil active: %v", err)
	}
	slices.Sort(staleRest)
	if !slices.Equal(staleRest, []string{"inf-active-own", "inf-fresh-other"}) {
		t.Fatalf("DeleteStaleInflightLayers nil active = %v, want [inf-active-own inf-fresh-other]", staleRest)
	}
}
