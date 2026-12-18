package metadata_test

import (
	"context"
	"errors"
	"os"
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
	if count != 2 {
		t.Fatalf("schema_migrations count = %d, want 2", count)
	}
}

func TestMigration0002Backfill(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	raw0001, err := os.ReadFile("sql/migrations/0001_create_oci.sql")
	if err != nil {
		t.Fatalf("read 0001 migration: %v", err)
	}

	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS oci`); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS oci.schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	if _, err := pool.Exec(ctx, string(raw0001)); err != nil {
		t.Fatalf("apply 0001: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO oci.schema_migrations (version) VALUES ('0001_create_oci.sql')`); err != nil {
		t.Fatalf("record 0001: %v", err)
	}

	seedStatements := []string{
		`INSERT INTO oci.chain_layers (chain_id, parent_chain_id, diff_id, layer_id, usage_bytes, usage_files, created_at_ns) VALUES
			('sha256:c0', NULL, 'sha256:d0', 'layer-c0', 100, 1, 10),
			('sha256:c1', 'sha256:c0', 'sha256:d1', 'layer-c1', 200, 2, 20),
			('sha256:c2', 'sha256:c1', 'sha256:d2', 'layer-c2', 300, 3, 30),
			('sha256:c1b', 'sha256:c0', 'sha256:d1b', 'layer-c1b', 150, 2, 25),
			('sha256:o0', NULL, 'sha256:do0', 'layer-o0', 50, 1, 40),
			('sha256:o1', 'sha256:o0', 'sha256:do1', 'layer-o1', 60, 1, 50)`,
		`INSERT INTO oci.images (digest, config_digest, media_type, os, arch, variant, top_chain_id, diff_ids, chain_ids, config_json, manifest_size, created_at_ns, pulled_at_ns) VALUES
			('sha256:img-a', 'sha256:cfg-a', 'application/vnd.oci.image.manifest.v1+json', 'linux', 'amd64', '', 'sha256:c2', ARRAY['sha256:d0','sha256:d1','sha256:d2'], ARRAY['sha256:c0','sha256:c1','sha256:c2'], '{}'::jsonb, 128, 100, 100),
			('sha256:img-b', 'sha256:cfg-b', 'application/vnd.oci.image.manifest.v1+json', 'linux', 'amd64', '', 'sha256:c1b', ARRAY['sha256:d0','sha256:d1b'], ARRAY['sha256:c0','sha256:c1b'], '{}'::jsonb, 128, 100, 100),
			('sha256:img-c', 'sha256:cfg-c', 'application/vnd.oci.image.manifest.v1+json', 'linux', 'amd64', '', 'sha256:c2', ARRAY['sha256:d0','sha256:d1','sha256:d2'], ARRAY['sha256:c0','sha256:c1','sha256:c2'], '{}'::jsonb, 128, 100, 100)`,
		`INSERT INTO oci.inflight_layers (layer_id, owner_id, created_at_ns) VALUES
			('inf-legacy-1', 'old-owner', 100),
			('inf-legacy-2', 'old-owner', 200)`,
	}
	for _, stmt := range seedStatements {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("seed pre-0002 data: %v", err)
		}
	}

	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate 0002 failed: %v", err)
	}

	var migCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM oci.schema_migrations`).Scan(&migCount); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if migCount != 2 {
		t.Fatalf("schema_migrations count = %d, want 2", migCount)
	}

	q := sqlcgen.New(pool)
	wantRefs := map[string]int64{
		"sha256:c0":  2,
		"sha256:c1":  1,
		"sha256:c2":  2,
		"sha256:c1b": 1,
		"sha256:o0":  1,
		"sha256:o1":  0,
	}
	for chainID, want := range wantRefs {
		cl, err := q.GetChainLayer(ctx, chainID)
		if err != nil {
			t.Fatalf("GetChainLayer %s: %v", chainID, err)
		}
		if cl.RefCount != want {
			t.Fatalf("chain %s ref_count = %d, want %d", chainID, cl.RefCount, want)
		}
	}

	zeroRefs, err := q.ListZeroRefChainLayers(ctx)
	if err != nil || !slices.Equal(zeroRefs, []string{"sha256:o1"}) {
		t.Fatalf("ListZeroRefChainLayers = (%v, %v), want [sha256:o1]", zeroRefs, err)
	}

	inflight, err := q.ListAllInflightLayers(ctx)
	if err != nil || !slices.Equal(inflight, []string{"inf-legacy-1", "inf-legacy-2"}) {
		t.Fatalf("ListAllInflightLayers = (%v, %v), want [inf-legacy-1 inf-legacy-2]", inflight, err)
	}

	var ownerColCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = 'oci' AND table_name = 'inflight_layers' AND column_name = 'owner_id'`).Scan(&ownerColCount); err != nil {
		t.Fatalf("check owner_id dropped: %v", err)
	}
	if ownerColCount != 0 {
		t.Fatalf("owner_id column still exists on oci.inflight_layers")
	}

	var idxCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'oci' AND tablename = 'chain_layers' AND indexname = 'idx_oci_chain_layers_zero_ref'`).Scan(&idxCount); err != nil {
		t.Fatalf("check zero_ref index: %v", err)
	}
	if idxCount != 1 {
		t.Fatalf("idx_oci_chain_layers_zero_ref count = %d, want 1", idxCount)
	}
}

func TestQueriesCatalogAndRefCount(t *testing.T) {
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
		if row.RefCount != 0 {
			t.Fatalf("new chain %s ref_count = %d, want 0", chainID, row.RefCount)
		}
		if parentID != "" {
			if err := q.IncChainLayerRef(ctx, parentID); err != nil {
				t.Fatalf("IncChainLayerRef %s: %v", parentID, err)
			}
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

	if _, err := q.DecChainLayerRef(ctx, "sha256:c0"); err == nil {
		t.Fatalf("expected CHECK violation when decrementing ref_count below 0")
	}

	insertChain("sha256:c1", "sha256:c0", "sha256:d1", "layer-c1", 250, 5, 20)
	insertChain("sha256:c2", "sha256:c1", "sha256:d2", "layer-c2", 400, 9, 30)
	insertChain("sha256:c1b", "sha256:c0", "sha256:d1b", "layer-c1b", 220, 4, 25)

	insertChain("sha256:z-early", "", "sha256:dz0", "layer-z0", 50, 1, 40)
	insertChain("sha256:z-late-b", "", "sha256:dz1", "layer-z1", 60, 2, 50)
	insertChain("sha256:z-late-a", "", "sha256:dz2", "layer-z2", 70, 3, 50)

	gotC0, err := q.GetChainLayer(ctx, "sha256:c0")
	if err != nil || gotC0.RefCount != 2 {
		t.Fatalf("GetChainLayer c0 = (%+v, %v), want ref_count=2", gotC0, err)
	}
	gotC2, err := q.GetChainLayer(ctx, "sha256:c2")
	if err != nil || !gotC2.ParentChainID.Valid || gotC2.ParentChainID.String != "sha256:c1" || gotC2.UsageBytes != 400 || gotC2.UsageFiles != 9 || gotC2.RefCount != 0 {
		t.Fatalf("GetChainLayer c2 = (%+v, %v)", gotC2, err)
	}

	zeroRefs, err := q.ListZeroRefChainLayers(ctx)
	wantZeroRefs := []string{"sha256:z-late-a", "sha256:z-late-b", "sha256:z-early", "sha256:c2", "sha256:c1b"}
	if err != nil || !slices.Equal(zeroRefs, wantZeroRefs) {
		t.Fatalf("ListZeroRefChainLayers = (%v, %v), want %v", zeroRefs, err, wantZeroRefs)
	}

	if _, err := q.DeleteChainLayerIfZeroRef(ctx, "sha256:c0"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("DeleteChainLayerIfZeroRef non-zero err = %v, want pgx.ErrNoRows", err)
	}
	for _, zID := range []string{"sha256:z-early", "sha256:z-late-a", "sha256:z-late-b"} {
		delRow, err := q.DeleteChainLayerIfZeroRef(ctx, zID)
		if err != nil || delRow.ParentChainID.Valid || delRow.LayerID == "" {
			t.Fatalf("DeleteChainLayerIfZeroRef %s = (%+v, %v)", zID, delRow, err)
		}
	}
	if _, err := q.DeleteChainLayerIfZeroRef(ctx, "sha256:z-early"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("DeleteChainLayerIfZeroRef missing err = %v, want pgx.ErrNoRows", err)
	}

	insertImage := func(digest, topChain string, diffIDs, chainIDs []string, arch string, pulledAt int64) sqlcgen.OciImage {
		t.Helper()
		img, err := q.InsertImage(ctx, sqlcgen.InsertImageParams{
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
			t.Fatalf("InsertImage %s: %v", digest, err)
		}
		if err := q.IncChainLayerRef(ctx, topChain); err != nil {
			t.Fatalf("IncChainLayerRef %s: %v", topChain, err)
		}
		return img
	}

	insertImage("sha256:img-a", "sha256:c2", []string{"sha256:d0", "sha256:d1", "sha256:d2"}, []string{"sha256:c0", "sha256:c1", "sha256:c2"}, "amd64", 100)
	insertImage("sha256:img-b", "sha256:c1b", []string{"sha256:d0", "sha256:d1b"}, []string{"sha256:c0", "sha256:c1b"}, "arm64", 200)
	insertImage("sha256:img-c", "sha256:c2", []string{"sha256:d0", "sha256:d1", "sha256:d2"}, []string{"sha256:c0", "sha256:c1", "sha256:c2"}, "amd64", 200)

	if _, err := q.InsertImage(ctx, sqlcgen.InsertImageParams{
		Digest:       "sha256:img-a",
		ConfigDigest: "sha256:cfg-dup",
		MediaType:    "application/vnd.oci.image.manifest.v1+json",
		Os:           "linux",
		Arch:         "amd64",
		Variant:      "",
		TopChainID:   "sha256:c2",
		DiffIds:      []string{"sha256:d0"},
		ChainIds:     []string{"sha256:c0"},
		ConfigJson:   []byte(`{}`),
		ManifestSize: 512,
		CreatedAtNs:  100,
		PulledAtNs:   999,
	}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("duplicate InsertImage err = %v, want pgx.ErrNoRows", err)
	}

	touchedImgA, err := q.TouchImagePulledAt(ctx, sqlcgen.TouchImagePulledAtParams{
		Digest:     "sha256:img-a",
		PulledAtNs: 300,
	})
	if err != nil || touchedImgA.PulledAtNs != 300 {
		t.Fatalf("TouchImagePulledAt = (%+v, %v), want PulledAtNs=300", touchedImgA, err)
	}
	if _, err := q.TouchImagePulledAt(ctx, sqlcgen.TouchImagePulledAtParams{
		Digest:     "sha256:missing",
		PulledAtNs: 300,
	}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("TouchImagePulledAt missing err = %v, want pgx.ErrNoRows", err)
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

	dangling, err := q.ListDanglingImages(ctx)
	if err != nil || !slices.Equal(dangling, []string{"sha256:img-c"}) {
		t.Fatalf("ListDanglingImages = (%v, %v), want [sha256:img-c]", dangling, err)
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

	dangling, err = q.ListDanglingImages(ctx)
	if err != nil || !slices.Equal(dangling, []string{"sha256:img-b", "sha256:img-c"}) {
		t.Fatalf("ListDanglingImages after untag = (%v, %v), want [sha256:img-b sha256:img-c]", dangling, err)
	}

	cascadeDelete := func(digest string) []string {
		t.Helper()
		topChainID, err := q.DeleteImage(ctx, digest)
		if err != nil {
			t.Fatalf("DeleteImage %s: %v", digest, err)
		}
		var deletedLayers []string
		cur := topChainID
		for cur != "" {
			dec, err := q.DecChainLayerRef(ctx, cur)
			if err != nil {
				t.Fatalf("DecChainLayerRef %s: %v", cur, err)
			}
			if dec.RefCount > 0 {
				break
			}
			del, err := q.DeleteChainLayerIfZeroRef(ctx, cur)
			if err != nil {
				t.Fatalf("DeleteChainLayerIfZeroRef %s: %v", cur, err)
			}
			deletedLayers = append(deletedLayers, del.LayerID)
			if del.ParentChainID.Valid {
				cur = del.ParentChainID.String
			} else {
				cur = ""
			}
		}
		return deletedLayers
	}

	if got := cascadeDelete("sha256:img-c"); len(got) != 0 {
		t.Fatalf("cascadeDelete img-c deleted %v, want none (c2 still held by img-a)", got)
	}
	if got := cascadeDelete("sha256:img-b"); !slices.Equal(got, []string{"layer-c1b"}) {
		t.Fatalf("cascadeDelete img-b deleted %v, want [layer-c1b]", got)
	}

	if _, err := q.DeleteImage(ctx, "sha256:img-b"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("DeleteImage missing err = %v, want pgx.ErrNoRows", err)
	}

	deletedByImg, err := q.DeleteTagsByImage(ctx, "sha256:img-a")
	if err != nil || deletedByImg != 2 {
		t.Fatalf("DeleteTagsByImage img-a = (%d, %v), want (2, nil)", deletedByImg, err)
	}
	if got := cascadeDelete("sha256:img-a"); !slices.Equal(got, []string{"layer-c2", "layer-c1", "layer-c0"}) {
		t.Fatalf("cascadeDelete img-a deleted %v, want [layer-c2 layer-c1 layer-c0]", got)
	}

	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-b", CreatedAtNs: 200}); err != nil {
		t.Fatalf("InsertInflightLayer inf-b: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-b", CreatedAtNs: 999}); err != nil {
		t.Fatalf("InsertInflightLayer duplicate should be no-op: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-a2", CreatedAtNs: 100}); err != nil {
		t.Fatalf("InsertInflightLayer inf-a2: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-a1", CreatedAtNs: 100}); err != nil {
		t.Fatalf("InsertInflightLayer inf-a1: %v", err)
	}
	if err := q.InsertInflightLayer(ctx, sqlcgen.InsertInflightLayerParams{LayerID: "inf-del", CreatedAtNs: 50}); err != nil {
		t.Fatalf("InsertInflightLayer inf-del: %v", err)
	}
	if err := q.DeleteInflightLayer(ctx, "inf-del"); err != nil {
		t.Fatalf("DeleteInflightLayer: %v", err)
	}

	inflight, err := q.ListAllInflightLayers(ctx)
	wantInflight := []string{"inf-a1", "inf-a2", "inf-b"}
	if err != nil || !slices.Equal(inflight, wantInflight) {
		t.Fatalf("ListAllInflightLayers = (%v, %v), want %v", inflight, err, wantInflight)
	}
}
