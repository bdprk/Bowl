package volume

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/task"
)

type recordingCacheDeleter struct {
	mu      sync.Mutex
	deleted []layer.LayerID
	onDel   func(ctx context.Context, id layer.LayerID) error
}

func (d *recordingCacheDeleter) Delete(ctx context.Context, layerID layer.LayerID) error {
	d.mu.Lock()
	fn := d.onDel
	d.deleted = append(d.deleted, layerID)
	d.mu.Unlock()
	if fn != nil {
		return fn(ctx, layerID)
	}
	return nil
}

func (d *recordingCacheDeleter) hasDeleted(layerID layer.LayerID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Contains(d.deleted, layerID)
}

type testEnv struct {
	pool         *pgxpool.Pool
	objects      objectstore.Store
	layers       layer.Store
	tasks        task.Store
	runner       *task.Runner
	cacheDeleter *recordingCacheDeleter
	store        *pgStore
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}

	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objStore,
	})
	if err != nil {
		t.Fatalf("layer.New() error = %v", err)
	}

	taskStore, err := task.New(ctx, task.Options{
		DB: pool,
	})
	if err != nil {
		t.Fatalf("task.New() error = %v", err)
	}

	volStore, err := New(ctx, Options{
		DB:     pool,
		Layers: layerStore,
		Tasks:  taskStore,
	})
	if err != nil {
		t.Fatalf("volume.New() error = %v", err)
	}

	cacheDeleter := &recordingCacheDeleter{}
	runner, err := task.NewRunner(task.RunnerOptions{
		DB:              pool,
		WorkerID:        "volume-test-reclaim",
		Concurrency:     2,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        5 * time.Second,
		ReclaimInterval: 50 * time.Millisecond,
		BaseBackoff:     10 * time.Millisecond,
		MaxBackoff:      50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner() error = %v", err)
	}
	if err := RegisterTaskHandlers(runner, layerStore, cacheDeleter); err != nil {
		t.Fatalf("RegisterTaskHandlers() error = %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start() error = %v", err)
	}

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Stop(stopCtx)
		_ = volStore.Close()
	})

	return &testEnv{
		pool:         pool,
		objects:      objStore,
		layers:       layerStore,
		tasks:        taskStore,
		runner:       runner,
		cacheDeleter: cacheDeleter,
		store:        volStore.(*pgStore),
	}
}

func (e *testEnv) countLayers(t *testing.T) int64 {
	t.Helper()
	var n int64
	if err := e.pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM layer.layers`).Scan(&n); err != nil {
		t.Fatalf("count layer.layers: %v", err)
	}
	return n
}

func (e *testEnv) waitReclaim() {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pending, err1 := e.tasks.List(context.Background(), task.ListFilter{
			Module: TaskModule,
			Kind:   TaskKindReclaimLayer,
			Status: task.StatusPending,
		})
		processing, err2 := e.tasks.List(context.Background(), task.ListFilter{
			Module: TaskModule,
			Kind:   TaskKindReclaimLayer,
			Status: task.StatusProcessing,
		})
		if err1 == nil && err2 == nil && len(pending) == 0 && len(processing) == 0 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func (e *testEnv) assertLayerMissing(t *testing.T, id layer.LayerID) {
	t.Helper()
	_, err := e.layers.StatLayer(context.Background(), id)
	if !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(%s) error = %v, want layer.ErrNotFound", id, err)
	}
}

func (e *testEnv) assertLayerExists(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.layers.StatLayer(context.Background(), id); err != nil {
		t.Fatalf("StatLayer(%s) unexpected error = %v", id, err)
	}
}

func (e *testEnv) mustReadFile(t *testing.T, volID VolumeID, ref, p string) string {
	t.Helper()
	got, err := e.store.ReadFile(context.Background(), volID, ref, p)
	if err != nil {
		t.Fatalf("ReadFile(%s, %s) error = %v", ref, p, err)
	}
	return string(got)
}

func (e *testEnv) mustNotExist(t *testing.T, volID VolumeID, ref, p string) {
	t.Helper()
	_, err := e.store.StatPath(context.Background(), volID, ref, p)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("StatPath(%s, %s) error = %v, want ErrNotFound", ref, p, err)
	}
}

func (e *testEnv) mustWriteAndCommit(t *testing.T, volID VolumeID, branch, p string, data []byte, wopts WritePathOptions, copts CommitOptions) Commit {
	t.Helper()
	ctx := context.Background()
	if err := e.store.WriteFile(ctx, volID, branch, p, data, wopts); err != nil {
		t.Fatalf("WriteFile(%s, %s) error = %v", branch, p, err)
	}
	c, err := e.store.Commit(ctx, volID, branch, copts)
	if err != nil {
		t.Fatalf("Commit(%s) error = %v", branch, err)
	}
	return c
}

func (e *testEnv) mustDeleteAndCommit(t *testing.T, volID VolumeID, branch, p string, copts CommitOptions) Commit {
	t.Helper()
	ctx := context.Background()
	if err := e.store.DeletePath(ctx, volID, branch, p); err != nil {
		t.Fatalf("DeletePath(%s, %s) error = %v", branch, p, err)
	}
	c, err := e.store.Commit(ctx, volID, branch, copts)
	if err != nil {
		t.Fatalf("Commit(%s) error = %v", branch, err)
	}
	return c
}

func TestValidationAndConstructorErrors(t *testing.T) {

	for _, bad := range []string{"", ".", "..", "a/b", "a b", strings.Repeat("a", MaxIDLength+1)} {
		if err := ValidateVolumeID(VolumeID(bad)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateVolumeID(%q) = %v, want ErrInvalidInput", bad, err)
		}
		if err := ValidateCommitID(CommitID(bad)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateCommitID(%q) = %v, want ErrInvalidInput", bad, err)
		}
		if err := ValidateMountID(MountID(bad)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateMountID(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}
	if id, err := GenerateVolumeID(); err != nil || ValidateVolumeID(id) != nil {
		t.Fatalf("GenerateVolumeID() = (%q, %v)", id, err)
	}
	if id, err := GenerateCommitID(); err != nil || ValidateCommitID(id) != nil {
		t.Fatalf("GenerateCommitID() = (%q, %v)", id, err)
	}
	if id, err := GenerateMountID(); err != nil || ValidateMountID(id) != nil {
		t.Fatalf("GenerateMountID() = (%q, %v)", id, err)
	}

	for _, bad := range []string{
		"", "HEAD", "/lead", "trail/", "a//b", "a..b", "a/./b", ".",
		"with space", "with\ttab", "with\nnewline", "bad\x00nul",
		string([]byte{0xff, 0xfe}), strings.Repeat("x", MaxRefNameLength+1),
	} {
		if err := ValidateRefName(bad); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateRefName(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}
	for _, good := range []string{"main", "feature/sub-1_0", "v1.2.3", "release/2026"} {
		if err := ValidateRefName(good); err != nil {
			t.Fatalf("ValidateRefName(%q) unexpected error: %v", good, err)
		}
	}

	cases := map[string]string{
		"":            "/",
		"/":           "/",
		"a/b":         "/a/b",
		"/a//b/":      "/a/b",
		"/a/b/../c":   "/a/c",
		"../../../x":  "/x",
		"///./sub///": "/sub",
	}
	for in, want := range cases {
		got, err := NormalizePath(in)
		if err != nil || got != want {
			t.Fatalf("NormalizePath(%q) = (%q, %v), want (%q, nil)", in, got, err, want)
		}
	}
	for _, bad := range []string{"a\x00b", string([]byte{0xff})} {
		if _, err := NormalizePath(bad); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NormalizePath(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}

	ce := &ConflictError{Conflicts: []Conflict{
		{Path: "/a", Reason: ConflictBothModified},
		{Path: "/b", Reason: ConflictTypeMismatch},
	}}
	if !errors.Is(ce, ErrConflict) {
		t.Fatalf("errors.Is(ConflictError, ErrConflict) = false, want true")
	}
	if !strings.Contains(ce.Error(), "/a") || !strings.Contains(ce.Error(), "/b") {
		t.Fatalf("ConflictError.Error() = %q, expected paths", ce.Error())
	}

	if err := Migrate(nil, nil); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Migrate(nil, nil) = %v, want ErrNilContext", err)
	}
	if err := Migrate(context.Background(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Migrate(ctx, nil) = %v, want ErrInvalidInput", err)
	}
	if _, err := New(nil, Options{}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("New(nil) = %v, want ErrNilContext", err)
	}
	if _, err := New(context.Background(), Options{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("New(empty opts) = %v, want ErrInvalidInput", err)
	}
	if err := RegisterTaskHandlers(nil, nil, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("RegisterTaskHandlers(nil, nil, nil) = %v, want ErrInvalidInput", err)
	}
}

func TestVolumeCRUDQuotaAndDeleteReclaim(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Quota: Quota{MaxBytes: -1},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(MaxBytes=-1) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Quota: Quota{MaxFiles: -1},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(MaxFiles=-1) = %v, want ErrInvalidInput", err)
	}

	vol1, root1, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:    "workspace",
		Quota:   Quota{MaxBytes: 4096, MaxFiles: 10},
		Message: "initial",
		Author:  "alice",
	})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}
	if vol1.DefaultBranch != DefaultBranchName {
		t.Fatalf("DefaultBranch = %q, want %q", vol1.DefaultBranch, DefaultBranchName)
	}
	if root1.Usage != (Usage{}) || len(root1.ParentIDs) != 0 || root1.MergedSubpath != "" {
		t.Fatalf("unexpected root commit: %+v", root1)
	}
	env.assertLayerExists(t, root1.LayerID)

	beforeLayers := env.countLayers(t)
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{ID: vol1.ID}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("CreateVolume(duplicate) = %v, want ErrAlreadyExists", err)
	}
	if got := env.countLayers(t); got != beforeLayers {
		t.Fatalf("layer count after duplicate CreateVolume = %d, want %d (leaked layer)", got, beforeLayers)
	}

	vol2, root2, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		ID:            "custom-vol-2",
		Name:          "secondary",
		DefaultBranch: "trunk",
	})
	if err != nil {
		t.Fatalf("CreateVolume(vol2) error = %v", err)
	}
	if vol2.DefaultBranch != "trunk" {
		t.Fatalf("vol2.DefaultBranch = %q, want trunk", vol2.DefaultBranch)
	}
	if vol2.Quota.MaxBytes != DefaultVolumeMaxBytes {
		t.Fatalf("vol2.Quota.MaxBytes = %d, want DefaultVolumeMaxBytes (%d)", vol2.Quota.MaxBytes, DefaultVolumeMaxBytes)
	}

	gotVol, err := env.store.GetVolume(ctx, vol1.ID)
	if err != nil || gotVol.Name != "workspace" || gotVol.Quota != (Quota{MaxBytes: 4096, MaxFiles: 10}) {
		t.Fatalf("GetVolume() = (%+v, %v)", gotVol, err)
	}
	if _, err := env.store.GetVolume(ctx, "missing-vol"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetVolume(missing) = %v, want ErrNotFound", err)
	}

	list, err := env.store.ListVolumes(ctx)
	if err != nil || len(list) != 2 || list[0].ID != vol1.ID || list[1].ID != vol2.ID {
		t.Fatalf("ListVolumes() = (%+v, %v)", list, err)
	}

	updatedZero, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: 0, MaxFiles: 15})
	if err != nil || updatedZero.Quota != (Quota{MaxBytes: DefaultVolumeMaxBytes, MaxFiles: 15}) {
		t.Fatalf("UpdateQuota(MaxBytes=0) = (%+v, %v), want DefaultVolumeMaxBytes", updatedZero, err)
	}
	updated, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: 8192, MaxFiles: 20})
	if err != nil || updated.Quota != (Quota{MaxBytes: 8192, MaxFiles: 20}) {
		t.Fatalf("UpdateQuota() = (%+v, %v)", updated, err)
	}
	if _, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: -5}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("UpdateQuota(negative) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.UpdateQuota(ctx, "missing-vol", Quota{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateQuota(missing) = %v, want ErrNotFound", err)
	}

	c1 := env.mustWriteAndCommit(t, vol1.ID, "main", "/hello.txt", []byte("hello"), WritePathOptions{}, CommitOptions{Message: "c1"})
	if _, err := env.store.CreateBranch(ctx, vol1.ID, "dev", "main"); err != nil {
		t.Fatalf("CreateBranch(dev) error = %v", err)
	}
	c2 := env.mustWriteAndCommit(t, vol1.ID, "dev", "/dev.txt", []byte("dev"), WritePathOptions{}, CommitOptions{Message: "c2"})
	if _, err := env.store.CreateTag(ctx, vol1.ID, "v1", string(c1.ID), "release 1"); err != nil {
		t.Fatalf("CreateTag(v1) error = %v", err)
	}
	mainBr, err := env.store.GetBranch(ctx, vol1.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main): %v", err)
	}
	devBr, err := env.store.GetBranch(ctx, vol1.ID, "dev")
	if err != nil {
		t.Fatalf("GetBranch(dev): %v", err)
	}

	if err := env.store.DeleteVolume(ctx, vol1.ID); err != nil {
		t.Fatalf("DeleteVolume(vol1) error = %v", err)
	}
	env.waitReclaim()

	if _, err := env.store.GetVolume(ctx, vol1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetVolume(deleted) = %v, want ErrNotFound", err)
	}
	if err := env.store.DeleteVolume(ctx, vol1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteVolume(again) = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, root1.LayerID)
	env.assertLayerMissing(t, c1.LayerID)
	env.assertLayerMissing(t, c2.LayerID)
	env.assertLayerMissing(t, mainBr.UpperLayerID)
	env.assertLayerMissing(t, devBr.UpperLayerID)
	env.assertLayerExists(t, root2.LayerID)
}

func TestBranchesTagsResolveRefAndAsyncReclaim(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "refs"})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	c1 := env.mustWriteAndCommit(t, vol.ID, "main", "/a.txt", []byte("v1"), WritePathOptions{}, CommitOptions{Message: "c1"})

	if err := env.store.DeleteBranch(ctx, vol.ID, "main"); !errors.Is(err, ErrProtectedBranch) {
		t.Fatalf("DeleteBranch(main) = %v, want ErrProtectedBranch", err)
	}

	feat, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main")
	if err != nil || feat.CommitID != c1.ID || feat.UpperLayerID == "" || feat.UpperDirty {
		t.Fatalf("CreateBranch(feature) = (%+v, %v)", feat, err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("CreateBranch(duplicate) = %v, want ErrAlreadyExists", err)
	}

	f1 := env.mustWriteAndCommit(t, vol.ID, "feature", "/f.txt", []byte("feat1"), WritePathOptions{}, CommitOptions{Message: "f1"})
	f2 := env.mustWriteAndCommit(t, vol.ID, "feature", "/f.txt", []byte("feat2"), WritePathOptions{}, CommitOptions{Message: "f2"})

	gotBranch, err := env.store.GetBranch(ctx, vol.ID, "feature")
	if err != nil || gotBranch.CommitID != f2.ID {
		t.Fatalf("GetBranch(feature) = (%+v, %v)", gotBranch, err)
	}
	branches, err := env.store.ListBranches(ctx, vol.ID)
	if err != nil || len(branches) != 2 || branches[0].Name != "feature" || branches[1].Name != "main" {
		t.Fatalf("ListBranches() = (%+v, %v)", branches, err)
	}

	oldFeatUpper := gotBranch.UpperLayerID
	resetB, err := env.store.ResetBranch(ctx, vol.ID, "feature", string(f1.ID), ResetBranchOptions{Prune: false})
	if err != nil || resetB.CommitID != f1.ID || resetB.UpperLayerID == oldFeatUpper || resetB.UpperDirty {
		t.Fatalf("ResetBranch(Prune:false) = (%+v, %v)", resetB, err)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, oldFeatUpper)
	if got, err := env.store.GetCommit(ctx, vol.ID, f2.ID); err != nil || got.ID != f2.ID {
		t.Fatalf("GetCommit(f2) after non-pruning reset = (%+v, %v)", got, err)
	}
	env.assertLayerExists(t, f2.LayerID)

	tagF1, err := env.store.CreateTag(ctx, vol.ID, "keep-f1", string(f1.ID), "pin f1")
	if err != nil || tagF1.CommitID != f1.ID || tagF1.Message != "pin f1" {
		t.Fatalf("CreateTag(keep-f1) = (%+v, %v)", tagF1, err)
	}
	if _, err := env.store.CreateTag(ctx, vol.ID, "keep-f1", string(c1.ID), "dup"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("CreateTag(duplicate) = %v, want ErrAlreadyExists", err)
	}

	resetB, err = env.store.ResetBranch(ctx, vol.ID, "feature", "main", ResetBranchOptions{Prune: true})
	if err != nil || resetB.CommitID != c1.ID {
		t.Fatalf("ResetBranch(Prune:true) = (%+v, %v)", resetB, err)
	}
	env.waitReclaim()
	if _, err := env.store.GetCommit(ctx, vol.ID, f2.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetCommit(f2) after prune = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, f2.LayerID)
	env.assertLayerExists(t, f1.LayerID)
	env.assertLayerExists(t, c1.LayerID)
	env.assertLayerExists(t, c0.LayerID)

	if gotTag, err := env.store.GetTag(ctx, vol.ID, "keep-f1"); err != nil || gotTag.CommitID != f1.ID {
		t.Fatalf("GetTag(keep-f1) = (%+v, %v)", gotTag, err)
	}
	if tags, err := env.store.ListTags(ctx, vol.ID); err != nil || len(tags) != 1 {
		t.Fatalf("ListTags() = (%+v, %v)", tags, err)
	}
	if err := env.store.DeleteTag(ctx, vol.ID, "keep-f1"); err != nil {
		t.Fatalf("DeleteTag(keep-f1) error = %v", err)
	}
	env.waitReclaim()
	if _, err := env.store.GetCommit(ctx, vol.ID, f1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetCommit(f1) after DeleteTag = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, f1.LayerID)
	env.assertLayerExists(t, c1.LayerID)

	f3 := env.mustWriteAndCommit(t, vol.ID, "feature", "/only-feat.txt", []byte("bye"), WritePathOptions{}, CommitOptions{})
	featBeforeDel, err := env.store.GetBranch(ctx, vol.ID, "feature")
	if err != nil {
		t.Fatalf("GetBranch(feature): %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feature"); err != nil {
		t.Fatalf("DeleteBranch(feature) error = %v", err)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, f3.LayerID)
	env.assertLayerMissing(t, featBeforeDel.UpperLayerID)
	env.assertLayerExists(t, c1.LayerID)
	env.assertLayerExists(t, c0.LayerID)

	if _, err := env.store.CreateBranch(ctx, vol.ID, "shared-name", string(c1.ID)); err != nil {
		t.Fatalf("CreateBranch(shared-name) error = %v", err)
	}
	if _, err := env.store.CreateTag(ctx, vol.ID, "shared-name", string(c0.ID), "tag at c0"); err != nil {
		t.Fatalf("CreateTag(shared-name) error = %v", err)
	}
	resolved, err := env.store.ResolveRef(ctx, vol.ID, "shared-name")
	if err != nil || resolved.ID != c1.ID {
		t.Fatalf("ResolveRef(shared-name) with branch+tag = (%s, %v), want branch target %s", resolved.ID, err, c1.ID)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "shared-name"); err != nil {
		t.Fatalf("DeleteBranch(shared-name) error = %v", err)
	}
	resolved, err = env.store.ResolveRef(ctx, vol.ID, "shared-name")
	if err != nil || resolved.ID != c0.ID {
		t.Fatalf("ResolveRef(shared-name) after deleting branch = (%s, %v), want tag target %s", resolved.ID, err, c0.ID)
	}
	resolved, err = env.store.ResolveRef(ctx, vol.ID, string(c1.ID))
	if err != nil || resolved.ID != c1.ID {
		t.Fatalf("ResolveRef(commitID) = (%s, %v), want %s", resolved.ID, err, c1.ID)
	}
	if _, err := env.store.ResolveRef(ctx, vol.ID, "does-not-exist"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ResolveRef(missing) = %v, want ErrNotFound", err)
	}
}

func TestUpperRealTimeQuotaAndLifecycle(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "quota-vol",
		Quota: Quota{MaxBytes: 10, MaxFiles: 4},
	})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	upper, err := env.store.Upper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("Upper() error = %v", err)
	}
	if upper.Branch() != "main" || upper.Dirty() || upper.Mutated() {
		t.Fatalf("initial Upper state: branch=%q dirty=%v mutated=%v", upper.Branch(), upper.Dirty(), upper.Mutated())
	}
	if maxB, maxF := upper.QuotaLimits(); maxB != 10 || maxF != 4 {
		t.Fatalf("QuotaLimits() = (%d, %d), want (10, 4)", maxB, maxF)
	}

	f1, err := upper.CreateFile(ctx, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1) error = %v", err)
	}
	if !upper.Dirty() || !upper.Mutated() {
		t.Fatalf("expected upper Dirty=true Mutated=true after CreateFile")
	}
	if bNow, err := env.store.GetBranch(ctx, vol.ID, "main"); err != nil || !bNow.UpperDirty {
		t.Fatalf("GetBranch(main) after first write = (%+v, %v), want UpperDirty=true", bNow, err)
	}
	dir1, err := upper.Mkdir(ctx, layer.RootIno, "d1", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(d1) error = %v", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "s1", "/f1", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(s1) error = %v", err)
	}
	if _, err := upper.Mknod(ctx, layer.RootIno, "fifo1", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("Mknod(fifo1) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 0, Files: 4}) {
		t.Fatalf("Usage after 4 creates = %+v, want {Bytes:0 Files:4}", u)
	}

	if _, err := upper.CreateFile(ctx, layer.RootIno, "extra-f", layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("CreateFile over MaxFiles = %v, want ErrQuotaExceeded", err)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "extra-d", layer.CreateMeta{Mode: 0o755}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Mkdir over MaxFiles = %v, want ErrQuotaExceeded", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "extra-s", "/x", layer.CreateMeta{Mode: 0o777}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Symlink over MaxFiles = %v, want ErrQuotaExceeded", err)
	}
	if _, err := upper.Mknod(ctx, layer.RootIno, "extra-m", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Mknod over MaxFiles = %v, want ErrQuotaExceeded", err)
	}

	if _, err := upper.Link(ctx, layer.RootIno, "f1-hard", f1.Ino); err != nil {
		t.Fatalf("Link(f1-hard) error = %v", err)
	}
	if u := upper.Usage(); u.Files != 4 {
		t.Fatalf("Usage.Files after Link = %d, want 4", u.Files)
	}

	if n, err := upper.WriteAt(ctx, f1.Ino, []byte("12345"), 0); err != nil || n != 5 {
		t.Fatalf("WriteAt(5 bytes) = (%d, %v)", n, err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 5, Files: 4}) {
		t.Fatalf("Usage after WriteAt(5) = %+v", u)
	}

	if _, err := upper.WriteAt(ctx, f1.Ino, []byte("abc"), 1); err != nil {
		t.Fatalf("WriteAt(in-place) error = %v", err)
	}

	if _, err := upper.WriteAt(ctx, f1.Ino, []byte("678901"), 5); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteAt(11 total bytes) = %v, want ErrQuotaExceeded", err)
	}

	if err := upper.Truncate(ctx, f1.Ino, 11); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Truncate(11) = %v, want ErrQuotaExceeded", err)
	}

	if err := upper.Truncate(ctx, f1.Ino, 10); err != nil {
		t.Fatalf("Truncate(10) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("Usage.Bytes after Truncate(10) = %d, want 10", u.Bytes)
	}

	if err := upper.Truncate(ctx, f1.Ino, 3); err != nil {
		t.Fatalf("Truncate(3) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 3 {
		t.Fatalf("Usage.Bytes after Truncate(3) = %d, want 3", u.Bytes)
	}

	var readBytes int64
	overStream := &countingReader{
		r:       bytes.NewReader(bytes.Repeat([]byte("z"), 1024)),
		counter: &readBytes,
	}
	if _, err := upper.WriteFile(ctx, f1.Ino, overStream); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFile(1024 bytes, MaxBytes=10) = %v, want ErrQuotaExceeded", err)
	}
	if readBytes > 64 {
		t.Fatalf("streaming WriteFile read %d bytes before failing quota, expected immediate abort", readBytes)
	}

	if u := upper.Usage(); u.Bytes != 3 {
		t.Fatalf("Usage.Bytes after failed WriteFile = %d, want 3", u.Bytes)
	}

	if written, err := upper.WriteFile(ctx, f1.Ino, bytes.NewReader([]byte("0123456789"))); err != nil || written != 10 {
		t.Fatalf("WriteFile(exact 10) = (%d, %v)", written, err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("Usage.Bytes after WriteFile(10) = %d, want 10", u.Bytes)
	}

	if err := upper.Unlink(ctx, layer.RootIno, "f1-hard"); err != nil {
		t.Fatalf("Unlink(f1-hard) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 10, Files: 4}) {
		t.Fatalf("Usage after unlinking first hardlink = %+v, want {Bytes:10 Files:4}", u)
	}

	if err := upper.Rmdir(ctx, layer.RootIno, "d1"); err != nil {
		t.Fatalf("Rmdir(d1) error = %v", err)
	}
	_ = dir1
	if u := upper.Usage(); u != (Usage{Bytes: 10, Files: 3}) {
		t.Fatalf("Usage after Rmdir = %+v, want {Bytes:10 Files:3}", u)
	}

	f2, err := upper.CreateFile(ctx, layer.RootIno, "f2", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 10, Files: 4}) {
		t.Fatalf("Usage after CreateFile(f2) = %+v", u)
	}
	if err := upper.Rename(ctx, layer.RootIno, "f2", layer.RootIno, "f1"); err != nil {
		t.Fatalf("Rename(f2 -> f1) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 0, Files: 3}) {
		t.Fatalf("Usage after Rename overwrite = %+v, want {Bytes:0 Files:3}", u)
	}

	if _, err := upper.WriteAt(ctx, f2.Ino, []byte("123456"), 0); err != nil {
		t.Fatalf("WriteAt(f2) error = %v", err)
	}
	if _, err := upper.Link(ctx, layer.RootIno, "f1-link", f2.Ino); err != nil {
		t.Fatalf("Link(f1-link) error = %v", err)
	}
	if err := upper.Rename(ctx, layer.RootIno, "f1", layer.RootIno, "f1-link"); err != nil {
		t.Fatalf("Rename(same inode) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 6, Files: 3}) {
		t.Fatalf("Usage after same-inode Rename = %+v, want {Bytes:6 Files:3}", u)
	}

	if err := upper.Unlink(ctx, layer.RootIno, "s1"); err != nil {
		t.Fatalf("Unlink(s1) error = %v", err)
	}
	if err := upper.Unlink(ctx, layer.RootIno, "fifo1"); err != nil {
		t.Fatalf("Unlink(fifo1) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 6, Files: 1}) {
		t.Fatalf("Usage after unlinking s1/fifo1 = %+v, want {Bytes:6 Files:1}", u)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "dirA", layer.CreateMeta{Mode: 0o755}); err != nil {
		t.Fatalf("Mkdir(dirA) error = %v", err)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "dirB", layer.CreateMeta{Mode: 0o755}); err != nil {
		t.Fatalf("Mkdir(dirB) error = %v", err)
	}

	if err := upper.Rename(ctx, layer.RootIno, "dirA", layer.RootIno, "dirB"); err != nil {
		t.Fatalf("Rename(dirA -> dirB) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 6, Files: 2}) {
		t.Fatalf("Usage after Rename(dirA -> dirB) = %+v, want {Bytes:6 Files:2}", u)
	}

	if err := upper.Unlink(ctx, layer.RootIno, "f1-link"); err != nil {
		t.Fatalf("Unlink(f1-link) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 6, Files: 2}) {
		t.Fatalf("Usage after Unlink(f1-link) = %+v, want {Bytes:6 Files:2}", u)
	}
	if err := upper.Unlink(ctx, layer.RootIno, "f1"); err != nil {
		t.Fatalf("Unlink(f1) error = %v", err)
	}
	if u := upper.Usage(); u != (Usage{Bytes: 0, Files: 1}) {
		t.Fatalf("Usage after Unlink(last link f1) = %+v, want {Bytes:0 Files:1}", u)
	}

	uncommittedLayerID := upper.LayerID()
	env.assertLayerExists(t, uncommittedLayerID)
	if err := upper.Close(ctx); err != nil {
		t.Fatalf("Upper.Close() error = %v", err)
	}
	if err := upper.Close(ctx); err != nil {
		t.Fatalf("second Upper.Close() error = %v", err)
	}
	env.assertLayerExists(t, uncommittedLayerID)
	if bSynced, err := env.store.GetBranch(ctx, vol.ID, "main"); err != nil || bSynced.UpperUsage != (Usage{Bytes: 0, Files: 1}) || !bSynced.UpperDirty {
		t.Fatalf("GetBranch(main) after Close = (%+v, %v), want UpperUsage={0 1} UpperDirty=true", bSynced, err)
	}

	if _, err := upper.GetAttr(ctx, layer.RootIno); !errors.Is(err, ErrUpperClosed) {
		t.Fatalf("GetAttr after Close = %v, want ErrUpperClosed", err)
	}
	if _, err := upper.CreateFile(ctx, layer.RootIno, "x", layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrUpperClosed) {
		t.Fatalf("CreateFile after Close = %v, want ErrUpperClosed", err)
	}

	discardedBr, err := env.store.DiscardUpper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("DiscardUpper() error = %v", err)
	}
	if discardedBr.UpperLayerID == uncommittedLayerID || discardedBr.UpperDirty || discardedBr.UpperUsage != (Usage{}) {
		t.Fatalf("DiscardUpper() = %+v", discardedBr)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, uncommittedLayerID)
	env.assertLayerExists(t, discardedBr.UpperLayerID)

	u2, err := env.store.Upper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("Upper(u2) error = %v", err)
	}
	fOk, err := u2.CreateFile(ctx, layer.RootIno, "ok.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(ok.txt) error = %v", err)
	}
	if _, err := u2.WriteAt(ctx, fOk.Ino, []byte("123456"), 0); err != nil {
		t.Fatalf("WriteAt(ok.txt) error = %v", err)
	}
	if usedB, usedF := u2.CurrentUsage(); usedB != 6 || usedF != 1 {
		t.Fatalf("CurrentUsage() = (%d, %d), want (6, 1)", usedB, usedF)
	}
	if err := u2.Close(ctx); err != nil {
		t.Fatalf("u2.Close() error = %v", err)
	}
	committed, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "commit ok"})
	if err != nil {
		t.Fatalf("Commit(main) error = %v", err)
	}
	if committed.Usage != (Usage{Bytes: 6, Files: 1}) {
		t.Fatalf("committed.Usage = %+v, want {Bytes:6 Files:1}", committed.Usage)
	}
	env.assertLayerExists(t, committed.LayerID)
	mainAfterCommit, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || mainAfterCommit.UpperDirty || mainAfterCommit.UpperLayerID == committed.LayerID || mainAfterCommit.UpperUsage != (Usage{Bytes: 6, Files: 1}) {
		t.Fatalf("branch main after Commit = (%+v, %v)", mainAfterCommit, err)
	}

	layersBefore := env.countLayers(t)
	if err := env.store.WriteFile(ctx, vol.ID, "main", "/too-big.txt", []byte("12345"), WritePathOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFile exceeding quota = %v, want ErrQuotaExceeded", err)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Fatalf("layer count after failed WriteFile = %d, want %d (leaked layer)", got, layersBefore)
	}
	if _, err := env.store.DiscardUpper(ctx, vol.ID, "main"); err != nil {
		t.Fatalf("DiscardUpper after failed WriteFile: %v", err)
	}
	env.waitReclaim()

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "feat", "/f.txt", []byte("1234"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/m.txt", []byte("1234"), WritePathOptions{}, CommitOptions{})

	layersBefore = env.countLayers(t)
	if _, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Merge exceeding quota = %v, want ErrQuotaExceeded", err)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Fatalf("layer count after failed Merge = %d, want %d (leaked layer)", got, layersBefore)
	}
}

type countingReader struct {
	r       io.Reader
	counter *int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	*c.counter += int64(n)
	return n, err
}

func TestUpperCommitLogAndDiff(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "workflow"})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	upper, err := env.store.Upper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("Upper() error = %v", err)
	}
	dir, err := upper.Mkdir(ctx, layer.RootIno, "src", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(src) error = %v", err)
	}
	file, err := upper.CreateFile(ctx, dir.Ino, "main.go", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(main.go) error = %v", err)
	}
	if _, err := upper.WriteAt(ctx, file.Ino, []byte("package main\n"), 0); err != nil {
		t.Fatalf("WriteAt() error = %v", err)
	}
	if err := upper.SetXattr(ctx, file.Ino, "user.lang", []byte("go")); err != nil {
		t.Fatalf("SetXattr() error = %v", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "entry", "/src/main.go", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink() error = %v", err)
	}

	attr, err := upper.ResolvePath(ctx, "/src/main.go", false)
	if err != nil || attr.Size != 13 {
		t.Fatalf("upper.ResolvePath() = (%+v, %v)", attr, err)
	}
	buf := make([]byte, 13)
	if n, err := upper.ReadAt(ctx, file.Ino, buf, 0); err != nil || n != 13 || string(buf) != "package main\n" {
		t.Fatalf("upper.ReadAt() = (%d, %q, %v)", n, string(buf), err)
	}
	if xv, err := upper.GetXattr(ctx, file.Ino, "user.lang"); err != nil || string(xv) != "go" {
		t.Fatalf("upper.GetXattr() = (%q, %v)", string(xv), err)
	}
	if xnames, err := upper.ListXattr(ctx, file.Ino); err != nil || !slices.Equal(xnames, []string{"user.lang"}) {
		t.Fatalf("upper.ListXattr() = (%v, %v)", xnames, err)
	}
	if target, err := upper.ReadLink(ctx, func() layer.Ino {
		a, err := upper.Lookup(ctx, layer.RootIno, "entry")
		if err != nil {
			t.Fatalf("Lookup(entry) error = %v", err)
		}
		return a.Ino
	}()); err != nil || target != "/src/main.go" {
		t.Fatalf("upper.ReadLink() = (%q, %v)", target, err)
	}
	if entries, err := upper.ReadDir(ctx, layer.RootIno); err != nil || len(entries) != 2 {
		t.Fatalf("upper.ReadDir(/) = (%+v, %v)", entries, err)
	}

	if err := upper.Close(ctx); err != nil {
		t.Fatalf("upper.Close() error = %v", err)
	}

	if got := env.mustReadFile(t, vol.ID, "main", "/src/main.go"); got != "package main\n" {
		t.Fatalf("ReadFile(main uncommitted) = %q", got)
	}
	env.mustNotExist(t, vol.ID, string(c0.ID), "/src/main.go")
	uncommittedDiff, err := env.store.Diff(ctx, vol.ID, string(c0.ID), "main", "/")
	if err != nil || len(uncommittedDiff) != 3 {
		t.Fatalf("Diff(c0..main uncommitted) = (%+v, %v), want 3 entries", uncommittedDiff, err)
	}

	c1, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "add src", Author: "bob"})
	if err != nil {
		t.Fatalf("Commit(c1) error = %v", err)
	}
	if !slices.Equal(c1.ParentIDs, []CommitID{c0.ID}) || c1.Message != "add src" || c1.Author != "bob" {
		t.Fatalf("unexpected c1: %+v", c1)
	}
	if c1.Usage != (Usage{Bytes: 13, Files: 3}) {
		t.Fatalf("c1.Usage = %+v, want {Bytes:13 Files:3}", c1.Usage)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	c2 := env.mustWriteAndCommit(t, vol.ID, "main", "/README.md", []byte("# hi\n"), WritePathOptions{}, CommitOptions{Message: "readme"})
	f1 := env.mustWriteAndCommit(t, vol.ID, "feat", "/src/util.go", []byte("package main\n"), WritePathOptions{}, CommitOptions{Message: "util"})
	mRes, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{Message: "merge feat"})
	if err != nil {
		t.Fatalf("Merge() error = %v", err)
	}
	m1 := mRes.Commit

	fullLog, err := env.store.Log(ctx, vol.ID, "main", LogOptions{})
	if err != nil {
		t.Fatalf("Log() error = %v", err)
	}
	if len(fullLog) != 5 {
		t.Fatalf("Log len = %d, want 5", len(fullLog))
	}
	if fullLog[0].ID != m1.ID || fullLog[4].ID != c0.ID {
		t.Fatalf("Log head/root = (%s, %s), want (%s, %s)", fullLog[0].ID, fullLog[4].ID, m1.ID, c0.ID)
	}

	page, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: 1, Limit: 2})
	if err != nil || len(page) != 2 || page[0].ID != fullLog[1].ID || page[1].ID != fullLog[2].ID {
		t.Fatalf("Log(Offset=1, Limit=2) = (%+v, %v)", page, err)
	}
	emptyPage, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: 10, Limit: 5})
	if err != nil || len(emptyPage) != 0 {
		t.Fatalf("Log(Offset=10) = (%+v, %v)", emptyPage, err)
	}
	if _, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Limit: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Log(Limit=-1) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Log(Offset=-1) = %v, want ErrInvalidInput", err)
	}

	diffAll, err := env.store.Diff(ctx, vol.ID, string(c0.ID), "main", "")
	if err != nil {
		t.Fatalf("Diff(c0..main) error = %v", err)
	}
	wantPaths := []string{"/README.md", "/entry", "/src", "/src/main.go", "/src/util.go"}
	gotPaths := make([]string, len(diffAll))
	for i, d := range diffAll {
		gotPaths[i] = d.Path
	}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("Diff(c0..main) paths = %v, want %v", gotPaths, wantPaths)
	}

	diffSub, err := env.store.Diff(ctx, vol.ID, string(c1.ID), "main", "/src")
	if err != nil {
		t.Fatalf("Diff(c1..main, /src) error = %v", err)
	}
	if len(diffSub) != 1 || diffSub[0].Path != "/src/util.go" || diffSub[0].Kind != layer.DiffAdded {
		t.Fatalf("Diff(c1..main, /src) = %+v, want [/src/util.go added]", diffSub)
	}
	_ = c2
	_ = f1
}

func TestMergeFullScenariosAndConflicts(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "merge-full"})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	env.mustWriteAndCommit(t, vol.ID, "main", "/shared.txt", []byte("base"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/keep-del.txt", []byte("old"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/same-edit.txt", []byte("v0"), WritePathOptions{}, CommitOptions{})
	baseHead := env.mustWriteAndCommit(t, vol.ID, "main", "/dir/base.txt", []byte("b"), WritePathOptions{}, CommitOptions{})

	if _, err := env.store.Merge(ctx, vol.ID, "main", "main", MergeOptions{Strategy: "bogus"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Merge(bogus strategy) = %v, want ErrInvalidInput", err)
	}

	res, err := env.store.Merge(ctx, vol.ID, "main", "main", MergeOptions{})
	if err != nil || !res.AlreadyUpToDate || res.Commit.ID != baseHead.ID {
		t.Fatalf("Merge(main, main) = (%+v, %v), want AlreadyUpToDate", res, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-branch", "main"); err != nil {
		t.Fatalf("CreateBranch(ff-branch): %v", err)
	}
	ffCommit := env.mustWriteAndCommit(t, vol.ID, "ff-branch", "/ff.txt", []byte("fast"), WritePathOptions{}, CommitOptions{})

	if err := env.store.WriteFile(ctx, vol.ID, "main", "/uncommitted.txt", []byte("dirty"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(main dirty): %v", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "main", "ff-branch", MergeOptions{}); !errors.Is(err, ErrUpperDirty) {
		t.Fatalf("Merge(dirty target) = %v, want ErrUpperDirty", err)
	}
	if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "ff-branch", "/ff.txt", MergeOptions{}); !errors.Is(err, ErrUpperDirty) {
		t.Fatalf("MergeSubpath(dirty target) = %v, want ErrUpperDirty", err)
	}
	if _, err := env.store.DiscardUpper(ctx, vol.ID, "main"); err != nil {
		t.Fatalf("DiscardUpper(main): %v", err)
	}
	env.waitReclaim()

	mainBeforeFF, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main before FF): %v", err)
	}
	res, err = env.store.Merge(ctx, vol.ID, "main", "ff-branch", MergeOptions{})
	if err != nil || !res.FastForward || res.AlreadyUpToDate || res.Commit.ID != ffCommit.ID {
		t.Fatalf("Merge(FF) = (%+v, %v), want FastForward to %s", res, err, ffCommit.ID)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, mainBeforeFF.UpperLayerID)

	if _, err := env.store.CreateBranch(ctx, vol.ID, "noff-branch", "main"); err != nil {
		t.Fatalf("CreateBranch(noff-branch): %v", err)
	}
	noffTip := env.mustWriteAndCommit(t, vol.ID, "noff-branch", "/noff.txt", []byte("noff"), WritePathOptions{}, CommitOptions{})
	mainBefore3Way, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main before 3-way): %v", err)
	}
	res, err = env.store.Merge(ctx, vol.ID, "main", "noff-branch", MergeOptions{NoFastForward: true, Message: "no-ff"})
	if err != nil || res.FastForward || res.AlreadyUpToDate {
		t.Fatalf("Merge(NoFastForward) = (%+v, %v)", res, err)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, mainBefore3Way.UpperLayerID)
	if !slices.Equal(res.Commit.ParentIDs, []CommitID{ffCommit.ID, noffTip.ID}) || res.Commit.MergedSubpath != "" {
		t.Fatalf("NoFastForward commit parents/subpath = (%v, %q)", res.Commit.ParentIDs, res.Commit.MergedSubpath)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/noff.txt"); got != "noff" {
		t.Fatalf("/noff.txt = %q, want noff", got)
	}

	res, err = env.store.Merge(ctx, vol.ID, "main", "noff-branch", MergeOptions{})
	if err != nil || !res.AlreadyUpToDate {
		t.Fatalf("Merge(already merged ancestor) = (%+v, %v), want AlreadyUpToDate", res, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "clean-feat", "main"); err != nil {
		t.Fatalf("CreateBranch(clean-feat): %v", err)
	}

	env.mustWriteAndCommit(t, vol.ID, "main", "/ours.txt", []byte("ours-only"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/same-edit.txt", []byte("v1"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "main", "/ff.txt", CommitOptions{})

	uFeat, err := env.store.Upper(ctx, vol.ID, "clean-feat")
	if err != nil {
		t.Fatalf("Upper(clean-feat): %v", err)
	}
	sameAttr, err := uFeat.ResolvePath(ctx, "/same-edit.txt", false)
	if err != nil {
		t.Fatalf("ResolvePath(/same-edit.txt): %v", err)
	}
	if _, err := uFeat.WriteFile(ctx, sameAttr.Ino, bytes.NewReader([]byte("v1"))); err != nil {
		t.Fatalf("WriteFile(/same-edit.txt): %v", err)
	}
	if err := uFeat.Unlink(ctx, layer.RootIno, "ff.txt"); err != nil {
		t.Fatalf("Unlink(ff.txt): %v", err)
	}
	if err := uFeat.Unlink(ctx, layer.RootIno, "keep-del.txt"); err != nil {
		t.Fatalf("Unlink(keep-del.txt): %v", err)
	}
	thDir, err := uFeat.Mkdir(ctx, layer.RootIno, "theirs", layer.CreateMeta{Mode: 0o750})
	if err != nil {
		t.Fatalf("Mkdir(theirs): %v", err)
	}
	if err := uFeat.SetXattr(ctx, thDir.Ino, "user.dir", []byte("yes")); err != nil {
		t.Fatalf("SetXattr(theirs): %v", err)
	}
	sc, err := uFeat.CreateFile(ctx, thDir.Ino, "script.sh", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("CreateFile(script.sh): %v", err)
	}
	if _, err := uFeat.WriteAt(ctx, sc.Ino, []byte("#!/bin/sh\n"), 0); err != nil {
		t.Fatalf("WriteAt(script.sh): %v", err)
	}
	if err := uFeat.SetXattr(ctx, sc.Ino, "user.exec", []byte("1")); err != nil {
		t.Fatalf("SetXattr(script.sh): %v", err)
	}
	if _, err := uFeat.Symlink(ctx, thDir.Ino, "link", "/ours.txt", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(link): %v", err)
	}
	if err := uFeat.Close(ctx); err != nil {
		t.Fatalf("uFeat.Close: %v", err)
	}
	if _, err := env.store.Commit(ctx, vol.ID, "clean-feat", CommitOptions{Message: "clean feat"}); err != nil {
		t.Fatalf("Commit(clean-feat): %v", err)
	}

	cleanRes, err := env.store.Merge(ctx, vol.ID, "main", "clean-feat", MergeOptions{Message: "clean 3-way"})
	if err != nil {
		t.Fatalf("Merge(clean-feat) error = %v", err)
	}
	if len(cleanRes.Commit.ParentIDs) != 2 || cleanRes.Commit.MergedSubpath != "" {
		t.Fatalf("clean merge commit = %+v", cleanRes.Commit)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/ours.txt"); got != "ours-only" {
		t.Fatalf("/ours.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/same-edit.txt"); got != "v1" {
		t.Fatalf("/same-edit.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/theirs/script.sh"); got != "#!/bin/sh\n" {
		t.Fatalf("/theirs/script.sh = %q", got)
	}
	env.mustNotExist(t, vol.ID, "main", "/ff.txt")
	env.mustNotExist(t, vol.ID, "main", "/keep-del.txt")

	scAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs/script.sh")
	if err != nil || scAttr.Mode != 0o755 {
		t.Fatalf("StatPath(/theirs/script.sh) = (%+v, %v), want mode 0755", scAttr, err)
	}
	if xv, err := env.layers.GetXattr(ctx, cleanRes.Commit.LayerID, scAttr.Ino, "user.exec"); err != nil || string(xv) != "1" {
		t.Fatalf("script.sh xattr = (%q, %v), want 1", string(xv), err)
	}
	thDirAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs")
	if err != nil || thDirAttr.Mode != 0o750 {
		t.Fatalf("StatPath(/theirs) = (%+v, %v), want mode 0750", thDirAttr, err)
	}
	if xv, err := env.layers.GetXattr(ctx, cleanRes.Commit.LayerID, thDirAttr.Ino, "user.dir"); err != nil || string(xv) != "yes" {
		t.Fatalf("theirs dir xattr = (%q, %v), want yes", string(xv), err)
	}
	linkAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs/link")
	if err != nil || linkAttr.Kind != layer.KindSymlink {
		t.Fatalf("StatPath(/theirs/link) = (%+v, %v), want symlink", linkAttr, err)
	}
	if target, err := env.layers.ReadLink(ctx, cleanRes.Commit.LayerID, linkAttr.Ino); err != nil || target != "/ours.txt" {
		t.Fatalf("ReadLink(/theirs/link) = (%q, %v), want /ours.txt", target, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "conflict-ours", "main"); err != nil {
		t.Fatalf("CreateBranch(conflict-ours): %v", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "conflict-theirs", "main"); err != nil {
		t.Fatalf("CreateBranch(conflict-theirs): %v", err)
	}

	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/shared.txt", []byte("ours-mod"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/both-added.txt", []byte("ours-add"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/dir/base.txt", []byte("ours-keep"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "conflict-ours", "/ours.txt", CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/type-node", []byte("ours-file"), WritePathOptions{}, CommitOptions{})

	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/shared.txt", []byte("theirs-mod"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/both-added.txt", []byte("theirs-add"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "conflict-theirs", "/dir/base.txt", CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/ours.txt", []byte("theirs-mod"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/type-node/child.txt", []byte("theirs-child"), WritePathOptions{}, CommitOptions{})

	layersBefore := env.countLayers(t)
	_, err = env.store.Merge(ctx, vol.ID, "conflict-ours", "conflict-theirs", MergeOptions{Strategy: ConflictFail})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("Merge(ConflictFail) error = %v, want ErrConflict", err)
	}
	var ce *ConflictError
	if !errors.As(err, &ce) {
		t.Fatalf("expected *ConflictError, got %T", err)
	}
	wantConflicts := []Conflict{
		{Path: "/both-added.txt", Reason: ConflictBothAdded},
		{Path: "/dir/base.txt", Reason: ConflictModifyDelete},
		{Path: "/ours.txt", Reason: ConflictModifyDelete},
		{Path: "/shared.txt", Reason: ConflictBothModified},
		{Path: "/type-node", Reason: ConflictTypeMismatch},
	}
	if !slices.Equal(ce.Conflicts, wantConflicts) {
		t.Fatalf("Conflicts = %+v, want %+v", ce.Conflicts, wantConflicts)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Fatalf("ConflictFail leaked layers: got %d, want %d", got, layersBefore)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "try-ours", "conflict-ours"); err != nil {
		t.Fatalf("CreateBranch(try-ours): %v", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "try-ours", "conflict-theirs", MergeOptions{Strategy: ConflictOurs}); err != nil {
		t.Fatalf("Merge(ConflictOurs) error = %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/shared.txt"); got != "ours-mod" {
		t.Fatalf("ConflictOurs /shared.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/both-added.txt"); got != "ours-add" {
		t.Fatalf("ConflictOurs /both-added.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/dir/base.txt"); got != "ours-keep" {
		t.Fatalf("ConflictOurs /dir/base.txt = %q", got)
	}
	env.mustNotExist(t, vol.ID, "try-ours", "/ours.txt")
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/type-node"); got != "ours-file" {
		t.Fatalf("ConflictOurs /type-node = %q", got)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "try-theirs", "conflict-ours"); err != nil {
		t.Fatalf("CreateBranch(try-theirs): %v", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "try-theirs", "conflict-theirs", MergeOptions{Strategy: ConflictTheirs}); err != nil {
		t.Fatalf("Merge(ConflictTheirs) error = %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/shared.txt"); got != "theirs-mod" {
		t.Fatalf("ConflictTheirs /shared.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/both-added.txt"); got != "theirs-add" {
		t.Fatalf("ConflictTheirs /both-added.txt = %q", got)
	}
	env.mustNotExist(t, vol.ID, "try-theirs", "/dir/base.txt")
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/ours.txt"); got != "theirs-mod" {
		t.Fatalf("ConflictTheirs /ours.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/type-node/child.txt"); got != "theirs-child" {
		t.Fatalf("ConflictTheirs /type-node/child.txt = %q", got)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "anc-base", "main"); err != nil {
		t.Fatalf("CreateBranch(anc-base): %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "anc-base", "/anc/init.txt", []byte("i"), WritePathOptions{}, CommitOptions{})
	if _, err := env.store.CreateBranch(ctx, vol.ID, "anc-ours", "anc-base"); err != nil {
		t.Fatalf("CreateBranch(anc-ours): %v", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "anc-theirs", "anc-base"); err != nil {
		t.Fatalf("CreateBranch(anc-theirs): %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "anc-ours", "/anc/new.txt", []byte("n"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "anc-theirs", "/anc", CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "anc-theirs", "/anc", []byte("file-now"), WritePathOptions{}, CommitOptions{})
	_, err = env.store.Merge(ctx, vol.ID, "anc-ours", "anc-theirs", MergeOptions{Strategy: ConflictFail})
	var ancCE *ConflictError
	if !errors.As(err, &ancCE) || len(ancCE.Conflicts) != 1 || ancCE.Conflicts[0] != (Conflict{Path: "/anc", Reason: ConflictTypeMismatch}) {
		t.Fatalf("reverse ancestor mismatch = %v, want [/anc type_mismatch]", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "anc-ours", "anc-theirs", MergeOptions{Strategy: ConflictTheirs}); err != nil {
		t.Fatalf("reverse ancestor ConflictTheirs error = %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, "anc-ours", "/anc"); got != "file-now" {
		t.Fatalf("reverse ancestor ConflictTheirs /anc = %q, want file-now", got)
	}
}

func TestMergeSubpathAndPathAwareLCA(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	t.Run("plan_exact_subpath_then_full_merge", func(t *testing.T) {
		vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-plan"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}

		for _, bad := range []string{"", "/", "///", "."} {
			if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "main", bad, MergeOptions{}); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("MergeSubpath(%q) = %v, want ErrInvalidInput", bad, err)
			}
		}

		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("v1"), WritePathOptions{}, CommitOptions{})
		f1 := env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("hello"), WritePathOptions{}, CommitOptions{})

		m1Res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{Message: "merge /sub"})
		if err != nil {
			t.Fatalf("MergeSubpath(/sub) error = %v", err)
		}
		m1 := m1Res.Commit
		if m1Res.AlreadyUpToDate || m1Res.FastForward {
			t.Fatalf("unexpected m1Res flags: %+v", m1Res)
		}
		if !slices.Equal(m1.ParentIDs, []CommitID{c0.ID, f1.ID}) {
			t.Fatalf("M1.ParentIDs = %v, want [%s %s]", m1.ParentIDs, c0.ID, f1.ID)
		}
		if m1.MergedSubpath != "/sub" {
			t.Fatalf("M1.MergedSubpath = %q, want /sub", m1.MergedSubpath)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "v1" {
			t.Fatalf("main /sub/a.txt = %q, want v1", got)
		}
		env.mustNotExist(t, vol.ID, "main", "/other/b.txt")

		again, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{})
		if err != nil || !again.AlreadyUpToDate || again.Commit.ID != m1.ID {
			t.Fatalf("repeat MergeSubpath(/sub) = (%+v, %v), want AlreadyUpToDate", again, err)
		}

		f2 := env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("v2"), WritePathOptions{}, CommitOptions{Message: "f2"})

		m2Res, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{Message: "full merge"})
		if err != nil {
			t.Fatalf("full Merge(main, feature) error = %v", err)
		}
		m2 := m2Res.Commit
		if m2Res.AlreadyUpToDate || m2Res.FastForward {
			t.Fatalf("unexpected m2Res flags: %+v", m2Res)
		}
		if !slices.Equal(m2.ParentIDs, []CommitID{m1.ID, f2.ID}) {
			t.Fatalf("M2.ParentIDs = %v, want [%s %s]", m2.ParentIDs, m1.ID, f2.ID)
		}
		if m2.MergedSubpath != "" {
			t.Fatalf("M2.MergedSubpath = %q, want empty", m2.MergedSubpath)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "v2" {
			t.Fatalf("M2 /sub/a.txt = %q, want v2", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "hello" {
			t.Fatalf("M2 /other/b.txt = %q, want hello", got)
		}
	})

	t.Run("deletion_after_subpath_merge", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-del"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/x.txt", []byte("temp"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/keep.txt", []byte("ok"), WritePathOptions{}, CommitOptions{})
		if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{}); err != nil {
			t.Fatalf("MergeSubpath(/sub): %v", err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/x.txt"); got != "temp" {
			t.Fatalf("main /sub/x.txt = %q, want temp", got)
		}

		env.mustDeleteAndCommit(t, vol.ID, "feature", "/sub/x.txt", CommitOptions{})

		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{}); err != nil {
			t.Fatalf("Merge(main, feature) after subpath delete error = %v", err)
		}
		env.mustNotExist(t, vol.ID, "main", "/sub/x.txt")
		if got := env.mustReadFile(t, vol.ID, "main", "/other/keep.txt"); got != "ok" {
			t.Fatalf("main /other/keep.txt = %q, want ok", got)
		}
	})

	t.Run("sequential_subpath_merges", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-seq"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("a1"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("b1"), WritePathOptions{}, CommitOptions{})

		m1, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{})
		if err != nil || m1.Commit.MergedSubpath != "/sub" {
			t.Fatalf("MergeSubpath(/sub) = (%+v, %v)", m1, err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "a1" {
			t.Fatalf("/sub/a.txt = %q", got)
		}
		env.mustNotExist(t, vol.ID, "main", "/other/b.txt")

		m2, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/other", MergeOptions{})
		if err != nil || m2.Commit.MergedSubpath != "/other" {
			t.Fatalf("MergeSubpath(/other) = (%+v, %v)", m2, err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "a1" {
			t.Fatalf("/sub/a.txt = %q", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "b1" {
			t.Fatalf("/other/b.txt = %q", got)
		}

		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("a2"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("b2"), WritePathOptions{}, CommitOptions{})
		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{}); err != nil {
			t.Fatalf("full Merge after sequential MergeSubpath error = %v", err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "a2" {
			t.Fatalf("/sub/a.txt = %q, want a2", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "b2" {
			t.Fatalf("/other/b.txt = %q, want b2", got)
		}
	})

	t.Run("out_of_scope_nondir_in_theirs", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-oos"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "main", "/a/b/c.txt", []byte("ours"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/a", []byte("theirs-file"), WritePathOptions{}, CommitOptions{})

		res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/a/b", MergeOptions{Strategy: ConflictFail})
		if err != nil {
			t.Fatalf("MergeSubpath(/a/b, ConflictFail) error = %v, want AlreadyUpToDate", err)
		}
		if !res.AlreadyUpToDate {
			t.Fatalf("MergeSubpath(/a/b) AlreadyUpToDate = false, want true")
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/a/b/c.txt"); got != "ours" {
			t.Fatalf("main /a/b/c.txt = %q, want ours", got)
		}
	})

	t.Run("subpath_conflict_ours_records_merge", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-ours"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "main", "/sub/a.txt", []byte("base"), WritePathOptions{}, CommitOptions{})
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "main", "/sub/a.txt", []byte("ours"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("theirs"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("other"), WritePathOptions{}, CommitOptions{})

		m1Res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{Strategy: ConflictOurs})
		if err != nil {
			t.Fatalf("MergeSubpath(/sub, ConflictOurs) error = %v", err)
		}
		if m1Res.AlreadyUpToDate || len(m1Res.Commit.ParentIDs) != 2 || m1Res.Commit.MergedSubpath != "/sub" {
			t.Fatalf("expected 2-parent subpath merge commit, got %+v", m1Res)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "ours" {
			t.Fatalf("main /sub/a.txt = %q, want ours", got)
		}

		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{Strategy: ConflictFail}); err != nil {
			t.Fatalf("full Merge after ConflictOurs subpath merge error = %v", err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "ours" {
			t.Fatalf("final /sub/a.txt = %q, want ours", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "other" {
			t.Fatalf("final /other/b.txt = %q, want other", got)
		}
	})
}

func TestPathDirectAPIs(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "path-ops"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	if err := env.store.WriteFile(ctx, vol.ID, "main", "/", []byte("x"), WritePathOptions{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("WriteFile(/) = %v, want ErrInvalidInput", err)
	}
	if err := env.store.WriteFile(ctx, vol.ID, "main", "/a.txt", []byte("x"), WritePathOptions{Mode: 0o10000}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("WriteFile(mode>07777) = %v, want ErrInvalidInput", err)
	}

	if err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", nil, WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(empty) error = %v", err)
	}
	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || br.CommitID != c0.ID || !br.UpperDirty || br.UpperUsage != (Usage{Bytes: 0, Files: 3}) {
		t.Fatalf("branch after uncommitted WriteFile = (%+v, %v), want CommitID=%s UpperDirty=true UpperUsage={0 3}", br, err, c0.ID)
	}
	attr, err := env.store.StatPath(ctx, vol.ID, "main", "/a/b/empty.txt")
	if err != nil || attr.Mode != 0o644 || attr.Size != 0 {
		t.Fatalf("StatPath(empty.txt) = (%+v, %v)", attr, err)
	}
	env.mustNotExist(t, vol.ID, string(c0.ID), "/a/b/empty.txt")
	if got := env.mustReadFile(t, vol.ID, "main", "/a/b/empty.txt"); got != "" {
		t.Fatalf("ReadFile(empty.txt) = %q, want empty", got)
	}

	if err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", []byte("hello world"), WritePathOptions{Mode: 0o600}); err != nil {
		t.Fatalf("WriteFile(overwrite) error = %v", err)
	}
	c2, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "overwrite"})
	if err != nil {
		t.Fatalf("Commit(c2) error = %v", err)
	}
	if c2.Usage != (Usage{Bytes: 11, Files: 3}) {
		t.Fatalf("c2.Usage = %+v, want {Bytes:11 Files:3}", c2.Usage)
	}
	attr, err = env.store.StatPath(ctx, vol.ID, "main", "/a/b/empty.txt")
	if err != nil || attr.Mode != 0o600 || attr.Size != 11 {
		t.Fatalf("StatPath(overwritten) = (%+v, %v)", attr, err)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/a/b/empty.txt"); got != "hello world" {
		t.Fatalf("ReadFile(overwritten) = %q", got)
	}

	entries, err := env.store.ReadDir(ctx, vol.ID, "main", "/a/b")
	if err != nil || len(entries) != 1 || entries[0].Name != "empty.txt" {
		t.Fatalf("ReadDir(/a/b) = (%+v, %v)", entries, err)
	}
	if _, err := env.store.ReadDir(ctx, vol.ID, "main", "/a/b/empty.txt"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("ReadDir(file) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.ReadFile(ctx, vol.ID, "main", "/a/b"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("ReadFile(dir) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.ReadFile(ctx, vol.ID, "main", "/nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadFile(missing) = %v, want ErrNotFound", err)
	}

	if err := env.store.DeletePath(ctx, vol.ID, "main", "/"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("DeletePath(/) = %v, want ErrInvalidInput", err)
	}
	if err := env.store.WriteFile(ctx, vol.ID, "main", "/a/other.txt", []byte("1234"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(/a/other.txt): %v", err)
	}
	if err := env.store.DeletePath(ctx, vol.ID, "main", "/a/other.txt"); err != nil {
		t.Fatalf("DeletePath(/a/other.txt) error = %v", err)
	}
	cDelFile, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "del file"})
	if err != nil {
		t.Fatalf("Commit(del file) error = %v", err)
	}
	if cDelFile.Usage != (Usage{Bytes: 11, Files: 3}) {
		t.Fatalf("cDelFile.Usage = %+v, want {Bytes:11 Files:3}", cDelFile.Usage)
	}
	env.mustNotExist(t, vol.ID, "main", "/a/other.txt")

	if err := env.store.DeletePath(ctx, vol.ID, "main", "/a"); err != nil {
		t.Fatalf("DeletePath(/a) error = %v", err)
	}
	env.mustNotExist(t, vol.ID, "main", "/a")
	if got := env.mustReadFile(t, vol.ID, string(cDelFile.ID), "/a/b/empty.txt"); got != "hello world" {
		t.Fatalf("ReadFile(cDelFile, /a/b/empty.txt) = %q, want hello world", got)
	}
	cDelDir, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "del dir"})
	if err != nil {
		t.Fatalf("Commit(del dir) error = %v", err)
	}
	if cDelDir.Usage != (Usage{Bytes: 0, Files: 0}) {
		t.Fatalf("cDelDir.Usage = %+v, want {Bytes:0 Files:0}", cDelDir.Usage)
	}
	env.mustNotExist(t, vol.ID, "main", "/a")
	if err := env.store.DeletePath(ctx, vol.ID, "main", "/a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeletePath(missing) = %v, want ErrNotFound", err)
	}
}

func TestStoreCloseDrainsAsyncReclaimer(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("objectstore.New(): %v", err)
	}
	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objStore,
	})
	if err != nil {
		t.Fatalf("layer.New(): %v", err)
	}
	taskStore, err := task.New(ctx, task.Options{
		DB: pool,
	})
	if err != nil {
		t.Fatalf("task.New(): %v", err)
	}
	volStore, err := New(ctx, Options{
		DB:     pool,
		Layers: layerStore,
		Tasks:  taskStore,
	})
	if err != nil {
		t.Fatalf("volume.New(): %v", err)
	}

	vol, c0, err := volStore.CreateVolume(ctx, CreateVolumeOptions{Name: "drain"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}
	if err := volStore.WriteFile(ctx, vol.ID, "main", "/x.txt", []byte("data"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(): %v", err)
	}
	c1, err := volStore.Commit(ctx, vol.ID, "main", CommitOptions{})
	if err != nil {
		t.Fatalf("Commit(): %v", err)
	}
	mainBr, err := volStore.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main): %v", err)
	}
	if err := volStore.DeleteVolume(ctx, vol.ID); err != nil {
		t.Fatalf("DeleteVolume(): %v", err)
	}

	if err := volStore.Close(); err != nil {
		t.Fatalf("Close(): %v", err)
	}

	cacheDeleter := &recordingCacheDeleter{}
	runner, err := task.NewRunner(task.RunnerOptions{
		DB:              pool,
		WorkerID:        "volume-drain-worker",
		Concurrency:     2,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        5 * time.Second,
		ReclaimInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner(): %v", err)
	}
	if err := RegisterTaskHandlers(runner, layerStore, cacheDeleter); err != nil {
		t.Fatalf("RegisterTaskHandlers(): %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start(): %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Stop(stopCtx)
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pending, _ := taskStore.List(ctx, task.ListFilter{Module: TaskModule, Kind: TaskKindReclaimLayer, Status: task.StatusPending})
		processing, _ := taskStore.List(ctx, task.ListFilter{Module: TaskModule, Kind: TaskKindReclaimLayer, Status: task.StatusProcessing})
		if len(pending) == 0 && len(processing) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	for _, lid := range []layer.LayerID{c0.LayerID, c1.LayerID, mainBr.UpperLayerID} {
		if _, err := layerStore.StatLayer(ctx, lid); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("StatLayer(%s) after durable reclaim = %v, want layer.ErrNotFound", lid, err)
		}
		if !cacheDeleter.hasDeleted(lid) {
			t.Fatalf("expected cacheDeleter.Delete(%s) to be called", lid)
		}
	}
}
