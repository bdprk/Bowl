package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/task"
)

func TestCreateVolumeRootfsAndOutboxPayloads(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind: VolumeKind("invalid"),
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(invalid kind) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind: VolumeKindData,
		Rootfs: &RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: "base-layer",
		},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(data with rootfs) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind: VolumeKindRootfs,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs nil source) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:   VolumeKindRootfs,
		Rootfs: &RootfsSource{ImageRef: "", BaseLayerID: "base-layer"},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs empty image_ref) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:   VolumeKindRootfs,
		Rootfs: &RootfsSource{ImageRef: "alpine:3.20", BaseLayerID: ""},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs empty base layer) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:   VolumeKindRootfs,
		Rootfs: &RootfsSource{ImageRef: "alpine:3.20", BaseLayerID: "base-layer", BaseUsage: Usage{Bytes: -1}},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs negative base usage) = %v, want ErrInvalidInput", err)
	}

	baseLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("layers.Create(): %v", err)
	}
	fAttr, err := env.layers.CreateFile(ctx, baseLayer.ID, layer.RootIno, "os-release", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("layers.CreateFile(): %v", err)
	}
	if _, err := env.layers.WriteAt(ctx, baseLayer.ID, fAttr.Ino, []byte("ID=alpine\n"), 0); err != nil {
		t.Fatalf("layers.WriteAt(): %v", err)
	}
	if _, err := env.layers.Seal(ctx, baseLayer.ID); err != nil {
		t.Fatalf("layers.Seal(): %v", err)
	}

	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:  VolumeKindRootfs,
		Quota: Quota{MaxBytes: 5},
		Rootfs: &RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: baseLayer.ID,
			BaseUsage:   Usage{Bytes: 10, Files: 1},
		},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("CreateVolume(rootfs base usage > quota) = %v, want ErrQuotaExceeded", err)
	}

	dataVol, dataCommit, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "data-default",
	})
	if err != nil {
		t.Fatalf("CreateVolume(data): %v", err)
	}
	if dataVol.Kind != VolumeKindData || dataVol.ImageRef != "" || dataVol.Quota.MaxBytes != DefaultVolumeMaxBytes {
		t.Fatalf("unexpected dataVol: %+v (want MaxBytes=%d)", dataVol, DefaultVolumeMaxBytes)
	}
	if dataCommit.Status != CommitStatusProcessing || dataCommit.CacheTaskID == "" || dataCommit.StatusError != "" {
		t.Fatalf("unexpected dataCommit: %+v", dataCommit)
	}
	dataTask, err := env.tasks.Get(ctx, dataCommit.CacheTaskID)
	if err != nil {
		t.Fatalf("tasks.Get(dataCommit.CacheTaskID): %v", err)
	}
	if dataTask.Module != "layercache" || dataTask.Kind != "build_layer_cache" || dataTask.DedupeKey != "layercache:"+string(dataCommit.LayerID) {
		t.Fatalf("unexpected dataTask: %+v", dataTask)
	}
	var dataPayload buildLayerCachePayload
	if err := json.Unmarshal(dataTask.Payload, &dataPayload); err != nil {
		t.Fatalf("unmarshal dataTask payload: %v", err)
	}
	if dataPayload.VolumeID != string(dataVol.ID) ||
		dataPayload.CommitID != string(dataCommit.ID) ||
		dataPayload.LayerID != dataCommit.LayerID ||
		dataPayload.ParentLayerID != "" ||
		dataPayload.DiskSizeBytes != DefaultVolumeMaxBytes {
		t.Fatalf("unexpected dataPayload: %+v", dataPayload)
	}

	rootfsVol, rootfsCommit, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "rootfs-sb",
		Kind:  VolumeKindRootfs,
		Quota: Quota{MaxBytes: (200 << 20), MaxFiles: 100},
		Rootfs: &RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: baseLayer.ID,
			BaseUsage:   Usage{Bytes: 10, Files: 1},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(rootfs): %v", err)
	}
	if rootfsVol.Kind != VolumeKindRootfs || rootfsVol.ImageRef != "alpine:3.20" {
		t.Fatalf("unexpected rootfsVol: %+v", rootfsVol)
	}
	if rootfsCommit.Usage != (Usage{Bytes: 10, Files: 1}) || rootfsCommit.Status != CommitStatusProcessing || rootfsCommit.CacheTaskID == "" {
		t.Fatalf("unexpected rootfsCommit: %+v", rootfsCommit)
	}
	if got := env.mustReadFile(t, rootfsVol.ID, "main", "/os-release"); got != "ID=alpine\n" {
		t.Fatalf("rootfs /os-release = %q, want ID=alpine\\n", got)
	}

	rootfsTask, err := env.tasks.Get(ctx, rootfsCommit.CacheTaskID)
	if err != nil {
		t.Fatalf("tasks.Get(rootfsCommit.CacheTaskID): %v", err)
	}
	var rootfsPayload buildLayerCachePayload
	if err := json.Unmarshal(rootfsTask.Payload, &rootfsPayload); err != nil {
		t.Fatalf("unmarshal rootfsTask payload: %v", err)
	}
	wantDiskSize := int64(200 << 20)
	if rootfsPayload.ParentLayerID != baseLayer.ID || rootfsPayload.DiskSizeBytes != wantDiskSize {
		t.Fatalf("unexpected rootfsPayload: %+v (want parent=%s disk=%d)", rootfsPayload, baseLayer.ID, wantDiskSize)
	}
}

func TestReadExtentPassthrough(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "extent-vol"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}
	c1 := env.mustWriteAndCommit(t, vol.ID, "main", "/data.bin", []byte("0123456789abcdef"), WritePathOptions{}, CommitOptions{})

	exported, err := env.layers.ExportTree(ctx, c1.LayerID)
	if err != nil {
		t.Fatalf("ExportTree(): %v", err)
	}
	var ext layer.FileExtent
	found := false
	for _, in := range exported {
		if in.Attr.Kind == layer.KindRegular && len(in.Extents) > 0 {
			ext = in.Extents[0]
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected regular file extent in exported tree")
	}

	if _, err := env.store.ReadExtent(nil, ext, make([]byte, 4), 0); !errors.Is(err, ErrNilContext) {
		t.Fatalf("ReadExtent(nil ctx) = %v, want ErrNilContext", err)
	}

	buf := make([]byte, 6)
	n, err := env.store.ReadExtent(ctx, ext, buf, 4)
	if err != nil || n != 6 || string(buf) != "456789" {
		t.Fatalf("ReadExtent() = (%d, %q, %v), want (6, 456789, nil)", n, string(buf), err)
	}

	if _, err := env.store.ReadExtentBatch(nil, nil); !errors.Is(err, ErrNilContext) {
		t.Fatalf("ReadExtentBatch(nil ctx) = %v, want ErrNilContext", err)
	}
	b1 := make([]byte, 4)
	b2 := make([]byte, 6)
	batchRes, err := env.store.ReadExtentBatch(ctx, []layer.ExtentReadRequest{
		{Extent: ext, RelOff: 0, Dst: b1},
		{Extent: ext, RelOff: 10, Dst: b2},
		{Extent: ext, RelOff: -1, Dst: make([]byte, 2)},
	})
	if err != nil || len(batchRes) != 3 {
		t.Fatalf("ReadExtentBatch() = (%+v, %v)", batchRes, err)
	}
	if batchRes[0].Err != nil || batchRes[0].N != 4 || string(b1) != "0123" {
		t.Fatalf("batchRes[0] = %+v data=%q", batchRes[0], string(b1))
	}
	if batchRes[1].Err != nil || batchRes[1].N != 6 || string(b2) != "abcdef" {
		t.Fatalf("batchRes[1] = %+v data=%q", batchRes[1], string(b2))
	}
	if !errors.Is(batchRes[2].Err, layer.ErrOutOfRange) {
		t.Fatalf("batchRes[2].Err = %v, want layer.ErrOutOfRange", batchRes[2].Err)
	}
}

func TestCommitStatusStateMachineChainAndRetry(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "status-chain"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	c1 := env.mustWriteAndCommit(t, vol.ID, "main", "/f1.txt", []byte("one"), WritePathOptions{}, CommitOptions{})
	c2 := env.mustWriteAndCommit(t, vol.ID, "main", "/f2.txt", []byte("two"), WritePathOptions{}, CommitOptions{})

	t0, err := env.tasks.Get(ctx, c0.CacheTaskID)
	if err != nil {
		t.Fatalf("tasks.Get(t0): %v", err)
	}
	t1, err := env.tasks.Get(ctx, c1.CacheTaskID)
	if err != nil {
		t.Fatalf("tasks.Get(t1): %v", err)
	}
	t2, err := env.tasks.Get(ctx, c2.CacheTaskID)
	if err != nil {
		t.Fatalf("tasks.Get(t2): %v", err)
	}

	if t0.DependsOnTaskID != "" {
		t.Fatalf("t0.DependsOnTaskID = %q, want empty", t0.DependsOnTaskID)
	}
	if t1.DependsOnTaskID != c0.CacheTaskID || t1.DependsOnMode != task.DependsOnSuccess {
		t.Fatalf("t1 dependency = (%q, %q), want (%q, success)", t1.DependsOnTaskID, t1.DependsOnMode, c0.CacheTaskID)
	}
	if t2.DependsOnTaskID != c1.CacheTaskID || t2.DependsOnMode != task.DependsOnSuccess {
		t.Fatalf("t2 dependency = (%q, %q), want (%q, success)", t2.DependsOnTaskID, t2.DependsOnMode, c1.CacheTaskID)
	}

	adapter := NewCommitStatusAdapter(env.store)
	if err := adapter.MarkCommitReady(ctx, string(vol.ID), "nonexistent-commit"); err != nil {
		t.Fatalf("adapter.MarkCommitReady(missing) = %v, want nil", err)
	}
	if err := adapter.MarkCommitFailed(ctx, string(vol.ID), "nonexistent-commit", "err"); err != nil {
		t.Fatalf("adapter.MarkCommitFailed(missing) = %v, want nil", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, "nonexistent-commit"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("store.MarkCommitReady(missing) = %v, want ErrNotFound", err)
	}
	if err := env.store.MarkCommitFailed(ctx, vol.ID, "nonexistent-commit", "err"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("store.MarkCommitFailed(missing) = %v, want ErrNotFound", err)
	}

	if err := adapter.MarkCommitReady(ctx, string(vol.ID), string(c0.ID)); err != nil {
		t.Fatalf("adapter.MarkCommitReady(c0): %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, c0.ID); err != nil {
		t.Fatalf("idempotent MarkCommitReady(c0): %v", err)
	}
	if err := env.store.MarkCommitFailed(ctx, vol.ID, c0.ID, "late failure"); err != nil {
		t.Fatalf("MarkCommitFailed(already success) error = %v", err)
	}
	gotC0, err := env.store.GetCommit(ctx, vol.ID, c0.ID)
	if err != nil || gotC0.Status != CommitStatusSuccess || gotC0.StatusError != "" {
		t.Fatalf("c0 after MarkCommitFailed on success = (%+v, %v), must NOT regress", gotC0, err)
	}

	if _, err := env.pool.Exec(ctx, `UPDATE task.tasks SET status = 'failed', last_error = 'disk full' WHERE id = $1`, string(c1.CacheTaskID)); err != nil {
		t.Fatalf("fail t1 in pg: %v", err)
	}
	if err := adapter.MarkCommitFailed(ctx, string(vol.ID), string(c1.ID), "disk full"); err != nil {
		t.Fatalf("MarkCommitFailed(c1): %v", err)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	start := time.Now()
	_, err = env.store.WaitCommitReady(waitCtx, vol.ID, c1.ID)
	elapsed := time.Since(start)
	if !errors.Is(err, ErrCommitFailed) || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("WaitCommitReady(failed c1) = %v, want ErrCommitFailed with 'disk full'", err)
	}
	if elapsed > time.Second {
		t.Fatalf("WaitCommitReady(failed c1) took %v, expected immediate failure return", elapsed)
	}

	if _, err := env.store.RetryCommitCache(ctx, vol.ID, c2.ID, task.RetryOptions{BypassDependency: false}); !errors.Is(err, ErrConflict) {
		t.Fatalf("RetryCommitCache(processing c2 without BypassDependency) = %v, want ErrConflict", err)
	}
	bypassedC2, err := env.store.RetryCommitCache(ctx, vol.ID, c2.ID, task.RetryOptions{BypassDependency: true})
	if err != nil || bypassedC2.Status != CommitStatusProcessing {
		t.Fatalf("RetryCommitCache(c2, BypassDependency:true) = (%+v, %v)", bypassedC2, err)
	}
	t2After, err := env.tasks.Get(ctx, c2.CacheTaskID)
	if err != nil || t2After.DependsOnTaskID != "" || t2After.Status != task.StatusPending {
		t.Fatalf("t2 after BypassDependency = (%+v, %v), want empty DependsOnTaskID and pending", t2After, err)
	}

	retriedC1, err := env.store.RetryCommitCache(ctx, vol.ID, c1.ID, task.RetryOptions{ResetAttempts: true})
	if err != nil || retriedC1.Status != CommitStatusProcessing || retriedC1.StatusError != "" {
		t.Fatalf("RetryCommitCache(failed c1) = (%+v, %v)", retriedC1, err)
	}
	t1After, err := env.tasks.Get(ctx, c1.CacheTaskID)
	if err != nil || t1After.Status != task.StatusPending {
		t.Fatalf("t1 after RetryCommitCache = (%+v, %v), want pending", t1After, err)
	}

	go func() {
		time.Sleep(40 * time.Millisecond)
		_ = env.store.MarkCommitReady(context.Background(), vol.ID, c1.ID)
	}()
	readyC1, err := env.store.WaitCommitReady(waitCtx, vol.ID, c1.ID)
	if err != nil || readyC1.Status != CommitStatusSuccess {
		t.Fatalf("WaitCommitReady(c1) = (%+v, %v), want success", readyC1, err)
	}

	if _, err := env.store.RetryCommitCache(ctx, vol.ID, c1.ID, task.RetryOptions{}); !errors.Is(err, ErrConflict) {
		t.Fatalf("RetryCommitCache(success c1) = %v, want ErrConflict", err)
	}

	c3 := env.mustWriteAndCommit(t, vol.ID, "main", "/f3.txt", []byte("three"), WritePathOptions{}, CommitOptions{})
	if err := env.store.MarkCommitReady(ctx, vol.ID, c3.ID); err != nil {
		t.Fatalf("MarkCommitReady(c3): %v", err)
	}
	c4 := env.mustWriteAndCommit(t, vol.ID, "main", "/f4.txt", []byte("four"), WritePathOptions{}, CommitOptions{})
	t4, err := env.tasks.Get(ctx, c4.CacheTaskID)
	if err != nil {
		t.Fatalf("tasks.Get(t4): %v", err)
	}
	if t4.DependsOnTaskID != "" {
		t.Fatalf("t4.DependsOnTaskID when parent c3 is already success = %q, want empty", t4.DependsOnTaskID)
	}
}

func TestCommitExpectedParentAndMergeCAS(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "cas-vol"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	u1, err := env.store.Upper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("Upper(u1): %v", err)
	}
	f1, err := u1.CreateFile(ctx, layer.RootIno, "a.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("u1.CreateFile: %v", err)
	}
	if _, err := u1.WriteAt(ctx, f1.Ino, []byte("a"), 0); err != nil {
		t.Fatalf("u1.WriteAt: %v", err)
	}
	if err := u1.Close(ctx); err != nil {
		t.Fatalf("u1.Close: %v", err)
	}

	c1, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{ExpectedParent: c0.ID, Message: "c1"})
	if err != nil {
		t.Fatalf("Commit(ExpectedParent=c0): %v", err)
	}

	bAfterC1, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || bAfterC1.CommitID != c1.ID {
		t.Fatalf("branch main head = (%+v, %v), want %s", bAfterC1, err, c1.ID)
	}
	if _, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{ExpectedParent: c0.ID, Message: "stale"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("Commit(stale ExpectedParent) = %v, want ErrConflict", err)
	}
	metaPre, err := env.layers.StatLayer(ctx, bAfterC1.UpperLayerID)
	if err != nil || metaPre.State != layer.StateWritable {
		t.Fatalf("upper layer after pre-check conflict = (%+v, %v), want writable", metaPre, err)
	}

	if err := env.store.WriteFile(ctx, vol.ID, "main", "/pending.txt", []byte("keep-me"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(/pending.txt): %v", err)
	}
	bBeforeRace, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(before race): %v", err)
	}
	raceLayerID := bBeforeRace.UpperLayerID

	lockTx, err := env.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin lockTx: %v", err)
	}
	if _, err := lockTx.Exec(ctx, `SELECT id FROM volume.volumes WHERE id = $1 FOR UPDATE`, string(vol.ID)); err != nil {
		_ = lockTx.Rollback(ctx)
		t.Fatalf("lock volume: %v", err)
	}

	commitErrCh := make(chan error, 1)
	go func() {
		_, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{ExpectedParent: c1.ID, Message: "race"})
		commitErrCh <- err
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		meta, statErr := env.layers.StatLayer(ctx, raceLayerID)
		if statErr == nil && meta.State == layer.StateSealed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := lockTx.Exec(ctx, `UPDATE volume.branches SET commit_id = $1 WHERE volume_id = $2 AND name = 'main'`, string(c0.ID), string(vol.ID)); err != nil {
		_ = lockTx.Rollback(ctx)
		t.Fatalf("move main head under lock: %v", err)
	}
	if err := lockTx.Commit(ctx); err != nil {
		t.Fatalf("Commit lockTx: %v", err)
	}

	if err := <-commitErrCh; !errors.Is(err, ErrConflict) {
		t.Fatalf("post-seal CAS Commit = %v, want ErrConflict", err)
	}
	bAfterRace, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(after race): %v", err)
	}
	if bAfterRace.UpperLayerID == raceLayerID || !bAfterRace.UpperDirty {
		t.Fatalf("expected recovered writable upper layer != %s with UpperDirty=true, got %+v", raceLayerID, bAfterRace)
	}
	metaRecovered, err := env.layers.StatLayer(ctx, bAfterRace.UpperLayerID)
	if err != nil || metaRecovered.State != layer.StateWritable {
		t.Fatalf("recovered upper layer state = (%+v, %v), want writable", metaRecovered, err)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/pending.txt"); got != "keep-me" {
		t.Fatalf("recovered upper /pending.txt = %q, want keep-me", got)
	}
	if err := env.store.WriteFile(ctx, vol.ID, "main", "/after-race.txt", []byte("ok"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile after post-seal recovery failed: %v", err)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, raceLayerID)

	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-target", string(c0.ID)); err != nil {
		t.Fatalf("CreateBranch(ff-target): %v", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-src", string(c1.ID)); err != nil {
		t.Fatalf("CreateBranch(ff-src): %v", err)
	}
	ffOther := env.mustWriteAndCommit(t, vol.ID, "ff-src", "/other.txt", []byte("x"), WritePathOptions{}, CommitOptions{})

	lockTx2, err := env.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin lockTx2: %v", err)
	}
	if _, err := lockTx2.Exec(ctx, `SELECT id FROM volume.volumes WHERE id = $1 FOR UPDATE`, string(vol.ID)); err != nil {
		_ = lockTx2.Rollback(ctx)
		t.Fatalf("lock volume for ff: %v", err)
	}

	mergeErrCh := make(chan error, 1)
	go func() {
		_, err := env.store.Merge(ctx, vol.ID, "ff-target", "ff-src", MergeOptions{})
		mergeErrCh <- err
	}()

	time.Sleep(50 * time.Millisecond)
	if _, err := lockTx2.Exec(ctx, `UPDATE volume.branches SET commit_id = $1 WHERE volume_id = $2 AND name = 'ff-target'`, string(c1.ID), string(vol.ID)); err != nil {
		_ = lockTx2.Rollback(ctx)
		t.Fatalf("move ff-target under lock: %v", err)
	}
	if err := lockTx2.Commit(ctx); err != nil {
		t.Fatalf("Commit lockTx2: %v", err)
	}
	if err := <-mergeErrCh; !errors.Is(err, ErrConflict) {
		t.Fatalf("fast-forward Merge CAS conflict = %v, want ErrConflict", err)
	}
	_ = ffOther
}

func TestMountGatingLeasesAndActiveMountProtection(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	env.store.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "mount-vol"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-1",
		TTL:        30 * time.Second,
	}); !errors.Is(err, ErrCommitNotReady) {
		t.Fatalf("AcquireMount(processing HEAD) = %v, want ErrCommitNotReady", err)
	}

	if err := env.store.MarkCommitFailed(ctx, vol.ID, c0.ID, "corrupt tree"); err != nil {
		t.Fatalf("MarkCommitFailed(c0): %v", err)
	}
	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-1",
		TTL:        30 * time.Second,
	}); !errors.Is(err, ErrCommitFailed) || !strings.Contains(err.Error(), "corrupt tree") {
		t.Fatalf("AcquireMount(failed HEAD) = %v, want ErrCommitFailed with reason", err)
	}

	if err := env.store.MarkCommitReady(ctx, vol.ID, c0.ID); err != nil {
		t.Fatalf("MarkCommitReady(c0): %v", err)
	}

	mRW, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(rw): %v", err)
	}
	mainBranch, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main): %v", err)
	}
	if mRW.CommitID != c0.ID || mRW.LayerID != c0.LayerID || mRW.UpperLayerID != mainBranch.UpperLayerID || mRW.UpperDirty != mainBranch.UpperDirty || mRW.Mode != MountModeRW || mRW.HolderKind != MountHolderSandbox || mRW.HolderID != "sb-1" {
		t.Fatalf("unexpected mRW: %+v", mRW)
	}

	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-2",
		TTL:        30 * time.Second,
	}); !errors.Is(err, ErrMountActive) {
		t.Fatalf("second rw AcquireMount = %v, want ErrMountActive", err)
	}

	mRO1, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(ro-1): %v", err)
	}
	mRO2, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-2",
	})
	if err != nil {
		t.Fatalf("AcquireMount(ro-2 default TTL): %v", err)
	}
	if mRO2.ExpiresAt.Sub(mRO2.CreatedAt) != DefaultMountTTL {
		t.Fatalf("default TTL = %v, want %v", mRO2.ExpiresAt.Sub(mRO2.CreatedAt), DefaultMountTTL)
	}

	mounts, err := env.store.ListMounts(ctx, vol.ID)
	if err != nil || len(mounts) != 3 {
		t.Fatalf("ListMounts = (%d, %v), want 3", len(mounts), err)
	}

	if _, err := env.store.HeartbeatMount(ctx, mRW.ID, 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("HeartbeatMount(ttl=0) = %v, want ErrInvalidInput", err)
	}
	advance(10 * time.Second)
	hbRW, err := env.store.HeartbeatMount(ctx, mRW.ID, 40*time.Second)
	if err != nil {
		t.Fatalf("HeartbeatMount(): %v", err)
	}
	if !hbRW.ExpiresAt.After(mRW.ExpiresAt) || hbRW.CommitID != c0.ID || hbRW.LayerID != c0.LayerID || hbRW.UpperLayerID != mainBranch.UpperLayerID {
		t.Fatalf("unexpected hbRW: %+v", hbRW)
	}

	if err := env.store.DeleteVolume(ctx, vol.ID); !errors.Is(err, ErrMountActive) {
		t.Fatalf("DeleteVolume with active mounts = %v, want ErrMountActive", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "main", string(c0.ID), ResetBranchOptions{}); !errors.Is(err, ErrMountActive) {
		t.Fatalf("ResetBranch with active mounts = %v, want ErrMountActive", err)
	}
	if _, err := env.store.DiscardUpper(ctx, vol.ID, "main"); !errors.Is(err, ErrMountActive) {
		t.Fatalf("DiscardUpper with active mounts = %v, want ErrMountActive", err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat): %v", err)
	}
	mFeat, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "feat",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-feat",
		TTL:        20 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(feat): %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); !errors.Is(err, ErrMountActive) {
		t.Fatalf("DeleteBranch(feat) with active mount = %v, want ErrMountActive", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "feat", string(c0.ID), ResetBranchOptions{}); !errors.Is(err, ErrMountActive) {
		t.Fatalf("ResetBranch(feat) with active mount = %v, want ErrMountActive", err)
	}

	if err := env.store.ReleaseMount(ctx, mRO1.ID); err != nil {
		t.Fatalf("ReleaseMount(mRO1): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, mRO1.ID); err != nil {
		t.Fatalf("second ReleaseMount(mRO1): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, mRO2.ID); err != nil {
		t.Fatalf("ReleaseMount(mRO2): %v", err)
	}

	advance(60 * time.Second)
	if _, err := env.store.HeartbeatMount(ctx, mRW.ID, 30*time.Second); !errors.Is(err, ErrNotFound) {
		t.Fatalf("HeartbeatMount(expired) = %v, want ErrNotFound", err)
	}
	if active, err := env.store.ListMounts(ctx, vol.ID); err != nil || len(active) != 0 {
		t.Fatalf("ListMounts after expiry = (%d, %v), want 0", len(active), err)
	}

	mRWNew, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-3",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(rw after previous expired): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, mRWNew.ID); err != nil {
		t.Fatalf("ReleaseMount(mRWNew): %v", err)
	}

	if _, err := env.store.ResetBranch(ctx, vol.ID, "feat", string(c0.ID), ResetBranchOptions{}); err != nil {
		t.Fatalf("ResetBranch(feat) after mount expired = %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); err != nil {
		t.Fatalf("DeleteBranch(feat) after mount expired = %v", err)
	}
	if err := env.store.DeleteVolume(ctx, vol.ID); err != nil {
		t.Fatalf("DeleteVolume after mounts released/expired = %v", err)
	}
	_ = mFeat
}

func TestUpperWriteFilesBatchNetQuota(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "batch-quota",
		Quota: Quota{MaxBytes: 10, MaxFiles: 10},
	})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	upper, err := env.store.Upper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("Upper(): %v", err)
	}
	defer func() {
		_ = upper.Close(context.Background())
	}()

	f1, err := upper.CreateFile(ctx, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1): %v", err)
	}
	f2, err := upper.CreateFile(ctx, layer.RootIno, "f2", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2): %v", err)
	}
	if _, err := upper.WriteAt(ctx, f1.Ino, []byte("12345678"), 0); err != nil {
		t.Fatalf("WriteAt(f1): %v", err)
	}
	if u := upper.Usage(); u.Bytes != 8 {
		t.Fatalf("initial usage bytes = %d, want 8", u.Bytes)
	}

	err = upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 2, Reader: bytes.NewReader([]byte("ab")), Replace: true},
		{Ino: f2.Ino, Offset: 0, Size: 8, Reader: bytes.NewReader([]byte("01234567")), Replace: true},
	})
	if err != nil {
		t.Fatalf("WriteFilesBatch(net delta +2 within quota 10) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after net-delta batch = %d, want 10", u.Bytes)
	}

	err = upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 3, Reader: bytes.NewReader([]byte("xyz")), Replace: true},
	})
	if !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFilesBatch(over quota) = %v, want ErrQuotaExceeded", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after rejected batch = %d, want 10", u.Bytes)
	}

	err = upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f2.Ino, Offset: 0, Size: 0, Replace: true},
		{Ino: f1.Ino, Offset: 2, Size: 3, Reader: bytes.NewReader([]byte("cde")), Replace: false},
	})
	if err != nil {
		t.Fatalf("WriteFilesBatch(truncate f2 + append f1) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 5 {
		t.Fatalf("usage after truncate+append batch = %d, want 5", u.Bytes)
	}

	if err := upper.Sync(ctx); err != nil {
		t.Fatalf("upper.Sync(): %v", err)
	}
	c, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "batch"})
	if err != nil {
		t.Fatalf("Commit(): %v", err)
	}
	if c.Usage.Bytes != 5 {
		t.Fatalf("committed usage bytes = %d, want 5", c.Usage.Bytes)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/f1"); got != "abcde" {
		t.Fatalf("/f1 = %q, want abcde", got)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/f2"); got != "" {
		t.Fatalf("/f2 = %q, want empty", got)
	}
}

func TestDurableReclaimPendingFailedAndProcessing(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "reclaim-modes"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "b-pending", "main"); err != nil {
		t.Fatalf("CreateBranch(b-pending): %v", err)
	}
	cPending := env.mustWriteAndCommit(t, vol.ID, "b-pending", "/p.txt", []byte("pending"), WritePathOptions{}, CommitOptions{})
	if err := env.store.DeleteBranch(ctx, vol.ID, "b-pending"); err != nil {
		t.Fatalf("DeleteBranch(b-pending): %v", err)
	}
	tPending, err := env.tasks.Get(ctx, cPending.CacheTaskID)
	if err != nil || tPending.Status != task.StatusSuccess || !strings.Contains(string(tPending.Result), "commit_deleted") {
		t.Fatalf("pending cache task after DeleteBranch = (%+v, %v), want canceled success", tPending, err)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, cPending.LayerID)
	if !env.cacheDeleter.hasDeleted(cPending.LayerID) {
		t.Fatalf("expected cacheDeleter.Delete(%s) to be called", cPending.LayerID)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "b-failed", "main"); err != nil {
		t.Fatalf("CreateBranch(b-failed): %v", err)
	}
	cFailed := env.mustWriteAndCommit(t, vol.ID, "b-failed", "/f.txt", []byte("failed"), WritePathOptions{}, CommitOptions{})
	if _, err := env.pool.Exec(ctx, `UPDATE task.tasks SET status = 'failed', last_error = 'boom' WHERE id = $1`, string(cFailed.CacheTaskID)); err != nil {
		t.Fatalf("mark cFailed task failed: %v", err)
	}
	if err := env.store.MarkCommitFailed(ctx, vol.ID, cFailed.ID, "boom"); err != nil {
		t.Fatalf("MarkCommitFailed(cFailed): %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "b-failed"); err != nil {
		t.Fatalf("DeleteBranch(b-failed): %v", err)
	}
	env.waitReclaim()
	env.assertLayerMissing(t, cFailed.LayerID)

	if _, err := env.store.CreateBranch(ctx, vol.ID, "b-proc", "main"); err != nil {
		t.Fatalf("CreateBranch(b-proc): %v", err)
	}
	cProc := env.mustWriteAndCommit(t, vol.ID, "b-proc", "/proc.txt", []byte("proc"), WritePathOptions{}, CommitOptions{})

	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	cacheRunner, err := task.NewRunner(task.RunnerOptions{
		DB:              env.pool,
		WorkerID:        "fake-cache-worker",
		Concurrency:     1,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        5 * time.Second,
		ReclaimInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner(cache): %v", err)
	}
	if err := cacheRunner.RegisterHandler("layercache", "build_layer_cache", task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			if tk.ID == cProc.CacheTaskID {
				close(startedCh)
				<-releaseCh
				return nil, task.Permanent(errors.New("simulated terminal failure"))
			}
			return json.RawMessage(`{"ok":true}`), nil
		},
	}); err != nil {
		t.Fatalf("RegisterHandler(cache): %v", err)
	}
	if err := cacheRunner.Start(ctx); err != nil {
		t.Fatalf("cacheRunner.Start(): %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = cacheRunner.Stop(stopCtx)
	}()

	select {
	case <-startedCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for fake cache worker to claim %s", cProc.CacheTaskID)
	}

	if err := env.store.DeleteBranch(ctx, vol.ID, "b-proc"); err != nil {
		t.Fatalf("DeleteBranch(b-proc): %v", err)
	}

	reclaimTasks, err := env.tasks.List(ctx, task.ListFilter{
		Module: TaskModule,
		Kind:   TaskKindReclaimLayer,
	})
	if err != nil {
		t.Fatalf("tasks.List(reclaim): %v", err)
	}
	var procReclaim *task.Task
	wantDedupe := "volume:reclaim:" + string(cProc.LayerID)
	for i := range reclaimTasks {
		if reclaimTasks[i].DedupeKey == wantDedupe {
			procReclaim = &reclaimTasks[i]
			break
		}
	}
	if procReclaim == nil {
		t.Fatalf("expected reclaim_layer task with dedupe_key %q", wantDedupe)
	}
	if procReclaim.DependsOnTaskID != cProc.CacheTaskID || procReclaim.DependsOnMode != task.DependsOnTerminal {
		t.Fatalf("reclaim task dep = (%q, %q), want (%q, terminal)", procReclaim.DependsOnTaskID, procReclaim.DependsOnMode, cProc.CacheTaskID)
	}
	env.assertLayerExists(t, cProc.LayerID)

	close(releaseCh)
	env.waitReclaim()
	env.assertLayerMissing(t, cProc.LayerID)
	if !env.cacheDeleter.hasDeleted(cProc.LayerID) {
		t.Fatalf("expected cacheDeleter.Delete(%s) after terminal cache failure", cProc.LayerID)
	}
}
