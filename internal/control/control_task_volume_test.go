package control

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/volume"
)

func waitForControlTaskTerminal(t *testing.T, ts task.Store, id task.TaskID) task.Task {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		got, err := ts.Get(context.Background(), id)
		if err != nil {
			t.Fatalf("task.Get(%s): %v", id, err)
		}
		if got.Status == task.StatusSuccess || got.Status == task.StatusFailed {
			return got
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for task %s to reach terminal state", id)
	return task.Task{}
}

func waitForControlReclaimIdle(t *testing.T, ts task.Store) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pending, err1 := ts.List(context.Background(), task.ListFilter{
			Module: VolumeTaskModule,
			Kind:   VolumeTaskKindReclaimLayer,
			Status: task.StatusPending,
		})
		processing, err2 := ts.List(context.Background(), task.ListFilter{
			Module: VolumeTaskModule,
			Kind:   VolumeTaskKindReclaimLayer,
			Status: task.StatusProcessing,
		})
		if err1 == nil && err2 == nil && len(pending) == 0 && len(processing) == 0 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for reclaim_layer tasks to drain")
}

func TestSchedulerValidationAndNilSafety(t *testing.T) {
	if _, err := NewScheduler(nil, SchedulerOptions{}); !errors.Is(err, task.ErrNilContext) {
		t.Fatalf("NewScheduler(nil ctx) = %v, want task.ErrNilContext", err)
	}
	if _, err := NewScheduler(context.Background(), SchedulerOptions{}); !errors.Is(err, task.ErrInvalidInput) {
		t.Fatalf("NewScheduler(nil DB) = %v, want task.ErrInvalidInput", err)
	}
	var nilSched *Scheduler
	if nilSched.Store() != nil || nilSched.VolumeOutbox() != nil {
		t.Fatalf("nil scheduler should return nil Store and VolumeOutbox")
	}
	if err := nilSched.Start(context.Background(), SchedulerTargets{}); !errors.Is(err, errInvalidInput) {
		t.Fatalf("nilSched.Start() = %v, want errInvalidInput", err)
	}
	if err := nilSched.Close(context.Background()); err != nil {
		t.Fatalf("nilSched.Close() = %v, want nil", err)
	}
	if err := registerVolumeTaskHandlers(nil, nil); !errors.Is(err, errInvalidInput) {
		t.Fatalf("registerVolumeTaskHandlers(nil, nil) = %v, want errInvalidInput", err)
	}
}

func TestVolumeOutboxPayloadsChainAndRetry(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	layerStore, err := layer.New(ctx, layer.Options{DB: pool, Objects: objStore})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	sched, err := NewScheduler(ctx, SchedulerOptions{
		DB:           pool,
		WorkerID:     "ctrl-chain-worker",
		Concurrency:  2,
		PollInterval: 20 * time.Millisecond,
		LeaseTTL:     5 * time.Second,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close(context.Background()) })

	volStore, err := volume.New(ctx, volume.Options{
		DB:      pool,
		Layers:  layerStore,
		Objects: objStore,
		Outbox:  sched.VolumeOutbox(),
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volStore.Close() })

	svc, err := New(Options{
		DB:        pool,
		Volumes:   volStore,
		Scheduler: sched,
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	baseLayer, err := layerStore.Create(ctx)
	if err != nil {
		t.Fatalf("layers.Create: %v", err)
	}
	fAttr, err := layerStore.CreateFile(ctx, baseLayer.ID, layer.RootIno, "os-release", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("layers.CreateFile: %v", err)
	}
	if _, err := layerStore.WriteAt(ctx, baseLayer.ID, fAttr.Ino, []byte("ID=alpine\n"), 0); err != nil {
		t.Fatalf("layers.WriteAt: %v", err)
	}
	if _, err := layerStore.Seal(ctx, baseLayer.ID); err != nil {
		t.Fatalf("layers.Seal: %v", err)
	}

	dataVol, dataCommit, err := volStore.CreateVolume(ctx, volume.CreateVolumeOptions{Name: "data-default"})
	if err != nil {
		t.Fatalf("CreateVolume(data): %v", err)
	}
	if dataCommit.Status != volume.CommitStatusProcessing || dataCommit.CacheTaskID == "" {
		t.Fatalf("unexpected dataCommit: %+v", dataCommit)
	}
	dataTask, err := sched.Store().Get(ctx, task.TaskID(dataCommit.CacheTaskID))
	if err != nil {
		t.Fatalf("tasks.Get(dataCommit): %v", err)
	}
	if dataTask.Module != VolumeTaskModule || dataTask.Kind != VolumeTaskKindBuildLayerCache || dataTask.DedupeKey != "volume:layercache:"+string(dataCommit.LayerID) {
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
		dataPayload.DiskSizeBytes != volume.DefaultVolumeMaxBytes {
		t.Fatalf("unexpected dataPayload: %+v", dataPayload)
	}

	_, rootfsCommit, err := volStore.CreateVolume(ctx, volume.CreateVolumeOptions{
		Name:  "rootfs-sb",
		Kind:  volume.VolumeKindRootfs,
		Quota: volume.Quota{MaxBytes: 200 << 20, MaxFiles: 100},
		Rootfs: &volume.RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: baseLayer.ID,
			BaseUsage:   volume.Usage{Bytes: 10, Files: 1},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(rootfs): %v", err)
	}
	rootfsTask, err := sched.Store().Get(ctx, task.TaskID(rootfsCommit.CacheTaskID))
	if err != nil {
		t.Fatalf("tasks.Get(rootfsCommit): %v", err)
	}
	var rootfsPayload buildLayerCachePayload
	if err := json.Unmarshal(rootfsTask.Payload, &rootfsPayload); err != nil {
		t.Fatalf("unmarshal rootfsTask payload: %v", err)
	}
	if rootfsPayload.ParentLayerID != baseLayer.ID || rootfsPayload.DiskSizeBytes != int64(200<<20) {
		t.Fatalf("unexpected rootfsPayload: %+v", rootfsPayload)
	}

	vol, c0, err := volStore.CreateVolume(ctx, volume.CreateVolumeOptions{Name: "status-chain"})
	if err != nil {
		t.Fatalf("CreateVolume(status-chain): %v", err)
	}
	if err := volStore.WriteFile(ctx, vol.ID, "main", "/f1.txt", []byte("one"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile f1: %v", err)
	}
	c1, err := volStore.Commit(ctx, vol.ID, "main", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit c1: %v", err)
	}
	if err := volStore.WriteFile(ctx, vol.ID, "main", "/f2.txt", []byte("two"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile f2: %v", err)
	}
	c2, err := volStore.Commit(ctx, vol.ID, "main", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit c2: %v", err)
	}

	t0, err := sched.Store().Get(ctx, task.TaskID(c0.CacheTaskID))
	if err != nil {
		t.Fatalf("tasks.Get(t0): %v", err)
	}
	t1, err := sched.Store().Get(ctx, task.TaskID(c1.CacheTaskID))
	if err != nil {
		t.Fatalf("tasks.Get(t1): %v", err)
	}
	t2, err := sched.Store().Get(ctx, task.TaskID(c2.CacheTaskID))
	if err != nil {
		t.Fatalf("tasks.Get(t2): %v", err)
	}
	if t0.DependsOnTaskID != "" {
		t.Fatalf("t0.DependsOnTaskID = %q, want empty", t0.DependsOnTaskID)
	}
	if string(t1.DependsOnTaskID) != c0.CacheTaskID || t1.DependsOnMode != task.DependsOnSuccess {
		t.Fatalf("t1 dependency = (%q, %q), want (%q, success)", t1.DependsOnTaskID, t1.DependsOnMode, c0.CacheTaskID)
	}
	if string(t2.DependsOnTaskID) != c1.CacheTaskID || t2.DependsOnMode != task.DependsOnSuccess {
		t.Fatalf("t2 dependency = (%q, %q), want (%q, success)", t2.DependsOnTaskID, t2.DependsOnMode, c1.CacheTaskID)
	}

	if _, err := pool.Exec(ctx, `UPDATE task.tasks SET status = 'failed', last_error = 'disk full' WHERE id = $1`, c1.CacheTaskID); err != nil {
		t.Fatalf("fail t1 in pg: %v", err)
	}
	if err := volStore.MarkCommitFailed(ctx, vol.ID, c1.ID, "disk full"); err != nil {
		t.Fatalf("MarkCommitFailed(c1): %v", err)
	}

	if _, err := svc.RetryCommitCache(ctx, vol.ID, c2.ID, api.RetryCommitCacheRequest{BypassDependency: false}); !errors.Is(err, volume.ErrConflict) {
		t.Fatalf("RetryCommitCache(processing c2 without BypassDependency) = %v, want volume.ErrConflict", err)
	}
	bypassedC2, err := svc.RetryCommitCache(ctx, vol.ID, c2.ID, api.RetryCommitCacheRequest{BypassDependency: true})
	if err != nil || bypassedC2.Status != string(volume.CommitStatusProcessing) {
		t.Fatalf("RetryCommitCache(c2, BypassDependency:true) = (%+v, %v)", bypassedC2, err)
	}
	t2After, err := sched.Store().Get(ctx, task.TaskID(c2.CacheTaskID))
	if err != nil || t2After.DependsOnTaskID != "" || t2After.Status != task.StatusPending {
		t.Fatalf("t2 after BypassDependency = (%+v, %v), want empty DependsOnTaskID and pending", t2After, err)
	}

	retriedC1, err := svc.RetryCommitCache(ctx, vol.ID, c1.ID, api.RetryCommitCacheRequest{ResetAttempts: true})
	if err != nil || retriedC1.Status != string(volume.CommitStatusProcessing) || retriedC1.StatusError != "" {
		t.Fatalf("RetryCommitCache(failed c1) = (%+v, %v)", retriedC1, err)
	}
	t1After, err := sched.Store().Get(ctx, task.TaskID(c1.CacheTaskID))
	if err != nil || t1After.Status != task.StatusPending {
		t.Fatalf("t1 after RetryCommitCache = (%+v, %v), want pending", t1After, err)
	}

	if err := volStore.MarkCommitReady(ctx, vol.ID, c1.ID); err != nil {
		t.Fatalf("MarkCommitReady(c1): %v", err)
	}
	if _, err := svc.RetryCommitCache(ctx, vol.ID, c1.ID, api.RetryCommitCacheRequest{}); !errors.Is(err, volume.ErrConflict) {
		t.Fatalf("RetryCommitCache(success c1) = %v, want volume.ErrConflict", err)
	}

	if err := volStore.WriteFile(ctx, vol.ID, "main", "/f3.txt", []byte("three"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile f3: %v", err)
	}
	c3, err := volStore.Commit(ctx, vol.ID, "main", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit c3: %v", err)
	}
	if err := volStore.MarkCommitReady(ctx, vol.ID, c3.ID); err != nil {
		t.Fatalf("MarkCommitReady(c3): %v", err)
	}
	if err := volStore.WriteFile(ctx, vol.ID, "main", "/f4.txt", []byte("four"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile f4: %v", err)
	}
	c4, err := volStore.Commit(ctx, vol.ID, "main", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit c4: %v", err)
	}
	t4, err := sched.Store().Get(ctx, task.TaskID(c4.CacheTaskID))
	if err != nil {
		t.Fatalf("tasks.Get(t4): %v", err)
	}
	if t4.DependsOnTaskID != "" {
		t.Fatalf("t4.DependsOnTaskID when parent c3 is already success = %q, want empty", t4.DependsOnTaskID)
	}
}

func TestVolumeLayerCacheTaskHandler(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	layerStore, err := layer.New(ctx, layer.Options{DB: pool, Objects: objStore})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	sched, err := NewScheduler(ctx, SchedulerOptions{
		DB:           pool,
		WorkerID:     "ctrl-lc-worker",
		Concurrency:  2,
		PollInterval: 20 * time.Millisecond,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close(context.Background()) })

	volStore, err := volume.New(ctx, volume.Options{
		DB:                    pool,
		Layers:                layerStore,
		Objects:               objStore,
		Outbox:                sched.VolumeOutbox(),
		DefaultVolumeMaxBytes: 128 << 20,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volStore.Close() })

	vol, c0, err := volStore.CreateVolume(ctx, volume.CreateVolumeOptions{Name: "lc-worker-ok"})
	if err != nil {
		t.Fatalf("CreateVolume(ok): %v", err)
	}
	volFail, cFail, err := volStore.CreateVolume(ctx, volume.CreateVolumeOptions{Name: "lc-worker-fail"})
	if err != nil {
		t.Fatalf("CreateVolume(fail): %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx: %v", err)
	}
	if _, err := sched.Store().CancelPendingTx(ctx, tx, []task.TaskID{task.TaskID(cFail.CacheTaskID)}, "replaced_by_test"); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("CancelPendingTx(cFail): %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit tx: %v", err)
	}

	if err := sched.Start(ctx, SchedulerTargets{Volumes: volStore}); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}

	done0 := waitForControlTaskTerminal(t, sched.Store(), task.TaskID(c0.CacheTaskID))
	if done0.Status != task.StatusSuccess {
		t.Fatalf("c0 task = (status=%s err=%s), want success", done0.Status, done0.LastError)
	}
	var res0 buildLayerCacheResult
	if err := json.Unmarshal(done0.Result, &res0); err != nil || res0.LayerID != c0.LayerID || res0.Mode != volume.LayerCacheBuildModeFull {
		t.Fatalf("unexpected c0 result: %s (%v)", string(done0.Result), err)
	}
	gotC0, err := volStore.GetCommit(ctx, vol.ID, c0.ID)
	if err != nil || gotC0.Status != volume.CommitStatusSuccess {
		t.Fatalf("GetCommit(c0) = (%+v, %v), want success", gotC0, err)
	}

	payloadHit, _ := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(vol.ID),
		CommitID:      "nonexistent-commit-id",
		LayerID:       c0.LayerID,
		DiskSizeBytes: 128 << 20,
	})
	tHit, err := sched.Store().Enqueue(ctx, task.EnqueueRequest{
		Module:      VolumeTaskModule,
		Kind:        VolumeTaskKindBuildLayerCache,
		Payload:     payloadHit,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue tHit: %v", err)
	}
	doneHit := waitForControlTaskTerminal(t, sched.Store(), tHit.ID)
	if doneHit.Status != task.StatusSuccess {
		t.Fatalf("tHit = (status=%s err=%s), want success", doneHit.Status, doneHit.LastError)
	}
	var resHit buildLayerCacheResult
	if err := json.Unmarshal(doneHit.Result, &resHit); err != nil || resHit.LayerID != c0.LayerID || resHit.Mode != volume.LayerCacheBuildModeHit {
		t.Fatalf("unexpected tHit result: %s (%v)", string(doneHit.Result), err)
	}

	payloadMissing, _ := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(vol.ID),
		CommitID:      "commit-deleted",
		LayerID:       "nonexistent-layer-id",
		DiskSizeBytes: 128 << 20,
	})
	tMissing, err := sched.Store().Enqueue(ctx, task.EnqueueRequest{
		Module:      VolumeTaskModule,
		Kind:        VolumeTaskKindBuildLayerCache,
		Payload:     payloadMissing,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue tMissing: %v", err)
	}
	doneMissing := waitForControlTaskTerminal(t, sched.Store(), tMissing.ID)
	if doneMissing.Status != task.StatusSuccess {
		t.Fatalf("tMissing status = %s, want success (skipped)", doneMissing.Status)
	}
	var resMissing buildLayerCacheResult
	if err := json.Unmarshal(doneMissing.Result, &resMissing); err != nil || !resMissing.Skipped || resMissing.Reason != "layer_deleted" {
		t.Fatalf("unexpected tMissing result: %s", string(doneMissing.Result))
	}

	unsealed, err := layerStore.Create(ctx)
	if err != nil {
		t.Fatalf("Create unsealed: %v", err)
	}
	payloadFail, _ := json.Marshal(buildLayerCachePayload{
		VolumeID:      string(volFail.ID),
		CommitID:      string(cFail.ID),
		LayerID:       unsealed.ID,
		DiskSizeBytes: 128 << 20,
	})
	tFail, err := sched.Store().Enqueue(ctx, task.EnqueueRequest{
		Module:      VolumeTaskModule,
		Kind:        VolumeTaskKindBuildLayerCache,
		Payload:     payloadFail,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Enqueue tFail: %v", err)
	}
	doneFail := waitForControlTaskTerminal(t, sched.Store(), tFail.ID)
	if doneFail.Status != task.StatusFailed || doneFail.Attempt != 1 {
		t.Fatalf("tFail = (status=%s attempt=%d), want (failed, 1)", doneFail.Status, doneFail.Attempt)
	}
	gotCFail, err := volStore.GetCommit(ctx, volFail.ID, cFail.ID)
	if err != nil || gotCFail.Status != volume.CommitStatusFailed || gotCFail.StatusError == "" {
		t.Fatalf("GetCommit(cFail) = (%+v, %v), want failed with status_error", gotCFail, err)
	}
}

func TestVolumeDurableReclaimPendingFailedProcessingAndRestart(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	layerStore, err := layer.New(ctx, layer.Options{DB: pool, Objects: objStore})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	taskStore, err := task.New(ctx, task.Options{DB: pool})
	if err != nil {
		t.Fatalf("task.New: %v", err)
	}
	reclaimRunner, err := task.NewRunner(task.RunnerOptions{
		DB:              pool,
		WorkerID:        "ctrl-reclaim-only",
		Concurrency:     2,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        5 * time.Second,
		ReclaimInterval: 50 * time.Millisecond,
		BaseBackoff:     10 * time.Millisecond,
		MaxBackoff:      50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner: %v", err)
	}

	outbox := &volumeOutbox{tasks: taskStore}
	volStore, err := volume.New(ctx, volume.Options{
		DB:      pool,
		Layers:  layerStore,
		Objects: objStore,
		Outbox:  outbox,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volStore.Close() })

	if err := registerReclaimLayerHandler(reclaimRunner, volStore); err != nil {
		t.Fatalf("registerReclaimLayerHandler: %v", err)
	}
	if err := reclaimRunner.Start(ctx); err != nil {
		t.Fatalf("reclaimRunner.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = reclaimRunner.Stop(stopCtx)
	})

	vol, _, err := volStore.CreateVolume(ctx, volume.CreateVolumeOptions{Name: "reclaim-modes"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	if _, err := volStore.CreateBranch(ctx, vol.ID, "b-pending", "main"); err != nil {
		t.Fatalf("CreateBranch(b-pending): %v", err)
	}
	if err := volStore.WriteFile(ctx, vol.ID, "b-pending", "/p.txt", []byte("pending"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(b-pending): %v", err)
	}
	cPending, err := volStore.Commit(ctx, vol.ID, "b-pending", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit(b-pending): %v", err)
	}
	if err := volStore.DeleteBranch(ctx, vol.ID, "b-pending"); err != nil {
		t.Fatalf("DeleteBranch(b-pending): %v", err)
	}
	tPending, err := taskStore.Get(ctx, task.TaskID(cPending.CacheTaskID))
	if err != nil || tPending.Status != task.StatusSuccess || !strings.Contains(string(tPending.Result), "commit_deleted") {
		t.Fatalf("pending cache task after DeleteBranch = (%+v, %v), want canceled success", tPending, err)
	}
	waitForControlReclaimIdle(t, taskStore)
	if _, err := layerStore.StatLayer(ctx, cPending.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(cPending) = %v, want layer.ErrNotFound", err)
	}

	if _, err := volStore.CreateBranch(ctx, vol.ID, "b-failed", "main"); err != nil {
		t.Fatalf("CreateBranch(b-failed): %v", err)
	}
	if err := volStore.WriteFile(ctx, vol.ID, "b-failed", "/f.txt", []byte("failed"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(b-failed): %v", err)
	}
	cFailed, err := volStore.Commit(ctx, vol.ID, "b-failed", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit(b-failed): %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE task.tasks SET status = 'failed', last_error = 'boom' WHERE id = $1`, cFailed.CacheTaskID); err != nil {
		t.Fatalf("mark cFailed task failed: %v", err)
	}
	if err := volStore.MarkCommitFailed(ctx, vol.ID, cFailed.ID, "boom"); err != nil {
		t.Fatalf("MarkCommitFailed(cFailed): %v", err)
	}
	if err := volStore.DeleteBranch(ctx, vol.ID, "b-failed"); err != nil {
		t.Fatalf("DeleteBranch(b-failed): %v", err)
	}
	waitForControlReclaimIdle(t, taskStore)
	if _, err := layerStore.StatLayer(ctx, cFailed.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(cFailed) = %v, want layer.ErrNotFound", err)
	}

	if _, err := volStore.CreateBranch(ctx, vol.ID, "b-proc", "main"); err != nil {
		t.Fatalf("CreateBranch(b-proc): %v", err)
	}
	if err := volStore.WriteFile(ctx, vol.ID, "b-proc", "/proc.txt", []byte("proc"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(b-proc): %v", err)
	}
	cProc, err := volStore.Commit(ctx, vol.ID, "b-proc", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit(b-proc): %v", err)
	}

	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	cacheRunner, err := task.NewRunner(task.RunnerOptions{
		DB:              pool,
		WorkerID:        "fake-cache-worker",
		Concurrency:     1,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        5 * time.Second,
		ReclaimInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("task.NewRunner(cache): %v", err)
	}
	if err := cacheRunner.RegisterHandler(VolumeTaskModule, VolumeTaskKindBuildLayerCache, task.Handler{
		Run: func(ctx context.Context, tk task.Task) (json.RawMessage, error) {
			if string(tk.ID) == cProc.CacheTaskID {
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
		t.Fatalf("cacheRunner.Start: %v", err)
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

	if err := volStore.DeleteBranch(ctx, vol.ID, "b-proc"); err != nil {
		t.Fatalf("DeleteBranch(b-proc): %v", err)
	}

	reclaimTasks, err := taskStore.List(ctx, task.ListFilter{
		Module: VolumeTaskModule,
		Kind:   VolumeTaskKindReclaimLayer,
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
	if string(procReclaim.DependsOnTaskID) != cProc.CacheTaskID || procReclaim.DependsOnMode != task.DependsOnTerminal {
		t.Fatalf("reclaim task dep = (%q, %q), want (%q, terminal)", procReclaim.DependsOnTaskID, procReclaim.DependsOnMode, cProc.CacheTaskID)
	}
	if _, err := layerStore.StatLayer(ctx, cProc.LayerID); err != nil {
		t.Fatalf("layer %s must still exist while build task is processing: %v", cProc.LayerID, err)
	}

	close(releaseCh)
	waitForControlReclaimIdle(t, taskStore)
	if _, err := layerStore.StatLayer(ctx, cProc.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(cProc) after release = %v, want layer.ErrNotFound", err)
	}

	drainPool := pgtest.OpenPool(t)
	drainObj, err := objectstore.New(ctx, objectstore.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("objectstore.New(drain): %v", err)
	}
	drainLayers, err := layer.New(ctx, layer.Options{DB: drainPool, Objects: drainObj})
	if err != nil {
		t.Fatalf("layer.New(drain): %v", err)
	}
	sched1, err := NewScheduler(ctx, SchedulerOptions{DB: drainPool})
	if err != nil {
		t.Fatalf("NewScheduler(1): %v", err)
	}
	vol1, err := volume.New(ctx, volume.Options{
		DB:      drainPool,
		Layers:  drainLayers,
		Objects: drainObj,
		Outbox:  sched1.VolumeOutbox(),
	})
	if err != nil {
		t.Fatalf("volume.New(1): %v", err)
	}
	dVol, dC0, err := vol1.CreateVolume(ctx, volume.CreateVolumeOptions{Name: "drain"})
	if err != nil {
		t.Fatalf("CreateVolume(drain): %v", err)
	}
	if err := vol1.WriteFile(ctx, dVol.ID, "main", "/x.txt", []byte("data"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(drain): %v", err)
	}
	dC1, err := vol1.Commit(ctx, dVol.ID, "main", volume.CommitOptions{})
	if err != nil {
		t.Fatalf("Commit(drain): %v", err)
	}
	dMainBr, err := vol1.GetBranch(ctx, dVol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main): %v", err)
	}
	if err := vol1.DeleteVolume(ctx, dVol.ID); err != nil {
		t.Fatalf("DeleteVolume(drain): %v", err)
	}
	if err := vol1.Close(); err != nil {
		t.Fatalf("vol1.Close: %v", err)
	}
	_ = sched1.Close(ctx)

	sched2, err := NewScheduler(ctx, SchedulerOptions{
		DB:              drainPool,
		SkipMigrate:     true,
		WorkerID:        "volume-drain-worker",
		Concurrency:     2,
		PollInterval:    20 * time.Millisecond,
		LeaseTTL:        5 * time.Second,
		ReclaimInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewScheduler(2): %v", err)
	}
	t.Cleanup(func() { _ = sched2.Close(context.Background()) })

	vol2, err := volume.New(ctx, volume.Options{
		DB:          drainPool,
		Layers:      drainLayers,
		Objects:     drainObj,
		Outbox:      sched2.VolumeOutbox(),
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("volume.New(2): %v", err)
	}
	t.Cleanup(func() { _ = vol2.Close() })

	if err := sched2.Start(ctx, SchedulerTargets{Volumes: vol2}); err != nil {
		t.Fatalf("sched2.Start: %v", err)
	}
	waitForControlReclaimIdle(t, sched2.Store())

	for _, lid := range []layer.LayerID{dC0.LayerID, dC1.LayerID, dMainBr.UpperLayerID} {
		if _, err := drainLayers.StatLayer(ctx, lid); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("StatLayer(%s) after durable reclaim = %v, want layer.ErrNotFound", lid, err)
		}
		if _, err := vol2.LoadRawTree(ctx, lid); !errors.Is(err, volume.ErrNotFound) {
			t.Fatalf("LoadRawTree(%s) after durable reclaim = %v, want volume.ErrNotFound", lid, err)
		}
	}
}
