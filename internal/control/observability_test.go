package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func parseJSONLogLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid json log line %q: %v", line, err)
		}
		out = append(out, entry)
	}
	return out
}

type obsVolumeStore struct {
	*mockVolumeStore
	cacheTotal   int
	cacheIdle    int
	activeMounts int
	fuseDelay    time.Duration
	fuseErr      error
}

func (s *obsVolumeStore) ImageCacheStats() (int, int) {
	return s.cacheTotal, s.cacheIdle
}

func (s *obsVolumeStore) Ext4BlkStats() ext4blk.IOStatsSnapshot {
	return ext4blk.IOStatsSnapshot{}
}

func (s *obsVolumeStore) ActiveFuseMountCount() int {
	return s.activeMounts
}

func (s *obsVolumeStore) FuseMount(ctx context.Context, volID volume.VolumeID, id volume.MountID) (volume.FuseMount, error) {
	if s.fuseDelay > 0 {
		time.Sleep(s.fuseDelay)
	}
	if s.fuseErr != nil {
		return nil, s.fuseErr
	}
	return s.mockVolumeStore.FuseMount(ctx, volID, id)
}

func TestHTTPObservabilityControlWideEventsAndErrors(t *testing.T) {
	var logBuf syncBuffer
	logger, err := obs.NewLogger(&logBuf, "info", "json")
	if err != nil {
		t.Fatalf("obs.NewLogger: %v", err)
	}
	vols := newMockVolumeStore()
	svc, err := New(Options{
		Volumes: vols,
		Logger:  logger,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	handler := NewHTTPHandler(svc)

	const wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	req := httptest.NewRequest(http.MethodGet, "/v1/health", nil)
	req.Header.Set(obs.HeaderTraceparent, "00-"+wantTraceID+"-00f067aa0ba902b7-01")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("health status = %d, want 200", rec.Code)
	}
	gotTP := rec.Header().Get(obs.HeaderTraceparent)
	parsedTraceID, ok := obs.ParseTraceparent(gotTP)
	if !ok || parsedTraceID != wantTraceID {
		t.Fatalf("response traceparent = %q (parsed=%q, ok=%v), want trace_id %q", gotTP, parsedTraceID, ok, wantTraceID)
	}
	if gotReqID := rec.Header().Get(obs.HeaderRequestID); gotReqID != wantTraceID {
		t.Fatalf("response X-Request-ID = %q, want %q", gotReqID, wantTraceID)
	}

	entries := parseJSONLogLines(t, logBuf.String())
	if len(entries) != 1 {
		t.Fatalf("expected 1 log entry, got %d: %s", len(entries), logBuf.String())
	}
	ev := entries[0]
	if ev["event"] != "http.request" {
		t.Fatalf("event = %v, want http.request", ev["event"])
	}
	if ev["level"] != "INFO" {
		t.Fatalf("level = %v, want INFO", ev["level"])
	}
	if ev["trace_id"] != wantTraceID {
		t.Fatalf("trace_id = %v, want %s", ev["trace_id"], wantTraceID)
	}
	if ev["route"] != "GET /v1/health" {
		t.Fatalf("route = %v, want GET /v1/health", ev["route"])
	}
	if ev["error_class"] != "ok" {
		t.Fatalf("error_class = %v, want ok", ev["error_class"])
	}

	logBuf.Reset()
	req404 := httptest.NewRequest(http.MethodGet, "/v1/volumes/missing-vol", nil)
	rec404 := httptest.NewRecorder()
	handler.ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("404 status = %d, want 404", rec404.Code)
	}
	entries = parseJSONLogLines(t, logBuf.String())
	if len(entries) != 1 {
		t.Fatalf("expected 1 log entry for 404, got %d", len(entries))
	}
	if entries[0]["level"] != "INFO" || entries[0]["error_class"] != "client_err" || entries[0]["error_code"] != api.CodeNotFound {
		t.Fatalf("unexpected 404 log entry: %+v", entries[0])
	}
	if _, hasErr := entries[0]["error"]; hasErr {
		t.Fatalf("4xx log should not include internal error field: %+v", entries[0])
	}

	logBuf.Reset()
	vols.forceErr = errors.New("boom backend failure")
	req500 := httptest.NewRequest(http.MethodPost, "/v1/volumes", strings.NewReader(`{"name":"v1"}`))
	rec500 := httptest.NewRecorder()
	handler.ServeHTTP(rec500, req500)
	if rec500.Code != http.StatusInternalServerError {
		t.Fatalf("500 status = %d, want 500", rec500.Code)
	}
	entries = parseJSONLogLines(t, logBuf.String())
	if len(entries) != 1 {
		t.Fatalf("expected 1 log entry for 500, got %d", len(entries))
	}
	if entries[0]["level"] != "ERROR" {
		t.Fatalf("500 level = %v, want ERROR", entries[0]["level"])
	}
	if entries[0]["error_class"] != "server_fault" {
		t.Fatalf("500 error_class = %v, want server_fault", entries[0]["error_class"])
	}
	if entries[0]["error_code"] != api.CodeInternal {
		t.Fatalf("500 error_code = %v, want %s", entries[0]["error_code"], api.CodeInternal)
	}
	errStr, _ := entries[0]["error"].(string)
	if !strings.Contains(errStr, "boom backend failure") {
		t.Fatalf("500 error = %q, want to contain boom backend failure", errStr)
	}

	tw := obs.NewTextWriter()
	svc.WriteMetrics(tw)
	metricsText := string(tw.Bytes())
	if !strings.Contains(metricsText, `bowl_http_requests_total{class="control",route="GET /v1/health",status_class="2xx"} 1`) {
		t.Fatalf("missing 2xx counter in metrics:\n%s", metricsText)
	}
	if !strings.Contains(metricsText, `bowl_http_requests_total{class="control",route="GET /v1/volumes/{id}",status_class="4xx"} 1`) {
		t.Fatalf("missing 4xx counter in metrics:\n%s", metricsText)
	}
	if !strings.Contains(metricsText, `bowl_http_requests_total{class="control",route="POST /v1/volumes",status_class="5xx"} 1`) {
		t.Fatalf("missing 5xx counter in metrics:\n%s", metricsText)
	}
	if !strings.Contains(metricsText, `bowl_http_request_duration_seconds_count{class="control",route="GET /v1/health"} 1`) {
		t.Fatalf("missing success duration histogram in metrics:\n%s", metricsText)
	}
	if strings.Contains(metricsText, `bowl_http_request_duration_seconds_count{class="control",route="POST /v1/volumes"}`) {
		t.Fatalf("5xx error must not pollute duration histogram:\n%s", metricsText)
	}
	if strings.Contains(metricsText, `bowl_http_request_duration_seconds_count{class="control",route="GET /v1/volumes/{id}"}`) {
		t.Fatalf("4xx error must not pollute duration histogram:\n%s", metricsText)
	}
}

func TestHTTPObservabilityFuseRouteIsolationAndSlowOrErrorWarn(t *testing.T) {
	var logBuf syncBuffer
	logger, err := obs.NewLogger(&logBuf, "info", "json")
	if err != nil {
		t.Fatalf("obs.NewLogger: %v", err)
	}

	baseVols := newMockVolumeStore()
	vol, _, err := baseVols.CreateVolume(context.Background(), volume.CreateVolumeOptions{Name: "fuse-vol"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	mnt, err := baseVols.AcquireMount(context.Background(), volume.AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       volume.MountModeRW,
		HolderKind: volume.MountHolderFUSE,
		HolderID:   "holder-1",
	})
	if err != nil {
		t.Fatalf("AcquireMount: %v", err)
	}
	vols := &obsVolumeStore{mockVolumeStore: baseVols}

	svc, err := New(Options{
		Volumes:           vols,
		Logger:            logger,
		SlowFUSEThreshold: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	handler := NewHTTPHandler(svc)

	fuseURL := "/v1/volumes/" + string(vol.ID) + "/mounts/" + string(mnt.ID) + "/fs/statfs"

	recFast := httptest.NewRecorder()
	handler.ServeHTTP(recFast, httptest.NewRequest(http.MethodGet, fuseURL, nil))
	if recFast.Code != http.StatusOK {
		t.Fatalf("fast fuse statfs status = %d, want 200", recFast.Code)
	}
	if got := strings.TrimSpace(logBuf.String()); got != "" {
		t.Fatalf("fast fuse path must emit zero logs, got: %s", got)
	}

	vols.fuseDelay = 35 * time.Millisecond
	recSlow := httptest.NewRecorder()
	handler.ServeHTTP(recSlow, httptest.NewRequest(http.MethodGet, fuseURL, nil))
	vols.fuseDelay = 0
	if recSlow.Code != http.StatusOK {
		t.Fatalf("slow fuse statfs status = %d, want 200", recSlow.Code)
	}
	entries := parseJSONLogLines(t, logBuf.String())
	if len(entries) != 1 {
		t.Fatalf("expected 1 warn log for slow fuse, got %d: %s", len(entries), logBuf.String())
	}
	if entries[0]["level"] != "WARN" || entries[0]["event"] != "fuse.http_slow_or_error" {
		t.Fatalf("unexpected slow fuse log: %+v", entries[0])
	}

	logBuf.Reset()
	vols.fuseErr = errors.New("fuse storage panic")
	recErr := httptest.NewRecorder()
	handler.ServeHTTP(recErr, httptest.NewRequest(http.MethodGet, fuseURL, nil))
	vols.fuseErr = nil
	if recErr.Code != http.StatusInternalServerError {
		t.Fatalf("error fuse statfs status = %d, want 500", recErr.Code)
	}
	entries = parseJSONLogLines(t, logBuf.String())
	if len(entries) != 1 {
		t.Fatalf("expected 1 warn log for 500 fuse, got %d: %s", len(entries), logBuf.String())
	}
	if entries[0]["level"] != "WARN" || entries[0]["event"] != "fuse.http_slow_or_error" || entries[0]["error_class"] != "server_fault" {
		t.Fatalf("unexpected error fuse log: %+v", entries[0])
	}
	errStr, _ := entries[0]["error"].(string)
	if !strings.Contains(errStr, "fuse storage panic") {
		t.Fatalf("fuse error log missing cause: %+v", entries[0])
	}

	tw := obs.NewTextWriter()
	svc.WriteMetrics(tw)
	metricsText := string(tw.Bytes())
	if !strings.Contains(metricsText, `bowl_http_requests_total{class="fuse",route="GET /v1/volumes/{id}/mounts/{mount_id}/fs/statfs",status_class="2xx"} 2`) {
		t.Fatalf("missing fuse 2xx counter:\n%s", metricsText)
	}
	if !strings.Contains(metricsText, `bowl_http_requests_total{class="fuse",route="GET /v1/volumes/{id}/mounts/{mount_id}/fs/statfs",status_class="5xx"} 1`) {
		t.Fatalf("missing fuse 5xx counter:\n%s", metricsText)
	}
	if !strings.Contains(metricsText, `bowl_http_request_duration_seconds_count{class="fuse",route="GET /v1/volumes/{id}/mounts/{mount_id}/fs/statfs"} 2`) {
		t.Fatalf("fuse duration histogram should only count 2 successful requests:\n%s", metricsText)
	}
}

func TestHealthEnrichedAndBackwardCompatible(t *testing.T) {
	baseSvc, err := New(Options{DriverName: "mock"})
	if err != nil {
		t.Fatalf("New base: %v", err)
	}
	baseResp, err := baseSvc.Health(context.Background())
	if err != nil {
		t.Fatalf("base Health: %v", err)
	}
	raw, err := json.Marshal(baseResp)
	if err != nil {
		t.Fatalf("marshal base Health: %v", err)
	}
	var baseMap map[string]any
	if err := json.Unmarshal(raw, &baseMap); err != nil {
		t.Fatalf("unmarshal base Health: %v", err)
	}
	for _, omitted := range []string{"db_pool", "tasks_by_status", "active_sandboxes", "active_mounts", "image_cache_total", "image_cache_idle"} {
		if _, exists := baseMap[omitted]; exists {
			t.Fatalf("field %q should be omitted when zero/empty, got %s", omitted, string(raw))
		}
	}

	tasks := newMockTaskStore()
	tasks.tasks["t-1"] = task.Task{ID: "t-1", Status: task.StatusPending}
	tasks.tasks["t-2"] = task.Task{ID: "t-2", Status: task.StatusPending}
	tasks.tasks["t-3"] = task.Task{ID: "t-3", Status: task.StatusFailed}

	vols := &obsVolumeStore{
		mockVolumeStore: newMockVolumeStore(),
		cacheTotal:      5,
		cacheIdle:       3,
		activeMounts:    2,
	}
	enrichedSvc, err := New(Options{
		DriverName: "mock",
		Volumes:    vols,
		Tasks:      tasks,
	})
	if err != nil {
		t.Fatalf("New enriched: %v", err)
	}
	got, err := enrichedSvc.Health(context.Background())
	if err != nil {
		t.Fatalf("enriched Health: %v", err)
	}
	if got.TasksByStatus["pending"] != 2 || got.TasksByStatus["failed"] != 1 {
		t.Fatalf("TasksByStatus = %+v, want pending=2 failed=1", got.TasksByStatus)
	}
	if got.ImageCacheTotal != 5 || got.ImageCacheIdle != 3 || got.ActiveMounts != 2 {
		t.Fatalf("volume stats = total:%d idle:%d mounts:%d, want 5/3/2", got.ImageCacheTotal, got.ImageCacheIdle, got.ActiveMounts)
	}
}

func TestTracePropagationThroughOutboxAndTaskRunner(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	var logBuf syncBuffer
	logger, err := obs.NewLogger(&logBuf, "info", "json")
	if err != nil {
		t.Fatalf("obs.NewLogger: %v", err)
	}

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
		WorkerID:     "trace-worker",
		Concurrency:  1,
		PollInterval: 20 * time.Millisecond,
		LeaseTTL:     5 * time.Second,
		Logger:       logger,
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

	if err := sched.Start(ctx, SchedulerTargets{Volumes: volStore}); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}

	svc, err := New(Options{
		DB:        pool,
		Volumes:   volStore,
		Scheduler: sched,
		Logger:    logger,
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}
	handler := NewHTTPHandler(svc)

	const wantTraceID = "0123456789abcdef0123456789abcdef"
	req := httptest.NewRequest(http.MethodPost, "/v1/volumes", strings.NewReader(`{"name":"traced-vol"}`))
	req.Header.Set(obs.HeaderTraceparent, "00-"+wantTraceID+"-00f067aa0ba902b7-01")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /v1/volumes status = %d body=%s", rec.Code, rec.Body.String())
	}

	var created api.CreateVolumeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create volume response: %v", err)
	}
	if created.Commit.CacheTaskID == "" {
		t.Fatalf("expected cache_task_id in commit response")
	}

	doneTask := waitForControlTaskTerminal(t, sched.Store(), task.TaskID(created.Commit.CacheTaskID))
	if doneTask.Status != task.StatusSuccess {
		t.Fatalf("cache task status = %s, want success (err=%s)", doneTask.Status, doneTask.LastError)
	}

	var payload buildLayerCachePayload
	if err := json.Unmarshal(doneTask.Payload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.TraceID != wantTraceID {
		t.Fatalf("outbox task payload trace_id = %q, want %q", payload.TraceID, wantTraceID)
	}

	deadline := time.Now().Add(2 * time.Second)
	var sawHTTP, sawTask bool
	for time.Now().Before(deadline) {
		entries := parseJSONLogLines(t, logBuf.String())
		for _, ev := range entries {
			if ev["event"] == "http.request" && ev["trace_id"] == wantTraceID {
				sawHTTP = true
			}
			if ev["event"] == "task.run" && ev["trace_id"] == wantTraceID && ev["kind"] == VolumeTaskKindBuildLayerCache && ev["status"] == "success" {
				sawTask = true
			}
		}
		if sawHTTP && sawTask {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !sawHTTP || !sawTask {
		t.Fatalf("expected correlated http.request (%v) and task.run (%v) with trace_id=%s; logs:\n%s", sawHTTP, sawTask, wantTraceID, logBuf.String())
	}

	stats := sched.RunnerStats()
	if stats.RunsSuccess < 1 {
		t.Fatalf("RunnerStats().RunsSuccess = %d, want >= 1", stats.RunsSuccess)
	}
	foundKind := false
	for _, ks := range stats.ByKind {
		if ks.Kind == VolumeTaskKindBuildLayerCache && ks.Success >= 1 && ks.Duration.Count >= 1 {
			foundKind = true
		}
	}
	if !foundKind {
		t.Fatalf("RunnerStats().ByKind missing %s: %+v", VolumeTaskKindBuildLayerCache, stats.ByKind)
	}

	health, err := svc.Health(ctx)
	if err != nil {
		t.Fatalf("Health: %v", err)
	}
	if health.DBPool == nil || health.DBPool.MaxConns <= 0 {
		t.Fatalf("Health.DBPool = %+v, want populated pool stats", health.DBPool)
	}
	if health.TasksByStatus["success"] < 1 {
		t.Fatalf("Health.TasksByStatus = %+v, want success >= 1", health.TasksByStatus)
	}
}
