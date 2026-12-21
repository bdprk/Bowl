package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/volume"
)

const metricsTaskCountTimeout = 500 * time.Millisecond

type metricsSources struct {
	logger       *slog.Logger
	service      *control.Service
	objStore     objectstore.Store
	volStore     volume.Store
	blockServer  vhostblk.Driver
	pool         *pgxpool.Pool
	scheduler    *control.Scheduler
	egressMgr    egress.Manager
	ingressProxy *ingress.Proxy
	sandboxMgr   *sandbox.Manager
}

func newMetricsRegistry(app *App) *obs.Registry {
	if app == nil {
		return buildObsRegistry(metricsSources{})
	}
	return buildObsRegistry(metricsSources{
		logger:       app.logger,
		service:      app.service,
		objStore:     app.objStore,
		volStore:     app.volStore,
		blockServer:  app.blockServer,
		pool:         app.pool,
		scheduler:    app.scheduler,
		egressMgr:    app.egressMgr,
		ingressProxy: app.ingressProxy,
		sandboxMgr:   app.sandboxMgr,
	})
}

func buildObsRegistry(src metricsSources) *obs.Registry {
	reg := obs.NewRegistry()
	reg.RegisterGoRuntimeMetrics()

	logger := src.logger
	if logger == nil {
		logger = obs.DiscardLogger()
	}

	if src.service != nil {
		svc := src.service
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			svc.WriteMetrics(tw)
		})
	}

	if sp, ok := src.objStore.(objectstore.StatsProvider); ok {
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeObjectStoreMetrics(tw, sp.Stats())
		})
	}

	if sp, ok := src.volStore.(volume.StatsProvider); ok {
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeVolumeMetrics(tw, sp)
		})
	}

	if sp, ok := src.blockServer.(vhostblk.StatsProvider); ok {
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeVhostblkMetrics(tw, sp.Stats())
		})
	}

	if src.pool != nil {
		pool := src.pool
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writePGPoolMetrics(tw, pool.Stat())
		})
	}

	if src.scheduler != nil {
		sched := src.scheduler
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeTaskMetrics(tw, sched, logger)
		})
	}

	if sp, ok := src.egressMgr.(egress.StatsProvider); ok {
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeEgressMetrics(tw, sp.Stats())
		})
	}

	if src.ingressProxy != nil {
		proxy := src.ingressProxy
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeIngressMetrics(tw, proxy.Stats())
		})
	}

	if src.sandboxMgr != nil {
		mgr := src.sandboxMgr
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			tw.WriteHeader("bowl_sandboxes_active", "gauge", "Current number of active sandboxes.")
			tw.WriteGauge("bowl_sandboxes_active", nil, float64(mgr.ActiveCount()))
		})
	}

	return reg
}

func toObsHistogram(buckets [15]uint64, count uint64, sumSeconds float64) obs.HistogramSnapshot {
	b := make([]uint64, len(buckets))
	copy(b, buckets[:])
	return obs.HistogramSnapshot{
		BoundsSec:  obs.DefaultDurationBucketBoundsSec,
		Buckets:    b,
		Count:      count,
		SumSeconds: sumSeconds,
	}
}

func nonNegativeDiff(total, sub int64) int64 {
	if total <= sub {
		return 0
	}
	return total - sub
}

func writeObjectStoreMetrics(tw *obs.TextWriter, st objectstore.Stats) {
	tw.WriteHeader("bowl_objectstore_ops_total", "counter", "Total objectstore operations by operation and result.")
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "put"}, {Name: "result", Value: "ok"}}, float64(st.PutOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "put"}, {Name: "result", Value: "error"}}, float64(st.PutErrors))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_at"}, {Name: "result", Value: "ok"}}, float64(st.ReadAtOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_at"}, {Name: "result", Value: "error"}}, float64(st.ReadAtErrors))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_batch"}, {Name: "result", Value: "ok"}}, float64(st.ReadBatchOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_batch"}, {Name: "result", Value: "error"}}, float64(st.ReadBatchErrs))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "ok"}}, float64(st.DeleteOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "error"}}, float64(st.DeleteErrors))

	tw.WriteHeader("bowl_objectstore_bytes_total", "counter", "Total objectstore bytes transferred by operation.")
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "put"}}, float64(st.PutBytes))
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "read_at"}}, float64(st.ReadAtBytes))
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "read_batch"}}, float64(st.ReadBatchByte))

	tw.WriteHeader("bowl_objectstore_op_duration_seconds", "histogram", "Objectstore operation duration in seconds.")
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "put"}}, toObsHistogram(st.PutDuration.Buckets, st.PutDuration.Count, st.PutDuration.SumSeconds))
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "read_at"}}, toObsHistogram(st.ReadAtDur.Buckets, st.ReadAtDur.Count, st.ReadAtDur.SumSeconds))
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "read_batch"}}, toObsHistogram(st.ReadBatchDur.Buckets, st.ReadBatchDur.Count, st.ReadBatchDur.SumSeconds))
}

func writeVolumeMetrics(tw *obs.TextWriter, sp volume.StatsProvider) {
	ioSt := sp.Ext4BlkStats()
	cacheTotal, cacheIdle := sp.ImageCacheStats()
	activeMounts := sp.ActiveFuseMountCount()

	tw.WriteHeader("bowl_ext4blk_reads_total", "counter", "Total ext4blk block reads by source.")
	tw.WriteCounter("bowl_ext4blk_reads_total", []obs.Label{{Name: "source", Value: "delta_hit"}}, float64(ioSt.ReadDeltaHitOps))
	tw.WriteCounter("bowl_ext4blk_reads_total", []obs.Label{{Name: "source", Value: "meta_cache_hit"}}, float64(ioSt.ReadMetaCacheHitOps))
	tw.WriteCounter("bowl_ext4blk_reads_total", []obs.Label{{Name: "source", Value: "objectstore_miss"}}, float64(ioSt.ReadObjectStoreMissOps))

	tw.WriteHeader("bowl_ext4blk_writes_total", "counter", "Total ext4blk block writes.")
	tw.WriteCounter("bowl_ext4blk_writes_total", nil, float64(ioSt.WriteOps))

	tw.WriteHeader("bowl_ext4blk_cow_faults_total", "counter", "Total ext4blk copy-on-write faults.")
	tw.WriteCounter("bowl_ext4blk_cow_faults_total", nil, float64(ioSt.CoWFaults))

	tw.WriteHeader("bowl_ext4blk_bytes_total", "counter", "Total ext4blk bytes read or written.")
	tw.WriteCounter("bowl_ext4blk_bytes_total", []obs.Label{{Name: "op", Value: "read"}}, float64(ioSt.ReadBytes))
	tw.WriteCounter("bowl_ext4blk_bytes_total", []obs.Label{{Name: "op", Value: "write"}}, float64(ioSt.WriteBytes))

	tw.WriteHeader("bowl_ext4blk_errors_total", "counter", "Total ext4blk block I/O errors by operation.")
	tw.WriteCounter("bowl_ext4blk_errors_total", []obs.Label{{Name: "op", Value: "read"}}, float64(ioSt.ReadErrors))
	tw.WriteCounter("bowl_ext4blk_errors_total", []obs.Label{{Name: "op", Value: "write"}}, float64(ioSt.WriteErrors))

	tw.WriteHeader("bowl_ext4blk_op_duration_seconds", "histogram", "ext4blk block I/O duration in seconds.")
	tw.WriteHistogram("bowl_ext4blk_op_duration_seconds", []obs.Label{{Name: "op", Value: "read"}}, toObsHistogram(ioSt.ReadDuration.Buckets, ioSt.ReadDuration.Count, ioSt.ReadDuration.SumSeconds))
	tw.WriteHistogram("bowl_ext4blk_op_duration_seconds", []obs.Label{{Name: "op", Value: "write"}}, toObsHistogram(ioSt.WriteDuration.Buckets, ioSt.WriteDuration.Count, ioSt.WriteDuration.SumSeconds))

	tw.WriteHeader("bowl_ext4blk_image_cache_total", "gauge", "Total cached ext4blk base images.")
	tw.WriteGauge("bowl_ext4blk_image_cache_total", nil, float64(cacheTotal))

	tw.WriteHeader("bowl_ext4blk_image_cache_idle", "gauge", "Idle cached ext4blk base images.")
	tw.WriteGauge("bowl_ext4blk_image_cache_idle", nil, float64(cacheIdle))

	tw.WriteHeader("bowl_fuse_active_mounts", "gauge", "Current number of active FUSE volume mounts.")
	tw.WriteGauge("bowl_fuse_active_mounts", nil, float64(activeMounts))
}

func writeVhostblkMetrics(tw *obs.TextWriter, st vhostblk.Stats) {
	tw.WriteHeader("bowl_vhostblk_ops_total", "counter", "Total vhost-user-blk operations by operation and result.")
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "read"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.ReadOps, st.ReadErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "read"}, {Name: "result", Value: "error"}}, float64(st.ReadErrors))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "write"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.WriteOps, st.WriteErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "write"}, {Name: "result", Value: "error"}}, float64(st.WriteErrors))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "flush"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.FlushOps, st.FlushErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "flush"}, {Name: "result", Value: "error"}}, float64(st.FlushErrors))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "discard"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.DiscardOps, st.DiscardErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "discard"}, {Name: "result", Value: "error"}}, float64(st.DiscardErrors))

	tw.WriteHeader("bowl_vhostblk_bytes_total", "counter", "Total vhost-user-blk bytes transferred by operation.")
	tw.WriteCounter("bowl_vhostblk_bytes_total", []obs.Label{{Name: "op", Value: "read"}}, float64(st.ReadBytes))
	tw.WriteCounter("bowl_vhostblk_bytes_total", []obs.Label{{Name: "op", Value: "write"}}, float64(st.WriteBytes))

	tw.WriteHeader("bowl_vhostblk_inflight", "gauge", "Current number of in-flight vhost-user-blk requests.")
	tw.WriteGauge("bowl_vhostblk_inflight", nil, float64(st.Inflight))

	tw.WriteHeader("bowl_vhostblk_op_duration_seconds", "histogram", "vhost-user-blk operation duration in seconds.")
	tw.WriteHistogram("bowl_vhostblk_op_duration_seconds", []obs.Label{{Name: "op", Value: "read"}}, toObsHistogram(st.ReadDur.Buckets, st.ReadDur.Count, st.ReadDur.SumSeconds))
	tw.WriteHistogram("bowl_vhostblk_op_duration_seconds", []obs.Label{{Name: "op", Value: "write"}}, toObsHistogram(st.WriteDur.Buckets, st.WriteDur.Count, st.WriteDur.SumSeconds))
	tw.WriteHistogram("bowl_vhostblk_op_duration_seconds", []obs.Label{{Name: "op", Value: "flush"}}, toObsHistogram(st.FlushDur.Buckets, st.FlushDur.Count, st.FlushDur.SumSeconds))
}

func writePGPoolMetrics(tw *obs.TextWriter, stat *pgxpool.Stat) {
	if stat == nil {
		return
	}
	tw.WriteHeader("bowl_pgx_pool_acquired_conns", "gauge", "Number of currently acquired PostgreSQL pool connections.")
	tw.WriteGauge("bowl_pgx_pool_acquired_conns", nil, float64(stat.AcquiredConns()))

	tw.WriteHeader("bowl_pgx_pool_idle_conns", "gauge", "Number of currently idle PostgreSQL pool connections.")
	tw.WriteGauge("bowl_pgx_pool_idle_conns", nil, float64(stat.IdleConns()))

	tw.WriteHeader("bowl_pgx_pool_total_conns", "gauge", "Total number of PostgreSQL pool connections.")
	tw.WriteGauge("bowl_pgx_pool_total_conns", nil, float64(stat.TotalConns()))

	tw.WriteHeader("bowl_pgx_pool_max_conns", "gauge", "Maximum size of the PostgreSQL connection pool.")
	tw.WriteGauge("bowl_pgx_pool_max_conns", nil, float64(stat.MaxConns()))

	tw.WriteHeader("bowl_pgx_pool_empty_acquire_total", "counter", "Cumulative count of pool acquires that waited for a connection.")
	tw.WriteCounter("bowl_pgx_pool_empty_acquire_total", nil, float64(stat.EmptyAcquireCount()))

	tw.WriteHeader("bowl_pgx_pool_empty_acquire_wait_seconds_total", "counter", "Cumulative wait time in seconds for pool acquires that waited for a connection.")
	tw.WriteCounter("bowl_pgx_pool_empty_acquire_wait_seconds_total", nil, stat.EmptyAcquireWaitTime().Seconds())
}

func writeTaskMetrics(tw *obs.TextWriter, sched *control.Scheduler, logger *slog.Logger) {
	runnerSnap := sched.RunnerStats()

	tw.WriteHeader("bowl_task_runs_total", "counter", "Total background task executions by kind and status.")
	for _, ks := range runnerSnap.ByKind {
		tw.WriteCounter("bowl_task_runs_total", []obs.Label{{Name: "kind", Value: ks.Kind}, {Name: "status", Value: "success"}}, float64(ks.Success))
		tw.WriteCounter("bowl_task_runs_total", []obs.Label{{Name: "kind", Value: ks.Kind}, {Name: "status", Value: "retry"}}, float64(ks.Retry))
		tw.WriteCounter("bowl_task_runs_total", []obs.Label{{Name: "kind", Value: ks.Kind}, {Name: "status", Value: "failed"}}, float64(ks.Failed))
	}

	tw.WriteHeader("bowl_task_duration_seconds", "histogram", "Background task execution duration in seconds by kind.")
	for _, ks := range runnerSnap.ByKind {
		tw.WriteHistogram("bowl_task_duration_seconds", []obs.Label{{Name: "kind", Value: ks.Kind}}, toObsHistogram(ks.Duration.Buckets, ks.Duration.Count, ks.Duration.SumSeconds))
	}

	if store := sched.Store(); store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), metricsTaskCountTimeout)
		counts, err := store.CountByStatus(ctx)
		cancel()
		if err != nil {
			logger.Warn("metrics.task_queue_depth_failed", "error", err)
			return
		}
		statuses := make([]string, 0, len(counts))
		for st := range counts {
			statuses = append(statuses, string(st))
		}
		sort.Strings(statuses)
		tw.WriteHeader("bowl_task_queue_depth", "gauge", "Current number of tasks in the queue by status.")
		for _, st := range statuses {
			for k, v := range counts {
				if string(k) == st {
					tw.WriteGauge("bowl_task_queue_depth", []obs.Label{{Name: "status", Value: st}}, float64(v))
					break
				}
			}
		}
	}
}

func writeEgressMetrics(tw *obs.TextWriter, st egress.Stats) {
	tw.WriteHeader("bowl_egress_requests_total", "counter", "Total egress proxy requests by policy decision.")
	tw.WriteCounter("bowl_egress_requests_total", []obs.Label{{Name: "decision", Value: "allow"}}, float64(st.RequestsAllow))
	tw.WriteCounter("bowl_egress_requests_total", []obs.Label{{Name: "decision", Value: "deny"}}, float64(st.RequestsDeny))

	tw.WriteHeader("bowl_egress_bytes_total", "counter", "Total egress proxy bytes transferred by direction.")
	tw.WriteCounter("bowl_egress_bytes_total", []obs.Label{{Name: "dir", Value: "sent"}}, float64(st.BytesSent))
	tw.WriteCounter("bowl_egress_bytes_total", []obs.Label{{Name: "dir", Value: "received"}}, float64(st.BytesReceived))

	tw.WriteHeader("bowl_egress_audit_errors_total", "counter", "Total egress audit persistence errors.")
	tw.WriteCounter("bowl_egress_audit_errors_total", nil, float64(st.AuditErrors))

	tw.WriteHeader("bowl_egress_audit_duration_seconds", "histogram", "Egress audit persistence duration in seconds.")
	tw.WriteHistogram("bowl_egress_audit_duration_seconds", nil, toObsHistogram(st.AuditDuration.Buckets, st.AuditDuration.Count, st.AuditDuration.SumSeconds))
}

func writeIngressMetrics(tw *obs.TextWriter, st ingress.Stats) {
	tw.WriteHeader("bowl_ingress_requests_total", "counter", "Total ingress proxy requests by HTTP status class.")
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "2xx"}}, float64(st.Requests2xx))
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "3xx"}}, float64(st.Requests3xx))
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "4xx"}}, float64(st.Requests4xx))
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "5xx"}}, float64(st.Requests5xx))

	tw.WriteHeader("bowl_ingress_bytes_total", "counter", "Total ingress proxy bytes transferred by direction.")
	tw.WriteCounter("bowl_ingress_bytes_total", []obs.Label{{Name: "dir", Value: "out"}}, float64(st.BytesOut))

	tw.WriteHeader("bowl_ingress_upstream_errors_total", "counter", "Total ingress proxy upstream dial or transport errors.")
	tw.WriteCounter("bowl_ingress_upstream_errors_total", nil, float64(st.UpstreamErrors))
}

func newAdminHandler(reg *obs.Registry, fr *obs.FlightRecorder) http.Handler {
	mux := http.NewServeMux()
	if reg != nil {
		mux.Handle("/metrics", reg.HTTPHandler())
	} else {
		mux.Handle("/metrics", obs.NewRegistry().HTTPHandler())
	}
	if fr != nil {
		mux.Handle("/debug/flight-recorder", fr.HTTPHandler())
	} else {
		mux.HandleFunc("/debug/flight-recorder", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			http.Error(w, obs.ErrFlightRecorderDisabled.Error(), http.StatusServiceUnavailable)
		})
	}
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
