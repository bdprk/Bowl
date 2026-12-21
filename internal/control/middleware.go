package control

import (
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/obs"
)

type errorRecorder interface {
	recordError(err error, code string)
}

type obsResponseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	bytes       int64
	err         error
	errCode     string
}

func (w *obsResponseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.status = code
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *obsResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func (w *obsResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *obsResponseWriter) recordError(err error, code string) {
	w.err = err
	w.errCode = code
}

func isFuseDataRoute(pattern string) bool {
	return strings.Contains(pattern, "/mounts/{mount_id}/fs/")
}

func httpStatusClass(status int) string {
	switch {
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	case status >= 300:
		return "3xx"
	case status >= 200:
		return "2xx"
	default:
		return "other"
	}
}

func httpErrorClass(status int) string {
	switch {
	case status >= 500:
		return "server_fault"
	case status >= 400:
		return "client_err"
	default:
		return "ok"
	}
}

func wrapObservability(svc *Service, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		traceID := obs.ExtractOrNewTraceID(r.Header)
		ctx := obs.WithTraceID(r.Context(), traceID)
		r = r.WithContext(ctx)

		w.Header().Set(obs.HeaderTraceparent, obs.FormatTraceparent(traceID))
		w.Header().Set(obs.HeaderRequestID, traceID)

		ow := &obsResponseWriter{ResponseWriter: w}
		next.ServeHTTP(ow, r)

		dur := time.Since(start)
		if dur < 0 {
			dur = 0
		}
		status := ow.status
		if !ow.wroteHeader {
			status = http.StatusOK
		}
		pattern := r.Pattern
		route := pattern
		if route == "" {
			route = "unmatched"
		}
		isFuse := isFuseDataRoute(pattern)
		class := "control"
		if isFuse {
			class = "fuse"
		}
		statusClass := httpStatusClass(status)
		errorClass := httpErrorClass(status)

		if svc != nil && svc.httpMetrics != nil {
			svc.httpMetrics.observe(class, route, statusClass, status, dur)
		}

		logger := svc.log()
		if isFuse {
			slowThreshold := svc.fuseSlowThreshold()
			if status >= 500 || (slowThreshold > 0 && dur >= slowThreshold) {
				attrs := []any{
					slog.String("event", "fuse.http_slow_or_error"),
					slog.String("method", r.Method),
					slog.String("route", route),
					slog.Int("status", status),
					slog.String("error_class", errorClass),
					slog.Int64("duration_ms", dur.Milliseconds()),
					slog.Int64("bytes", ow.bytes),
					slog.String("trace_id", traceID),
				}
				if ow.errCode != "" {
					attrs = append(attrs, slog.String("error_code", ow.errCode))
				}
				if ow.err != nil {
					attrs = append(attrs, slog.String("error", ow.err.Error()))
				}
				logger.WarnContext(ctx, "fuse.http_slow_or_error", attrs...)
			}
			return
		}

		attrs := []any{
			slog.String("event", "http.request"),
			slog.String("method", r.Method),
			slog.String("route", route),
			slog.Int("status", status),
			slog.String("error_class", errorClass),
			slog.Int64("duration_ms", dur.Milliseconds()),
			slog.Int64("bytes", ow.bytes),
			slog.String("trace_id", traceID),
		}
		if ow.errCode != "" {
			attrs = append(attrs, slog.String("error_code", ow.errCode))
		}
		if status >= 500 && ow.err != nil {
			attrs = append(attrs, slog.String("error", ow.err.Error()))
		}
		if status >= 500 {
			logger.ErrorContext(ctx, "http.request", attrs...)
		} else {
			logger.InfoContext(ctx, "http.request", attrs...)
		}
	})
}

type httpReqKey struct {
	class       string
	route       string
	statusClass string
}

type httpDurKey struct {
	class string
	route string
}

type httpMetrics struct {
	mu        sync.RWMutex
	requests  map[httpReqKey]*obs.Counter
	durations map[httpDurKey]*obs.Histogram
}

func newHTTPMetrics() *httpMetrics {
	return &httpMetrics{
		requests:  make(map[httpReqKey]*obs.Counter),
		durations: make(map[httpDurKey]*obs.Histogram),
	}
}

func (m *httpMetrics) getCounter(key httpReqKey) *obs.Counter {
	m.mu.RLock()
	c := m.requests[key]
	m.mu.RUnlock()
	if c != nil {
		return c
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if c = m.requests[key]; c != nil {
		return c
	}
	c = &obs.Counter{}
	m.requests[key] = c
	return c
}

func (m *httpMetrics) getHistogram(key httpDurKey) *obs.Histogram {
	m.mu.RLock()
	h := m.durations[key]
	m.mu.RUnlock()
	if h != nil {
		return h
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if h = m.durations[key]; h != nil {
		return h
	}
	h = obs.NewDurationHistogram()
	m.durations[key] = h
	return h
}

func (m *httpMetrics) observe(class, route, statusClass string, status int, dur time.Duration) {
	m.getCounter(httpReqKey{
		class:       class,
		route:       route,
		statusClass: statusClass,
	}).Inc()

	if status >= 200 && status < 400 {
		m.getHistogram(httpDurKey{
			class: class,
			route: route,
		}).Observe(dur)
	}
}

func (m *httpMetrics) writePrometheus(tw *obs.TextWriter) {
	type reqEntry struct {
		key httpReqKey
		c   *obs.Counter
	}
	type durEntry struct {
		key httpDurKey
		h   *obs.Histogram
	}

	m.mu.RLock()
	reqs := make([]reqEntry, 0, len(m.requests))
	for k, c := range m.requests {
		reqs = append(reqs, reqEntry{key: k, c: c})
	}
	durs := make([]durEntry, 0, len(m.durations))
	for k, h := range m.durations {
		durs = append(durs, durEntry{key: k, h: h})
	}
	m.mu.RUnlock()

	sort.Slice(reqs, func(i, j int) bool {
		if reqs[i].key.class != reqs[j].key.class {
			return reqs[i].key.class < reqs[j].key.class
		}
		if reqs[i].key.route != reqs[j].key.route {
			return reqs[i].key.route < reqs[j].key.route
		}
		return reqs[i].key.statusClass < reqs[j].key.statusClass
	})
	sort.Slice(durs, func(i, j int) bool {
		if durs[i].key.class != durs[j].key.class {
			return durs[i].key.class < durs[j].key.class
		}
		return durs[i].key.route < durs[j].key.route
	})

	tw.WriteHeader("bowl_http_requests_total", "counter", "Total HTTP requests handled by the control plane.")
	for _, e := range reqs {
		tw.WriteCounter("bowl_http_requests_total", []obs.Label{
			{Name: "class", Value: e.key.class},
			{Name: "route", Value: e.key.route},
			{Name: "status_class", Value: e.key.statusClass},
		}, float64(e.c.Load()))
	}

	tw.WriteHeader("bowl_http_request_duration_seconds", "histogram", "Duration in seconds of successful HTTP requests handled by the control plane.")
	for _, e := range durs {
		tw.WriteHistogram("bowl_http_request_duration_seconds", []obs.Label{
			{Name: "class", Value: e.key.class},
			{Name: "route", Value: e.key.route},
		}, e.h.Snapshot())
	}
}
