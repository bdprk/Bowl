package obs

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"runtime/metrics"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var DefaultDurationBucketBoundsNs = []int64{
	100_000,
	500_000,
	1_000_000,
	5_000_000,
	10_000_000,
	25_000_000,
	50_000_000,
	100_000_000,
	250_000_000,
	500_000_000,
	1_000_000_000,
	2_500_000_000,
	5_000_000_000,
	10_000_000_000,
}

var DefaultDurationBucketBoundsSec = []float64{
	0.0001,
	0.0005,
	0.001,
	0.005,
	0.01,
	0.025,
	0.05,
	0.1,
	0.25,
	0.5,
	1,
	2.5,
	5,
	10,
}

type Counter struct {
	v atomic.Int64
}

func (c *Counter) Add(delta int64) {
	if delta <= 0 {
		return
	}
	c.v.Add(delta)
}

func (c *Counter) Inc() {
	c.v.Add(1)
}

func (c *Counter) Load() int64 {
	return c.v.Load()
}

type Gauge struct {
	v atomic.Int64
}

func (g *Gauge) Set(val int64) {
	g.v.Store(val)
}

func (g *Gauge) Add(delta int64) {
	g.v.Add(delta)
}

func (g *Gauge) Inc() {
	g.v.Add(1)
}

func (g *Gauge) Dec() {
	g.v.Add(-1)
}

func (g *Gauge) Load() int64 {
	return g.v.Load()
}

type HistogramSnapshot struct {
	BoundsSec  []float64
	Buckets    []uint64
	Count      uint64
	SumSeconds float64
}

type Histogram struct {
	boundsNs  []int64
	boundsSec []float64
	buckets   []atomic.Uint64
	count     atomic.Uint64
	sumNs     atomic.Uint64
}

func NewDurationHistogram() *Histogram {
	return NewHistogramNs(DefaultDurationBucketBoundsNs)
}

func NewHistogramNs(boundsNs []int64) *Histogram {
	copiedNs := make([]int64, len(boundsNs))
	copiedSec := make([]float64, len(boundsNs))
	for i, ns := range boundsNs {
		copiedNs[i] = ns
		copiedSec[i] = float64(ns) / float64(time.Second)
	}
	return &Histogram{
		boundsNs:  copiedNs,
		boundsSec: copiedSec,
		buckets:   make([]atomic.Uint64, len(boundsNs)+1),
	}
}

func (h *Histogram) Observe(d time.Duration) {
	ns := d.Nanoseconds()
	if ns < 0 {
		ns = 0
	}
	idx := len(h.boundsNs)
	for i, bound := range h.boundsNs {
		if ns <= bound {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	h.count.Add(1)
	h.sumNs.Add(uint64(ns))
}

func (h *Histogram) Snapshot() HistogramSnapshot {
	raw := make([]uint64, len(h.buckets))
	for i := range h.buckets {
		raw[i] = h.buckets[i].Load()
	}
	return HistogramSnapshot{
		BoundsSec:  h.boundsSec,
		Buckets:    raw,
		Count:      h.count.Load(),
		SumSeconds: float64(h.sumNs.Load()) / float64(time.Second),
	}
}

type Label struct {
	Name  string
	Value string
}

type TextWriter struct {
	buf     bytes.Buffer
	headers map[string]struct{}
}

func NewTextWriter() *TextWriter {
	return &TextWriter{
		headers: make(map[string]struct{}),
	}
}

func (w *TextWriter) WriteHeader(name, metricType, help string) {
	if _, exists := w.headers[name]; exists {
		return
	}
	w.headers[name] = struct{}{}
	w.buf.WriteString("# HELP ")
	w.buf.WriteString(name)
	w.buf.WriteByte(' ')
	writeEscapedHelp(&w.buf, help)
	w.buf.WriteByte('\n')
	w.buf.WriteString("# TYPE ")
	w.buf.WriteString(name)
	w.buf.WriteByte(' ')
	w.buf.WriteString(metricType)
	w.buf.WriteByte('\n')
}

func (w *TextWriter) WriteCounter(name string, labels []Label, value float64) {
	w.writeSample(name, labels, value)
}

func (w *TextWriter) WriteGauge(name string, labels []Label, value float64) {
	w.writeSample(name, labels, value)
}

func (w *TextWriter) WriteHistogram(name string, labels []Label, snap HistogramSnapshot) {
	bucketLabels := make([]Label, len(labels)+1)
	copy(bucketLabels, labels)
	var cumulative uint64
	for i, bound := range snap.BoundsSec {
		if i < len(snap.Buckets) {
			cumulative += snap.Buckets[i]
		}
		bucketLabels[len(labels)] = Label{Name: "le", Value: formatFloat(bound)}
		w.writeSample(name+"_bucket", bucketLabels, float64(cumulative))
	}
	if len(snap.Buckets) > len(snap.BoundsSec) {
		cumulative += snap.Buckets[len(snap.BoundsSec)]
	}
	bucketLabels[len(labels)] = Label{Name: "le", Value: "+Inf"}
	w.writeSample(name+"_bucket", bucketLabels, float64(cumulative))
	w.writeSample(name+"_sum", labels, snap.SumSeconds)
	w.writeSample(name+"_count", labels, float64(snap.Count))
}

func (w *TextWriter) Bytes() []byte {
	return w.buf.Bytes()
}

func (w *TextWriter) writeSample(name string, labels []Label, value float64) {
	w.buf.WriteString(name)
	if len(labels) > 0 {
		w.buf.WriteByte('{')
		for i, l := range labels {
			if i > 0 {
				w.buf.WriteByte(',')
			}
			w.buf.WriteString(l.Name)
			w.buf.WriteString(`="`)
			writeEscapedLabelValue(&w.buf, l.Value)
			w.buf.WriteByte('"')
		}
		w.buf.WriteByte('}')
	}
	w.buf.WriteByte(' ')
	w.buf.WriteString(formatFloat(value))
	w.buf.WriteByte('\n')
}

func writeEscapedLabelValue(buf *bytes.Buffer, s string) {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			buf.WriteString(`\\`)
		case '"':
			buf.WriteString(`\"`)
		case '\n':
			buf.WriteString(`\n`)
		default:
			buf.WriteByte(s[i])
		}
	}
}

func writeEscapedHelp(buf *bytes.Buffer, s string) {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			buf.WriteString(`\\`)
		case '\n':
			buf.WriteString(`\n`)
		default:
			buf.WriteByte(s[i])
		}
	}
}

func formatFloat(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	default:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
}

type Collector func(*TextWriter)

type Registry struct {
	mu         sync.RWMutex
	collectors []Collector
}

func NewRegistry() *Registry {
	return &Registry{}
}

func (r *Registry) RegisterCollector(fn Collector) {
	if fn == nil {
		return
	}
	r.mu.Lock()
	r.collectors = append(r.collectors, fn)
	r.mu.Unlock()
}

func (r *Registry) RegisterGoRuntimeMetrics() {
	r.RegisterCollector(collectGoRuntimeMetrics)
}

func (r *Registry) WritePrometheus(out io.Writer) error {
	r.mu.RLock()
	collectors := make([]Collector, len(r.collectors))
	copy(collectors, r.collectors)
	r.mu.RUnlock()

	tw := NewTextWriter()
	for _, fn := range collectors {
		fn(tw)
	}
	_, err := out.Write(tw.Bytes())
	return err
}

func (r *Registry) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var buf bytes.Buffer
		if err := r.WritePrometheus(&buf); err != nil {
			http.Error(w, fmt.Sprintf("render metrics: %v", err), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodGet {
			_, _ = w.Write(buf.Bytes())
		}
	})
}

func collectGoRuntimeMetrics(tw *TextWriter) {
	samples := []metrics.Sample{
		{Name: "/sched/goroutines:goroutines"},
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/heap/objects:objects"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/gc/pauses:seconds"},
	}
	metrics.Read(samples)

	if samples[0].Value.Kind() == metrics.KindUint64 {
		tw.WriteHeader("bowl_go_goroutines", "gauge", "Current number of live goroutines.")
		tw.WriteGauge("bowl_go_goroutines", nil, float64(samples[0].Value.Uint64()))
	}
	if samples[1].Value.Kind() == metrics.KindUint64 {
		tw.WriteHeader("bowl_go_heap_alloc_bytes", "gauge", "Bytes of live heap objects.")
		tw.WriteGauge("bowl_go_heap_alloc_bytes", nil, float64(samples[1].Value.Uint64()))
	}
	if samples[2].Value.Kind() == metrics.KindUint64 {
		tw.WriteHeader("bowl_go_heap_objects", "gauge", "Number of live heap objects.")
		tw.WriteGauge("bowl_go_heap_objects", nil, float64(samples[2].Value.Uint64()))
	}
	if samples[3].Value.Kind() == metrics.KindUint64 {
		tw.WriteHeader("bowl_go_gc_cycles_total", "counter", "Total completed garbage collection cycles.")
		tw.WriteCounter("bowl_go_gc_cycles_total", nil, float64(samples[3].Value.Uint64()))
	}
	if samples[4].Value.Kind() == metrics.KindFloat64Histogram {
		h := samples[4].Value.Float64Histogram()
		var sum float64
		var count uint64
		for i, c := range h.Counts {
			count += c
			if c == 0 {
				continue
			}
			low := h.Buckets[i]
			high := h.Buckets[i+1]
			switch {
			case math.IsInf(high, 1):
				sum += float64(c) * low
			case math.IsInf(low, -1):
				sum += float64(c) * high
			default:
				sum += float64(c) * ((low + high) / 2)
			}
		}
		tw.WriteHeader("bowl_go_gc_pause_seconds_total", "counter", "Approximate cumulative GC stop-the-world pause time in seconds.")
		tw.WriteCounter("bowl_go_gc_pause_seconds_total", nil, sum)
		tw.WriteHeader("bowl_go_gc_pauses_total", "counter", "Total number of GC pause observations.")
		tw.WriteCounter("bowl_go_gc_pauses_total", nil, float64(count))
	}
}
