package obs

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
)

func TestTraceparentParseFormatExtract(t *testing.T) {
	const raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	id, ok := ParseTraceparent(raw)
	if !ok {
		t.Fatalf("expected valid traceparent")
	}
	if id != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("unexpected trace id: %q", id)
	}

	invalid := []string{
		"",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"00-short-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
	}
	for _, s := range invalid {
		if got, ok := ParseTraceparent(s); ok {
			t.Fatalf("expected invalid traceparent %q, got %q", s, got)
		}
	}

	formatted := FormatTraceparent(id)
	parsed, ok := ParseTraceparent(formatted)
	if !ok || parsed != id {
		t.Fatalf("roundtrip failed: %q -> %q (%v)", formatted, parsed, ok)
	}

	hdr := http.Header{}
	hdr.Set(HeaderRequestID, "4bf92f3577b34da6a3ce929d0e0e4736")
	if got := ExtractOrNewTraceID(hdr); got != id {
		t.Fatalf("expected fallback to X-Request-ID, got %q", got)
	}

	generated := ExtractOrNewTraceID(nil)
	if len(generated) != 32 {
		t.Fatalf("expected 32 hex chars, got %q", generated)
	}
}

func TestLoggerTraceInjection(t *testing.T) {
	var buf bytes.Buffer
	logger, err := NewLogger(&buf, "info", "json")
	if err != nil {
		t.Fatalf("NewLogger: %v", err)
	}
	ctx := WithTraceID(context.Background(), "4bf92f3577b34da6a3ce929d0e0e4736")
	logger.InfoContext(ctx, "hello", "k", "v")

	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatalf("unmarshal log: %v (%s)", err, buf.String())
	}
	if rec["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("missing trace_id in log: %v", rec)
	}
	if rec["msg"] != "hello" || rec["k"] != "v" {
		t.Fatalf("unexpected log fields: %v", rec)
	}

	if _, err := NewLogger(&buf, "bogus", "json"); err == nil {
		t.Fatalf("expected invalid level error")
	}
	if _, err := NewLogger(&buf, "info", "xml"); err == nil {
		t.Fatalf("expected invalid format error")
	}
}

func TestRegistryPrometheusOutput(t *testing.T) {
	reg := NewRegistry()
	reg.RegisterGoRuntimeMetrics()
	var c Counter
	c.Add(7)
	h := NewDurationHistogram()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				h.Observe(5 * time.Millisecond)
			}
		}()
	}
	wg.Wait()

	reg.RegisterCollector(func(tw *TextWriter) {
		tw.WriteHeader("bowl_test_ops_total", "counter", "Total test ops.")
		tw.WriteCounter("bowl_test_ops_total", []Label{{Name: "op", Value: "read\"1"}}, float64(c.Load()))
		tw.WriteHeader("bowl_test_duration_seconds", "histogram", "Test op duration.")
		tw.WriteHistogram("bowl_test_duration_seconds", []Label{{Name: "op", Value: "read"}}, h.Snapshot())
	})

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reg.HTTPHandler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("unexpected status: %d", rr.Code)
	}
	body := rr.Body.String()
	for _, want := range []string{
		"# HELP bowl_test_ops_total Total test ops.",
		"# TYPE bowl_test_ops_total counter",
		`bowl_test_ops_total{op="read\"1"} 7`,
		`bowl_test_duration_seconds_bucket{op="read",le="0.005"} 100`,
		`bowl_test_duration_seconds_bucket{op="read",le="+Inf"} 100`,
		`bowl_test_duration_seconds_count{op="read"} 100`,
		"bowl_go_goroutines ",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, body)
		}
	}
}

func TestFlightRecorderLifecycleAndCooldown(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	fr := NewFlightRecorder(FlightRecorderOptions{
		MinAge:   time.Second,
		MaxBytes: 1 << 20,
		Cooldown: 10 * time.Second,
		Now:      func() time.Time { return now },
	})
	if fr.Enabled() {
		t.Fatalf("expected disabled before Start")
	}
	if err := fr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer fr.Stop()

	var buf bytes.Buffer
	n, err := fr.Snapshot(&buf)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if n == 0 || buf.Len() == 0 {
		t.Fatalf("expected non-empty trace snapshot")
	}

	if _, err := fr.Snapshot(&buf); !errors.Is(err, ErrFlightRecorderCooldown) {
		t.Fatalf("expected cooldown error, got %v", err)
	}

	now = now.Add(11 * time.Second)
	buf.Reset()
	if _, err := fr.Snapshot(&buf); err != nil {
		t.Fatalf("expected snapshot after cooldown, got %v", err)
	}
}

func BenchmarkCounterAdd(b *testing.B) {
	var c Counter
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Inc()
	}
}

func BenchmarkHistogramObserve(b *testing.B) {
	h := NewDurationHistogram()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.Observe(3 * time.Millisecond)
	}
}
