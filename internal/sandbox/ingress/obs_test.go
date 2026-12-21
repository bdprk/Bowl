package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestIngressStatsAndProxyErrorLogging(t *testing.T) {
	guestAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok-body"))
	}))

	dialer := GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		switch guestPort {
		case 8080:
			var d net.Dialer
			return d.DialContext(ctx, "tcp", guestAddr)
		case 8081:
			return nil, errors.New("dial refused")
		case 8082:
			return nil, context.DeadlineExceeded
		default:
			return nil, errors.New("unexpected port")
		}
	})

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:    "sb-obs",
		ExposedPorts: map[uint16]struct{}{8080: {}, 8081: {}, 8082: {}},
		Public:       true,
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            dialer,
		AllowInsecureHTTP: true,
		Logger:            logger,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	defer proxy.Close()

	var _ StatsProvider = proxy

	recOK := httptest.NewRecorder()
	reqOK := httptest.NewRequest(http.MethodGet, "http://8080-sb-obs."+testSandboxDomain+"/hello", nil)
	proxy.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("200 request got %d", recOK.Code)
	}

	rec404 := httptest.NewRecorder()
	req404 := httptest.NewRequest(http.MethodGet, "http://9999-sb-obs."+testSandboxDomain+"/missing", nil)
	proxy.ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("404 request got %d", rec404.Code)
	}

	rec502 := httptest.NewRecorder()
	req502 := httptest.NewRequest(http.MethodGet, "http://8081-sb-obs."+testSandboxDomain+"/bad", nil)
	proxy.ServeHTTP(rec502, req502)
	if rec502.Code != http.StatusBadGateway {
		t.Fatalf("502 request got %d", rec502.Code)
	}

	rec504 := httptest.NewRecorder()
	req504 := httptest.NewRequest(http.MethodGet, "http://8082-sb-obs."+testSandboxDomain+"/slow", nil)
	proxy.ServeHTTP(rec504, req504)
	if rec504.Code != http.StatusGatewayTimeout {
		t.Fatalf("504 request got %d", rec504.Code)
	}

	st := proxy.Stats()
	if st.Requests2xx != 1 || st.Requests4xx != 1 || st.Requests5xx != 2 || st.UpstreamErrors != 2 {
		t.Fatalf("unexpected ingress stats: %+v", st)
	}
	if st.BytesOut < int64(len("ok-body")) {
		t.Fatalf("BytesOut = %d, want >= %d", st.BytesOut, len("ok-body"))
	}

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 proxy error logs, got %d: %q", len(lines), logBuf.String())
	}
	var first, second map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("unmarshal first log: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("unmarshal second log: %v", err)
	}
	if first["msg"] != "ingress.proxy_error" || first["status"] != float64(http.StatusBadGateway) || first["path"] != "/bad" {
		t.Fatalf("unexpected 502 log: %v", first)
	}
	if !strings.Contains(first["error"].(string), "dial refused") {
		t.Fatalf("502 log missing error detail: %v", first)
	}
	if second["msg"] != "ingress.proxy_error" || second["status"] != float64(http.StatusGatewayTimeout) || second["path"] != "/slow" {
		t.Fatalf("unexpected 504 log: %v", second)
	}
}
