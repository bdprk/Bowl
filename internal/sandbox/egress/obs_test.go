package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

type failingAuditSink struct {
	err error
}

func (f failingAuditSink) Record(_ context.Context, _ AuditEvent) error {
	return f.err
}

func TestEgressManagerStatsAndAuditErrorLogging(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello-egress"))
	}))
	defer upstream.Close()

	u, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream url: %v", err)
	}
	_, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("atoi port: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	resolver := &internalStaticResolver{
		records: map[string][]netip.Addr{
			"allowed.example.com": {netip.MustParseAddr("127.0.0.1")},
			"denied.example.com":  {netip.MustParseAddr("127.0.0.1")},
		},
	}

	ctx := context.Background()
	mgr, err := NewManager(ctx, ManagerOptions{
		Isolator:  NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: failingAuditSink{err: errors.New("audit db unavailable")},
		Logger:    logger,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	sp, ok := mgr.(StatsProvider)
	if !ok {
		t.Fatalf("egress Manager does not implement StatsProvider")
	}

	att, err := mgr.Attach(ctx, AttachOptions{
		SandboxID: "sb-obs-1",
		InlinePolicy: &Policy{
			DefaultAction:   ActionDeny,
			AllowDomains:    []string{"allowed.example.com"},
			AllowedPorts:    []int{port},
			AllowPrivateIPs: true,
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}

	proxyURL, err := url.Parse(att.ProxyURL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	client := &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyURL(proxyURL),
		},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Post("http://allowed.example.com:"+portStr+"/ok", "text/plain", strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("allowed request: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("allowed status = %d, want 200", resp.StatusCode)
	}

	respDeny, err := client.Get("http://denied.example.com:" + portStr + "/blocked")
	if err != nil {
		t.Fatalf("denied request: %v", err)
	}
	_, _ = io.ReadAll(respDeny.Body)
	_ = respDeny.Body.Close()
	if respDeny.StatusCode != http.StatusForbidden {
		t.Fatalf("denied status = %d, want 403", respDeny.StatusCode)
	}

	st := sp.Stats()
	if st.RequestsAllow != 1 || st.RequestsDeny != 1 {
		t.Fatalf("requests allow=%d deny=%d, want 1, 1", st.RequestsAllow, st.RequestsDeny)
	}
	if st.BytesSent != int64(len("payload")) || st.BytesReceived != int64(len("hello-egress")) {
		t.Fatalf("bytes sent=%d received=%d, want %d, %d", st.BytesSent, st.BytesReceived, len("payload"), len("hello-egress"))
	}
	if st.AuditErrors != 2 || st.AuditDuration.Count != 2 {
		t.Fatalf("audit errors=%d dur.count=%d, want 2, 2", st.AuditErrors, st.AuditDuration.Count)
	}

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) < 2 {
		t.Fatalf("expected >=2 audit warning logs, got %q", logBuf.String())
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("unmarshal log: %v", err)
	}
	if rec["msg"] != "egress.audit_record_failed" || rec["sandbox_id"] != "sb-obs-1" {
		t.Fatalf("unexpected audit error log: %v", rec)
	}
}
