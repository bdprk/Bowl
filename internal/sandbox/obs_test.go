package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestManagerActiveCountAndWideEvents(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	type traceKey struct{}
	var seenTrace string
	srv := agentproto.NewServer(agentproto.HandlerFuncs{
		ExecFunc: func(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			seenTrace = agentproto.TraceIDFromContext(ctx)
			return agentproto.ExecResponse{ExitCode: 3, Stdout: []byte("hi")}, nil
		},
	})
	clientConn, serverConn := net.Pipe()
	srvCtx, srvCancel := context.WithCancel(context.Background())
	defer srvCancel()
	go func() {
		_ = srv.ServeConn(srvCtx, serverConn)
	}()

	agentCli := agentproto.NewClient(clientConn)
	defer agentCli.Close()
	agentCli.SetTraceIDExtractor(func(ctx context.Context) string {
		v, _ := ctx.Value(traceKey{}).(string)
		return v
	})

	mgr := &Manager{
		logger: logger,
		cids:   newCIDPool(),
		sandboxes: map[SandboxID]*instance{
			"sb-reserved": nil,
			"sb-active": {
				id:       "sb-active",
				readOnly: true,
				agent:    agentCli,
			},
		},
	}

	if got := mgr.ActiveCount(); got != 1 {
		t.Fatalf("ActiveCount = %d, want 1", got)
	}

	reqCtx := context.WithValue(context.Background(), traceKey{}, "0123456789abcdef0123456789abcdef")
	resp, err := mgr.Exec(reqCtx, "sb-active", ExecRequest{Command: "echo"})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if resp.ExitCode != 3 {
		t.Fatalf("ExitCode = %d, want 3", resp.ExitCode)
	}
	if seenTrace != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("agent saw trace_id = %q, want %q", seenTrace, "0123456789abcdef0123456789abcdef")
	}

	if _, err := mgr.Create(reqCtx, CreateOptions{ID: "sb-bad"}); err == nil {
		t.Fatalf("expected invalid Create error")
	}

	if err := mgr.Destroy(reqCtx, "sb-active"); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if got := mgr.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount after Destroy = %d, want 0", got)
	}

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 wide event logs, got %d: %q", len(lines), logBuf.String())
	}

	events := make(map[string]map[string]any, len(lines))
	for _, line := range lines {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("unmarshal log %q: %v", line, err)
		}
		events[rec["msg"].(string)] = rec
	}

	execRec := events["sandbox.exec"]
	if execRec == nil || execRec["level"] != "INFO" || execRec["sandbox_id"] != "sb-active" || execRec["exit_code"] != float64(3) {
		t.Fatalf("unexpected sandbox.exec event: %v", execRec)
	}

	createRec := events["sandbox.create"]
	if createRec == nil || createRec["level"] != "ERROR" {
		t.Fatalf("unexpected sandbox.create event: %v", createRec)
	}
	for _, k := range []string{"storage_prepare_ms", "vmm_boot_ms", "agent_ready_ms", "bootstrap_ms", "total_ms", "sandbox_id", "volume_id", "error"} {
		if _, ok := createRec[k]; !ok {
			t.Fatalf("sandbox.create missing key %q: %v", k, createRec)
		}
	}

	destroyRec := events["sandbox.destroy"]
	if destroyRec == nil || destroyRec["level"] != "INFO" || destroyRec["sandbox_id"] != "sb-active" {
		t.Fatalf("unexpected sandbox.destroy event: %v", destroyRec)
	}
}
