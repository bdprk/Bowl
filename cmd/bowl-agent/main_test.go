package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func shortTestDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-ag-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestBowlAgentUnixSocket(t *testing.T) {
	dir := shortTestDir(t)
	sockPath := filepath.Join(dir, "agent.sock")

	var frozenPath, thawedPath string
	handler := &agentHandler{
		freeze: func(p string) error {
			frozenPath = p
			return nil
		},
		thaw: func(p string) error {
			thawedPath = p
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, agentproto.DefaultPort, sockPath, handler)
	}()

	cli := agentproto.NewDialClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", sockPath)
	})
	defer cli.Close()

	waitCtx, waitCancel := context.WithTimeout(ctx, 2*time.Second)
	defer waitCancel()

	health, err := cli.WaitReady(waitCtx, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if !health.Ready || health.Version != agentVersion {
		t.Fatalf("unexpected health: %+v", health)
	}

	ex, err := cli.Exec(ctx, agentproto.ExecRequest{
		Command: "/bin/sh",
		Args:    []string{"-c", "printf '%s:%s' \"$BOWL_TEST\" \"$(cat)\"; printf err >&2; exit 3"},
		Env:     []string{"BOWL_TEST=ok"},
		WorkDir: dir,
		Stdin:   []byte("in"),
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if ex.ExitCode != 3 || string(ex.Stdout) != "ok:in" || string(ex.Stderr) != "err" || ex.TimedOut {
		t.Fatalf("unexpected exec result: %+v", ex)
	}

	timeoutResp, err := cli.Exec(ctx, agentproto.ExecRequest{
		Command:   "/bin/sh",
		Args:      []string{"-c", "sleep 5"},
		TimeoutMs: 50,
	})
	if err != nil {
		t.Fatalf("Exec timeout: %v", err)
	}
	if !timeoutResp.TimedOut {
		t.Fatalf("expected TimedOut=true, got %+v", timeoutResp)
	}

	if _, err := cli.Exec(ctx, agentproto.ExecRequest{Command: "/nonexistent-bowl-binary"}); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Fatalf("expected error for nonexistent command, got %v", err)
	}

	fr, err := cli.Freeze(ctx, "/")
	if err != nil || !fr.Frozen || frozenPath != "/" {
		t.Fatalf("Freeze: resp=%+v err=%v frozenPath=%q", fr, err, frozenPath)
	}

	th, err := cli.Thaw(ctx, "/")
	if err != nil || !th.Thawed || thawedPath != "/" {
		t.Fatalf("Thaw: resp=%+v err=%v thawedPath=%q", th, err, thawedPath)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("run: %v", err)
	}
}

func TestVsockRejectsNonHostCID(t *testing.T) {
	if !isAllowedVsockCID(2) {
		t.Fatalf("expected VMADDR_CID_HOST (2) to be allowed")
	}
	for _, cid := range []uint32{0, 1, 3, 4, 42, 0xffffffff} {
		if isAllowedVsockCID(cid) {
			t.Fatalf("expected non-host CID %d to be rejected", cid)
		}
	}
}

func TestExecOutputBounded(t *testing.T) {
	h := newAgentHandler()
	if h.effectiveMaxOutputBytes() != maxExecOutput {
		t.Fatalf("default maxOutputBytes = %d, want %d", h.effectiveMaxOutputBytes(), maxExecOutput)
	}

	maxResp := agentproto.ExecResponse{
		Stdout: bytes.Repeat([]byte("a"), maxExecOutput),
		Stderr: bytes.Repeat([]byte("b"), maxExecOutput),
	}
	rawResult, err := json.Marshal(maxResp)
	if err != nil {
		t.Fatalf("marshal max ExecResponse: %v", err)
	}
	envBytes, err := json.Marshal(agentproto.Response{ID: 1, Result: rawResult})
	if err != nil {
		t.Fatalf("marshal max Response envelope: %v", err)
	}
	if len(envBytes) > agentproto.MaxFrameSize {
		t.Fatalf("encoded max ExecResponse frame size = %d exceeds MaxFrameSize %d", len(envBytes), agentproto.MaxFrameSize)
	}
	if err := agentproto.WriteFrame(io.Discard, envBytes); err != nil {
		t.Fatalf("WriteFrame max ExecResponse: %v", err)
	}

	h.maxOutputBytes = 64

	resp, err := h.Exec(context.Background(), agentproto.ExecRequest{
		Command: "/bin/sh",
		Args:    []string{"-c", "i=0; while [ $i -lt 20 ]; do printf '0123456789'; printf 'abcdefghij' >&2; i=$((i+1)); done"},
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if resp.ExitCode != 0 {
		t.Fatalf("unexpected exit code %d", resp.ExitCode)
	}
	if len(resp.Stdout) != 64 {
		t.Fatalf("stdout len = %d, want capped 64", len(resp.Stdout))
	}
	if len(resp.Stderr) != 64 {
		t.Fatalf("stderr len = %d, want capped 64", len(resp.Stderr))
	}
}

func TestBootstrapWritesCACertAndValidatesPorts(t *testing.T) {
	dir := shortTestDir(t)
	caPath := filepath.Join(dir, "run", "bowl-egress-ca.pem")
	h := newAgentHandler()
	h.caCertPath = caPath
	h.controlPort = 5200

	for _, bad := range [][]uint16{{0}, {5200}, {8080, 5200}} {
		if _, err := h.Bootstrap(context.Background(), agentproto.BootstrapRequest{ExposedPorts: bad}); !errors.Is(err, agentproto.ErrInvalidRequest) {
			t.Fatalf("Bootstrap(%v) err = %v, want ErrInvalidRequest", bad, err)
		}
	}

	pem := []byte("-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n")
	resp, err := h.Bootstrap(context.Background(), agentproto.BootstrapRequest{
		CACertPEM:    pem,
		ExposedPorts: []uint16{8080, 3000, 8080},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if resp.CACertPath != caPath {
		t.Fatalf("CACertPath = %q, want %q", resp.CACertPath, caPath)
	}
	if len(resp.ExposedPorts) != 2 || resp.ExposedPorts[0] != 3000 || resp.ExposedPorts[1] != 8080 {
		t.Fatalf("unexpected ExposedPorts: %v", resp.ExposedPorts)
	}
	gotPEM, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatalf("ReadFile caPath: %v", err)
	}
	if string(gotPEM) != string(pem) {
		t.Fatalf("CA PEM mismatch")
	}
	fi, err := os.Stat(caPath)
	if err != nil {
		t.Fatalf("Stat caPath: %v", err)
	}
	if fi.Mode().Perm() != 0o644 {
		t.Fatalf("CA file mode = %o, want 0644", fi.Mode().Perm())
	}
	if !h.isPortExposed(3000) || !h.isPortExposed(8080) || h.isPortExposed(5200) || h.isPortExposed(9999) {
		t.Fatalf("unexpected isPortExposed state")
	}
}

func TestIngressBridgeBlocksControlPort5200AndUnexposedPorts(t *testing.T) {
	dir := shortTestDir(t)
	ctrlSock := filepath.Join(dir, "ctrl.sock")
	ingSock := filepath.Join(dir, "ing.sock")
	caPath := filepath.Join(dir, "ca.pem")

	tcpLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp4: %v", err)
	}
	defer tcpLn.Close()
	echoPort := uint16(tcpLn.Addr().(*net.TCPAddr).Port)

	go func() {
		for {
			c, err := tcpLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				data, _ := io.ReadAll(conn)
				_, _ = conn.Write(append([]byte("echo:"), data...))
			}(c)
		}
	}()

	handler := newAgentHandler()
	handler.caCertPath = caPath

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfig(ctx, runConfig{
			controlPort:       agentproto.DefaultPort,
			listenUnix:        ctrlSock,
			ingressPort:       IngressPort,
			ingressListenUnix: ingSock,
		}, handler)
	}()

	cli := agentproto.NewDialClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", ctrlSock)
	})
	defer cli.Close()

	waitCtx, waitCancel := context.WithTimeout(ctx, 2*time.Second)
	defer waitCancel()
	if _, err := cli.WaitReady(waitCtx, 10*time.Millisecond); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	dialIngress := func(cmd string) (net.Conn, string) {
		t.Helper()
		conn, err := net.DialTimeout("unix", ingSock, time.Second)
		if err != nil {
			t.Fatalf("dial ingress sock: %v", err)
		}
		if _, err := conn.Write([]byte(cmd)); err != nil {
			_ = conn.Close()
			t.Fatalf("write cmd %q: %v", cmd, err)
		}
		line, err := readLineBounded(conn, 128)
		if err != nil {
			_ = conn.Close()
			t.Fatalf("read response for %q: %v", cmd, err)
		}
		return conn, line
	}

	c1, resp1 := dialIngress(fmt.Sprintf("OPEN %d\n", echoPort))
	_ = c1.Close()
	if resp1 != "ERR denied\n" {
		t.Fatalf("unexposed port got %q, want ERR denied", resp1)
	}

	c2, resp2 := dialIngress("OPEN 5200\n")
	_ = c2.Close()
	if resp2 != "ERR denied\n" {
		t.Fatalf("control port 5200 got %q, want ERR denied", resp2)
	}

	c3, resp3 := dialIngress("CONNECT 8080\n")
	_ = c3.Close()
	if resp3 != "ERR denied\n" {
		t.Fatalf("malformed open got %q, want ERR denied", resp3)
	}

	c4, resp4 := dialIngress("OPEN " + strings.Repeat("9", 80) + "\n")
	_ = c4.Close()
	if resp4 != "ERR denied\n" {
		t.Fatalf("oversized open line got %q, want ERR denied", resp4)
	}

	if _, err := cli.Bootstrap(ctx, agentproto.BootstrapRequest{
		ExposedPorts: []uint16{echoPort},
	}); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	c5, resp5 := dialIngress("OPEN 5200\n")
	_ = c5.Close()
	if resp5 != "ERR denied\n" {
		t.Fatalf("control port 5200 after bootstrap got %q, want ERR denied", resp5)
	}

	c6, resp6 := dialIngress(fmt.Sprintf("OPEN %d\n", echoPort))
	defer c6.Close()
	if resp6 != "OK\n" {
		t.Fatalf("exposed port got %q, want OK", resp6)
	}
	if _, err := c6.Write([]byte("hello-ingress")); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	if uc, ok := c6.(*net.UnixConn); ok {
		if err := uc.CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}
	}
	got, err := io.ReadAll(bufio.NewReader(c6))
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != "echo:hello-ingress" {
		t.Fatalf("ingress echo mismatch: got %q, want %q", string(got), "echo:hello-ingress")
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runWithConfig: %v", err)
	}
}
