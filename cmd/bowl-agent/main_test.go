package main

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestBowlAgentUnixSocket(t *testing.T) {
	dir := t.TempDir()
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
