package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

const agentVersion = "bowl-agent/1"

type agentHandler struct {
	freeze func(string) error
	thaw   func(string) error
}

func newAgentHandler() *agentHandler {
	return &agentHandler{
		freeze: freezeFS,
		thaw:   thawFS,
	}
}

func (h *agentHandler) Health(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
	return agentproto.HealthResponse{
		Ready:   true,
		Version: agentVersion,
		PID:     os.Getpid(),
	}, nil
}

func (h *agentHandler) Exec(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
	if req.Command == "" {
		return agentproto.ExecResponse{}, fmt.Errorf("%w: empty command", agentproto.ErrInvalidRequest)
	}

	execCtx := ctx
	var cancel context.CancelFunc
	if req.TimeoutMs > 0 {
		execCtx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMs)*time.Millisecond)
		defer cancel()
	}

	cmd := exec.CommandContext(execCtx, req.Command, req.Args...)
	configureExecCmd(cmd)
	if req.WorkDir != "" {
		cmd.Dir = req.WorkDir
	}
	if len(req.Env) > 0 {
		cmd.Env = append(os.Environ(), req.Env...)
	}
	if len(req.Stdin) > 0 {
		cmd.Stdin = bytes.NewReader(req.Stdin)
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	resp := agentproto.ExecResponse{
		Stdout: stdout.Bytes(),
		Stderr: stderr.Bytes(),
	}
	if err == nil {
		return resp, nil
	}

	timedOut := req.TimeoutMs > 0 && errors.Is(execCtx.Err(), context.DeadlineExceeded)
	if timedOut {
		resp.TimedOut = true
		resp.ExitCode = -1
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			resp.ExitCode = exitErr.ExitCode()
		}
		return resp, nil
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		resp.ExitCode = exitErr.ExitCode()
		return resp, nil
	}
	return agentproto.ExecResponse{}, err
}

func (h *agentHandler) Freeze(ctx context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
	mountPath := req.MountPath
	if mountPath == "" {
		mountPath = "/"
	}
	if err := h.freeze(mountPath); err != nil {
		return agentproto.FreezeResponse{}, err
	}
	return agentproto.FreezeResponse{
		Frozen:    true,
		MountPath: mountPath,
	}, nil
}

func (h *agentHandler) Thaw(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
	mountPath := req.MountPath
	if mountPath == "" {
		mountPath = "/"
	}
	if err := h.thaw(mountPath); err != nil {
		return agentproto.ThawResponse{}, err
	}
	return agentproto.ThawResponse{
		Thawed:    true,
		MountPath: mountPath,
	}, nil
}

func listenAgent(port uint32, listenUnix string) (net.Listener, error) {
	if listenUnix != "" {
		_ = os.Remove(listenUnix)
		return net.Listen("unix", listenUnix)
	}
	return listenVsock(port)
}

func run(ctx context.Context, port uint32, listenUnix string, handler agentproto.Handler) error {
	ln, err := listenAgent(port, listenUnix)
	if err != nil {
		return err
	}
	if listenUnix != "" {
		defer os.Remove(listenUnix)
	}
	srv := agentproto.NewServer(handler)
	err = srv.Serve(ctx, ln)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func main() {
	var (
		port       uint
		listenUnix string
	)
	flag.UintVar(&port, "port", uint(agentproto.DefaultPort), "vsock listen port")
	flag.StringVar(&listenUnix, "listen-unix", "", "optional unix domain socket path for local testing")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, uint32(port), listenUnix, newAgentHandler()); err != nil {
		fmt.Fprintf(os.Stderr, "bowl-agent: %v\n", err)
		os.Exit(1)
	}
}
