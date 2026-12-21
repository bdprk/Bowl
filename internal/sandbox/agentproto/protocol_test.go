package agentproto

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	payload := []byte(`{"method":"health"}`)
	if err := WriteFrame(&buf, payload); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("got %q, want %q", got, payload)
	}
}

func TestFrameTooLarge(t *testing.T) {
	var buf bytes.Buffer
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(MaxFrameSize+1))
	buf.Write(hdr[:])
	if _, err := ReadFrame(&buf); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("got %v, want ErrFrameTooLarge", err)
	}

	oversized := make([]byte, MaxFrameSize+1)
	if err := WriteFrame(&buf, oversized); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("WriteFrame oversized: got %v, want ErrFrameTooLarge", err)
	}
}

func TestServerAndPersistentClient(t *testing.T) {
	var freezeCalls atomic.Int32
	var thawCalls atomic.Int32

	srv := NewServer(HandlerFuncs{
		HealthFunc: func(ctx context.Context, req HealthRequest) (HealthResponse, error) {
			return HealthResponse{Ready: true, Version: "test-1", PID: 42}, nil
		},
		BootstrapFunc: func(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error) {
			return BootstrapResponse{
				CACertPath:   "/run/bowl-egress-ca.pem",
				ExposedPorts: req.ExposedPorts,
			}, nil
		},
		ExecFunc: func(ctx context.Context, req ExecRequest) (ExecResponse, error) {
			if req.Command == "fail" {
				return ExecResponse{}, errors.New("boom")
			}
			return ExecResponse{
				ExitCode: 7,
				Stdout:   append([]byte("out:"), req.Stdin...),
				Stderr:   []byte(strings.Join(req.Args, ",")),
			}, nil
		},
		FreezeFunc: func(ctx context.Context, req FreezeRequest) (FreezeResponse, error) {
			freezeCalls.Add(1)
			return FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
		ThawFunc: func(ctx context.Context, req ThawRequest) (ThawResponse, error) {
			thawCalls.Add(1)
			return ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
		},
	})

	clientConn, serverConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- srv.ServeConn(ctx, serverConn)
	}()

	cli := NewClient(clientConn)
	defer cli.Close()

	h, err := cli.Health(ctx)
	if err != nil {
		t.Fatalf("Health: %v", err)
	}
	if !h.Ready || h.Version != "test-1" || h.PID != 42 {
		t.Fatalf("unexpected health: %+v", h)
	}

	boot, err := cli.Bootstrap(ctx, BootstrapRequest{
		CACertPEM:    []byte("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"),
		ExposedPorts: []uint16{8080, 3000},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if boot.CACertPath != "/run/bowl-egress-ca.pem" || len(boot.ExposedPorts) != 2 || boot.ExposedPorts[0] != 8080 || boot.ExposedPorts[1] != 3000 {
		t.Fatalf("unexpected bootstrap response: %+v", boot)
	}

	ex, err := cli.Exec(ctx, ExecRequest{
		Command: "echo",
		Args:    []string{"a", "b"},
		Stdin:   []byte("hello"),
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if ex.ExitCode != 7 || string(ex.Stdout) != "out:hello" || string(ex.Stderr) != "a,b" {
		t.Fatalf("unexpected exec response: %+v", ex)
	}

	if _, err := cli.Exec(ctx, ExecRequest{Command: "fail"}); err == nil || !IsRPCError(err) {
		t.Fatalf("expected RPCError, got %v", err)
	}

	fr, err := cli.Freeze(ctx, "")
	if err != nil {
		t.Fatalf("Freeze: %v", err)
	}
	if !fr.Frozen || fr.MountPath != "/" || freezeCalls.Load() != 1 {
		t.Fatalf("unexpected freeze response: %+v", fr)
	}

	th, err := cli.Thaw(ctx, "/mnt/data")
	if err != nil {
		t.Fatalf("Thaw: %v", err)
	}
	if !th.Thawed || th.MountPath != "/mnt/data" || thawCalls.Load() != 1 {
		t.Fatalf("unexpected thaw response: %+v", th)
	}

	if err := cli.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("ServeConn: %v", err)
	}
}

func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-ap-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestDialClientAndFirecrackerVsockHandshake(t *testing.T) {
	dir := shortSocketDir(t)
	sockPath := filepath.Join(dir, "vsock.sock")

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}

	srv := NewServer(HandlerFuncs{
		HealthFunc: func(ctx context.Context, req HealthRequest) (HealthResponse, error) {
			return HealthResponse{Ready: true, Version: "vsock-ok"}, nil
		},
		ExecFunc: func(ctx context.Context, req ExecRequest) (ExecResponse, error) {
			return ExecResponse{ExitCode: 0, Stdout: []byte(req.Command)}, nil
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				line, err := readLineExact(c, 128)
				if err != nil {
					_ = c.Close()
					return
				}
				if line != fmt.Sprintf("CONNECT %d\n", DefaultPort) {
					_, _ = c.Write([]byte("ERR bad port\n"))
					_ = c.Close()
					return
				}
				_, _ = c.Write([]byte("OK 1073741824\n"))
				_ = srv.ServeConn(ctx, c)
			}(conn)
		}
	}()

	cli := NewFirecrackerVsockClient(sockPath, DefaultPort)
	defer cli.Close()

	h, err := cli.WaitReady(ctx, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if !h.Ready || h.Version != "vsock-ok" {
		t.Fatalf("unexpected health: %+v", h)
	}

	var callsWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		callsWG.Add(1)
		go func(i int) {
			defer callsWG.Done()
			want := fmt.Sprintf("cmd-%d", i)
			resp, err := cli.Exec(ctx, ExecRequest{Command: want})
			if err != nil {
				t.Errorf("concurrent Exec %d: %v", i, err)
				return
			}
			if string(resp.Stdout) != want {
				t.Errorf("got %q, want %q", resp.Stdout, want)
			}
		}(i)
	}
	callsWG.Wait()

	badCli := NewFirecrackerVsockClient(sockPath, DefaultPort+1)
	if _, err := badCli.Health(ctx); !errors.Is(err, ErrHandshakeFailed) {
		t.Fatalf("bad port got %v, want ErrHandshakeFailed", err)
	}

	cancel()
	_ = ln.Close()
	_ = srv.Close()
	wg.Wait()
}

func TestClientContextCancel(t *testing.T) {
	block := make(chan struct{})
	defer close(block)

	srv := NewServer(HandlerFuncs{
		ExecFunc: func(ctx context.Context, req ExecRequest) (ExecResponse, error) {
			select {
			case <-block:
			case <-ctx.Done():
			}
			return ExecResponse{}, ctx.Err()
		},
	})

	clientConn, serverConn := net.Pipe()
	srvCtx, srvCancel := context.WithCancel(context.Background())
	defer srvCancel()
	go func() {
		_ = srv.ServeConn(srvCtx, serverConn)
	}()

	cli := NewClient(clientConn)
	defer cli.Close()

	callCtx, callCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer callCancel()

	_, err := cli.Exec(callCtx, ExecRequest{Command: "sleep"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
}

func TestTraceIDRoundTripAndExtractor(t *testing.T) {
	type customTraceKey struct{}

	var (
		mu       sync.Mutex
		observed []string
	)
	srv := NewServer(HandlerFuncs{
		HealthFunc: func(ctx context.Context, req HealthRequest) (HealthResponse, error) {
			mu.Lock()
			observed = append(observed, TraceIDFromContext(ctx))
			mu.Unlock()
			return HealthResponse{Ready: true}, nil
		},
		ExecFunc: func(ctx context.Context, req ExecRequest) (ExecResponse, error) {
			return ExecResponse{Stdout: []byte(TraceIDFromContext(ctx))}, nil
		},
	})

	clientConn, serverConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- srv.ServeConn(ctx, serverConn)
	}()

	cli := NewClient(clientConn)
	defer cli.Close()

	if _, err := cli.Health(ctx); err != nil {
		t.Fatalf("Health without trace: %v", err)
	}

	ctxDirect := WithTraceID(ctx, "4bf92f3577b34da6a3ce929d0e0e4736")
	resp, err := cli.Exec(ctxDirect, ExecRequest{Command: "echo"})
	if err != nil {
		t.Fatalf("Exec with direct trace: %v", err)
	}
	if string(resp.Stdout) != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("direct trace_id = %q, want %q", resp.Stdout, "4bf92f3577b34da6a3ce929d0e0e4736")
	}

	cli.SetTraceIDExtractor(func(c context.Context) string {
		v, _ := c.Value(customTraceKey{}).(string)
		return v
	})

	ctxExtracted := context.WithValue(ctx, customTraceKey{}, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if _, err := cli.Health(ctxExtracted); err != nil {
		t.Fatalf("Health with extractor: %v", err)
	}

	ctxBoth := WithTraceID(ctxExtracted, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	respBoth, err := cli.Exec(ctxBoth, ExecRequest{Command: "echo"})
	if err != nil {
		t.Fatalf("Exec with both traces: %v", err)
	}
	if string(respBoth.Stdout) != "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" {
		t.Fatalf("precedence trace_id = %q, want direct value", respBoth.Stdout)
	}

	mu.Lock()
	gotObs := append([]string(nil), observed...)
	mu.Unlock()
	if len(gotObs) != 2 || gotObs[0] != "" || gotObs[1] != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("observed health trace IDs = %#v, want [\"\", \"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"]", gotObs)
	}

	_ = cli.Close()
	if err := <-done; err != nil {
		t.Fatalf("ServeConn: %v", err)
	}
}
