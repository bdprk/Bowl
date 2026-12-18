package vmm

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

type recordedAPICall struct {
	Method string          `json:"method"`
	Path   string          `json:"path"`
	Body   json.RawMessage `json:"body"`
}

func TestFakeFirecrackerProcess(t *testing.T) {
	if os.Getenv("BOWL_FAKE_FIRECRACKER") != "1" {
		return
	}

	var apiSock string
	args := os.Args[1:]
	for i := 0; i < len(args); i++ {
		if args[i] == "--api-sock" && i+1 < len(args) {
			apiSock = args[i+1]
		}
	}
	if apiSock == "" {
		os.Exit(2)
	}

	tracePath := os.Getenv("BOWL_FAKE_FC_TRACE")
	failPath := os.Getenv("BOWL_FAKE_FC_FAIL_PATH")

	ln, err := net.Listen("unix", apiSock)
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen api sock: %v\n", err)
		os.Exit(3)
	}
	defer ln.Close()

	baseCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx, stopSignals := signal.NotifyContext(baseCtx, syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()

	var (
		mu       sync.Mutex
		calls    []recordedAPICall
		vsockLn  net.Listener
		agentSrv *agentproto.Server
	)

	writeTrace := func() {
		if tracePath == "" {
			return
		}
		raw, err := json.Marshal(calls)
		if err == nil {
			_ = os.WriteFile(tracePath, raw, 0o644)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, recordedAPICall{
			Method: r.Method,
			Path:   r.URL.Path,
			Body:   body,
		})
		writeTrace()
		mu.Unlock()

		if failPath != "" && r.URL.Path == failPath {
			http.Error(w, "injected api error", http.StatusBadRequest)
			return
		}

		switch r.URL.Path {
		case "/vsock":
			var cfg fcVsock
			if err := json.Unmarshal(body, &cfg); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			_ = os.Remove(cfg.UDSPath)
			vln, err := net.Listen("unix", cfg.UDSPath)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			srv := agentproto.NewServer(agentproto.HandlerFuncs{
				HealthFunc: func(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
					return agentproto.HealthResponse{Ready: true, Version: "fake-fc-agent/1"}, nil
				},
				ExecFunc: func(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
					return agentproto.ExecResponse{ExitCode: 0, Stdout: []byte("fc:" + req.Command)}, nil
				},
				FreezeFunc: func(ctx context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
					return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
				},
				ThawFunc: func(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
					return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
				},
			})
			mu.Lock()
			vsockLn = vln
			agentSrv = srv
			mu.Unlock()

			go func() {
				for {
					conn, err := vln.Accept()
					if err != nil {
						return
					}
					go func(c net.Conn) {
						br := bufio.NewReader(c)
						line, err := br.ReadString('\n')
						if err != nil {
							_ = c.Close()
							return
						}
						if !strings.HasPrefix(line, "CONNECT ") {
							_, _ = c.Write([]byte("ERR invalid\n"))
							_ = c.Close()
							return
						}
						_, _ = c.Write([]byte("OK 1073741824\n"))
						_ = srv.ServeConn(ctx, &bufferedConn{Conn: c, r: br})
					}(conn)
				}
			}()
		case "/actions":
			var act fcAction
			if err := json.Unmarshal(body, &act); err == nil && act.ActionType == "SendCtrlAltDel" {
				w.WriteHeader(http.StatusNoContent)
				go func() {
					time.Sleep(10 * time.Millisecond)
					cancel()
				}()
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})

	httpSrv := &http.Server{Handler: mux}
	go func() {
		<-ctx.Done()
		_ = httpSrv.Close()
		mu.Lock()
		if vsockLn != nil {
			_ = vsockLn.Close()
		}
		if agentSrv != nil {
			_ = agentSrv.Close()
		}
		mu.Unlock()
	}()

	_ = httpSrv.Serve(ln)
	os.Exit(0)
}

type bufferedConn struct {
	net.Conn
	r io.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) {
	return b.r.Read(p)
}

func writeFakeFirecrackerScript(t *testing.T, dir, tracePath, failPath string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	scriptPath := filepath.Join(dir, "fake-firecracker.sh")
	script := fmt.Sprintf("#!/bin/sh\nexport BOWL_FAKE_FIRECRACKER=1\nexport BOWL_FAKE_FC_TRACE=%q\nexport BOWL_FAKE_FC_FAIL_PATH=%q\nexec %q -test.run=^TestFakeFirecrackerProcess$ -- \"$@\"\n", tracePath, failPath, exe)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake script: %v", err)
	}
	return scriptPath
}

func TestFirecrackerDriverLifecycle(t *testing.T) {
	baseDir := t.TempDir()
	workDir := filepath.Join(baseDir, "sb-1")
	tracePath := filepath.Join(baseDir, "trace.json")
	binPath := writeFakeFirecrackerScript(t, baseDir, tracePath, "")

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        binPath,
		SocketWaitTimeout: 3 * time.Second,
		ShutdownTimeout:   2 * time.Second,
		APITimeout:        3 * time.Second,
	})
	if drv.Name() != "firecracker" {
		t.Fatalf("Name() = %q, want firecracker", drv.Name())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg := StartConfig{
		SandboxID:         "sb-1",
		WorkDir:           workDir,
		VCPUCount:         2,
		MemSizeMiB:        512,
		KernelImagePath:   "/boot/vmlinux",
		KernelBootArgs:    "console=ttyS0 root=/dev/vda rw",
		RootfsVhostSocket: filepath.Join(workDir, "rootfs.vhost.sock"),
		TapDeviceName:     "tap0",
		GuestMAC:          "AA:FC:00:00:00:01",
		VsockCID:          42,
		VsockUDSPath:      filepath.Join(workDir, "vsock.sock"),
		AgentPort:         agentproto.DefaultPort,
	}

	vm, err := drv.Start(ctx, cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if vm.ID() != "sb-1" {
		t.Fatalf("ID() = %q, want sb-1", vm.ID())
	}

	rawTrace, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace: %v", err)
	}
	var calls []recordedAPICall
	if err := json.Unmarshal(rawTrace, &calls); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}

	wantPaths := []string{
		"/machine-config",
		"/boot-source",
		"/drives/rootfs",
		"/network-interfaces/eth0",
		"/vsock",
		"/actions",
	}
	if len(calls) != len(wantPaths) {
		t.Fatalf("got %d api calls (%+v), want %d", len(calls), calls, len(wantPaths))
	}
	for i, wp := range wantPaths {
		if calls[i].Method != http.MethodPut || calls[i].Path != wp {
			t.Fatalf("call %d = %s %s, want PUT %s", i, calls[i].Method, calls[i].Path, wp)
		}
	}

	var drive fcDrive
	if err := json.Unmarshal(calls[2].Body, &drive); err != nil {
		t.Fatalf("unmarshal drive: %v", err)
	}
	if drive.DriveID != "rootfs" || drive.Socket != cfg.RootfsVhostSocket || !drive.IsRootDevice || drive.IsReadOnly {
		t.Fatalf("unexpected drive config: %+v", drive)
	}

	var nic fcNetworkInterface
	if err := json.Unmarshal(calls[3].Body, &nic); err != nil {
		t.Fatalf("unmarshal nic: %v", err)
	}
	if nic.IfaceID != "eth0" || nic.HostDevName != "tap0" || nic.GuestMAC != "AA:FC:00:00:00:01" {
		t.Fatalf("unexpected nic config: %+v", nic)
	}

	var vs fcVsock
	if err := json.Unmarshal(calls[4].Body, &vs); err != nil {
		t.Fatalf("unmarshal vsock: %v", err)
	}
	if vs.GuestCID != 42 || vs.UDSPath != cfg.VsockUDSPath {
		t.Fatalf("unexpected vsock config: %+v", vs)
	}

	var act fcAction
	if err := json.Unmarshal(calls[5].Body, &act); err != nil {
		t.Fatalf("unmarshal action: %v", err)
	}
	if act.ActionType != "InstanceStart" {
		t.Fatalf("unexpected action: %+v", act)
	}

	cli := agentproto.NewDialClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vm.DialGuest(ctx, agentproto.DefaultPort)
	})
	defer cli.Close()

	h, err := cli.WaitReady(ctx, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("WaitReady over vsock: %v", err)
	}
	if !h.Ready || h.Version != "fake-fc-agent/1" {
		t.Fatalf("unexpected health: %+v", h)
	}

	ex, err := cli.Exec(ctx, agentproto.ExecRequest{Command: "uname"})
	if err != nil {
		t.Fatalf("Exec over vsock: %v", err)
	}
	if string(ex.Stdout) != "fc:uname" {
		t.Fatalf("unexpected stdout: %q", ex.Stdout)
	}

	if fr, err := cli.Freeze(ctx, "/"); err != nil || !fr.Frozen {
		t.Fatalf("Freeze over vsock: resp=%+v err=%v", fr, err)
	}
	if th, err := cli.Thaw(ctx, "/"); err != nil || !th.Thawed {
		t.Fatalf("Thaw over vsock: resp=%+v err=%v", th, err)
	}

	if err := vm.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := vm.Wait(ctx); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	if _, err := vm.DialGuest(ctx, agentproto.DefaultPort); !errors.Is(err, ErrVMStopped) {
		t.Fatalf("DialGuest after Stop: got %v, want ErrVMStopped", err)
	}
}

func TestFirecrackerDriverAPIFailureCleanup(t *testing.T) {
	baseDir := t.TempDir()
	workDir := filepath.Join(baseDir, "sb-fail")
	tracePath := filepath.Join(baseDir, "trace.json")
	binPath := writeFakeFirecrackerScript(t, baseDir, tracePath, "/drives/rootfs")

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        binPath,
		SocketWaitTimeout: 3 * time.Second,
		APITimeout:        3 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := drv.Start(ctx, StartConfig{
		SandboxID:         "sb-fail",
		WorkDir:           workDir,
		KernelImagePath:   "/boot/vmlinux",
		RootfsVhostSocket: filepath.Join(workDir, "rootfs.vhost.sock"),
	})
	if !errors.Is(err, ErrAPIFailed) {
		t.Fatalf("got %v, want ErrAPIFailed", err)
	}

	if _, statErr := os.Stat(filepath.Join(workDir, "firecracker.sock")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected firecracker.sock removed, stat err = %v", statErr)
	}
}

func TestFirecrackerDriverValidation(t *testing.T) {
	drv := NewFirecrackerDriver(FirecrackerOptions{})
	if _, err := drv.Start(nil, StartConfig{}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("nil ctx: got %v, want ErrNilContext", err)
	}
	if _, err := drv.Start(context.Background(), StartConfig{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty cfg: got %v, want ErrInvalidConfig", err)
	}
}

func TestMockDriverLifecycle(t *testing.T) {
	var wroteOffset int64
	var wroteData []byte

	drv := NewMockDriver(MockHooks{
		OnExec: func(ctx context.Context, vm *MockVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{
				ExitCode: 0,
				Stdout:   []byte(vm.ID() + ":" + req.Command),
			}, nil
		},
		OnBlockWrite: func(ctx context.Context, vm *MockVM, offset int64, data []byte) error {
			wroteOffset = offset
			wroteData = append([]byte(nil), data...)
			return nil
		},
	})
	if drv.Name() != "mock" {
		t.Fatalf("Name() = %q, want mock", drv.Name())
	}

	ctx := context.Background()
	vm, err := drv.Start(ctx, StartConfig{
		SandboxID: "mock-1",
		WorkDir:   t.TempDir(),
		Env:       map[string]string{"A": "1"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	mvm, ok := drv.VM("mock-1")
	if !ok || mvm.ID() != "mock-1" {
		t.Fatalf("VM lookup failed")
	}
	if mvm.Config().AgentPort != agentproto.DefaultPort || mvm.Config().VCPUCount != 1 {
		t.Fatalf("unexpected normalized config: %+v", mvm.Config())
	}

	cli := agentproto.NewDialClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vm.DialGuest(ctx, agentproto.DefaultPort)
	})
	defer cli.Close()

	h, err := cli.Health(ctx)
	if err != nil || !h.Ready {
		t.Fatalf("Health: resp=%+v err=%v", h, err)
	}

	ex, err := cli.Exec(ctx, agentproto.ExecRequest{Command: "ls"})
	if err != nil || string(ex.Stdout) != "mock-1:ls" || mvm.ExecCount() != 1 {
		t.Fatalf("Exec: resp=%+v err=%v count=%d", ex, err, mvm.ExecCount())
	}

	if fr, err := cli.Freeze(ctx, "/"); err != nil || !fr.Frozen || mvm.FreezeCount() != 1 {
		t.Fatalf("Freeze: resp=%+v err=%v count=%d", fr, err, mvm.FreezeCount())
	}

	if err := mvm.SimulateBlockWrite(ctx, 4096, []byte("block-data")); err != nil {
		t.Fatalf("SimulateBlockWrite: %v", err)
	}
	if wroteOffset != 4096 || string(wroteData) != "block-data" {
		t.Fatalf("unexpected block write: off=%d data=%q", wroteOffset, wroteData)
	}

	if th, err := cli.Thaw(ctx, "/"); err != nil || !th.Thawed || mvm.ThawCount() != 1 {
		t.Fatalf("Thaw: resp=%+v err=%v count=%d", th, err, mvm.ThawCount())
	}

	if err := vm.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := vm.Wait(ctx); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if _, err := vm.DialGuest(ctx, agentproto.DefaultPort); !errors.Is(err, ErrVMStopped) {
		t.Fatalf("DialGuest after Stop: got %v, want ErrVMStopped", err)
	}
	if err := mvm.SimulateBlockWrite(ctx, 0, []byte("x")); !errors.Is(err, ErrVMStopped) {
		t.Fatalf("SimulateBlockWrite after Stop: got %v, want ErrVMStopped", err)
	}

	vm2, err := drv.Start(ctx, StartConfig{SandboxID: "mock-2"})
	if err != nil {
		t.Fatalf("Start vm2: %v", err)
	}
	mvm2, _ := drv.VM("mock-2")
	wantErr := errors.New("guest panicked")
	go func() {
		time.Sleep(10 * time.Millisecond)
		mvm2.SimulateExit(wantErr)
	}()
	if err := vm2.Wait(ctx); !errors.Is(err, wantErr) {
		t.Fatalf("Wait after SimulateExit: got %v, want %v", err, wantErr)
	}
}
