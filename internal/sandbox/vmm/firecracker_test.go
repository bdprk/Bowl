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
	if os.Getenv("BOWL_FAKE_FIRECRACKER") != "1" && os.Getenv("BOWL_FAKE_JAILER") != "1" {
		return
	}

	var (
		apiSock   string
		chrootDir string
	)
	args := os.Args[1:]
	if os.Getenv("BOWL_FAKE_JAILER") == "1" {
		var jailerArgs []string
		for i, a := range args {
			if a == "--" {
				jailerArgs = args[i+1:]
				break
			}
		}
		if argsPath := os.Getenv("BOWL_FAKE_JAILER_ARGS"); argsPath != "" {
			raw, _ := json.Marshal(jailerArgs)
			_ = os.WriteFile(argsPath, raw, 0o644)
		}
		var id, execFile, chrootBase string
		for i := 0; i < len(jailerArgs); i++ {
			switch jailerArgs[i] {
			case "--id":
				if i+1 < len(jailerArgs) {
					id = jailerArgs[i+1]
				}
			case "--exec-file":
				if i+1 < len(jailerArgs) {
					execFile = jailerArgs[i+1]
				}
			case "--chroot-base-dir":
				if i+1 < len(jailerArgs) {
					chrootBase = jailerArgs[i+1]
				}
			}
		}
		if id == "" || execFile == "" || chrootBase == "" {
			os.Exit(2)
		}
		chrootDir = filepath.Join(chrootBase, filepath.Base(execFile), id, "root")
		apiSock = filepath.Join(chrootDir, "run", "firecracker.socket")
	} else {
		for i := 0; i < len(args); i++ {
			if args[i] == "--api-sock" && i+1 < len(args) {
				apiSock = args[i+1]
			}
		}
		if apiSock == "" {
			os.Exit(2)
		}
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
			listenPath := cfg.UDSPath
			if chrootDir != "" && strings.HasPrefix(listenPath, "/") {
				listenPath = filepath.Join(chrootDir, strings.TrimPrefix(listenPath, "/"))
			}
			_ = os.Remove(listenPath)
			vln, err := net.Listen("unix", listenPath)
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

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-fc-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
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

func writeFakeJailerScript(t *testing.T, dir, tracePath, argsPath string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	scriptPath := filepath.Join(dir, "jailer")
	script := fmt.Sprintf("#!/bin/sh\nexport BOWL_FAKE_JAILER=1\nexport BOWL_FAKE_FC_TRACE=%q\nexport BOWL_FAKE_JAILER_ARGS=%q\nexec %q -test.run=^TestFakeFirecrackerProcess$ -- \"$@\"\n", tracePath, argsPath, exe)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake jailer script: %v", err)
	}
	return scriptPath
}

func TestFirecrackerDriverLifecycle(t *testing.T) {
	baseDir := shortTempDir(t)
	workDir := filepath.Join(baseDir, "sb-1")
	tracePath := filepath.Join(baseDir, "trace.json")
	binPath := writeFakeFirecrackerScript(t, baseDir, tracePath, "")

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        binPath,
		SocketWaitTimeout: 10 * time.Second,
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
	if drive.DriveID != "rootfs" || drive.Socket != cfg.RootfsVhostSocket || !drive.IsRootDevice {
		t.Fatalf("unexpected drive config: %+v", drive)
	}
	if strings.Contains(string(calls[2].Body), "is_read_only") {
		t.Fatalf("vhost-user-blk drive payload must omit is_read_only: %s", string(calls[2].Body))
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

	rawTraceAfterStop, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace after stop: %v", err)
	}
	var callsAfterStop []recordedAPICall
	if err := json.Unmarshal(rawTraceAfterStop, &callsAfterStop); err != nil {
		t.Fatalf("unmarshal trace after stop: %v", err)
	}
	if len(callsAfterStop) != len(wantPaths) {
		t.Fatalf("Stop made unexpected extra API calls: got %d (%+v), want %d", len(callsAfterStop), callsAfterStop, len(wantPaths))
	}
	for _, c := range callsAfterStop {
		if c.Path == "/actions" {
			var a fcAction
			if err := json.Unmarshal(c.Body, &a); err == nil && a.ActionType == "SendCtrlAltDel" {
				t.Fatalf("unexpected SendCtrlAltDel API call during Stop: %+v", c)
			}
		}
	}

	if _, err := vm.DialGuest(ctx, agentproto.DefaultPort); !errors.Is(err, ErrVMStopped) {
		t.Fatalf("DialGuest after Stop: got %v, want ErrVMStopped", err)
	}
}

func TestFirecrackerDriverAPIFailureCleanup(t *testing.T) {
	baseDir := shortTempDir(t)
	workDir := filepath.Join(baseDir, "sb-fail")
	tracePath := filepath.Join(baseDir, "trace.json")
	binPath := writeFakeFirecrackerScript(t, baseDir, tracePath, "/drives/rootfs")

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        binPath,
		SocketWaitTimeout: 10 * time.Second,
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

	baseCfg := StartConfig{
		SandboxID:         "sb-req",
		WorkDir:           shortTempDir(t),
		KernelImagePath:   "/boot/vmlinux",
		RootfsVhostSocket: "/blk.sock",
	}
	for _, opts := range []FirecrackerOptions{
		{RequireJailer: true},
		{RequireJailer: true, JailerPath: "/usr/bin/jailer", UID: 0, GID: 1000},
		{RequireJailer: true, JailerPath: "/usr/bin/jailer", UID: 1000, GID: 0},
		{JailerPath: "/usr/bin/jailer", UID: 0, GID: 1000},
	} {
		d := NewFirecrackerDriver(opts)
		if _, err := d.Start(context.Background(), baseCfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("RequireJailer/jailer validation (%+v): got %v, want ErrInvalidConfig", opts, err)
		}
	}
}

func TestFirecrackerJailerArgsAndBootIPWiring(t *testing.T) {
	baseDir := shortTempDir(t)
	chrootBase := filepath.Join(baseDir, "j")
	workDir := filepath.Join(baseDir, "w")
	tracePath := filepath.Join(baseDir, "trace.json")
	argsPath := filepath.Join(baseDir, "jargs.json")
	kernelPath := filepath.Join(baseDir, "vmlinux")
	if err := os.WriteFile(kernelPath, []byte("fake-kernel-image"), 0o644); err != nil {
		t.Fatalf("write fake kernel: %v", err)
	}

	fakeFCBin := filepath.Join(baseDir, "firecracker")
	jailerScript := writeFakeJailerScript(t, baseDir, tracePath, argsPath)

	rxLimit := &RateLimiterConfig{
		Bandwidth: &TokenBucket{Size: 10 << 20, RefillTimeMs: 1000},
		Ops:       &TokenBucket{Size: 1000, RefillTimeMs: 1000},
	}
	txLimit := &RateLimiterConfig{
		Bandwidth: &TokenBucket{Size: 5 << 20, RefillTimeMs: 1000},
	}

	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:        fakeFCBin,
		JailerPath:        jailerScript,
		ChrootBaseDir:     chrootBase,
		UID:               1001,
		GID:               1002,
		CgroupVersion:     "2",
		CgroupCPUQuota:    "100000 100000",
		CgroupMemoryMax:   "536870912",
		CgroupPidsMax:     64,
		RequireJailer:     true,
		DefaultNetRxRate:  rxLimit,
		DefaultNetTxRate:  txLimit,
		SocketWaitTimeout: 10 * time.Second,
		ShutdownTimeout:   2 * time.Second,
		APITimeout:        3 * time.Second,
	})

	paths := drv.SandboxRuntimePaths("sbj")
	if !paths.UseJailer {
		t.Fatalf("expected UseJailer=true")
	}
	wantChroot := filepath.Join(chrootBase, "firecracker", "sbj", "root")
	if paths.ChrootDir != wantChroot || paths.HostRootfsSock != filepath.Join(wantChroot, "blk.sock") || paths.GuestRootfsSock != "/blk.sock" {
		t.Fatalf("unexpected runtime paths: %+v", paths)
	}

	norm := normalizeConfig(StartConfig{
		TapDeviceName: "btap0",
		GuestIP:       "10.200.0.2",
		HostIP:        "10.200.0.1",
	}, "", "")
	wantIPArg := "ip=10.200.0.2::10.200.0.1:255.255.255.252::eth0:off"
	if !strings.Contains(norm.KernelBootArgs, wantIPArg) {
		t.Fatalf("expected boot args to contain %q, got %q", wantIPArg, norm.KernelBootArgs)
	}
	normExisting := normalizeConfig(StartConfig{
		TapDeviceName:  "btap0",
		GuestIP:        "10.200.0.2",
		HostIP:         "10.200.0.1",
		KernelBootArgs: "console=ttyS0 ip=dhcp",
	}, "", "")
	if strings.Count(normExisting.KernelBootArgs, "ip=") != 1 {
		t.Fatalf("expected existing ip= not to be duplicated, got %q", normExisting.KernelBootArgs)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	vm, err := drv.Start(ctx, StartConfig{
		SandboxID:         "sbj",
		WorkDir:           workDir,
		VCPUCount:         1,
		MemSizeMiB:        256,
		KernelImagePath:   kernelPath,
		RootfsVhostSocket: paths.HostRootfsSock,
		TapDeviceName:     "btap0",
		GuestMAC:          "02:42:0a:00:00:01",
		GuestIP:           "10.200.0.2",
		HostIP:            "10.200.0.1",
		VsockCID:          3,
		AgentPort:         agentproto.DefaultPort,
	})
	if err != nil {
		t.Fatalf("Start jailed VM: %v", err)
	}

	if fi, err := os.Stat(workDir); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("workDir perm = %o (err=%v), want 0700", fi.Mode().Perm(), err)
	}
	if fi, err := os.Stat(filepath.Join(workDir, "firecracker.log")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("firecracker.log perm = %o (err=%v), want 0600", fi.Mode().Perm(), err)
	}

	if _, err := os.Stat(filepath.Join(paths.ChrootDir, "vmlinux")); err != nil {
		t.Fatalf("expected staged vmlinux in chroot: %v", err)
	}

	rawArgs, err := os.ReadFile(argsPath)
	if err != nil {
		t.Fatalf("read jailer args: %v", err)
	}
	var jArgs []string
	if err := json.Unmarshal(rawArgs, &jArgs); err != nil {
		t.Fatalf("unmarshal jailer args: %v", err)
	}
	joined := strings.Join(jArgs, " ")
	if strings.Contains(joined, "--daemonize") {
		t.Fatalf("jailer must NOT be invoked with --daemonize: %v", jArgs)
	}
	for _, want := range []string{
		"--id sbj",
		"--exec-file " + fakeFCBin,
		"--uid 1001",
		"--gid 1002",
		"--chroot-base-dir " + chrootBase,
		"--cgroup-version 2",
		"--cgroup cpu.max=100000 100000",
		"--cgroup memory.max=536870912",
		"--cgroup pids.max=64",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("jailer args missing %q: got %q", want, joined)
		}
	}

	rawTrace, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace: %v", err)
	}
	var calls []recordedAPICall
	if err := json.Unmarshal(rawTrace, &calls); err != nil {
		t.Fatalf("unmarshal trace: %v", err)
	}
	byPath := make(map[string]json.RawMessage)
	for _, c := range calls {
		byPath[c.Path] = c.Body
	}

	var boot fcBootSource
	if err := json.Unmarshal(byPath["/boot-source"], &boot); err != nil {
		t.Fatalf("unmarshal boot-source: %v", err)
	}
	if boot.KernelImagePath != "/vmlinux" {
		t.Fatalf("jailed kernel_image_path = %q, want /vmlinux", boot.KernelImagePath)
	}
	if !strings.Contains(boot.BootArgs, wantIPArg) {
		t.Fatalf("jailed boot_args = %q, want %q", boot.BootArgs, wantIPArg)
	}

	var drvCfg fcDrive
	if err := json.Unmarshal(byPath["/drives/rootfs"], &drvCfg); err != nil {
		t.Fatalf("unmarshal drive: %v", err)
	}
	if drvCfg.Socket != "/blk.sock" {
		t.Fatalf("jailed rootfs socket = %q, want /blk.sock", drvCfg.Socket)
	}

	var nic fcNetworkInterface
	if err := json.Unmarshal(byPath["/network-interfaces/eth0"], &nic); err != nil {
		t.Fatalf("unmarshal nic: %v", err)
	}
	if nic.RxRateLimiter == nil || nic.RxRateLimiter.Bandwidth == nil || nic.RxRateLimiter.Bandwidth.Size != 10<<20 {
		t.Fatalf("unexpected rx_rate_limiter: %+v", nic.RxRateLimiter)
	}
	if nic.TxRateLimiter == nil || nic.TxRateLimiter.Bandwidth == nil || nic.TxRateLimiter.Bandwidth.Size != 5<<20 {
		t.Fatalf("unexpected tx_rate_limiter: %+v", nic.TxRateLimiter)
	}

	var vs fcVsock
	if err := json.Unmarshal(byPath["/vsock"], &vs); err != nil {
		t.Fatalf("unmarshal vsock: %v", err)
	}
	if vs.UDSPath != "/vsock.sock" {
		t.Fatalf("jailed vsock uds_path = %q, want /vsock.sock", vs.UDSPath)
	}

	cli := agentproto.NewDialClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vm.DialGuest(ctx, agentproto.DefaultPort)
	})
	defer cli.Close()
	if h, err := cli.WaitReady(ctx, 10*time.Millisecond); err != nil || !h.Ready {
		t.Fatalf("WaitReady jailed VM: resp=%+v err=%v", h, err)
	}

	if err := vm.Stop(ctx); err != nil {
		t.Fatalf("Stop jailed VM: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(paths.ChrootDir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected chroot dir cleaned up on Stop, stat err=%v", err)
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

func TestJailerPermissionsAndKernelStaging(t *testing.T) {
	baseDir := shortTempDir(t)
	drv := NewFirecrackerDriver(FirecrackerOptions{
		BinaryPath:    "/usr/bin/firecracker",
		JailerPath:    "/usr/bin/jailer",
		ChrootBaseDir: baseDir,
		UID:           1001,
		GID:           1002,
	})
	paths := drv.SandboxRuntimePaths("sb-perm")
	if !paths.UseJailer || paths.UID != 1001 || paths.GID != 1002 {
		t.Fatalf("unexpected RuntimePaths: %+v", paths)
	}

	privateKernel := filepath.Join(baseDir, "vmlinux-0600")
	if err := os.WriteFile(privateKernel, []byte("kernel-priv"), 0o600); err != nil {
		t.Fatalf("write private kernel: %v", err)
	}
	stagedPrivate := filepath.Join(baseDir, "staged-priv")
	if err := stageReadOnlyFile(privateKernel, stagedPrivate); err != nil {
		t.Fatalf("stageReadOnlyFile(0600): %v", err)
	}
	fiPriv, err := os.Stat(stagedPrivate)
	if err != nil {
		t.Fatalf("stat staged private kernel: %v", err)
	}
	if fiPriv.Mode().Perm()&0o004 == 0 {
		t.Fatalf("staged private kernel perm = %o, want world-readable", fiPriv.Mode().Perm())
	}
	fiSrcPriv, err := os.Stat(privateKernel)
	if err != nil {
		t.Fatalf("stat source private kernel: %v", err)
	}
	if os.SameFile(fiSrcPriv, fiPriv) {
		t.Fatalf("expected non-world-readable kernel to be copied, not hardlinked")
	}
	if fiSrcPriv.Mode().Perm() != 0o600 {
		t.Fatalf("source private kernel perm mutated to %o, want 0600", fiSrcPriv.Mode().Perm())
	}

	worldKernel := filepath.Join(baseDir, "vmlinux-0644")
	if err := os.WriteFile(worldKernel, []byte("kernel-pub"), 0o644); err != nil {
		t.Fatalf("write world kernel: %v", err)
	}
	stagedWorld := filepath.Join(baseDir, "staged-pub")
	if err := stageReadOnlyFile(worldKernel, stagedWorld); err != nil {
		t.Fatalf("stageReadOnlyFile(0644): %v", err)
	}
	fiWorld, err := os.Stat(stagedWorld)
	if err != nil {
		t.Fatalf("stat staged world kernel: %v", err)
	}
	fiSrcWorld, err := os.Stat(worldKernel)
	if err != nil {
		t.Fatalf("stat source world kernel: %v", err)
	}
	if !os.SameFile(fiSrcWorld, fiWorld) {
		t.Fatalf("expected world-readable kernel on same fs to be hardlinked")
	}

	chrootDir := paths.ChrootDir
	runDir := filepath.Join(chrootDir, "run")
	if err := os.MkdirAll(runDir, 0o750); err != nil {
		t.Fatalf("mkdir runDir: %v", err)
	}
	sockFile := paths.HostRootfsSock
	if err := os.WriteFile(sockFile, nil, 0o600); err != nil {
		t.Fatalf("create dummy blk.sock: %v", err)
	}

	type chownCall struct {
		path string
		uid  int
		gid  int
	}
	var calls []chownCall
	recordChown := func(path string, uid, gid int) error {
		calls = append(calls, chownCall{path: path, uid: uid, gid: gid})
		return nil
	}

	if err := prepareJailerPermissions(chrootDir, runDir, sockFile, 1001, 1002, false, recordChown); err != nil {
		t.Fatalf("prepareJailerPermissions(non-root): %v", err)
	}
	if len(calls) != 0 {
		t.Fatalf("expected no chown calls when non-root, got %+v", calls)
	}
	fiSock, err := os.Stat(sockFile)
	if err != nil {
		t.Fatalf("stat blk.sock: %v", err)
	}
	if fiSock.Mode().Perm() != 0o660 {
		t.Fatalf("blk.sock perm = %o, want 0660", fiSock.Mode().Perm())
	}

	if err := prepareJailerPermissions(chrootDir, runDir, sockFile, 1001, 1002, true, recordChown); err != nil {
		t.Fatalf("prepareJailerPermissions(root): %v", err)
	}
	wantCalls := []chownCall{
		{path: chrootDir, uid: -1, gid: 1002},
		{path: runDir, uid: 1001, gid: 1002},
		{path: sockFile, uid: -1, gid: 1002},
	}
	if len(calls) != len(wantCalls) {
		t.Fatalf("chown calls = %+v, want %+v", calls, wantCalls)
	}
	for i := range wantCalls {
		if calls[i] != wantCalls[i] {
			t.Fatalf("chown call[%d] = %+v, want %+v", i, calls[i], wantCalls[i])
		}
	}
}

func TestNormalizeConfigBootArgsFastPanic(t *testing.T) {
	rw := normalizeConfig(StartConfig{SandboxID: "sb-rw"}, "/boot/vmlinux", "")
	if !strings.Contains(rw.KernelBootArgs, "panic=-1") {
		t.Fatalf("default rw boot args = %q, want panic=-1", rw.KernelBootArgs)
	}
	ro := normalizeConfig(StartConfig{SandboxID: "sb-ro", RootfsReadOnly: true}, "/boot/vmlinux", "")
	if !strings.Contains(ro.KernelBootArgs, "panic=-1") {
		t.Fatalf("default ro boot args = %q, want panic=-1", ro.KernelBootArgs)
	}
}
