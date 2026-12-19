package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

func TestCIDPoolReuseAndConcurrency(t *testing.T) {
	pool := newCIDPool()
	c1, err := pool.acquire()
	if err != nil || c1 != 3 {
		t.Fatalf("first CID = (%d, %v), want (3, nil)", c1, err)
	}
	c2, err := pool.acquire()
	if err != nil || c2 != 4 {
		t.Fatalf("second CID = (%d, %v), want (4, nil)", c2, err)
	}
	pool.release(c1)
	pool.release(c1)

	c3, err := pool.acquire()
	if err != nil || c3 != 3 {
		t.Fatalf("reused CID = (%d, %v), want (3, nil)", c3, err)
	}
	pool.release(c2)
	pool.release(c3)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		inFlight = make(map[uint32]bool)
	)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				cid, err := pool.acquire()
				if err != nil {
					t.Errorf("acquire: %v", err)
					return
				}
				if cid < 3 {
					t.Errorf("invalid CID %d < 3", cid)
					return
				}
				mu.Lock()
				if inFlight[cid] {
					t.Errorf("duplicate CID %d in flight", cid)
				}
				inFlight[cid] = true
				mu.Unlock()

				time.Sleep(time.Microsecond)

				mu.Lock()
				delete(inFlight, cid)
				mu.Unlock()
				pool.release(cid)
			}
		}()
	}
	wg.Wait()
}

func TestShortUDSPathRejectsLongPathNoTmpFallback(t *testing.T) {
	shortDir := "/tmp/bowl-short"
	got, err := shortUDSPath(shortDir, "sb-1", "blk")
	if err != nil {
		t.Fatalf("shortUDSPath short: %v", err)
	}
	if got != filepath.Join(shortDir, "blk.sock") {
		t.Fatalf("got %q, want %q", got, filepath.Join(shortDir, "blk.sock"))
	}

	longDir := "/" + strings.Repeat("a", 95)
	if p, err := shortUDSPath(longDir, "sb-1", "blk"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("long path returned (%q, %v), want ErrInvalidInput (no /tmp fallback)", p, err)
	}
}

func TestValidateExposedPorts(t *testing.T) {
	for _, bad := range [][]uint16{
		{0},
		{5200},
		{8080, 5200},
	} {
		if _, _, err := validateExposedPorts(bad, agentproto.DefaultPort); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("validateExposedPorts(%v) err = %v, want ErrInvalidInput", bad, err)
		}
	}
	if _, _, err := validateExposedPorts([]uint16{6000}, 6000); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("validateExposedPorts(custom agentPort) err = %v, want ErrInvalidInput", err)
	}

	ports, set, err := validateExposedPorts([]uint16{8080, 3000, 8080}, agentproto.DefaultPort)
	if err != nil {
		t.Fatalf("validateExposedPorts valid: %v", err)
	}
	if len(ports) != 2 || ports[0] != 3000 || ports[1] != 8080 {
		t.Fatalf("unexpected normalized ports: %v", ports)
	}
	if _, ok := set[3000]; !ok {
		t.Fatalf("missing 3000 in set")
	}
	if _, ok := set[8080]; !ok {
		t.Fatalf("missing 8080 in set")
	}
}

func TestMergeExecEnvProtectsProxyAndCA(t *testing.T) {
	att := &egress.Attachment{
		CACertPEM: []byte("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"),
		Env: map[string]string{
			"HTTP_PROXY":  "http://10.200.0.1:31280",
			"HTTPS_PROXY": "http://10.200.0.1:31280",
			"http_proxy":  "http://10.200.0.1:31280",
			"https_proxy": "http://10.200.0.1:31280",
			"NO_PROXY":    "localhost,127.0.0.1",
			"no_proxy":    "localhost,127.0.0.1",
		},
	}
	reqEnv := []string{
		"APP_MODE=prod",
		"HTTP_PROXY=http://attacker.invalid:1",
		"HTTPS_PROXY=http://attacker.invalid:2",
		"http_proxy=http://attacker.invalid:3",
		"https_proxy=http://attacker.invalid:4",
		"NO_PROXY=*",
		"no_proxy=*",
		"SSL_CERT_FILE=/tmp/fake.pem",
		"NODE_EXTRA_CA_CERTS=/tmp/fake.pem",
		"REQUESTS_CA_BUNDLE=/tmp/fake.pem",
	}

	merged := mergeExecEnv(reqEnv, att, "/run/bowl-egress-ca.pem")
	seen := make(map[string]int)
	vals := make(map[string]string)
	for _, kv := range merged {
		k, v, _ := strings.Cut(kv, "=")
		seen[k]++
		vals[k] = v
		if strings.Contains(v, "attacker") || strings.Contains(v, "fake.pem") {
			t.Fatalf("user override leaked: %q", kv)
		}
	}
	for k, cnt := range seen {
		if cnt != 1 {
			t.Fatalf("duplicate env key %q (%d times)", k, cnt)
		}
	}
	if vals["APP_MODE"] != "prod" {
		t.Fatalf("expected APP_MODE=prod, got %q", vals["APP_MODE"])
	}
	if vals["HTTP_PROXY"] != "http://10.200.0.1:31280" || vals["HTTPS_PROXY"] != "http://10.200.0.1:31280" {
		t.Fatalf("expected egress proxy env enforced, got %+v", vals)
	}
	for _, k := range []string{"SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS", "REQUESTS_CA_BUNDLE"} {
		if vals[k] != "/run/bowl-egress-ca.pem" {
			t.Fatalf("%s = %q, want /run/bowl-egress-ca.pem", k, vals[k])
		}
	}
}

func TestDialIngressEndToEndAndRateLimit(t *testing.T) {
	ctx := context.Background()
	var (
		gotPort      uint32
		denyNext     bool
		serverSideMu sync.Mutex
	)

	drv := vmm.NewMockDriver(vmm.MockHooks{
		OnDialIngress: func(ctx context.Context, vm *vmm.MockVM, port uint32) (net.Conn, error) {
			serverSideMu.Lock()
			gotPort = port
			deny := denyNext
			serverSideMu.Unlock()

			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				line, err := readLineExactBounded(serverConn, 64)
				if err != nil {
					return
				}
				if deny || line != "OPEN 8080\n" {
					_, _ = io.WriteString(serverConn, "ERR denied\n")
					return
				}
				_, _ = io.WriteString(serverConn, "OK\n")
				buf := make([]byte, 80*1024)
				if _, err := io.ReadFull(serverConn, buf); err != nil {
					return
				}
				_, _ = serverConn.Write(buf)
			}()
			return clientConn, nil
		},
	})

	vm, err := drv.Start(ctx, vmm.StartConfig{SandboxID: "sb-ing-1"})
	if err != nil {
		t.Fatalf("mock Start: %v", err)
	}
	defer vm.Stop(ctx)

	ports, portSet, err := validateExposedPorts([]uint16{8080}, agentproto.DefaultPort)
	if err != nil {
		t.Fatalf("validateExposedPorts: %v", err)
	}

	mgr := &Manager{
		cids:      newCIDPool(),
		sandboxes: make(map[SandboxID]*instance),
	}
	inst := &instance{
		id:             "sb-ing-1",
		agentPort:      agentproto.DefaultPort,
		exposedPorts:   ports,
		exposedPortSet: portSet,
		ingressLimiter: newBWTokenBucket(100 * 1024),
		vm:             vm,
	}
	mgr.sandboxes["sb-ing-1"] = inst

	for _, p := range []uint16{0, 5200, 9999} {
		if _, err := mgr.DialIngress(ctx, "sb-ing-1", p); !errors.Is(err, ErrPortNotExposed) {
			t.Fatalf("DialIngress(%d) err = %v, want ErrPortNotExposed", p, err)
		}
	}

	conn, err := mgr.DialIngress(ctx, "sb-ing-1", 8080)
	if err != nil {
		t.Fatalf("DialIngress(8080): %v", err)
	}
	if gotPort != agentproto.IngressPort {
		t.Fatalf("dialed guest port = %d, want %d", gotPort, agentproto.IngressPort)
	}
	if _, ok := conn.(*rateLimitedConn); !ok {
		t.Fatalf("expected *rateLimitedConn wrapper, got %T", conn)
	}

	payload := make([]byte, 80*1024)
	for i := range payload {
		payload[i] = byte(i & 0xff)
	}
	start := time.Now()
	var writeErr error
	doneW := make(chan struct{})
	go func() {
		defer close(doneW)
		_, writeErr = conn.Write(payload)
	}()
	echoed := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, echoed); err != nil {
		t.Fatalf("ReadFull: %v", err)
	}
	<-doneW
	if writeErr != nil {
		t.Fatalf("Write: %v", writeErr)
	}
	elapsed := time.Since(start)
	if elapsed < 200*time.Millisecond {
		t.Fatalf("expected host-side rate limiter delay >= 200ms, got %v", elapsed)
	}
	_ = conn.Close()

	serverSideMu.Lock()
	denyNext = true
	serverSideMu.Unlock()
	if _, err := mgr.DialIngress(ctx, "sb-ing-1", 8080); !errors.Is(err, ErrIngressHandshake) {
		t.Fatalf("denied handshake err = %v, want ErrIngressHandshake", err)
	}

	inst.commitMu.Lock()
	inst.destroyed = true
	inst.commitMu.Unlock()
	if _, err := mgr.DialIngress(ctx, "sb-ing-1", 8080); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("destroyed sandbox err = %v, want ErrNotRunning", err)
	}
}

type stubVolumeStore struct {
	volume.Store
}

func (stubVolumeStore) GetVolume(_ context.Context, id volume.VolumeID) (volume.Volume, error) {
	return volume.Volume{ID: id, Kind: volume.VolumeKindRootfs, DefaultBranch: "main"}, nil
}

func (stubVolumeStore) OpenBlockMount(_ context.Context, _ volume.AcquireMountOptions) (*volume.BlockMount, error) {
	return nil, nil
}

type fakeSockBlockServer struct {
	sockPath string
}

func (s *fakeSockBlockServer) SocketPath() string { return s.sockPath }
func (s *fakeSockBlockServer) Close() error {
	_ = os.Remove(s.sockPath)
	return nil
}

type fakeSockBlockDriver struct{}

func (fakeSockBlockDriver) Serve(_ context.Context, socketPath string, _ vhostblk.BlockBackend) (vhostblk.Server, error) {
	if err := os.WriteFile(socketPath, nil, 0o600); err != nil {
		return nil, err
	}
	return &fakeSockBlockServer{sockPath: socketPath}, nil
}

type failingJailerVMM struct {
	chrootBase   string
	observedMode os.FileMode
	startErr     error
}

func (d *failingJailerVMM) Name() string { return "fake-jailer" }

func (d *failingJailerVMM) SandboxRuntimePaths(sandboxID string) vmm.RuntimePaths {
	chrootRoot := filepath.Join(d.chrootBase, "firecracker", sandboxID, "root")
	return vmm.RuntimePaths{
		UseJailer:       true,
		UID:             1001,
		GID:             1002,
		ChrootDir:       chrootRoot,
		HostRootfsSock:  filepath.Join(chrootRoot, "blk.sock"),
		GuestRootfsSock: "/blk.sock",
		HostVsockPath:   filepath.Join(chrootRoot, "vsock.sock"),
		GuestVsockPath:  "/vsock.sock",
		HostAPISockPath: filepath.Join(chrootRoot, "run", "firecracker.socket"),
	}
}

func (d *failingJailerVMM) Start(_ context.Context, cfg vmm.StartConfig) (vmm.VM, error) {
	if fi, err := os.Stat(cfg.RootfsVhostSocket); err == nil {
		d.observedMode = fi.Mode().Perm()
	}
	return nil, d.startErr
}

func TestCreateJailerRollbackCleansChrootAndChmodsRootfsSock(t *testing.T) {
	workDir, err := os.MkdirTemp("/tmp", "bowl-mgr-*")
	if err != nil {
		t.Fatalf("MkdirTemp workDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	chrootBase, err := os.MkdirTemp("/tmp", "bowl-j-*")
	if err != nil {
		t.Fatalf("MkdirTemp chrootBase: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(chrootBase) })

	wantErr := errors.New("simulated start failure")
	vmmDrv := &failingJailerVMM{
		chrootBase: chrootBase,
		startErr:   wantErr,
	}

	mgr, err := NewManager(Options{
		Volumes:     stubVolumeStore{},
		VMM:         vmmDrv,
		BlockServer: fakeSockBlockDriver{},
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	_, err = mgr.Create(context.Background(), CreateOptions{
		ID: "sbj1",
		Existing: &ExistingVolumeSpec{
			VolumeID: "vol-1",
			Branch:   "main",
		},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Create err = %v, want %v", err, wantErr)
	}
	if vmmDrv.observedMode != 0o660 {
		t.Fatalf("blk.sock mode observed in VMM.Start = %o, want 0660", vmmDrv.observedMode)
	}
	chrootInstDir := filepath.Dir(vmmDrv.SandboxRuntimePaths("sbj1").ChrootDir)
	if _, statErr := os.Stat(chrootInstDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected jailer chroot instance dir %q cleaned up on Create rollback, stat err=%v", chrootInstDir, statErr)
	}
}

func TestSandboxesDirTightenedPermissions(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewManager(Options{
		Volumes:     stubVolumeStore{},
		VMM:         vmm.NewMockDriver(),
		BlockServer: vhostblk.NewMockDriver(),
		WorkDir:     dir,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	sbDir := filepath.Join(dir, "sandboxes")
	fi, err := os.Stat(sbDir)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if fi.Mode().Perm() != 0o700 {
		t.Fatalf("sandboxes dir perm = %o, want 0700", fi.Mode().Perm())
	}
	_ = fmt.Sprintf("verified %s", sbDir)
}
