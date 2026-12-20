package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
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
	getCalls    atomic.Int64
	createCalls atomic.Int64
	branches    sync.Map
}

func (s *stubVolumeStore) GetVolume(_ context.Context, id volume.VolumeID) (volume.Volume, error) {
	s.getCalls.Add(1)
	return volume.Volume{ID: id, Kind: volume.VolumeKindRootfs, DefaultBranch: "main"}, nil
}

func (s *stubVolumeStore) CreateVolume(_ context.Context, _ volume.CreateVolumeOptions) (volume.Volume, volume.Commit, error) {
	s.createCalls.Add(1)
	return volume.Volume{ID: "vol-created", Kind: volume.VolumeKindRootfs, DefaultBranch: "main"}, volume.Commit{ID: "c1", Status: volume.CommitStatusSuccess}, nil
}

func (s *stubVolumeStore) WaitCommitReady(_ context.Context, _ volume.VolumeID, commitID volume.CommitID) (volume.Commit, error) {
	return volume.Commit{ID: commitID, Status: volume.CommitStatusSuccess}, nil
}

func (s *stubVolumeStore) DeleteVolume(_ context.Context, _ volume.VolumeID) error {
	return nil
}

func (s *stubVolumeStore) OpenBlockMount(_ context.Context, _ volume.AcquireMountOptions) (*volume.BlockMount, error) {
	return nil, nil
}

func (s *stubVolumeStore) ResolveRef(_ context.Context, _ volume.VolumeID, _ string) (volume.Commit, error) {
	return volume.Commit{ID: "c1", Status: volume.CommitStatusSuccess}, nil
}

func (s *stubVolumeStore) CreateBranch(_ context.Context, _ volume.VolumeID, name string, _ string) (volume.Branch, error) {
	s.branches.Store(name, true)
	return volume.Branch{Name: name}, nil
}

func (s *stubVolumeStore) DeleteBranch(_ context.Context, _ volume.VolumeID, name string) error {
	s.branches.Delete(name)
	return nil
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
		Volumes:     &stubVolumeStore{},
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
		Volumes:     &stubVolumeStore{},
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

type hookRouteStore struct {
	ingress.RouteStore
	onRegister func(route ingress.Route)
}

func (s *hookRouteStore) Register(route ingress.Route) error {
	if err := s.RouteStore.Register(route); err != nil {
		return err
	}
	if s.onRegister != nil {
		s.onRegister(route)
	}
	return nil
}

func TestCreateIngressRollbackAfterRegisterOnClose(t *testing.T) {
	workDir, err := os.MkdirTemp("/tmp", "bowl-ing-rb-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	memStore := ingress.NewMemoryRouteStore()
	hookStore := &hookRouteStore{RouteStore: memStore}
	mgr, err := NewManager(Options{
		Volumes:     &stubVolumeStore{},
		Ingress:     hookStore,
		VMM:         vmm.NewMockDriver(),
		BlockServer: fakeSockBlockDriver{},
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	hookStore.onRegister = func(_ ingress.Route) {
		_ = mgr.Close()
	}

	secret := []byte(strings.Repeat("k", ingress.MinAuthSecretBytes))
	_, err = mgr.Create(context.Background(), CreateOptions{
		ID: "sb-close-rb",
		Existing: &ExistingVolumeSpec{
			VolumeID: "vol-1",
			Branch:   "main",
		},
		ExposedPorts: []uint16{8080},
		Ingress: &IngressOptions{
			AuthSecret: secret,
		},
	})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Create err = %v, want ErrClosed", err)
	}
	if _, ok := memStore.Lookup("sb-close-rb"); ok {
		t.Fatalf("expected ingress route unregistered during Create rollback")
	}
}

func TestManagerIngressProxyLifecycleValidationRollbackAndFork(t *testing.T) {
	ctx := context.Background()

	guestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Has-Token", strconv.FormatBool(r.Header.Get(ingress.HeaderIngressToken) != ""))
		_, _ = io.WriteString(w, "guest:"+r.URL.Path)
	}))
	defer guestSrv.Close()

	var failNextBootstrap atomic.Bool
	mockVMM := vmm.NewMockDriver(vmm.MockHooks{
		OnBootstrap: func(ctx context.Context, vm *vmm.MockVM, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
			if failNextBootstrap.Swap(false) {
				return agentproto.BootstrapResponse{}, errors.New("simulated bootstrap failure")
			}
			return agentproto.BootstrapResponse{ExposedPorts: req.ExposedPorts}, nil
		},
		OnDialIngress: func(ctx context.Context, vm *vmm.MockVM, port uint32) (net.Conn, error) {
			if port != agentproto.IngressPort {
				return nil, fmt.Errorf("unexpected ingress port %d", port)
			}
			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				line, err := readLineExactBounded(serverConn, 64)
				if err != nil {
					return
				}
				if line != "OPEN 8080\n" {
					_, _ = io.WriteString(serverConn, "ERR denied\n")
					return
				}
				_, _ = io.WriteString(serverConn, "OK\n")
				upstream, err := net.Dial("tcp", guestSrv.Listener.Addr().String())
				if err != nil {
					return
				}
				defer upstream.Close()
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					_, _ = io.Copy(upstream, serverConn)
					if tc, ok := upstream.(*net.TCPConn); ok {
						_ = tc.CloseWrite()
					}
				}()
				go func() {
					defer wg.Done()
					_, _ = io.Copy(serverConn, upstream)
				}()
				wg.Wait()
			}()
			return clientConn, nil
		},
	})

	vols := &stubVolumeStore{}
	resolver := ImageResolverFunc(func(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
		return volume.RootfsSource{ImageRef: imageRef}, nil
	})

	noIngDir, err := os.MkdirTemp("/tmp", "bowl-noing-*")
	if err != nil {
		t.Fatalf("MkdirTemp noIngDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(noIngDir) })
	noIngMgr, err := NewManager(Options{
		Volumes:     vols,
		VMM:         mockVMM,
		BlockServer: fakeSockBlockDriver{},
		Images:      resolver,
		WorkDir:     noIngDir,
	})
	if err != nil {
		t.Fatalf("NewManager noIng: %v", err)
	}
	defer noIngMgr.Close()
	if noIngMgr.Egress() != nil {
		t.Fatalf("expected nil Egress(), got %v", noIngMgr.Egress())
	}

	secret := bytes.Repeat([]byte{0x51}, ingress.MinAuthSecretBytes)
	childSecret := bytes.Repeat([]byte{0x52}, ingress.MinAuthSecretBytes)

	if _, err := noIngMgr.Create(ctx, CreateOptions{
		ID:           "sb-no-store",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{AuthSecret: secret},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Ingress without RouteStore err = %v, want ErrInvalidInput", err)
	}

	workDir, err := os.MkdirTemp("/tmp", "bowl-ing-*")
	if err != nil {
		t.Fatalf("MkdirTemp workDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	routeStore := ingress.NewMemoryRouteStore()
	mgr, err := NewManager(Options{
		Volumes:     vols,
		Ingress:     routeStore,
		VMM:         mockVMM,
		BlockServer: fakeSockBlockDriver{},
		Images:      resolver,
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	proxy, err := ingress.NewProxy(ingress.ServerOptions{
		SandboxDomain:     "sb.example.test",
		Store:             routeStore,
		Dialer:            mgr.IngressDialer(),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	defer proxy.Close()

	validationCases := []struct {
		name string
		opts CreateOptions
	}{
		{
			name: "ingress without exposed ports",
			opts: CreateOptions{
				ID:       "sb-no-ports",
				Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
				Ingress:  &IngressOptions{AuthSecret: secret},
			},
		},
		{
			name: "exposed ports without ingress fail-closed",
			opts: CreateOptions{
				ID:           "sb-fail-closed",
				Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
				ExposedPorts: []uint16{8080},
			},
		},
		{
			name: "short private auth secret",
			opts: CreateOptions{
				ID:           "sb-short-secret",
				Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
				ExposedPorts: []uint16{8080},
				Ingress:      &IngressOptions{AuthSecret: []byte("short")},
			},
		},
		{
			name: "non-dns sandbox id",
			opts: CreateOptions{
				ID:           "SB_Invalid_DNS",
				NewVolume:    &NewRootfsVolumeSpec{ImageRef: "alpine:3.20"},
				ExposedPorts: []uint16{8080},
				Ingress:      &IngressOptions{AuthSecret: secret},
			},
		},
	}
	for _, tc := range validationCases {
		if _, err := mgr.Create(ctx, tc.opts); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("%s: Create err = %v, want ErrInvalidInput", tc.name, err)
		}
		if _, ok := routeStore.Lookup(string(tc.opts.ID)); ok {
			t.Fatalf("%s: route leaked for %s", tc.name, tc.opts.ID)
		}
	}
	if vols.getCalls.Load() != 0 || vols.createCalls.Load() != 0 {
		t.Fatalf("early validation touched volumes: getCalls=%d createCalls=%d", vols.getCalls.Load(), vols.createCalls.Load())
	}

	failNextBootstrap.Store(true)
	if _, err := mgr.Create(ctx, CreateOptions{
		ID:           "sb-boot-fail",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{AuthSecret: secret},
	}); err == nil {
		t.Fatalf("expected Create to fail on Bootstrap error")
	}
	if _, ok := routeStore.Lookup("sb-boot-fail"); ok {
		t.Fatalf("bootstrap failure leaked route")
	}

	sb, err := mgr.Create(ctx, CreateOptions{
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress: &IngressOptions{
			AuthSecret: secret,
			MaxConns:   8,
		},
	})
	if err != nil {
		t.Fatalf("Create with Ingress: %v", err)
	}
	route, ok := routeStore.Lookup(string(sb.ID))
	if !ok || route.Public || route.MaxConns != 8 {
		t.Fatalf("unexpected registered route: ok=%v route=%+v", ok, route)
	}

	parentURL := "http://8080-" + string(sb.ID) + ".sb.example.test/hello"
	unauthRec := httptest.NewRecorder()
	proxy.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, parentURL, nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", unauthRec.Code)
	}

	parentTok, err := ingress.SignToken(secret, string(sb.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken parent: %v", err)
	}
	authReq := httptest.NewRequest(http.MethodGet, parentURL, nil)
	authReq.Header.Set(ingress.HeaderIngressToken, parentTok)
	authRec := httptest.NewRecorder()
	proxy.ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK || authRec.Body.String() != "guest:/hello" {
		t.Fatalf("auth response status=%d body=%q, want 200 guest:/hello", authRec.Code, authRec.Body.String())
	}
	if authRec.Header().Get("X-Has-Token") != "false" {
		t.Fatalf("expected token stripped, got X-Has-Token=%q", authRec.Header().Get("X-Has-Token"))
	}

	child, err := mgr.Fork(ctx, sb.ID, ForkOptions{
		NewBranch:    "child-ing",
		ExposedPorts: []uint16{8080},
		Ingress: &IngressOptions{
			AuthSecret: childSecret,
			MaxConns:   12,
		},
	})
	if err != nil {
		t.Fatalf("Fork with Ingress: %v", err)
	}
	childRoute, ok := routeStore.Lookup(string(child.ID))
	if !ok || childRoute.Public || childRoute.MaxConns != 12 {
		t.Fatalf("unexpected child route: ok=%v route=%+v", ok, childRoute)
	}

	childTok, err := ingress.SignToken(childSecret, string(child.ID), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("SignToken child: %v", err)
	}
	childURL := "http://8080-" + string(child.ID) + ".sb.example.test/child"
	childReq := httptest.NewRequest(http.MethodGet, childURL, nil)
	childReq.Header.Set(ingress.HeaderIngressToken, childTok)
	childRec := httptest.NewRecorder()
	proxy.ServeHTTP(childRec, childReq)
	if childRec.Code != http.StatusOK || childRec.Body.String() != "guest:/child" {
		t.Fatalf("child response status=%d body=%q, want 200 guest:/child", childRec.Code, childRec.Body.String())
	}

	if err := mgr.Destroy(ctx, child.ID); err != nil {
		t.Fatalf("Destroy child: %v", err)
	}
	if _, ok := routeStore.Lookup(string(child.ID)); ok {
		t.Fatalf("expected child route unregistered on Destroy")
	}
	afterChildReq := httptest.NewRequest(http.MethodGet, childURL, nil)
	afterChildReq.Header.Set(ingress.HeaderIngressToken, childTok)
	afterChildRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterChildRec, afterChildReq)
	if afterChildRec.Code != http.StatusNotFound {
		t.Fatalf("child request after Destroy status = %d, want 404", afterChildRec.Code)
	}

	if err := mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy parent: %v", err)
	}
	if _, ok := routeStore.Lookup(string(sb.ID)); ok {
		t.Fatalf("expected parent route unregistered on Destroy")
	}
	afterParentReq := httptest.NewRequest(http.MethodGet, parentURL, nil)
	afterParentReq.Header.Set(ingress.HeaderIngressToken, parentTok)
	afterParentRec := httptest.NewRecorder()
	proxy.ServeHTTP(afterParentRec, afterParentReq)
	if afterParentRec.Code != http.StatusNotFound {
		t.Fatalf("parent request after Destroy status = %d, want 404", afterParentRec.Code)
	}
}

type ctxCapturingBlockDriver struct {
	mu      sync.Mutex
	serveCx context.Context
	closed  atomic.Bool
}

type ctxCapturingBlockServer struct {
	sock   string
	closed *atomic.Bool
}

func (s *ctxCapturingBlockServer) SocketPath() string {
	return s.sock
}

func (s *ctxCapturingBlockServer) Close() error {
	s.closed.Store(true)
	_ = os.Remove(s.sock)
	return nil
}

func (d *ctxCapturingBlockDriver) Serve(ctx context.Context, socketPath string, _ vhostblk.BlockBackend) (vhostblk.Server, error) {
	if err := os.WriteFile(socketPath, []byte("sock"), 0o600); err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.serveCx = ctx
	d.mu.Unlock()
	srv := &ctxCapturingBlockServer{sock: socketPath, closed: &d.closed}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	return srv, nil
}

func TestCreateBlockServerSurvivesRequestContextCancel(t *testing.T) {
	workDir, err := os.MkdirTemp("/tmp", "bowl-blkctx-*")
	if err != nil {
		t.Fatalf("MkdirTemp workDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	blkDrv := &ctxCapturingBlockDriver{}
	mgr, err := NewManager(Options{
		Volumes:     &stubVolumeStore{},
		VMM:         vmm.NewMockDriver(),
		BlockServer: blkDrv,
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	reqCtx, cancelReq := context.WithCancel(context.Background())
	sb, err := mgr.Create(reqCtx, CreateOptions{
		ID:       "sb-blk-lifetime",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	cancelReq()
	time.Sleep(20 * time.Millisecond)

	blkDrv.mu.Lock()
	serveCtx := blkDrv.serveCx
	blkDrv.mu.Unlock()
	if serveCtx == nil {
		t.Fatalf("expected block server Serve to be called")
	}
	if serveCtx.Err() != nil {
		t.Fatalf("block server context canceled after Create returned: %v", serveCtx.Err())
	}
	if blkDrv.closed.Load() {
		t.Fatalf("block server closed after Create request context was canceled")
	}
	if _, err := os.Stat(sb.VhostSocket); err != nil {
		t.Fatalf("expected vhost socket %s to survive request cancel: %v", sb.VhostSocket, err)
	}

	if err := mgr.Destroy(context.Background(), sb.ID); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if !blkDrv.closed.Load() {
		t.Fatalf("expected block server to be closed on Destroy")
	}
}
