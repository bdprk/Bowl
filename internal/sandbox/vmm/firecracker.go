package vmm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

const (
	defaultFirecrackerBinary = "firecracker"
	defaultSocketWaitTimeout = 5 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
	defaultAPITimeout        = 10 * time.Second
)

type FirecrackerOptions struct {
	BinaryPath        string
	DefaultKernel     string
	DefaultBootArgs   string
	SocketWaitTimeout time.Duration
	ShutdownTimeout   time.Duration
	APITimeout        time.Duration
}

type FirecrackerDriver struct {
	opts FirecrackerOptions
}

func NewFirecrackerDriver(opts FirecrackerOptions) *FirecrackerDriver {
	if opts.BinaryPath == "" {
		opts.BinaryPath = defaultFirecrackerBinary
	}
	if opts.SocketWaitTimeout <= 0 {
		opts.SocketWaitTimeout = defaultSocketWaitTimeout
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = defaultShutdownTimeout
	}
	if opts.APITimeout <= 0 {
		opts.APITimeout = defaultAPITimeout
	}
	return &FirecrackerDriver{opts: opts}
}

func (d *FirecrackerDriver) Name() string {
	return "firecracker"
}

type fcMachineConfig struct {
	VCPUCount  int  `json:"vcpu_count"`
	MemSizeMiB int  `json:"mem_size_mib"`
	SMT        bool `json:"smt"`
}

type fcBootSource struct {
	KernelImagePath string `json:"kernel_image_path"`
	BootArgs        string `json:"boot_args,omitempty"`
}

type fcDrive struct {
	DriveID      string `json:"drive_id"`
	Socket       string `json:"socket"`
	IsRootDevice bool   `json:"is_root_device"`
	IsReadOnly   bool   `json:"is_read_only"`
}

type fcNetworkInterface struct {
	IfaceID     string `json:"iface_id"`
	HostDevName string `json:"host_dev_name"`
	GuestMAC    string `json:"guest_mac,omitempty"`
}

type fcVsock struct {
	GuestCID uint32 `json:"guest_cid"`
	UDSPath  string `json:"uds_path"`
}

type fcAction struct {
	ActionType string `json:"action_type"`
}

func (d *FirecrackerDriver) Start(ctx context.Context, cfg StartConfig) (VM, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	cfg = normalizeConfig(cfg, d.opts.DefaultKernel, d.opts.DefaultBootArgs)
	if cfg.SandboxID == "" {
		return nil, fmt.Errorf("%w: empty sandbox id", ErrInvalidConfig)
	}
	if cfg.WorkDir == "" {
		return nil, fmt.Errorf("%w: empty work dir", ErrInvalidConfig)
	}
	if cfg.KernelImagePath == "" {
		return nil, fmt.Errorf("%w: empty kernel image path", ErrInvalidConfig)
	}
	if cfg.RootfsVhostSocket == "" {
		return nil, fmt.Errorf("%w: empty rootfs vhost socket", ErrInvalidConfig)
	}

	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return nil, fmt.Errorf("create work dir: %w", err)
	}

	apiSockPath := filepath.Join(cfg.WorkDir, "firecracker.sock")
	_ = os.Remove(apiSockPath)
	_ = os.Remove(cfg.VsockUDSPath)

	logPath := filepath.Join(cfg.WorkDir, "firecracker.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open firecracker log: %w", err)
	}

	cmd := exec.Command(d.opts.BinaryPath, "--api-sock", apiSockPath, "--id", cfg.SandboxID)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start firecracker: %w", err)
	}

	vm := &firecrackerVM{
		id:              cfg.SandboxID,
		apiSockPath:     apiSockPath,
		vsockPath:       cfg.VsockUDSPath,
		agentPort:       cfg.AgentPort,
		shutdownTimeout: d.opts.ShutdownTimeout,
		cmd:             cmd,
		logFile:         logFile,
		httpClient:      newUnixHTTPClient(apiSockPath, d.opts.APITimeout),
		waitCh:          make(chan struct{}),
	}

	go func() {
		vm.waitErr = cmd.Wait()
		_ = logFile.Close()
		close(vm.waitCh)
	}()

	failCleanup := func(cause error) (VM, error) {
		_ = vm.forceKill()
		return nil, cause
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, d.opts.SocketWaitTimeout)
	err = waitForUnixSocket(waitCtx, apiSockPath, vm.waitCh)
	cancelWait()
	if err != nil {
		return failCleanup(fmt.Errorf("wait firecracker api socket: %w", err))
	}

	if err := vm.putJSON(ctx, "/machine-config", fcMachineConfig{
		VCPUCount:  cfg.VCPUCount,
		MemSizeMiB: cfg.MemSizeMiB,
	}); err != nil {
		return failCleanup(err)
	}

	if err := vm.putJSON(ctx, "/boot-source", fcBootSource{
		KernelImagePath: cfg.KernelImagePath,
		BootArgs:        cfg.KernelBootArgs,
	}); err != nil {
		return failCleanup(err)
	}

	if err := vm.putJSON(ctx, "/drives/rootfs", fcDrive{
		DriveID:      "rootfs",
		Socket:       cfg.RootfsVhostSocket,
		IsRootDevice: true,
		IsReadOnly:   cfg.RootfsReadOnly,
	}); err != nil {
		return failCleanup(err)
	}

	if cfg.TapDeviceName != "" {
		if err := vm.putJSON(ctx, "/network-interfaces/eth0", fcNetworkInterface{
			IfaceID:     "eth0",
			HostDevName: cfg.TapDeviceName,
			GuestMAC:    cfg.GuestMAC,
		}); err != nil {
			return failCleanup(err)
		}
	}

	if err := vm.putJSON(ctx, "/vsock", fcVsock{
		GuestCID: cfg.VsockCID,
		UDSPath:  cfg.VsockUDSPath,
	}); err != nil {
		return failCleanup(err)
	}

	if err := vm.putJSON(ctx, "/actions", fcAction{
		ActionType: "InstanceStart",
	}); err != nil {
		return failCleanup(err)
	}

	return vm, nil
}

func newUnixHTTPClient(sockPath string, timeout time.Duration) *http.Client {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sockPath)
		},
		DisableKeepAlives: true,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}
}

func waitForUnixSocket(ctx context.Context, sockPath string, exited <-chan struct{}) error {
	var d net.Dialer
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		conn, err := d.DialContext(ctx, "unix", sockPath)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case <-exited:
			return errors.New("firecracker exited before api socket became ready")
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

type firecrackerVM struct {
	id              string
	apiSockPath     string
	vsockPath       string
	agentPort       uint32
	shutdownTimeout time.Duration
	cmd             *exec.Cmd
	logFile         *os.File
	httpClient      *http.Client

	waitCh  chan struct{}
	waitErr error

	mu      sync.Mutex
	stopped bool
}

func (vm *firecrackerVM) ID() string {
	return vm.id
}

func (vm *firecrackerVM) DialGuest(ctx context.Context, port uint32) (net.Conn, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	vm.mu.Lock()
	stopped := vm.stopped
	vm.mu.Unlock()
	if stopped {
		return nil, ErrVMStopped
	}
	select {
	case <-vm.waitCh:
		return nil, ErrVMStopped
	default:
	}
	if port == 0 {
		port = vm.agentPort
	}
	return agentproto.DialFirecrackerVsock(ctx, vm.vsockPath, port)
}

func (vm *firecrackerVM) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	vm.mu.Lock()
	if vm.stopped {
		vm.mu.Unlock()
		return vm.Wait(ctx)
	}
	vm.stopped = true
	vm.mu.Unlock()

	defer vm.cleanupSockets()

	select {
	case <-vm.waitCh:
		return nil
	default:
	}

	graceCtx, cancelGrace := context.WithTimeout(ctx, 500*time.Millisecond)
	_ = vm.putJSON(graceCtx, "/actions", fcAction{ActionType: "SendCtrlAltDel"})
	cancelGrace()

	if vm.waitExit(minDuration(vm.shutdownTimeout/2, 1*time.Second), ctx) {
		return nil
	}

	if vm.cmd.Process != nil {
		_ = vm.cmd.Process.Signal(syscall.SIGTERM)
	}
	if vm.waitExit(vm.shutdownTimeout, ctx) {
		return nil
	}

	return vm.forceKill()
}

func (vm *firecrackerVM) Wait(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	select {
	case <-vm.waitCh:
		return vm.waitErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (vm *firecrackerVM) waitExit(timeout time.Duration, ctx context.Context) bool {
	if timeout <= 0 {
		timeout = time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-vm.waitCh:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}

func (vm *firecrackerVM) forceKill() error {
	if vm.cmd != nil && vm.cmd.Process != nil {
		_ = vm.cmd.Process.Kill()
	}
	<-vm.waitCh
	vm.cleanupSockets()
	return nil
}

func (vm *firecrackerVM) cleanupSockets() {
	if vm.httpClient != nil {
		vm.httpClient.CloseIdleConnections()
	}
	if vm.apiSockPath != "" {
		_ = os.Remove(vm.apiSockPath)
	}
	if vm.vsockPath != "" {
		_ = os.Remove(vm.vsockPath)
	}
}

func (vm *firecrackerVM) putJSON(ctx context.Context, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://localhost"+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := vm.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: PUT %s: %v", ErrAPIFailed, path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%w: PUT %s: status %d: %s", ErrAPIFailed, path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func minDuration(a, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if a < b {
		return a
	}
	return b
}
