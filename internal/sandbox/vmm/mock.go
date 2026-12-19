package vmm

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

type MockHooks struct {
	OnBootstrap   func(ctx context.Context, vm *MockVM, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error)
	OnExec        func(ctx context.Context, vm *MockVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error)
	OnFreeze      func(ctx context.Context, vm *MockVM, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error)
	OnThaw        func(ctx context.Context, vm *MockVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error)
	OnBlockWrite  func(ctx context.Context, vm *MockVM, offset int64, data []byte) error
	OnDialIngress func(ctx context.Context, vm *MockVM, port uint32) (net.Conn, error)
}

type MockDriver struct {
	mu    sync.RWMutex
	hooks MockHooks
	vms   map[string]*MockVM
}

func NewMockDriver(hooks ...MockHooks) *MockDriver {
	var h MockHooks
	if len(hooks) > 0 {
		h = hooks[0]
	}
	return &MockDriver{
		hooks: h,
		vms:   make(map[string]*MockVM),
	}
}

func (d *MockDriver) Name() string {
	return "mock"
}

func (d *MockDriver) Start(ctx context.Context, cfg StartConfig) (VM, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg = normalizeConfig(cfg, "", "")
	if cfg.SandboxID == "" {
		return nil, fmt.Errorf("%w: empty sandbox id", ErrInvalidConfig)
	}

	d.mu.RLock()
	hooks := d.hooks
	d.mu.RUnlock()

	vmCtx, cancel := context.WithCancel(context.Background())
	vm := &MockVM{
		cfg:    cfg,
		hooks:  hooks,
		vmCtx:  vmCtx,
		cancel: cancel,
		waitCh: make(chan struct{}),
	}

	vm.server = agentproto.NewServer(agentproto.HandlerFuncs{
		HealthFunc: func(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
			return agentproto.HealthResponse{
				Ready:   true,
				Version: "mock-agent/1",
			}, nil
		},
		BootstrapFunc: func(ctx context.Context, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
			vm.bootstrapCount.Add(1)
			reqCopy := agentproto.BootstrapRequest{
				CACertPEM:    append([]byte(nil), req.CACertPEM...),
				ExposedPorts: append([]uint16(nil), req.ExposedPorts...),
			}
			vm.mu.Lock()
			vm.lastBootstrap = &reqCopy
			fn := vm.hooks.OnBootstrap
			vm.mu.Unlock()
			if fn != nil {
				return fn(ctx, vm, req)
			}
			var caPath string
			if len(req.CACertPEM) > 0 {
				caPath = "/run/bowl-egress-ca.pem"
			}
			return agentproto.BootstrapResponse{
				CACertPath:   caPath,
				ExposedPorts: reqCopy.ExposedPorts,
			}, nil
		},
		ExecFunc: func(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			vm.execCount.Add(1)
			vm.mu.RLock()
			fn := vm.hooks.OnExec
			vm.mu.RUnlock()
			if fn != nil {
				return fn(ctx, vm, req)
			}
			return agentproto.ExecResponse{ExitCode: 0}, nil
		},
		FreezeFunc: func(ctx context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			vm.freezeCount.Add(1)
			vm.mu.RLock()
			fn := vm.hooks.OnFreeze
			vm.mu.RUnlock()
			if fn != nil {
				return fn(ctx, vm, req)
			}
			mountPath := req.MountPath
			if mountPath == "" {
				mountPath = "/"
			}
			return agentproto.FreezeResponse{Frozen: true, MountPath: mountPath}, nil
		},
		ThawFunc: func(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
			vm.thawCount.Add(1)
			vm.mu.RLock()
			fn := vm.hooks.OnThaw
			vm.mu.RUnlock()
			if fn != nil {
				return fn(ctx, vm, req)
			}
			mountPath := req.MountPath
			if mountPath == "" {
				mountPath = "/"
			}
			return agentproto.ThawResponse{Thawed: true, MountPath: mountPath}, nil
		},
	})

	d.mu.Lock()
	d.vms[cfg.SandboxID] = vm
	d.mu.Unlock()

	return vm, nil
}

func (d *MockDriver) VM(sandboxID string) (*MockVM, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	vm, ok := d.vms[sandboxID]
	return vm, ok
}

type MockVM struct {
	cfg    StartConfig
	server *agentproto.Server
	vmCtx  context.Context
	cancel context.CancelFunc

	mu            sync.RWMutex
	hooks         MockHooks
	lastBootstrap *agentproto.BootstrapRequest
	stopped       bool
	waitErr       error
	waitCh        chan struct{}
	wg            sync.WaitGroup

	bootstrapCount atomic.Int64
	execCount      atomic.Int64
	freezeCount    atomic.Int64
	thawCount      atomic.Int64
}

func (vm *MockVM) ID() string {
	return vm.cfg.SandboxID
}

func (vm *MockVM) Config() StartConfig {
	return vm.cfg
}

func (vm *MockVM) SetHooks(hooks MockHooks) {
	vm.mu.Lock()
	vm.hooks = hooks
	vm.mu.Unlock()
}

func (vm *MockVM) DialGuest(ctx context.Context, port uint32) (net.Conn, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	vm.mu.RLock()
	stopped := vm.stopped
	onDialIngress := vm.hooks.OnDialIngress
	if !stopped && port != agentproto.IngressPort {
		vm.wg.Add(1)
	}
	vm.mu.RUnlock()
	if stopped {
		return nil, ErrVMStopped
	}
	if port == agentproto.IngressPort {
		if onDialIngress == nil {
			return nil, agentproto.ErrUnsupported
		}
		return onDialIngress(ctx, vm, port)
	}

	clientConn, serverConn := net.Pipe()
	go func() {
		defer vm.wg.Done()
		_ = vm.server.ServeConn(vm.vmCtx, serverConn)
	}()
	return clientConn, nil
}

func (vm *MockVM) Stop(ctx context.Context) error {
	vm.finish(nil)
	return nil
}

func (vm *MockVM) SimulateExit(err error) {
	vm.finish(err)
}

func (vm *MockVM) finish(err error) {
	vm.mu.Lock()
	if vm.stopped {
		vm.mu.Unlock()
		return
	}
	vm.stopped = true
	vm.waitErr = err
	vm.mu.Unlock()

	vm.cancel()
	_ = vm.server.Close()
	vm.wg.Wait()
	close(vm.waitCh)
}

func (vm *MockVM) Wait(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	select {
	case <-vm.waitCh:
		vm.mu.RLock()
		err := vm.waitErr
		vm.mu.RUnlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (vm *MockVM) SimulateBlockWrite(ctx context.Context, offset int64, data []byte) error {
	if ctx == nil {
		return ErrNilContext
	}
	vm.mu.RLock()
	stopped := vm.stopped
	fn := vm.hooks.OnBlockWrite
	vm.mu.RUnlock()
	if stopped {
		return ErrVMStopped
	}
	if fn == nil {
		return nil
	}
	return fn(ctx, vm, offset, data)
}

func (vm *MockVM) BootstrapCount() int64 {
	return vm.bootstrapCount.Load()
}

func (vm *MockVM) LastBootstrap() (agentproto.BootstrapRequest, bool) {
	vm.mu.RLock()
	defer vm.mu.RUnlock()
	if vm.lastBootstrap == nil {
		return agentproto.BootstrapRequest{}, false
	}
	return agentproto.BootstrapRequest{
		CACertPEM:    append([]byte(nil), vm.lastBootstrap.CACertPEM...),
		ExposedPorts: append([]uint16(nil), vm.lastBootstrap.ExposedPorts...),
	}, true
}

func (vm *MockVM) ExecCount() int64 {
	return vm.execCount.Load()
}

func (vm *MockVM) FreezeCount() int64 {
	return vm.freezeCount.Load()
}

func (vm *MockVM) ThawCount() int64 {
	return vm.thawCount.Load()
}
