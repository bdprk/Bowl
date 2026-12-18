package vmm

import (
	"context"
	"errors"
	"net"
	"path/filepath"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

var (
	ErrNilContext    = errors.New("vmm: nil context")
	ErrInvalidConfig = errors.New("vmm: invalid config")
	ErrVMStopped     = errors.New("vmm: vm stopped")
	ErrAPIFailed     = errors.New("vmm: api request failed")
)

type Driver interface {
	Name() string
	Start(ctx context.Context, cfg StartConfig) (VM, error)
}

type VM interface {
	ID() string
	DialGuest(ctx context.Context, port uint32) (net.Conn, error)
	Stop(ctx context.Context) error
	Wait(ctx context.Context) error
}

type StartConfig struct {
	SandboxID         string
	WorkDir           string
	VCPUCount         int
	MemSizeMiB        int
	KernelImagePath   string
	KernelBootArgs    string
	RootfsVhostSocket string
	RootfsReadOnly    bool
	TapDeviceName     string
	GuestMAC          string
	VsockCID          uint32
	VsockUDSPath      string
	AgentPort         uint32
	Env               map[string]string
}

func normalizeConfig(cfg StartConfig, defaultKernel, defaultBootArgs string) StartConfig {
	if cfg.VCPUCount <= 0 {
		cfg.VCPUCount = 1
	}
	if cfg.MemSizeMiB <= 0 {
		cfg.MemSizeMiB = 256
	}
	if cfg.KernelImagePath == "" {
		cfg.KernelImagePath = defaultKernel
	}
	if cfg.KernelBootArgs == "" {
		if defaultBootArgs != "" {
			cfg.KernelBootArgs = defaultBootArgs
		} else if cfg.RootfsReadOnly {
			cfg.KernelBootArgs = "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro"
		} else {
			cfg.KernelBootArgs = "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda rw"
		}
	}
	if cfg.VsockCID < 3 {
		cfg.VsockCID = 3
	}
	if cfg.VsockUDSPath == "" && cfg.WorkDir != "" {
		cfg.VsockUDSPath = filepath.Join(cfg.WorkDir, "vsock.sock")
	}
	if cfg.AgentPort == 0 {
		cfg.AgentPort = agentproto.DefaultPort
	}
	if len(cfg.Env) > 0 {
		envCopy := make(map[string]string, len(cfg.Env))
		for k, v := range cfg.Env {
			envCopy[k] = v
		}
		cfg.Env = envCopy
	}
	return cfg
}
