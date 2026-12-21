//go:build !linux

package main

import (
	"fmt"
	"log/slog"
	"runtime"

	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

func resolveDriverMode(cfg Config) (string, error) {
	switch cfg.Driver {
	case "", "auto", "mock":
		return "mock", nil
	case "firecracker":
		return "", fmt.Errorf("bowld: driver %q is only supported on linux (current OS: %s)", cfg.Driver, runtime.GOOS)
	default:
		return "", fmt.Errorf("bowld: invalid driver %q", cfg.Driver)
	}
}

func resolveDrivers(cfg Config, _ *slog.Logger) (DriverBundle, error) {
	mode, err := resolveDriverMode(cfg)
	if err != nil {
		return DriverBundle{}, err
	}
	var isolator egress.NetIsolator
	if !cfg.Egress.Disabled {
		isolator = egress.NewLoopbackIsolator()
	}
	return DriverBundle{
		Name:        mode,
		VMM:         vmm.NewMockDriver(),
		BlockServer: vhostblk.NewMockDriver(),
		Isolator:    isolator,
	}, nil
}
