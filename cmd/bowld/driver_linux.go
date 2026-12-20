//go:build linux

package main

import (
	"fmt"
	"log"

	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

func resolveDriverMode(cfg Config) (string, error) {
	switch cfg.Driver {
	case "", "auto":
		if cfg.Firecracker.Bin != "" && cfg.Firecracker.KernelImage != "" {
			return "firecracker", nil
		}
		log.Printf("bowld: --driver=auto falling back to mock driver (set --firecracker-bin and --kernel-image to enable firecracker)")
		return "mock", nil
	case "firecracker", "mock":
		return cfg.Driver, nil
	default:
		return "", fmt.Errorf("bowld: invalid driver %q", cfg.Driver)
	}
}

func resolveDrivers(cfg Config) (DriverBundle, error) {
	mode, err := resolveDriverMode(cfg)
	if err != nil {
		return DriverBundle{}, err
	}
	if mode == "mock" {
		var isolator egress.NetIsolator
		if !cfg.Egress.Disabled {
			isolator = egress.NewLoopbackIsolator()
		}
		return DriverBundle{
			Name:        "mock",
			VMM:         vmm.NewMockDriver(),
			BlockServer: vhostblk.NewMockDriver(),
			Isolator:    isolator,
		}, nil
	}

	fcDriver := vmm.NewFirecrackerDriver(vmm.FirecrackerOptions{
		BinaryPath:        cfg.Firecracker.Bin,
		DefaultKernel:     cfg.Firecracker.KernelImage,
		DefaultBootArgs:   cfg.Firecracker.KernelBootArgs,
		SocketWaitTimeout: cfg.Firecracker.SocketWaitTimeout,
		ShutdownTimeout:   cfg.Firecracker.ShutdownTimeout,
		APITimeout:        cfg.Firecracker.APITimeout,
		JailerPath:        cfg.Firecracker.JailerBin,
		ChrootBaseDir:     cfg.Firecracker.ChrootBaseDir,
		UID:               cfg.Firecracker.JailerUID,
		GID:               cfg.Firecracker.JailerGID,
		CgroupVersion:     cfg.Firecracker.CgroupVersion,
		CgroupCPUQuota:    cfg.Firecracker.CgroupCPUQuota,
		CgroupMemoryMax:   cfg.Firecracker.CgroupMemoryMax,
		CgroupPidsMax:     cfg.Firecracker.CgroupPidsMax,
		RequireJailer:     cfg.Firecracker.RequireJailer,
		DefaultNetRxRate:  toVMMRateLimiter(cfg.Firecracker.DefaultNetRxRate),
		DefaultNetTxRate:  toVMMRateLimiter(cfg.Firecracker.DefaultNetTxRate),
	})

	var blkOpts []vhostblk.Option
	if cfg.Vhostblk.NumQueues > 0 {
		blkOpts = append(blkOpts, vhostblk.WithNumQueues(uint32(cfg.Vhostblk.NumQueues)))
	}
	if cfg.Vhostblk.MaxQueueSize > 0 {
		blkOpts = append(blkOpts, vhostblk.WithMaxQueueSize(uint16(cfg.Vhostblk.MaxQueueSize)))
	}
	if cfg.Vhostblk.IOPSPerSec > 0 || cfg.Vhostblk.BytesPerSec > 0 {
		blkOpts = append(blkOpts, vhostblk.WithRateLimit(cfg.Vhostblk.IOPSPerSec, cfg.Vhostblk.BytesPerSec))
	}
	if cfg.Firecracker.JailerBin != "" && cfg.Firecracker.JailerGID > 0 {
		blkOpts = append(blkOpts, vhostblk.WithSocketGID(cfg.Firecracker.JailerGID), vhostblk.WithSocketMode(0o660))
	}
	blkDriver := vhostblk.NewDriver(blkOpts...)

	var isolator egress.NetIsolator
	if !cfg.Egress.Disabled {
		isolator, err = egress.NewTAPIsolator(egress.TAPIsolatorOptions{
			BaseCIDR:   cfg.Egress.TAPCIDR,
			NamePrefix: cfg.Egress.TAPPrefix,
			OwnerUID:   cfg.Firecracker.JailerUID,
			OwnerGID:   cfg.Firecracker.JailerGID,
		})
		if err != nil {
			return DriverBundle{}, fmt.Errorf("bowld: init TAP isolator: %w", err)
		}
	}

	return DriverBundle{
		Name:        "firecracker",
		VMM:         fcDriver,
		BlockServer: blkDriver,
		Isolator:    isolator,
	}, nil
}
