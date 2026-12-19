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
		if cfg.FirecrackerBin != "" && cfg.KernelImage != "" {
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
		if !cfg.DisableEgress {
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
		BinaryPath:      cfg.FirecrackerBin,
		DefaultKernel:   cfg.KernelImage,
		DefaultBootArgs: cfg.KernelBootArgs,
		JailerPath:      cfg.JailerBin,
		ChrootBaseDir:   cfg.ChrootBaseDir,
		UID:             cfg.JailerUID,
		GID:             cfg.JailerGID,
	})

	var blkOpts []vhostblk.Option
	if cfg.JailerBin != "" && cfg.JailerGID > 0 {
		blkOpts = append(blkOpts, vhostblk.WithSocketGID(cfg.JailerGID), vhostblk.WithSocketMode(0o660))
	}
	blkDriver := vhostblk.NewDriver(blkOpts...)

	var isolator egress.NetIsolator
	if !cfg.DisableEgress {
		isolator, err = egress.NewTAPIsolator(egress.TAPIsolatorOptions{
			BaseCIDR:   cfg.TAPCIDR,
			NamePrefix: cfg.TAPPrefix,
			OwnerUID:   cfg.JailerUID,
			OwnerGID:   cfg.JailerGID,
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
