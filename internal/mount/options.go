package mount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

const DefaultLeaseTTL = 60 * time.Second

var ErrUnsupportedPlatform = errors.New("mount: FUSE mount is only supported on Linux")

type Options struct {
	VolumeID   string
	Branch     string
	Subpath    string
	Mountpoint string
	ReadOnly   bool
	WaitReady  bool
	LeaseTTL   time.Duration
	HolderID   string
	OnMounted  func(api.MountInfo)
}

func Run(ctx context.Context, c *client.Client, opts Options) error {
	if ctx == nil {
		return errors.New("mount: nil context")
	}
	if c == nil {
		return errors.New("mount: nil client")
	}
	if strings.TrimSpace(opts.VolumeID) == "" {
		return errors.New("mount: volume id must not be empty")
	}
	if err := validateMountpoint(opts.Mountpoint); err != nil {
		return err
	}
	return runMount(ctx, c, opts)
}

func validateMountpoint(mountpoint string) error {
	mp := strings.TrimSpace(mountpoint)
	if mp == "" {
		return errors.New("mount: mountpoint must not be empty")
	}
	fi, err := os.Stat(mp)
	if err != nil {
		return fmt.Errorf("mount: invalid mountpoint %q: %w", mp, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("mount: mountpoint %q is not a directory", mp)
	}
	return nil
}
