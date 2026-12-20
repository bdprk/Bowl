//go:build !linux

package mount

import (
	"context"

	"github.com/starsrc/bowl/internal/control/client"
)

func runMount(_ context.Context, _ *client.Client, _ Options) error {
	return ErrUnsupportedPlatform
}
