//go:build !linux

package main

import (
	"net"
	"os/exec"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func configureExecCmd(cmd *exec.Cmd) {
	cmd.WaitDelay = 200 * time.Millisecond
}

func freezeFS(mountPath string) error {
	return agentproto.ErrUnsupported
}

func thawFS(mountPath string) error {
	return agentproto.ErrUnsupported
}

func listenVsock(port uint32) (net.Listener, error) {
	return nil, agentproto.ErrUnsupported
}
