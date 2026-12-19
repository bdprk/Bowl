package sandbox

import "errors"

var (
	ErrNilContext         = errors.New("sandbox: nil context")
	ErrInvalidInput       = errors.New("sandbox: invalid input")
	ErrNotFound           = errors.New("sandbox: not found")
	ErrAlreadyExists      = errors.New("sandbox: already exists")
	ErrClosed             = errors.New("sandbox: manager closed")
	ErrNotRunning         = errors.New("sandbox: not running")
	ErrVolumeKindMismatch = errors.New("sandbox: volume kind must be rootfs")
	ErrReadOnly           = errors.New("sandbox: read-only sandbox cannot commit")
	ErrPortNotExposed     = errors.New("sandbox: port not exposed")
	ErrIngressHandshake   = errors.New("sandbox: ingress handshake failed")
)
