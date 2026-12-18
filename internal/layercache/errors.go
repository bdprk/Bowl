package layercache

import "errors"

var (
	ErrNilContext        = errors.New("layercache: nil context")
	ErrInvalidInput      = errors.New("layercache: invalid input")
	ErrNotFound          = errors.New("layercache: not found")
	ErrIntegrityMismatch = errors.New("layercache: integrity mismatch")
)
