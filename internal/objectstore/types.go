package objectstore

import "errors"

type ObjectKey string

type CacheState string

const (
	CacheNone    CacheState = "NONE"
	CachePartial CacheState = "PARTIAL"
	CacheFull    CacheState = "FULL"
)

type ObjectMeta struct {
	Key              ObjectKey
	Size             int64
	SHA256           string
	CacheState       CacheState
	LocalCachedBytes int64
	Sealed           bool
}

var (
	ErrNotFound          = errors.New("objectstore: object not found")
	ErrInvalidInput      = errors.New("objectstore: invalid input")
	ErrOutOfRange        = errors.New("objectstore: offset out of range")
	ErrRemoteUnavailable = errors.New("objectstore: remote backend unavailable")
	ErrIntegrityMismatch = errors.New("objectstore: integrity mismatch")
	ErrClosed            = errors.New("objectstore: store closed")
	ErrImmutable         = errors.New("objectstore: object is immutable")
	ErrObjectTooLarge    = errors.New("objectstore: object exceeds max size")
)
