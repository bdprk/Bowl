package oci

import "errors"

type Usage struct {
	Bytes int64
	Files int64
}

var (
	ErrNilContext       = errors.New("oci: nil context")
	ErrInvalidInput     = errors.New("oci: invalid input")
	ErrNotFound         = errors.New("oci: not found")
	ErrInvalidReference = errors.New("oci: invalid reference")
	ErrInvalidImage     = errors.New("oci: invalid image")
	ErrDigestMismatch   = errors.New("oci: digest mismatch")
	ErrPlatformNotFound = errors.New("oci: platform not found")
	ErrImageInUse       = errors.New("oci: image in use")
	ErrRegistry         = errors.New("oci: registry error")
)
