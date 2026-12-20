package layer

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

type LayerID string

type Ino uint64

const (
	RootIno            Ino = 1
	MaxLayerIDLength       = 128
	MaxEntryNameLength     = 255
)

var (
	ErrNilContext        = errors.New("layer: nil context")
	ErrInvalidInput      = errors.New("layer: invalid input")
	ErrOutOfRange        = errors.New("layer: offset out of range")
	ErrIntegrityMismatch = errors.New("layer: integrity mismatch")
)

func GenerateLayerID() (LayerID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("layer: generate uuid v7: %w", err)
	}
	return LayerID(id.String()), nil
}

func ValidateLayerID(id LayerID) error {
	if len(id) == 0 {
		return fmt.Errorf("%w: layer id must not be empty", ErrInvalidInput)
	}
	if len(id) > MaxLayerIDLength {
		return fmt.Errorf("%w: layer id length %d exceeds max %d", ErrInvalidInput, len(id), MaxLayerIDLength)
	}
	if id == "." || id == ".." {
		return fmt.Errorf("%w: layer id must not be %q", ErrInvalidInput, id)
	}
	for i := 0; i < len(id); i++ {
		if !isValidLayerIDByte(id[i]) {
			return fmt.Errorf("%w: layer id contains invalid byte 0x%02x at index %d", ErrInvalidInput, id[i], i)
		}
	}
	return nil
}

func isValidLayerIDByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}

func ValidateEntryName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: entry name must not be empty", ErrInvalidInput)
	}
	if len(name) > MaxEntryNameLength {
		return fmt.Errorf("%w: %w: entry name length %d exceeds max %d", ErrNameTooLong, ErrInvalidInput, len(name), MaxEntryNameLength)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: entry name is not valid UTF-8", ErrInvalidInput)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: entry name must not be %q", ErrInvalidInput, name)
	}
	if strings.IndexByte(name, '/') >= 0 {
		return fmt.Errorf("%w: entry name must not contain '/'", ErrInvalidInput)
	}
	if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: entry name must not contain NUL byte", ErrInvalidInput)
	}
	return nil
}

func ValidateXattrName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: xattr name must not be empty", ErrInvalidInput)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: xattr name is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: xattr name must not contain NUL byte", ErrInvalidInput)
	}
	return nil
}
