package volume

import (
	"fmt"
	"path"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

type VolumeID string

type CommitID string

type MountID string

const (
	DefaultBranchName = "main"
	MaxIDLength       = 128
	MaxRefNameLength  = 128
)

func GenerateVolumeID() (VolumeID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("volume: generate volume uuid v7: %w", err)
	}
	return VolumeID(id.String()), nil
}

func GenerateCommitID() (CommitID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("volume: generate commit uuid v7: %w", err)
	}
	return CommitID(id.String()), nil
}

func GenerateMountID() (MountID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("volume: generate mount uuid v7: %w", err)
	}
	return MountID(id.String()), nil
}

func ValidateVolumeID(id VolumeID) error {
	return validateID("volume id", string(id))
}

func ValidateCommitID(id CommitID) error {
	return validateID("commit id", string(id))
}

func ValidateMountID(id MountID) error {
	return validateID("mount id", string(id))
}

func validateID(label, raw string) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidInput, label)
	}
	if len(raw) > MaxIDLength {
		return fmt.Errorf("%w: %s length %d exceeds max %d", ErrInvalidInput, label, len(raw), MaxIDLength)
	}
	if raw == "." || raw == ".." {
		return fmt.Errorf("%w: %s must not be %q", ErrInvalidInput, label, raw)
	}
	for i := 0; i < len(raw); i++ {
		if !isValidIDByte(raw[i]) {
			return fmt.Errorf("%w: %s contains invalid byte 0x%02x at index %d", ErrInvalidInput, label, raw[i], i)
		}
	}
	return nil
}

func isValidIDByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}

func ValidateRefName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: ref name must not be empty", ErrInvalidInput)
	}
	if len(name) > MaxRefNameLength {
		return fmt.Errorf("%w: ref name length %d exceeds max %d", ErrInvalidInput, len(name), MaxRefNameLength)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: ref name is not valid UTF-8", ErrInvalidInput)
	}
	if name == "HEAD" {
		return fmt.Errorf("%w: ref name must not be %q", ErrInvalidInput, name)
	}
	if strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") {
		return fmt.Errorf("%w: ref name must not start or end with '/'", ErrInvalidInput)
	}
	if strings.Contains(name, "//") {
		return fmt.Errorf("%w: ref name must not contain '//'", ErrInvalidInput)
	}
	if strings.Contains(name, "..") {
		return fmt.Errorf("%w: ref name must not contain '..'", ErrInvalidInput)
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return fmt.Errorf("%w: ref name must not contain control or whitespace characters", ErrInvalidInput)
		}
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "." {
			return fmt.Errorf("%w: ref name must not contain '.' path segment", ErrInvalidInput)
		}
	}
	return nil
}

func NormalizePath(p string) (string, error) {
	if !utf8.ValidString(p) {
		return "", fmt.Errorf("%w: path is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(p, 0) >= 0 {
		return "", fmt.Errorf("%w: path must not contain NUL byte", ErrInvalidInput)
	}
	return path.Clean("/" + p), nil
}
