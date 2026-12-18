package sandbox

import (
	"fmt"

	"github.com/google/uuid"
)

type SandboxID string

const MaxSandboxIDLength = 128

func GenerateSandboxID() (SandboxID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("sandbox: generate uuid v7: %w", err)
	}
	return SandboxID(id.String()), nil
}

func ValidateSandboxID(id SandboxID) error {
	if len(id) == 0 {
		return fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	if len(id) > MaxSandboxIDLength {
		return fmt.Errorf("%w: sandbox id length %d exceeds max %d", ErrInvalidInput, len(id), MaxSandboxIDLength)
	}
	if id == "." || id == ".." {
		return fmt.Errorf("%w: sandbox id must not be %q", ErrInvalidInput, id)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		valid := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-'
		if !valid {
			return fmt.Errorf("%w: sandbox id contains invalid byte 0x%02x at index %d", ErrInvalidInput, c, i)
		}
	}
	return nil
}
