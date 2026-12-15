package objectstore

import (
	"crypto/sha256"
	"fmt"
	"path/filepath"

	"github.com/google/uuid"
)

const (
	MaxKeyLength = 128
	hexDigits    = "0123456789abcdef"
)

func GenerateObjectKey() (ObjectKey, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("objectstore: generate uuid v7: %w", err)
	}
	return ObjectKey(id.String()), nil
}

func ValidateKey(key ObjectKey) error {
	if len(key) == 0 {
		return fmt.Errorf("%w: key must not be empty", ErrInvalidInput)
	}
	if len(key) > MaxKeyLength {
		return fmt.Errorf("%w: key length %d exceeds max %d", ErrInvalidInput, len(key), MaxKeyLength)
	}
	if key == "." || key == ".." {
		return fmt.Errorf("%w: key must not be %q", ErrInvalidInput, key)
	}
	for i := 0; i < len(key); i++ {
		if !isValidKeyByte(key[i]) {
			return fmt.Errorf("%w: key contains invalid byte 0x%02x at index %d", ErrInvalidInput, key[i], i)
		}
	}
	return nil
}

func isValidKeyByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}

func ShardPrefix(key ObjectKey) (string, string) {
	sum := sha256.Sum256([]byte(key))
	return byteToHex(sum[0]), byteToHex(sum[1])
}

func byteToHex(b byte) string {
	return string([]byte{hexDigits[b>>4], hexDigits[b&0x0f]})
}

func RemoteObjectKey(key ObjectKey) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	h0, h1 := ShardPrefix(key)
	return "objects/" + h0 + "/" + h1 + "/" + string(key), nil
}

func LocalObjectRelPath(key ObjectKey) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	h0, h1 := ShardPrefix(key)
	return filepath.Join("objects", h0, h1, string(key)+".data"), nil
}
