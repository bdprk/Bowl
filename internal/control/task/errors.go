package task

import (
	"errors"
	"fmt"
)

var (
	ErrNilContext   = errors.New("task: nil context")
	ErrInvalidInput = errors.New("task: invalid input")
	ErrNotFound     = errors.New("task: not found")
	ErrConflict     = errors.New("task: conflict")
	ErrLeaseLost    = errors.New("task: lease lost")
	ErrPermanent    = errors.New("task: permanent error")
)

func Permanent(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrPermanent) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrPermanent, err)
}
