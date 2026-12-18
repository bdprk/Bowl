package volume

import (
	"errors"
	"fmt"
	"strings"
)

var (
	ErrNilContext        = errors.New("volume: nil context")
	ErrInvalidInput      = errors.New("volume: invalid input")
	ErrNotFound          = errors.New("volume: not found")
	ErrAlreadyExists     = errors.New("volume: already exists")
	ErrConflict          = errors.New("volume: merge conflict")
	ErrQuotaExceeded     = errors.New("volume: quota exceeded")
	ErrProtectedBranch   = errors.New("volume: protected branch")
	ErrUpperClosed       = errors.New("volume: upper layer closed")
	ErrUpperDirty        = errors.New("volume: branch upper has uncommitted changes")
	ErrReadOnly          = errors.New("volume: mount is read-only")
	ErrMountActive       = errors.New("volume: mount active")
	ErrCommitNotReady    = errors.New("volume: commit not ready")
	ErrCommitFailed      = errors.New("volume: commit failed")
	ErrIntegrityMismatch = errors.New("volume: integrity mismatch")
)

type ConflictStrategy string

const (
	ConflictFail   ConflictStrategy = "fail"
	ConflictOurs   ConflictStrategy = "ours"
	ConflictTheirs ConflictStrategy = "theirs"
)

type ConflictReason string

const (
	ConflictBothModified ConflictReason = "both_modified"
	ConflictBothAdded    ConflictReason = "both_added"
	ConflictModifyDelete ConflictReason = "modify_delete"
	ConflictTypeMismatch ConflictReason = "type_mismatch"
)

type Conflict struct {
	Path   string
	Reason ConflictReason
}

type ConflictError struct {
	Conflicts []Conflict
}

func (e *ConflictError) Error() string {
	if e == nil || len(e.Conflicts) == 0 {
		return ErrConflict.Error()
	}
	if len(e.Conflicts) == 1 {
		c := e.Conflicts[0]
		return fmt.Sprintf("%s: %s (%s)", ErrConflict.Error(), c.Path, c.Reason)
	}
	parts := make([]string, len(e.Conflicts))
	for i, c := range e.Conflicts {
		parts[i] = fmt.Sprintf("%s (%s)", c.Path, c.Reason)
	}
	return fmt.Sprintf("%s: %d conflicts: %s", ErrConflict.Error(), len(e.Conflicts), strings.Join(parts, ", "))
}

func (e *ConflictError) Unwrap() error {
	return ErrConflict
}
