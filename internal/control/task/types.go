package task

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/control/task/metadata/sqlcgen"
)

const (
	NotifyChannel      = "bowl_task_ready"
	DefaultMaxAttempts = 3
	DefaultListLimit   = 100
	MaxIDLength        = 128
)

type TaskID string

type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusFailed     Status = "failed"
	StatusSuccess    Status = "success"
)

type DependsOnMode string

const (
	DependsOnSuccess  DependsOnMode = "success"
	DependsOnTerminal DependsOnMode = "terminal"
)

type Task struct {
	ID              TaskID
	Module          string
	Kind            string
	DedupeKey       string
	DependsOnTaskID TaskID
	DependsOnMode   DependsOnMode
	Status          Status
	Payload         json.RawMessage
	Result          json.RawMessage
	LastError       string
	Attempt         int
	MaxAttempts     int
	WorkerID        string
	LeaseExpiresAt  time.Time
	NextRunAt       time.Time
	CreatedAt       time.Time
	UpdatedAt       time.Time
	StartedAt       time.Time
	FinishedAt      time.Time
}

type TaskLog struct {
	ID         int64
	TaskID     TaskID
	Attempt    int
	Status     Status
	WorkerID   string
	Message    string
	Detail     json.RawMessage
	DurationMS int64
	CreatedAt  time.Time
}

type EnqueueRequest struct {
	Module          string
	Kind            string
	DedupeKey       string
	DependsOnTaskID TaskID
	DependsOnMode   DependsOnMode
	Payload         json.RawMessage
	MaxAttempts     int
}

type RetryOptions struct {
	BypassDependency bool
	ResetAttempts    bool
}

type ListFilter struct {
	Module string
	Kind   string
	Status Status
	Limit  int
	Offset int
}

func GenerateTaskID() (TaskID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("task: generate task uuid v7: %w", err)
	}
	return TaskID(id.String()), nil
}

func ValidateTaskID(id TaskID) error {
	raw := string(id)
	if len(raw) == 0 {
		return fmt.Errorf("%w: task id must not be empty", ErrInvalidInput)
	}
	if len(raw) > MaxIDLength {
		return fmt.Errorf("%w: task id length %d exceeds max %d", ErrInvalidInput, len(raw), MaxIDLength)
	}
	if raw == "." || raw == ".." {
		return fmt.Errorf("%w: task id must not be %q", ErrInvalidInput, raw)
	}
	for i := 0; i < len(raw); i++ {
		if !isValidIDByte(raw[i]) {
			return fmt.Errorf("%w: task id contains invalid byte 0x%02x at index %d", ErrInvalidInput, raw[i], i)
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

func validateName(label, raw string) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidInput, label)
	}
	if !utf8.ValidString(raw) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidInput, label)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return fmt.Errorf("%w: %s must not contain NUL byte", ErrInvalidInput, label)
	}
	return nil
}

func validateOptionalText(label, raw string) error {
	if !utf8.ValidString(raw) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidInput, label)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return fmt.Errorf("%w: %s must not contain NUL byte", ErrInvalidInput, label)
	}
	return nil
}

func validateStatus(s Status) error {
	switch s {
	case StatusPending, StatusProcessing, StatusFailed, StatusSuccess:
		return nil
	default:
		return fmt.Errorf("%w: invalid status %q", ErrInvalidInput, s)
	}
}

func validateDependsOnMode(m DependsOnMode) error {
	switch m {
	case DependsOnSuccess, DependsOnTerminal:
		return nil
	default:
		return fmt.Errorf("%w: invalid depends_on_mode %q", ErrInvalidInput, m)
	}
}

func nsToTime(ns int64) time.Time {
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func textToString(t pgtype.Text) string {
	if !t.Valid {
		return ""
	}
	return t.String
}

func copyRawJSON(b []byte) json.RawMessage {
	if len(b) == 0 {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return json.RawMessage(out)
}

func taskRowToTask(row sqlcgen.TaskTask) Task {
	return Task{
		ID:              TaskID(row.ID),
		Module:          row.Module,
		Kind:            row.Kind,
		DedupeKey:       textToString(row.DedupeKey),
		DependsOnTaskID: TaskID(textToString(row.DependsOnTaskID)),
		DependsOnMode:   DependsOnMode(row.DependsOnMode),
		Status:          Status(row.Status),
		Payload:         copyRawJSON(row.Payload),
		Result:          copyRawJSON(row.Result),
		LastError:       row.LastError,
		Attempt:         int(row.Attempt),
		MaxAttempts:     int(row.MaxAttempts),
		WorkerID:        row.WorkerID,
		LeaseExpiresAt:  nsToTime(row.LeaseExpiresAtNs),
		NextRunAt:       nsToTime(row.NextRunAtNs),
		CreatedAt:       nsToTime(row.CreatedAtNs),
		UpdatedAt:       nsToTime(row.UpdatedAtNs),
		StartedAt:       nsToTime(row.StartedAtNs),
		FinishedAt:      nsToTime(row.FinishedAtNs),
	}
}

func logRowToTaskLog(row sqlcgen.TaskTaskLog) TaskLog {
	return TaskLog{
		ID:         row.ID,
		TaskID:     TaskID(row.TaskID),
		Attempt:    int(row.Attempt),
		Status:     Status(row.Status),
		WorkerID:   row.WorkerID,
		Message:    row.Message,
		Detail:     copyRawJSON(row.Detail),
		DurationMS: row.DurationMs,
		CreatedAt:  nsToTime(row.CreatedAtNs),
	}
}
