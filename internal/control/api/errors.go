package api

const (
	CodeInvalidInput      = "invalid_input"
	CodeForbidden         = "forbidden"
	CodeNotFound          = "not_found"
	CodeConflict          = "conflict"
	CodeAlreadyExists     = "already_exists"
	CodeMountActive       = "mount_active"
	CodeCommitNotReady    = "commit_not_ready"
	CodeNotRunning        = "not_running"
	CodeQuotaExceeded     = "quota_exceeded"
	CodeCommitFailed      = "commit_failed"
	CodeIntegrityMismatch = "integrity_mismatch"
	CodeUnsupported       = "unsupported"
	CodeUpstreamError     = "upstream_error"
	CodeInternal          = "internal"
)

type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

type ErrorBody struct {
	Code      string          `json:"code"`
	Message   string          `json:"message"`
	Errno     string          `json:"errno,omitempty"`
	Conflicts []MergeConflict `json:"conflicts,omitempty"`
}
