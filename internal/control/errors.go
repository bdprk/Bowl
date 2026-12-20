package control

import (
	"errors"
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/oci"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

var (
	errInvalidInput = errors.New("control: invalid input")
	errUnsupported  = errors.New("control: unsupported")
)

func errorErrno(err error) string {
	switch {
	case errors.Is(err, layer.ErrXattrNotFound):
		return "ENODATA"
	case errors.Is(err, layer.ErrNameTooLong):
		return "ENAMETOOLONG"
	case errors.Is(err, layer.ErrNotDir):
		return "ENOTDIR"
	case errors.Is(err, layer.ErrIsDir):
		return "EISDIR"
	case errors.Is(err, layer.ErrLoop):
		return "ELOOP"
	case errors.Is(err, layer.ErrNotEmpty):
		return "ENOTEMPTY"
	case errors.Is(err, volume.ErrReadOnly),
		errors.Is(err, layer.ErrReadOnly):
		return "EROFS"
	case errors.Is(err, volume.ErrQuotaExceeded):
		return "EDQUOT"
	case errors.Is(err, layer.ErrAlreadyExists),
		errors.Is(err, volume.ErrAlreadyExists):
		return "EEXIST"
	case errors.Is(err, layer.ErrNotFound),
		errors.Is(err, volume.ErrNotFound):
		return "ENOENT"
	case errors.Is(err, layer.ErrInvalidInput),
		errors.Is(err, layer.ErrNotSymlink),
		errors.Is(err, layer.ErrNotRegular),
		errors.Is(err, layer.ErrOutOfRange),
		errors.Is(err, volume.ErrInvalidInput):
		return "EINVAL"
	default:
		return ""
	}
}

func mapError(err error) (int, api.ErrorBody) {
	if err == nil {
		return http.StatusOK, api.ErrorBody{}
	}
	status, body := mapErrorBody(err)
	body.Errno = errorErrno(err)
	return status, body
}

func mapErrorBody(err error) (int, api.ErrorBody) {
	var conflictErr *volume.ConflictError
	if errors.As(err, &conflictErr) {
		conflicts := make([]api.MergeConflict, len(conflictErr.Conflicts))
		for i, c := range conflictErr.Conflicts {
			conflicts[i] = api.MergeConflict{
				Path:   c.Path,
				Reason: string(c.Reason),
			}
		}
		return http.StatusConflict, api.ErrorBody{
			Code:      api.CodeConflict,
			Message:   err.Error(),
			Conflicts: conflicts,
		}
	}

	switch {
	case errors.Is(err, volume.ErrMountActive):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeMountActive, Message: err.Error()}
	case errors.Is(err, volume.ErrCommitNotReady):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeCommitNotReady, Message: err.Error()}
	case errors.Is(err, volume.ErrCommitFailed):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodeCommitFailed, Message: err.Error()}
	case errors.Is(err, volume.ErrQuotaExceeded):
		return http.StatusRequestEntityTooLarge, api.ErrorBody{Code: api.CodeQuotaExceeded, Message: err.Error()}
	case errors.Is(err, sandbox.ErrNotRunning),
		errors.Is(err, vmm.ErrVMStopped):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeNotRunning, Message: err.Error()}
	case errors.Is(err, volume.ErrAlreadyExists),
		errors.Is(err, sandbox.ErrAlreadyExists),
		errors.Is(err, egress.ErrAlreadyExists),
		errors.Is(err, egress.ErrAlreadyAttached),
		errors.Is(err, layer.ErrAlreadyExists):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeAlreadyExists, Message: err.Error()}
	case errors.Is(err, errUnsupported),
		errors.Is(err, egress.ErrUnsupported),
		errors.Is(err, vhostblk.ErrUnsupported),
		errors.Is(err, agentproto.ErrUnsupported):
		return http.StatusNotImplemented, api.ErrorBody{Code: api.CodeUnsupported, Message: err.Error()}
	case errors.Is(err, volume.ErrIntegrityMismatch),
		errors.Is(err, oci.ErrDigestMismatch),
		errors.Is(err, layer.ErrIntegrityMismatch),
		errors.Is(err, objectstore.ErrIntegrityMismatch):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodeIntegrityMismatch, Message: err.Error()}
	case errors.Is(err, oci.ErrRegistry),
		errors.Is(err, vmm.ErrAPIFailed),
		errors.Is(err, sandbox.ErrIngressHandshake),
		errors.Is(err, agentproto.ErrHandshakeFailed):
		return http.StatusBadGateway, api.ErrorBody{Code: api.CodeUpstreamError, Message: err.Error()}
	case errors.Is(err, volume.ErrReadOnly),
		errors.Is(err, volume.ErrProtectedBranch),
		errors.Is(err, sandbox.ErrReadOnly),
		errors.Is(err, egress.ErrPolicyDenied),
		errors.Is(err, egress.ErrPrivateIPBlocked),
		errors.Is(err, layer.ErrReadOnly),
		errors.Is(err, ingress.ErrUnauthorized),
		errors.Is(err, vhostblk.ErrReadOnly):
		return http.StatusForbidden, api.ErrorBody{Code: api.CodeForbidden, Message: err.Error()}
	case errors.Is(err, oci.ErrNotFound),
		errors.Is(err, oci.ErrPlatformNotFound),
		errors.Is(err, volume.ErrNotFound),
		errors.Is(err, sandbox.ErrNotFound),
		errors.Is(err, egress.ErrNotFound),
		errors.Is(err, ingress.ErrNotFound),
		errors.Is(err, layer.ErrNotFound),
		errors.Is(err, layer.ErrXattrNotFound),
		errors.Is(err, task.ErrNotFound),
		errors.Is(err, objectstore.ErrNotFound):
		return http.StatusNotFound, api.ErrorBody{Code: api.CodeNotFound, Message: err.Error()}
	case errors.Is(err, volume.ErrConflict),
		errors.Is(err, volume.ErrUpperDirty),
		errors.Is(err, volume.ErrUpperClosed),
		errors.Is(err, oci.ErrImageInUse),
		errors.Is(err, layer.ErrNotEmpty),
		errors.Is(err, layer.ErrNotSealed),
		errors.Is(err, task.ErrConflict),
		errors.Is(err, task.ErrLeaseLost),
		errors.Is(err, egress.ErrNotAttached):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeConflict, Message: err.Error()}
	case errors.Is(err, errInvalidInput),
		errors.Is(err, oci.ErrInvalidInput),
		errors.Is(err, oci.ErrInvalidReference),
		errors.Is(err, oci.ErrInvalidImage),
		errors.Is(err, volume.ErrInvalidInput),
		errors.Is(err, sandbox.ErrInvalidInput),
		errors.Is(err, sandbox.ErrVolumeKindMismatch),
		errors.Is(err, sandbox.ErrPortNotExposed),
		errors.Is(err, egress.ErrInvalidInput),
		errors.Is(err, egress.ErrInvalidMasterKey),
		errors.Is(err, ingress.ErrInvalidInput),
		errors.Is(err, ingress.ErrForbiddenPort),
		errors.Is(err, ingress.ErrInvalidHost),
		errors.Is(err, layer.ErrInvalidInput),
		errors.Is(err, layer.ErrNameTooLong),
		errors.Is(err, layer.ErrOutOfRange),
		errors.Is(err, layer.ErrNotDir),
		errors.Is(err, layer.ErrIsDir),
		errors.Is(err, layer.ErrNotRegular),
		errors.Is(err, layer.ErrNotSymlink),
		errors.Is(err, layer.ErrLoop),
		errors.Is(err, task.ErrInvalidInput),
		errors.Is(err, objectstore.ErrInvalidInput),
		errors.Is(err, objectstore.ErrOutOfRange),
		errors.Is(err, vmm.ErrInvalidConfig),
		errors.Is(err, vhostblk.ErrInvalidArgument),
		errors.Is(err, vhostblk.ErrOutOfRange),
		errors.Is(err, agentproto.ErrInvalidRequest),
		errors.Is(err, agentproto.ErrFrameTooLarge):
		return http.StatusBadRequest, api.ErrorBody{Code: api.CodeInvalidInput, Message: err.Error()}
	default:
		return http.StatusInternalServerError, api.ErrorBody{Code: api.CodeInternal, Message: err.Error()}
	}
}
