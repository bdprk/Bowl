package control

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
)

const maxJSONBodyBytes = 16 << 20

type httpServer struct {
	svc *Service
}

func NewHTTPHandler(svc *Service) http.Handler {
	h := &httpServer{svc: svc}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /v1/health", h.handleHealth)
	mux.HandleFunc("POST /v1/gc", h.handleGC)

	mux.HandleFunc("POST /v1/images/pull", h.handlePullImage)
	mux.HandleFunc("GET /v1/images", h.handleListImages)
	mux.HandleFunc("GET /v1/images/inspect", h.handleInspectImage)
	mux.HandleFunc("POST /v1/images/tag", h.handleTagImage)
	mux.HandleFunc("GET /v1/images/tags", h.handleListImageTags)
	mux.HandleFunc("DELETE /v1/images", h.handleRemoveImage)
	mux.HandleFunc("POST /v1/images/prune", h.handlePruneImages)

	mux.HandleFunc("POST /v1/volumes", h.handleCreateVolume)
	mux.HandleFunc("GET /v1/volumes", h.handleListVolumes)
	mux.HandleFunc("GET /v1/volumes/{id}", h.handleGetVolume)
	mux.HandleFunc("PATCH /v1/volumes/{id}/quota", h.handleUpdateVolumeQuota)
	mux.HandleFunc("DELETE /v1/volumes/{id}", h.handleDeleteVolume)

	mux.HandleFunc("POST /v1/volumes/{id}/branches", h.handleCreateBranch)
	mux.HandleFunc("GET /v1/volumes/{id}/branches", h.handleListBranches)
	mux.HandleFunc("GET /v1/volumes/{id}/branch", h.handleGetBranch)
	mux.HandleFunc("DELETE /v1/volumes/{id}/branch", h.handleDeleteBranch)
	mux.HandleFunc("POST /v1/volumes/{id}/branch/reset", h.handleResetBranch)
	mux.HandleFunc("POST /v1/volumes/{id}/branch/discard", h.handleDiscardUpper)

	mux.HandleFunc("POST /v1/volumes/{id}/commit", h.handleCommitVolume)
	mux.HandleFunc("GET /v1/volumes/{id}/commits/{commit_id}", h.handleGetCommit)
	mux.HandleFunc("POST /v1/volumes/{id}/commits/{commit_id}/wait", h.handleWaitCommitReady)
	mux.HandleFunc("POST /v1/volumes/{id}/commits/{commit_id}/retry-cache", h.handleRetryCommitCache)
	mux.HandleFunc("GET /v1/volumes/{id}/log", h.handleLogCommits)
	mux.HandleFunc("GET /v1/volumes/{id}/resolve", h.handleResolveRef)

	mux.HandleFunc("POST /v1/volumes/{id}/tags", h.handleCreateTag)
	mux.HandleFunc("GET /v1/volumes/{id}/tags", h.handleListTags)
	mux.HandleFunc("GET /v1/volumes/{id}/tag", h.handleGetTag)
	mux.HandleFunc("DELETE /v1/volumes/{id}/tag", h.handleDeleteTag)

	mux.HandleFunc("GET /v1/volumes/{id}/diff", h.handleDiffVolume)
	mux.HandleFunc("POST /v1/volumes/{id}/merge", h.handleMergeVolume)

	mux.HandleFunc("GET /v1/volumes/{id}/fs/stat", h.handleStatPath)
	mux.HandleFunc("GET /v1/volumes/{id}/fs/ls", h.handleReadDir)
	mux.HandleFunc("GET /v1/volumes/{id}/fs/file", h.handleReadFile)
	mux.HandleFunc("PUT /v1/volumes/{id}/fs/file", h.handleWriteFile)
	mux.HandleFunc("DELETE /v1/volumes/{id}/fs/path", h.handleDeletePath)

	mux.HandleFunc("GET /v1/volumes/{id}/mounts", h.handleListMounts)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts", h.handleAcquireMount)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/heartbeat", h.handleHeartbeatMount)
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}", h.handleReleaseMount)

	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/statfs", h.handleMountStatFS)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/lookup", h.handleMountLookup)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/attr", h.handleMountGetAttr)
	mux.HandleFunc("PATCH /v1/volumes/{id}/mounts/{mount_id}/fs/attr", h.handleMountSetAttr)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/readdir", h.handleMountReadDir)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/readlink", h.handleMountReadLink)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/create", h.handleMountCreate)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/mkdir", h.handleMountMkdir)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/symlink", h.handleMountSymlink)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/mknod", h.handleMountMknod)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/link", h.handleMountLink)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/unlink", h.handleMountUnlink)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/rmdir", h.handleMountRmdir)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/rename", h.handleMountRename)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/data", h.handleMountReadData)
	mux.HandleFunc("PUT /v1/volumes/{id}/mounts/{mount_id}/fs/data", h.handleMountWriteData)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/sync", h.handleMountSync)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattr", h.handleMountGetXattr)
	mux.HandleFunc("PUT /v1/volumes/{id}/mounts/{mount_id}/fs/xattr", h.handleMountSetXattr)
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}/fs/xattr", h.handleMountRemoveXattr)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattrs", h.handleMountListXattr)

	mux.HandleFunc("POST /v1/sandboxes", h.handleCreateSandbox)
	mux.HandleFunc("GET /v1/sandboxes", h.handleListSandboxes)
	mux.HandleFunc("GET /v1/sandboxes/{id}", h.handleGetSandbox)
	mux.HandleFunc("DELETE /v1/sandboxes/{id}", h.handleDestroySandbox)
	mux.HandleFunc("POST /v1/sandboxes/{id}/exec", h.handleExecSandbox)
	mux.HandleFunc("POST /v1/sandboxes/{id}/commit", h.handleCommitSandbox)
	mux.HandleFunc("POST /v1/sandboxes/{id}/fork", h.handleForkSandbox)
	mux.HandleFunc("POST /v1/sandboxes/{id}/ingress-token", h.handleMintIngressToken)

	mux.HandleFunc("POST /v1/egress/policies", h.handleCreateEgressPolicy)
	mux.HandleFunc("GET /v1/egress/policies", h.handleListEgressPolicies)
	mux.HandleFunc("GET /v1/egress/policies/{id}", h.handleGetEgressPolicy)
	mux.HandleFunc("PUT /v1/egress/policies/{id}", h.handleUpdateEgressPolicy)
	mux.HandleFunc("DELETE /v1/egress/policies/{id}", h.handleDeleteEgressPolicy)
	mux.HandleFunc("POST /v1/egress/policies/{id}/secrets/{secret_id}", h.handleBindEgressSecret)
	mux.HandleFunc("DELETE /v1/egress/policies/{id}/secrets/{secret_id}", h.handleUnbindEgressSecret)
	mux.HandleFunc("POST /v1/egress/secrets", h.handleCreateEgressSecret)
	mux.HandleFunc("GET /v1/egress/secrets", h.handleListEgressSecrets)
	mux.HandleFunc("GET /v1/egress/secrets/{id}", h.handleGetEgressSecret)
	mux.HandleFunc("PUT /v1/egress/secrets/{id}", h.handleUpdateEgressSecret)
	mux.HandleFunc("DELETE /v1/egress/secrets/{id}", h.handleDeleteEgressSecret)
	mux.HandleFunc("GET /v1/egress/audit", h.handleListEgressAudit)

	mux.HandleFunc("GET /v1/tasks", h.handleListTasks)
	mux.HandleFunc("GET /v1/tasks/{id}", h.handleGetTask)
	mux.HandleFunc("GET /v1/tasks/{id}/logs", h.handleListTaskLogs)
	mux.HandleFunc("POST /v1/tasks/{id}/retry", h.handleRetryTask)

	return wrapObservability(svc, mux)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		if rec, ok := w.(errorRecorder); ok {
			rec.recordError(err, api.CodeInternal)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"internal","message":"failed to encode response"}}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func writeError(w http.ResponseWriter, err error) {
	status, body := mapError(err)
	if rec, ok := w.(errorRecorder); ok {
		rec.recordError(err, body.Code)
	}
	writeJSON(w, status, api.ErrorResponse{Error: body})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any, optional bool) error {
	if r.Body == nil || r.Body == http.NoBody {
		if optional {
			return nil
		}
		return fmt.Errorf("%w: request body is required", errInvalidInput)
	}
	limited := http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	dec := json.NewDecoder(limited)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) && optional {
			return nil
		}
		return fmt.Errorf("%w: invalid json body: %v", errInvalidInput, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: request body must contain a single JSON object", errInvalidInput)
	}
	return nil
}

func parseBoolQuery(r *http.Request, name string) (bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%w: invalid %s query parameter %q", errInvalidInput, name, raw)
	}
	return v, nil
}

func parseIntQuery(r *http.Request, name string) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid %s query parameter %q", errInvalidInput, name, raw)
	}
	return v, nil
}
