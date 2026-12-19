package control

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/task"
	"github.com/starsrc/bowl/internal/volume"
)

func (h *httpServer) requireVolumes() error {
	if h.svc.volumes == nil {
		return fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	return nil
}

func (h *httpServer) handleCreateVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	wait, err := parseBoolQuery(r, "wait")
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateVolumeRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	resp, err := h.svc.CreateVolume(r.Context(), req, wait)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (h *httpServer) handleListVolumes(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	vols, err := h.svc.volumes.ListVolumes(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.VolumeInfo, len(vols))
	for i, v := range vols {
		out[i] = volumeToAPI(v)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	vol, err := h.svc.volumes.GetVolume(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, volumeToAPI(vol))
}

func (h *httpServer) handleUpdateVolumeQuota(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.UpdateQuotaRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	vol, err := h.svc.volumes.UpdateQuota(r.Context(), volume.VolumeID(r.PathValue("id")), volume.Quota{
		MaxBytes: req.MaxBytes,
		MaxFiles: req.MaxFiles,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, volumeToAPI(vol))
}

func (h *httpServer) handleDeleteVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.DeleteVolume(r.Context(), volume.VolumeID(r.PathValue("id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleCreateBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateBranchRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.CreateBranch(r.Context(), volume.VolumeID(r.PathValue("id")), req.Name, req.FromRef)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, branchToAPI(br))
}

func (h *httpServer) handleListBranches(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	branches, err := h.svc.volumes.ListBranches(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.BranchInfo, len(branches))
	for i, b := range branches {
		out[i] = branchToAPI(b)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.GetBranch(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (h *httpServer) handleDeleteBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.DeleteBranch(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleResetBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.ResetBranchRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.ResetBranch(r.Context(), volume.VolumeID(r.PathValue("id")), req.Name, req.TargetRef, volume.ResetBranchOptions{
		Prune: req.Prune,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (h *httpServer) handleDiscardUpper(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.DiscardUpperRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.DiscardUpper(r.Context(), volume.VolumeID(r.PathValue("id")), req.Name)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (h *httpServer) handleCommitVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	wait, err := parseBoolQuery(r, "wait")
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.CommitRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	commit, err := h.svc.CommitVolume(r.Context(), volume.VolumeID(r.PathValue("id")), req, wait)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, commit)
}

func (h *httpServer) handleGetCommit(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	c, err := h.svc.volumes.GetCommit(r.Context(), volume.VolumeID(r.PathValue("id")), volume.CommitID(r.PathValue("commit_id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, commitToAPI(c))
}

func (h *httpServer) handleWaitCommitReady(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	c, err := h.svc.volumes.WaitCommitReady(r.Context(), volume.VolumeID(r.PathValue("id")), volume.CommitID(r.PathValue("commit_id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, commitToAPI(c))
}

func (h *httpServer) handleRetryCommitCache(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.RetryCommitCacheRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	c, err := h.svc.volumes.RetryCommitCache(r.Context(), volume.VolumeID(r.PathValue("id")), volume.CommitID(r.PathValue("commit_id")), task.RetryOptions{
		BypassDependency: req.BypassDependency,
		ResetAttempts:    req.ResetAttempts,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, commitToAPI(c))
}

func (h *httpServer) handleLogCommits(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	limit, err := parseIntQuery(r, "limit")
	if err != nil {
		writeError(w, err)
		return
	}
	offset, err := parseIntQuery(r, "offset")
	if err != nil {
		writeError(w, err)
		return
	}
	commits, err := h.svc.volumes.Log(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("ref"), volume.LogOptions{
		Limit:  limit,
		Offset: offset,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.CommitInfo, len(commits))
	for i, c := range commits {
		out[i] = commitToAPI(c)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleResolveRef(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	c, err := h.svc.volumes.ResolveRef(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, commitToAPI(c))
}

func (h *httpServer) handleCreateTag(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateTagRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	t, err := h.svc.volumes.CreateTag(r.Context(), volume.VolumeID(r.PathValue("id")), req.Name, req.TargetRef, req.Message)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, tagToAPI(t))
}

func (h *httpServer) handleListTags(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	tags, err := h.svc.volumes.ListTags(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.TagInfo, len(tags))
	for i, t := range tags {
		out[i] = tagToAPI(t)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetTag(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	t, err := h.svc.volumes.GetTag(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, tagToAPI(t))
}

func (h *httpServer) handleDeleteTag(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.DeleteTag(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleDiffVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	entries, err := h.svc.volumes.Diff(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("base"), q.Get("target"), q.Get("subpath"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.DiffEntryInfo, len(entries))
	for i, e := range entries {
		out[i] = diffEntryToAPI(e)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleMergeVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	wait, err := parseBoolQuery(r, "wait")
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MergeRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	resp, err := h.svc.MergeVolume(r.Context(), volume.VolumeID(r.PathValue("id")), req, wait)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *httpServer) handleStatPath(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	attr, err := h.svc.volumes.StatPath(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("ref"), q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, fileAttrToAPI(attr))
}

func (h *httpServer) handleReadDir(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	entries, err := h.svc.volumes.ReadDir(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("ref"), q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.DirEntryInfo, len(entries))
	for i, e := range entries {
		out[i] = dirEntryToAPI(e)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleReadFile(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	data, err := h.svc.volumes.ReadFile(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("ref"), q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (h *httpServer) handleWriteFile(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	var mode uint32
	if rawMode := strings.TrimSpace(q.Get("mode")); rawMode != "" {
		parsed, err := strconv.ParseUint(rawMode, 0, 32)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid mode %q", errInvalidInput, rawMode))
			return
		}
		mode = uint32(parsed)
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, fmt.Errorf("%w: read request body: %v", errInvalidInput, err))
		return
	}
	if err := h.svc.WriteFile(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("branch"), q.Get("path"), data, mode); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleDeletePath(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	if err := h.svc.DeletePath(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("branch"), q.Get("path")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleListMounts(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	mounts, err := h.svc.volumes.ListMounts(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.MountInfo, len(mounts))
	for i, m := range mounts {
		out[i] = mountToAPI(m)
	}
	writeJSON(w, http.StatusOK, out)
}
