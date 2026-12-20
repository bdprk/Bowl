package control

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume"
)

const (
	mountStatFSBlockSize = 4096
	maxMountReadBytes    = 32 << 20
	maxMountXattrBytes   = 1 << 20
)

func (h *httpServer) handleAcquireMount(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.AcquireMountRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	if req.TTLSeconds < 0 {
		writeError(w, fmt.Errorf("%w: ttl_seconds must not be negative", volume.ErrInvalidInput))
		return
	}

	volID := volume.VolumeID(r.PathValue("id"))
	branch := strings.TrimSpace(req.Branch)
	if branch == "" {
		vol, err := h.svc.volumes.GetVolume(r.Context(), volID)
		if err != nil {
			writeError(w, err)
			return
		}
		branch = vol.DefaultBranch
		if branch == "" {
			branch = volume.DefaultBranchName
		}
	}

	holderKind := volume.MountHolderKind(strings.TrimSpace(req.HolderKind))
	if holderKind == "" {
		holderKind = volume.MountHolderFUSE
	}

	m, err := h.svc.volumes.AcquireMount(r.Context(), volume.AcquireMountOptions{
		VolumeID:   volID,
		Branch:     branch,
		Mode:       volume.MountMode(strings.TrimSpace(req.Mode)),
		HolderKind: holderKind,
		HolderID:   req.HolderID,
		Subpath:    req.Subpath,
		TTL:        time.Duration(req.TTLSeconds) * time.Second,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, mountToAPI(m))
}

func (h *httpServer) ensureMountBelongsToVolume(ctx context.Context, volID volume.VolumeID, mountID volume.MountID) error {
	if err := volume.ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := volume.ValidateMountID(mountID); err != nil {
		return err
	}
	mounts, err := h.svc.volumes.ListMounts(ctx, volID)
	if err != nil {
		return err
	}
	for _, m := range mounts {
		if m.ID == mountID {
			return nil
		}
	}
	return fmt.Errorf("%w: mount %s not found on volume %s", volume.ErrNotFound, mountID, volID)
}

func (h *httpServer) handleHeartbeatMount(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.HeartbeatMountRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	if req.TTLSeconds < 0 {
		writeError(w, fmt.Errorf("%w: ttl_seconds must not be negative", volume.ErrInvalidInput))
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	if ttl == 0 {
		ttl = volume.DefaultMountTTL
	}

	volID := volume.VolumeID(r.PathValue("id"))
	mountID := volume.MountID(r.PathValue("mount_id"))
	if err := h.ensureMountBelongsToVolume(r.Context(), volID, mountID); err != nil {
		writeError(w, err)
		return
	}
	m, err := h.svc.volumes.HeartbeatMount(r.Context(), mountID, ttl)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mountToAPI(m))
}

func (h *httpServer) handleReleaseMount(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	mountID := volume.MountID(r.PathValue("mount_id"))
	if err := h.ensureMountBelongsToVolume(r.Context(), volID, mountID); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.ReleaseMount(r.Context(), mountID); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) openFuseMount(r *http.Request) (volume.FuseMount, error) {
	if err := h.requireVolumes(); err != nil {
		return nil, err
	}
	volID := volume.VolumeID(r.PathValue("id"))
	mountID := volume.MountID(r.PathValue("mount_id"))
	return h.svc.volumes.FuseMount(r.Context(), volID, mountID)
}

func parseUint64Query(r *http.Request, name string) (uint64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return 0, fmt.Errorf("%w: %s query parameter is required", volume.ErrInvalidInput, name)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid %s query parameter %q", volume.ErrInvalidInput, name, raw)
	}
	return v, nil
}

func parseInt64Query(r *http.Request, name string, required bool) (int64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		if required {
			return 0, fmt.Errorf("%w: %s query parameter is required", volume.ErrInvalidInput, name)
		}
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid %s query parameter %q", volume.ErrInvalidInput, name, raw)
	}
	return v, nil
}

func parseLayerKind(raw string) (layer.Kind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "dir":
		return layer.KindDir, nil
	case "regular":
		return layer.KindRegular, nil
	case "symlink":
		return layer.KindSymlink, nil
	case "fifo":
		return layer.KindFIFO, nil
	case "char":
		return layer.KindChar, nil
	case "block":
		return layer.KindBlock, nil
	case "socket":
		return layer.KindSocket, nil
	default:
		return 0, fmt.Errorf("%w: invalid inode kind %q", volume.ErrInvalidInput, raw)
	}
}

func (h *httpServer) handleMountStatFS(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	quota, usage, err := fm.StatFS(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.MountStatFSResponse{
		Quota: api.QuotaInfo{
			MaxBytes: quota.MaxBytes,
			MaxFiles: quota.MaxFiles,
		},
		Usage: api.UsageInfo{
			Bytes: usage.Bytes,
			Files: usage.Files,
		},
		BlockSize:  mountStatFSBlockSize,
		MaxNameLen: layer.MaxEntryNameLength,
	})
}

func (h *httpServer) handleMountLookup(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	dirIno, err := parseUint64Query(r, "dir_ino")
	if err != nil {
		writeError(w, err)
		return
	}
	name := r.URL.Query().Get("name")
	attr, err := fm.Lookup(r.Context(), layer.Ino(dirIno), name)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountGetAttr(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := fm.GetAttr(r.Context(), layer.Ino(ino))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountSetAttr(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountSetAttrRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	attr, err := fm.SetAttr(r.Context(), layer.Ino(req.Ino), layer.SetAttrInput{
		Mode:  req.Mode,
		UID:   req.UID,
		GID:   req.GID,
		Rdev:  req.Rdev,
		Atime: req.Atime,
		Mtime: req.Mtime,
		Ctime: req.Ctime,
	}, req.Size)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountReadDir(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	dirIno, err := parseUint64Query(r, "dir_ino")
	if err != nil {
		writeError(w, err)
		return
	}
	entries, err := fm.ReadDir(r.Context(), layer.Ino(dirIno))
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

func (h *httpServer) handleMountReadLink(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	target, err := fm.ReadLink(r.Context(), layer.Ino(ino))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.MountReadLinkResponse{Target: target})
}

func (h *httpServer) handleMountCreate(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountCreateRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	attr, err := fm.CreateFile(r.Context(), layer.Ino(req.DirIno), req.Name, layer.CreateMeta{
		Mode: req.Mode,
		UID:  req.UID,
		GID:  req.GID,
		Rdev: req.Rdev,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountMkdir(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountCreateRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	attr, err := fm.Mkdir(r.Context(), layer.Ino(req.DirIno), req.Name, layer.CreateMeta{
		Mode: req.Mode,
		UID:  req.UID,
		GID:  req.GID,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountSymlink(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountCreateRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	attr, err := fm.Symlink(r.Context(), layer.Ino(req.DirIno), req.Name, req.Target, layer.CreateMeta{
		Mode: req.Mode,
		UID:  req.UID,
		GID:  req.GID,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountMknod(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountCreateRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	kind, err := parseLayerKind(req.Kind)
	if err != nil {
		writeError(w, err)
		return
	}
	meta := layer.CreateMeta{
		Mode: req.Mode,
		UID:  req.UID,
		GID:  req.GID,
		Rdev: req.Rdev,
	}
	var attr layer.Attr
	if kind == layer.KindRegular {
		attr, err = fm.CreateFile(r.Context(), layer.Ino(req.DirIno), req.Name, meta)
	} else {
		attr, err = fm.Mknod(r.Context(), layer.Ino(req.DirIno), req.Name, kind, meta)
	}
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountLink(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountLinkRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	attr, err := fm.Link(r.Context(), layer.Ino(req.DirIno), req.Name, layer.Ino(req.TargetIno))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (h *httpServer) handleMountUnlink(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountEntryRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	if err := fm.Unlink(r.Context(), layer.Ino(req.DirIno), req.Name); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleMountRmdir(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountEntryRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	if err := fm.Rmdir(r.Context(), layer.Ino(req.DirIno), req.Name); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleMountRename(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.MountRenameRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	if err := fm.Rename(r.Context(), layer.Ino(req.OldDirIno), req.OldName, layer.Ino(req.NewDirIno), req.NewName); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleMountReadData(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	offset, err := parseInt64Query(r, "offset", false)
	if err != nil {
		writeError(w, err)
		return
	}
	if offset < 0 {
		writeError(w, fmt.Errorf("%w: offset must not be negative", volume.ErrInvalidInput))
		return
	}
	size, err := parseInt64Query(r, "size", true)
	if err != nil {
		writeError(w, err)
		return
	}
	if size < 0 {
		writeError(w, fmt.Errorf("%w: size must not be negative", volume.ErrInvalidInput))
		return
	}
	if size > maxMountReadBytes {
		size = maxMountReadBytes
	}

	buf := make([]byte, int(size))
	n, err := fm.ReadAt(r.Context(), layer.Ino(ino), buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(n))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf[:n])
}

func (h *httpServer) handleMountWriteData(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	offset, err := parseInt64Query(r, "offset", false)
	if err != nil {
		writeError(w, err)
		return
	}
	if offset < 0 {
		writeError(w, fmt.Errorf("%w: offset must not be negative", volume.ErrInvalidInput))
		return
	}
	var body io.Reader = http.NoBody
	if r.Body != nil {
		body = r.Body
	}
	n, err := fm.WriteAt(r.Context(), layer.Ino(ino), body, offset)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.MountWriteDataResponse{Written: n})
}

func (h *httpServer) handleMountSync(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := fm.Sync(r.Context()); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleMountGetXattr(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	name := r.URL.Query().Get("name")
	val, err := fm.GetXattr(r.Context(), layer.Ino(ino), name)
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(val)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(val)
}

func (h *httpServer) handleMountSetXattr(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	name := r.URL.Query().Get("name")
	flags, err := parseIntQuery(r, "flags")
	if err != nil {
		writeError(w, err)
		return
	}
	var val []byte
	if r.Body != nil && r.Body != http.NoBody {
		val, err = io.ReadAll(io.LimitReader(r.Body, maxMountXattrBytes+1))
		if err != nil {
			writeError(w, fmt.Errorf("%w: read xattr body: %v", volume.ErrInvalidInput, err))
			return
		}
		if len(val) > maxMountXattrBytes {
			writeError(w, fmt.Errorf("%w: xattr value exceeds max size %d", volume.ErrInvalidInput, maxMountXattrBytes))
			return
		}
	}
	if err := fm.SetXattr(r.Context(), layer.Ino(ino), name, val, flags); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleMountRemoveXattr(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	name := r.URL.Query().Get("name")
	if err := fm.RemoveXattr(r.Context(), layer.Ino(ino), name); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleMountListXattr(w http.ResponseWriter, r *http.Request) {
	fm, err := h.openFuseMount(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseUint64Query(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	names, err := fm.ListXattr(r.Context(), layer.Ino(ino))
	if err != nil {
		writeError(w, err)
		return
	}
	if names == nil {
		names = []string{}
	}
	writeJSON(w, http.StatusOK, api.MountListXattrResponse{Names: names})
}
