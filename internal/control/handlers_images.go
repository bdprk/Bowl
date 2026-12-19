package control

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/oci"
)

func (h *httpServer) requireImages() error {
	if h.svc.images == nil {
		return fmt.Errorf("%w: image store is not configured", errUnsupported)
	}
	return nil
}

func (h *httpServer) handlePullImage(w http.ResponseWriter, r *http.Request) {
	if err := h.requireImages(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PullImageRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	plat, err := parsePlatform(req.Platform)
	if err != nil {
		writeError(w, err)
		return
	}
	var policy oci.PullPolicy
	switch strings.ToLower(strings.TrimSpace(req.Policy)) {
	case "", string(oci.PullIfNotPresent), "if-not-present":
		policy = oci.PullIfNotPresent
	case string(oci.PullAlways):
		policy = oci.PullAlways
	default:
		writeError(w, fmt.Errorf("%w: invalid pull policy %q", oci.ErrInvalidInput, req.Policy))
		return
	}
	img, err := h.svc.images.Pull(r.Context(), req.Ref, oci.PullOptions{
		Platform: plat,
		Policy:   policy,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, imageToAPI(img))
}

func (h *httpServer) handleListImages(w http.ResponseWriter, r *http.Request) {
	if err := h.requireImages(); err != nil {
		writeError(w, err)
		return
	}
	imgs, err := h.svc.images.ListImages(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.ImageInfo, len(imgs))
	for i, img := range imgs {
		out[i] = imageToAPI(img)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleInspectImage(w http.ResponseWriter, r *http.Request) {
	if err := h.requireImages(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	ref := q.Get("ref")
	if strings.TrimSpace(ref) == "" {
		writeError(w, fmt.Errorf("%w: ref query parameter is required", oci.ErrInvalidInput))
		return
	}
	plat, err := parsePlatform(q.Get("platform"))
	if err != nil {
		writeError(w, err)
		return
	}
	img, err := h.svc.images.Resolve(r.Context(), ref, plat)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, imageToAPI(img))
}

func (h *httpServer) handleTagImage(w http.ResponseWriter, r *http.Request) {
	if err := h.requireImages(); err != nil {
		writeError(w, err)
		return
	}
	var req api.TagImageRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	plat, err := parsePlatform(req.Platform)
	if err != nil {
		writeError(w, err)
		return
	}
	tag, err := h.svc.images.Tag(r.Context(), req.Digest, req.Ref, plat)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, imageTagToAPI(tag))
}

func (h *httpServer) handleListImageTags(w http.ResponseWriter, r *http.Request) {
	if err := h.requireImages(); err != nil {
		writeError(w, err)
		return
	}
	tags, err := h.svc.images.ListTags(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.ImageTagInfo, len(tags))
	for i, t := range tags {
		out[i] = imageTagToAPI(t)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleRemoveImage(w http.ResponseWriter, r *http.Request) {
	if err := h.requireImages(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	ref := q.Get("ref")
	if strings.TrimSpace(ref) == "" {
		writeError(w, fmt.Errorf("%w: ref query parameter is required", oci.ErrInvalidInput))
		return
	}
	plat, err := parsePlatform(q.Get("platform"))
	if err != nil {
		writeError(w, err)
		return
	}
	force, err := parseBoolQuery(r, "force")
	if err != nil {
		writeError(w, err)
		return
	}
	res, err := h.svc.images.Remove(r.Context(), ref, oci.RemoveOptions{
		Platform: plat,
		Force:    force,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.RemoveImageResponse{
		Digest:          res.Digest,
		Untagged:        res.Untagged,
		Deleted:         res.Deleted,
		DeletedLayerIDs: layerIDsToStrings(res.DeletedLayerIDs),
	})
}

func (h *httpServer) handlePruneImages(w http.ResponseWriter, r *http.Request) {
	if err := h.requireImages(); err != nil {
		writeError(w, err)
		return
	}
	res, err := h.svc.images.Prune(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.PruneImagesResponse{
		DeletedImages:   res.DeletedImages,
		DeletedLayerIDs: layerIDsToStrings(res.DeletedLayerIDs),
	})
}
