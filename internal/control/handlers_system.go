package control

import (
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
)

func (h *httpServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.Health(r.Context())
	if err != nil {
		if rec, ok := w.(errorRecorder); ok {
			rec.recordError(err, api.CodeInternal)
		}
		writeJSON(w, http.StatusServiceUnavailable, api.ErrorResponse{
			Error: api.ErrorBody{
				Code:    api.CodeInternal,
				Message: err.Error(),
			},
		})
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *httpServer) handleGC(w http.ResponseWriter, r *http.Request) {
	resp, err := h.svc.GC(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
