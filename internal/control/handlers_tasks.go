package control

import (
	"fmt"
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/task"
)

func (h *httpServer) requireTasks() error {
	if h.svc.tasks == nil {
		return fmt.Errorf("%w: task store is not configured", errUnsupported)
	}
	return nil
}

func (h *httpServer) handleListTasks(w http.ResponseWriter, r *http.Request) {
	if err := h.requireTasks(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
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
	tasks, err := h.svc.tasks.List(r.Context(), task.ListFilter{
		Module: q.Get("module"),
		Kind:   q.Get("kind"),
		Status: task.Status(q.Get("status")),
		Limit:  limit,
		Offset: offset,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.TaskInfo, len(tasks))
	for i, t := range tasks {
		out[i] = taskToAPI(t)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetTask(w http.ResponseWriter, r *http.Request) {
	if err := h.requireTasks(); err != nil {
		writeError(w, err)
		return
	}
	t, err := h.svc.tasks.Get(r.Context(), task.TaskID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, taskToAPI(t))
}

func (h *httpServer) handleListTaskLogs(w http.ResponseWriter, r *http.Request) {
	if err := h.requireTasks(); err != nil {
		writeError(w, err)
		return
	}
	limit, err := parseIntQuery(r, "limit")
	if err != nil {
		writeError(w, err)
		return
	}
	logs, err := h.svc.tasks.ListLogs(r.Context(), task.TaskID(r.PathValue("id")), limit)
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.TaskLogInfo, len(logs))
	for i, l := range logs {
		out[i] = taskLogToAPI(l)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleRetryTask(w http.ResponseWriter, r *http.Request) {
	if err := h.requireTasks(); err != nil {
		writeError(w, err)
		return
	}
	var req api.RetryTaskRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	t, err := h.svc.tasks.Retry(r.Context(), task.TaskID(r.PathValue("id")), task.RetryOptions{
		BypassDependency: req.BypassDependency,
		ResetAttempts:    req.ResetAttempts,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, taskToAPI(t))
}
