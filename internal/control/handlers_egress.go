package control

import (
	"fmt"
	"net/http"
	"slices"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func (h *httpServer) requireEgress() error {
	if h.svc.egress == nil {
		return fmt.Errorf("%w: egress manager is not configured", errUnsupported)
	}
	return nil
}

func (h *httpServer) handleCreateEgressPolicy(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateEgressPolicyRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	var secretIDs []egress.SecretID
	if len(req.SecretIDs) > 0 {
		secretIDs = make([]egress.SecretID, len(req.SecretIDs))
		for i, id := range req.SecretIDs {
			secretIDs[i] = egress.SecretID(id)
		}
	}
	p, err := h.svc.egress.CreatePolicy(r.Context(), egress.CreatePolicyOptions{
		ID:              egress.PolicyID(req.ID),
		Name:            req.Name,
		DefaultAction:   egress.Action(req.DefaultAction),
		AllowDomains:    slices.Clone(req.AllowDomains),
		DenyDomains:     slices.Clone(req.DenyDomains),
		AllowCIDRs:      slices.Clone(req.AllowCIDRs),
		DenyCIDRs:       slices.Clone(req.DenyCIDRs),
		AllowedPorts:    slices.Clone(req.AllowedPorts),
		AllowPrivateIPs: req.AllowPrivateIPs,
		SecretIDs:       secretIDs,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, egressPolicyToAPI(p))
}

func (h *httpServer) handleListEgressPolicies(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	policies, err := h.svc.egress.ListPolicies(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.EgressPolicyInfo, len(policies))
	for i, p := range policies {
		out[i] = egressPolicyToAPI(p)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetEgressPolicy(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	p, err := h.svc.egress.GetPolicy(r.Context(), egress.PolicyID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, egressPolicyToAPI(p))
}

func (h *httpServer) handleUpdateEgressPolicy(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	var req api.UpdateEgressPolicyRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	p, err := h.svc.egress.UpdatePolicy(r.Context(), egress.PolicyID(r.PathValue("id")), egress.UpdatePolicyOptions{
		Name:            req.Name,
		DefaultAction:   egress.Action(req.DefaultAction),
		AllowDomains:    slices.Clone(req.AllowDomains),
		DenyDomains:     slices.Clone(req.DenyDomains),
		AllowCIDRs:      slices.Clone(req.AllowCIDRs),
		DenyCIDRs:       slices.Clone(req.DenyCIDRs),
		AllowedPorts:    slices.Clone(req.AllowedPorts),
		AllowPrivateIPs: req.AllowPrivateIPs,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, egressPolicyToAPI(p))
}

func (h *httpServer) handleDeleteEgressPolicy(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.egress.DeletePolicy(r.Context(), egress.PolicyID(r.PathValue("id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleBindEgressSecret(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.egress.BindSecret(r.Context(), egress.PolicyID(r.PathValue("id")), egress.SecretID(r.PathValue("secret_id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleUnbindEgressSecret(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.egress.UnbindSecret(r.Context(), egress.PolicyID(r.PathValue("id")), egress.SecretID(r.PathValue("secret_id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleCreateEgressSecret(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateEgressSecretRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	sec, err := h.svc.egress.CreateSecret(r.Context(), egress.CreateSecretOptions{
		ID:           egress.SecretID(req.ID),
		Name:         req.Name,
		Placeholder:  req.Placeholder,
		Value:        req.Value,
		AllowedHosts: slices.Clone(req.AllowedHosts),
		HeaderNames:  slices.Clone(req.HeaderNames),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, egressSecretToAPI(sec))
}

func (h *httpServer) handleListEgressSecrets(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	secrets, err := h.svc.egress.ListSecrets(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.EgressSecretInfo, len(secrets))
	for i, s := range secrets {
		out[i] = egressSecretToAPI(s)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetEgressSecret(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	sec, err := h.svc.egress.GetSecret(r.Context(), egress.SecretID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, egressSecretToAPI(sec))
}

func (h *httpServer) handleUpdateEgressSecret(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	var req api.UpdateEgressSecretRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	sec, err := h.svc.egress.UpdateSecret(r.Context(), egress.SecretID(r.PathValue("id")), egress.UpdateSecretOptions{
		Name:         req.Name,
		Placeholder:  req.Placeholder,
		Value:        req.Value,
		AllowedHosts: slices.Clone(req.AllowedHosts),
		HeaderNames:  slices.Clone(req.HeaderNames),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, egressSecretToAPI(sec))
}

func (h *httpServer) handleDeleteEgressSecret(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.egress.DeleteSecret(r.Context(), egress.SecretID(r.PathValue("id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleListEgressAudit(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEgress(); err != nil {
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
	events, err := h.svc.egress.ListAuditEvents(r.Context(), egress.AuditFilter{
		SandboxID: q.Get("sandbox_id"),
		Decision:  egress.Action(q.Get("decision")),
		Limit:     limit,
		Offset:    offset,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.EgressAuditEventInfo, len(events))
	for i, ev := range events {
		out[i] = egressAuditToAPI(ev)
	}
	writeJSON(w, http.StatusOK, out)
}
