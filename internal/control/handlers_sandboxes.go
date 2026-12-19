package control

import (
	"fmt"
	"net/http"
	"slices"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/volume"
)

func (h *httpServer) requireSandboxes() error {
	if h.svc.sandboxes == nil {
		return fmt.Errorf("%w: sandbox manager is not configured", errUnsupported)
	}
	return nil
}

func inlineEgressFromAPI(p *api.InlineEgressPolicy) *egress.Policy {
	if p == nil {
		return nil
	}
	return &egress.Policy{
		DefaultAction:   egress.Action(p.DefaultAction),
		AllowDomains:    slices.Clone(p.AllowDomains),
		DenyDomains:     slices.Clone(p.DenyDomains),
		AllowCIDRs:      slices.Clone(p.AllowCIDRs),
		DenyCIDRs:       slices.Clone(p.DenyCIDRs),
		AllowedPorts:    slices.Clone(p.AllowedPorts),
		AllowPrivateIPs: p.AllowPrivateIPs,
	}
}

func inlineSecretsFromAPI(in []api.InlineSecretInput) []egress.InlineSecret {
	if len(in) == 0 {
		return nil
	}
	out := make([]egress.InlineSecret, len(in))
	for i, s := range in {
		out[i] = egress.InlineSecret{
			ID:           egress.SecretID(s.ID),
			Name:         s.Name,
			Placeholder:  s.Placeholder,
			Value:        s.Value,
			AllowedHosts: slices.Clone(s.AllowedHosts),
			HeaderNames:  slices.Clone(s.HeaderNames),
		}
	}
	return out
}

func ingressOptionsFromAPI(cfg *api.IngressConfig) *sandbox.IngressOptions {
	if cfg == nil {
		return nil
	}
	var secret []byte
	if cfg.AuthSecret != "" {
		secret = []byte(cfg.AuthSecret)
	}
	return &sandbox.IngressOptions{
		Public:         cfg.Public,
		AuthSecret:     secret,
		MaxConns:       cfg.MaxConns,
		MaxBytesPerSec: cfg.MaxBytesPerSec,
	}
}

func resolveIngressOptions(exposedPorts []uint16, cfg *api.IngressConfig) *sandbox.IngressOptions {
	if cfg != nil {
		return ingressOptionsFromAPI(cfg)
	}
	if len(exposedPorts) > 0 {
		return &sandbox.IngressOptions{}
	}
	return nil
}

func (h *httpServer) handleCreateSandbox(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateSandboxRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	opts := sandbox.CreateOptions{
		ID:             sandbox.SandboxID(req.ID),
		EgressPolicyID: egress.PolicyID(req.EgressPolicyID),
		InlineEgress:   inlineEgressFromAPI(req.InlineEgress),
		InlineSecrets:  inlineSecretsFromAPI(req.InlineSecrets),
		VCPUCount:      req.VCPUCount,
		MemSizeMiB:     req.MemSizeMiB,
		KernelImage:    req.KernelImage,
		KernelBootArgs: req.KernelBootArgs,
		AgentPort:      req.AgentPort,
		ExposedPorts:   slices.Clone(req.ExposedPorts),
		Ingress:        resolveIngressOptions(req.ExposedPorts, req.Ingress),
		Env:            req.Env,
	}
	if req.Existing != nil {
		opts.Existing = &sandbox.ExistingVolumeSpec{
			VolumeID: volume.VolumeID(req.Existing.VolumeID),
			Branch:   req.Existing.Branch,
			ReadOnly: req.Existing.ReadOnly,
		}
	}
	if req.NewVolume != nil {
		opts.NewVolume = &sandbox.NewRootfsVolumeSpec{
			ImageRef:   req.NewVolume.ImageRef,
			VolumeName: req.NewVolume.VolumeName,
			Quota: volume.Quota{
				MaxBytes: req.NewVolume.Quota.MaxBytes,
				MaxFiles: req.NewVolume.Quota.MaxFiles,
			},
			DefaultBranch: req.NewVolume.DefaultBranch,
			Message:       req.NewVolume.Message,
			Author:        req.NewVolume.Author,
		}
	}
	sb, err := h.svc.sandboxes.Create(r.Context(), opts)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sandboxToAPI(sb))
}

func (h *httpServer) handleListSandboxes(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	includeAll, err := parseBoolQuery(r, "all")
	if err != nil {
		writeError(w, err)
		return
	}
	sbs, err := h.svc.sandboxes.ListSandboxes(r.Context(), sandbox.ListOptions{
		IncludeStopped: includeAll,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.SandboxInfo, len(sbs))
	for i, sb := range sbs {
		out[i] = sandboxToAPI(sb)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetSandbox(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	sb, err := h.svc.sandboxes.Get(r.Context(), sandbox.SandboxID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sandboxToAPI(sb))
}

func (h *httpServer) handleDestroySandbox(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.sandboxes.Destroy(r.Context(), sandbox.SandboxID(r.PathValue("id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleExecSandbox(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.ExecRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	res, err := h.svc.sandboxes.Exec(r.Context(), sandbox.SandboxID(r.PathValue("id")), sandbox.ExecRequest{
		Command:   req.Command,
		Args:      req.Args,
		Env:       req.Env,
		WorkDir:   req.WorkDir,
		Stdin:     req.Stdin,
		TimeoutMs: req.TimeoutMs,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.ExecResponse{
		ExitCode: res.ExitCode,
		Stdout:   res.Stdout,
		Stderr:   res.Stderr,
		TimedOut: res.TimedOut,
	})
}

func (h *httpServer) handleCommitSandbox(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	wait, err := parseBoolQuery(r, "wait")
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.SandboxCommitRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	commit, err := h.svc.CommitSandbox(r.Context(), sandbox.SandboxID(r.PathValue("id")), req, wait)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, commit)
}

func (h *httpServer) handleForkSandbox(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.ForkSandboxRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	sb, err := h.svc.sandboxes.Fork(r.Context(), sandbox.SandboxID(r.PathValue("id")), sandbox.ForkOptions{
		NewBranch:        req.NewBranch,
		SandboxID:        sandbox.SandboxID(req.SandboxID),
		CommitBeforeFork: req.CommitBeforeFork,
		CommitOptions: sandbox.CommitOptions{
			Message: req.CommitMessage,
			Author:  req.CommitAuthor,
		},
		ReadOnly:       req.ReadOnly,
		EgressPolicyID: egress.PolicyID(req.EgressPolicyID),
		InlineEgress:   inlineEgressFromAPI(req.InlineEgress),
		InlineSecrets:  inlineSecretsFromAPI(req.InlineSecrets),
		VCPUCount:      req.VCPUCount,
		MemSizeMiB:     req.MemSizeMiB,
		KernelImage:    req.KernelImage,
		KernelBootArgs: req.KernelBootArgs,
		AgentPort:      req.AgentPort,
		ExposedPorts:   slices.Clone(req.ExposedPorts),
		Ingress:        resolveIngressOptions(req.ExposedPorts, req.Ingress),
		Env:            req.Env,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sandboxToAPI(sb))
}

func (h *httpServer) handleMintIngressToken(w http.ResponseWriter, r *http.Request) {
	if err := h.requireSandboxes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.IngressTokenRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	resp, err := h.svc.MintIngressToken(r.Context(), sandbox.SandboxID(r.PathValue("id")), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
