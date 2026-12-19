package client

import (
	"context"
	"net/http"
	"net/url"

	"github.com/starsrc/bowl/internal/control/api"
)

func (c *Client) CreateSandbox(ctx context.Context, req api.CreateSandboxRequest) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes", nil, req, &out)
	return out, err
}

func (c *Client) ListSandboxes(ctx context.Context, includeStopped bool) ([]api.SandboxInfo, error) {
	var q url.Values
	if includeStopped {
		q = url.Values{"all": {"true"}}
	}
	var out []api.SandboxInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes", q, nil, &out)
	return out, err
}

func (c *Client) GetSandbox(ctx context.Context, id string) (api.SandboxInfo, error) {
	if err := requireID("sandbox id", id); err != nil {
		return api.SandboxInfo{}, err
	}
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes/"+url.PathEscape(id), nil, nil, &out)
	return out, err
}

func (c *Client) DestroySandbox(ctx context.Context, id string) error {
	if err := requireID("sandbox id", id); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/sandboxes/"+url.PathEscape(id), nil, nil, nil)
}

func (c *Client) ExecSandbox(ctx context.Context, id string, req api.ExecRequest) (api.ExecResponse, error) {
	if err := requireID("sandbox id", id); err != nil {
		return api.ExecResponse{}, err
	}
	var out api.ExecResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/exec", nil, req, &out)
	return out, err
}

func (c *Client) CommitSandbox(ctx context.Context, id string, req api.SandboxCommitRequest, wait bool) (api.CommitInfo, error) {
	if err := requireID("sandbox id", id); err != nil {
		return api.CommitInfo{}, err
	}
	var q url.Values
	if wait {
		q = url.Values{"wait": {"true"}}
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/commit", q, req, &out)
	return out, err
}

func (c *Client) ForkSandbox(ctx context.Context, id string, req api.ForkSandboxRequest) (api.SandboxInfo, error) {
	if err := requireID("sandbox id", id); err != nil {
		return api.SandboxInfo{}, err
	}
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/fork", nil, req, &out)
	return out, err
}

func (c *Client) MintIngressToken(ctx context.Context, id string, req api.IngressTokenRequest) (api.IngressTokenResponse, error) {
	if err := requireID("sandbox id", id); err != nil {
		return api.IngressTokenResponse{}, err
	}
	var out api.IngressTokenResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/ingress-token", nil, req, &out)
	return out, err
}
