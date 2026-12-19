package client

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/starsrc/bowl/internal/control/api"
)

type EgressAuditFilter struct {
	SandboxID string
	Decision  string
	Limit     int
	Offset    int
}

func (c *Client) CreateEgressPolicy(ctx context.Context, req api.CreateEgressPolicyRequest) (api.EgressPolicyInfo, error) {
	var out api.EgressPolicyInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/egress/policies", nil, req, &out)
	return out, err
}

func (c *Client) ListEgressPolicies(ctx context.Context) ([]api.EgressPolicyInfo, error) {
	var out []api.EgressPolicyInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/egress/policies", nil, nil, &out)
	return out, err
}

func (c *Client) GetEgressPolicy(ctx context.Context, id string) (api.EgressPolicyInfo, error) {
	if err := requireID("policy id", id); err != nil {
		return api.EgressPolicyInfo{}, err
	}
	var out api.EgressPolicyInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/egress/policies/"+url.PathEscape(id), nil, nil, &out)
	return out, err
}

func (c *Client) UpdateEgressPolicy(ctx context.Context, id string, req api.UpdateEgressPolicyRequest) (api.EgressPolicyInfo, error) {
	if err := requireID("policy id", id); err != nil {
		return api.EgressPolicyInfo{}, err
	}
	var out api.EgressPolicyInfo
	err := c.doJSON(ctx, http.MethodPut, "/v1/egress/policies/"+url.PathEscape(id), nil, req, &out)
	return out, err
}

func (c *Client) DeleteEgressPolicy(ctx context.Context, id string) error {
	if err := requireID("policy id", id); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/egress/policies/"+url.PathEscape(id), nil, nil, nil)
}

func (c *Client) BindEgressSecret(ctx context.Context, policyID, secretID string) error {
	if err := requireID("policy id", policyID); err != nil {
		return err
	}
	if err := requireID("secret id", secretID); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPost, "/v1/egress/policies/"+url.PathEscape(policyID)+"/secrets/"+url.PathEscape(secretID), nil, nil, nil)
}

func (c *Client) UnbindEgressSecret(ctx context.Context, policyID, secretID string) error {
	if err := requireID("policy id", policyID); err != nil {
		return err
	}
	if err := requireID("secret id", secretID); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/egress/policies/"+url.PathEscape(policyID)+"/secrets/"+url.PathEscape(secretID), nil, nil, nil)
}

func (c *Client) CreateEgressSecret(ctx context.Context, req api.CreateEgressSecretRequest) (api.EgressSecretInfo, error) {
	var out api.EgressSecretInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/egress/secrets", nil, req, &out)
	return out, err
}

func (c *Client) ListEgressSecrets(ctx context.Context) ([]api.EgressSecretInfo, error) {
	var out []api.EgressSecretInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/egress/secrets", nil, nil, &out)
	return out, err
}

func (c *Client) GetEgressSecret(ctx context.Context, id string) (api.EgressSecretInfo, error) {
	if err := requireID("secret id", id); err != nil {
		return api.EgressSecretInfo{}, err
	}
	var out api.EgressSecretInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/egress/secrets/"+url.PathEscape(id), nil, nil, &out)
	return out, err
}

func (c *Client) UpdateEgressSecret(ctx context.Context, id string, req api.UpdateEgressSecretRequest) (api.EgressSecretInfo, error) {
	if err := requireID("secret id", id); err != nil {
		return api.EgressSecretInfo{}, err
	}
	var out api.EgressSecretInfo
	err := c.doJSON(ctx, http.MethodPut, "/v1/egress/secrets/"+url.PathEscape(id), nil, req, &out)
	return out, err
}

func (c *Client) DeleteEgressSecret(ctx context.Context, id string) error {
	if err := requireID("secret id", id); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/egress/secrets/"+url.PathEscape(id), nil, nil, nil)
}

func (c *Client) ListEgressAudit(ctx context.Context, filter EgressAuditFilter) ([]api.EgressAuditEventInfo, error) {
	q := url.Values{}
	if filter.SandboxID != "" {
		q.Set("sandbox_id", filter.SandboxID)
	}
	if filter.Decision != "" {
		q.Set("decision", filter.Decision)
	}
	if filter.Limit > 0 {
		q.Set("limit", strconv.Itoa(filter.Limit))
	}
	if filter.Offset > 0 {
		q.Set("offset", strconv.Itoa(filter.Offset))
	}
	var out []api.EgressAuditEventInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/egress/audit", q, nil, &out)
	return out, err
}
