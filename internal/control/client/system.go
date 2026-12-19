package client

import (
	"context"
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
)

func (c *Client) Health(ctx context.Context) (api.HealthResponse, error) {
	var out api.HealthResponse
	err := c.doJSON(ctx, http.MethodGet, "/v1/health", nil, nil, &out)
	return out, err
}

func (c *Client) GC(ctx context.Context) (api.GCResponse, error) {
	var out api.GCResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/gc", nil, nil, &out)
	return out, err
}
