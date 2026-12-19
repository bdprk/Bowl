package client

import (
	"context"
	"net/http"
	"net/url"

	"github.com/starsrc/bowl/internal/control/api"
)

func (c *Client) PullImage(ctx context.Context, req api.PullImageRequest) (api.ImageInfo, error) {
	var out api.ImageInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/images/pull", nil, req, &out)
	return out, err
}

func (c *Client) ListImages(ctx context.Context) ([]api.ImageInfo, error) {
	var out []api.ImageInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/images", nil, nil, &out)
	return out, err
}

func (c *Client) InspectImage(ctx context.Context, ref, platform string) (api.ImageInfo, error) {
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if platform != "" {
		q.Set("platform", platform)
	}
	var out api.ImageInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/images/inspect", q, nil, &out)
	return out, err
}

func (c *Client) TagImage(ctx context.Context, req api.TagImageRequest) (api.ImageTagInfo, error) {
	var out api.ImageTagInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/images/tag", nil, req, &out)
	return out, err
}

func (c *Client) ListImageTags(ctx context.Context) ([]api.ImageTagInfo, error) {
	var out []api.ImageTagInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/images/tags", nil, nil, &out)
	return out, err
}

func (c *Client) RemoveImage(ctx context.Context, ref, platform string, force bool) (api.RemoveImageResponse, error) {
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if platform != "" {
		q.Set("platform", platform)
	}
	if force {
		q.Set("force", "true")
	}
	var out api.RemoveImageResponse
	err := c.doJSON(ctx, http.MethodDelete, "/v1/images", q, nil, &out)
	return out, err
}

func (c *Client) PruneImages(ctx context.Context) (api.PruneImagesResponse, error) {
	var out api.PruneImagesResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/images/prune", nil, nil, &out)
	return out, err
}
