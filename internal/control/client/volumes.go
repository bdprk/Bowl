package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/starsrc/bowl/internal/control/api"
)

func (c *Client) CreateVolume(ctx context.Context, req api.CreateVolumeRequest, wait bool) (api.CreateVolumeResponse, error) {
	var q url.Values
	if wait {
		q = url.Values{"wait": {"true"}}
	}
	var out api.CreateVolumeResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes", q, req, &out)
	return out, err
}

func (c *Client) ListVolumes(ctx context.Context) ([]api.VolumeInfo, error) {
	var out []api.VolumeInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes", nil, nil, &out)
	return out, err
}

func (c *Client) GetVolume(ctx context.Context, id string) (api.VolumeInfo, error) {
	if err := requireID("volume id", id); err != nil {
		return api.VolumeInfo{}, err
	}
	var out api.VolumeInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(id), nil, nil, &out)
	return out, err
}

func (c *Client) UpdateVolumeQuota(ctx context.Context, id string, req api.UpdateQuotaRequest) (api.VolumeInfo, error) {
	if err := requireID("volume id", id); err != nil {
		return api.VolumeInfo{}, err
	}
	var out api.VolumeInfo
	err := c.doJSON(ctx, http.MethodPatch, "/v1/volumes/"+url.PathEscape(id)+"/quota", nil, req, &out)
	return out, err
}

func (c *Client) DeleteVolume(ctx context.Context, id string) error {
	if err := requireID("volume id", id); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(id), nil, nil, nil)
}

func (c *Client) CreateBranch(ctx context.Context, volID string, req api.CreateBranchRequest) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/branches", nil, req, &out)
	return out, err
}

func (c *Client) ListBranches(ctx context.Context, volID string) ([]api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	var out []api.BranchInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/branches", nil, nil, &out)
	return out, err
}

func (c *Client) GetBranch(ctx context.Context, volID, name string) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	q := url.Values{}
	if name != "" {
		q.Set("name", name)
	}
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/branch", q, nil, &out)
	return out, err
}

func (c *Client) DeleteBranch(ctx context.Context, volID, name string) error {
	if err := requireID("volume id", volID); err != nil {
		return err
	}
	q := url.Values{}
	if name != "" {
		q.Set("name", name)
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/branch", q, nil, nil)
}

func (c *Client) ResetBranch(ctx context.Context, volID string, req api.ResetBranchRequest) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/branch/reset", nil, req, &out)
	return out, err
}

func (c *Client) DiscardUpper(ctx context.Context, volID string, req api.DiscardUpperRequest) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/branch/discard", nil, req, &out)
	return out, err
}

func (c *Client) CommitVolume(ctx context.Context, volID string, req api.CommitRequest, wait bool) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	var q url.Values
	if wait {
		q = url.Values{"wait": {"true"}}
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/commit", q, req, &out)
	return out, err
}

func (c *Client) GetCommit(ctx context.Context, volID, commitID string) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	if err := requireID("commit id", commitID); err != nil {
		return api.CommitInfo{}, err
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/commits/"+url.PathEscape(commitID), nil, nil, &out)
	return out, err
}

func (c *Client) WaitCommitReady(ctx context.Context, volID, commitID string) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	if err := requireID("commit id", commitID); err != nil {
		return api.CommitInfo{}, err
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/commits/"+url.PathEscape(commitID)+"/wait", nil, nil, &out)
	return out, err
}

func (c *Client) RetryCommitCache(ctx context.Context, volID, commitID string, req api.RetryCommitCacheRequest) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	if err := requireID("commit id", commitID); err != nil {
		return api.CommitInfo{}, err
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/commits/"+url.PathEscape(commitID)+"/retry-cache", nil, req, &out)
	return out, err
}

func (c *Client) LogCommits(ctx context.Context, volID, ref string, limit, offset int) ([]api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		q.Set("offset", strconv.Itoa(offset))
	}
	var out []api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/log", q, nil, &out)
	return out, err
}

func (c *Client) ResolveRef(ctx context.Context, volID, ref string) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/resolve", q, nil, &out)
	return out, err
}

func (c *Client) CreateTag(ctx context.Context, volID string, req api.CreateTagRequest) (api.TagInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.TagInfo{}, err
	}
	var out api.TagInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/tags", nil, req, &out)
	return out, err
}

func (c *Client) ListTags(ctx context.Context, volID string) ([]api.TagInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	var out []api.TagInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/tags", nil, nil, &out)
	return out, err
}

func (c *Client) GetTag(ctx context.Context, volID, name string) (api.TagInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.TagInfo{}, err
	}
	q := url.Values{}
	if name != "" {
		q.Set("name", name)
	}
	var out api.TagInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/tag", q, nil, &out)
	return out, err
}

func (c *Client) DeleteTag(ctx context.Context, volID, name string) error {
	if err := requireID("volume id", volID); err != nil {
		return err
	}
	q := url.Values{}
	if name != "" {
		q.Set("name", name)
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/tag", q, nil, nil)
}

func (c *Client) DiffVolume(ctx context.Context, volID, baseRef, targetRef, subpath string) ([]api.DiffEntryInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if baseRef != "" {
		q.Set("base", baseRef)
	}
	if targetRef != "" {
		q.Set("target", targetRef)
	}
	if subpath != "" {
		q.Set("subpath", subpath)
	}
	var out []api.DiffEntryInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/diff", q, nil, &out)
	return out, err
}

func (c *Client) MergeVolume(ctx context.Context, volID string, req api.MergeRequest, wait bool) (api.MergeResponse, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.MergeResponse{}, err
	}
	var q url.Values
	if wait {
		q = url.Values{"wait": {"true"}}
	}
	var out api.MergeResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/merge", q, req, &out)
	return out, err
}

func (c *Client) StatPath(ctx context.Context, volID, ref, path string) (api.FileAttrInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.FileAttrInfo{}, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if path != "" {
		q.Set("path", path)
	}
	var out api.FileAttrInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/fs/stat", q, nil, &out)
	return out, err
}

func (c *Client) ReadDir(ctx context.Context, volID, ref, path string) ([]api.DirEntryInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if path != "" {
		q.Set("path", path)
	}
	var out []api.DirEntryInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/fs/ls", q, nil, &out)
	return out, err
}

func (c *Client) ReadFile(ctx context.Context, volID, ref, path string) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, errors.New("client: nil context")
	}
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if path != "" {
		q.Set("path", path)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), nil)
	if err != nil {
		return nil, fmt.Errorf("client: build request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		return nil, decodeAPIError(resp)
	}
	return resp.Body, nil
}

func (c *Client) WriteFile(ctx context.Context, volID, branch, path string, mode uint32, body io.Reader) error {
	if ctx == nil {
		return errors.New("client: nil context")
	}
	if err := requireID("volume id", volID); err != nil {
		return err
	}
	q := url.Values{}
	if branch != "" {
		q.Set("branch", branch)
	}
	if path != "" {
		q.Set("path", path)
	}
	if mode != 0 {
		q.Set("mode", fmt.Sprintf("0%o", mode))
	}
	if body == nil {
		body = http.NoBody
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), body)
	if err != nil {
		return fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 400 {
		return decodeAPIError(resp)
	}
	return nil
}

func (c *Client) DeletePath(ctx context.Context, volID, branch, path string) error {
	if err := requireID("volume id", volID); err != nil {
		return err
	}
	q := url.Values{}
	if branch != "" {
		q.Set("branch", branch)
	}
	if path != "" {
		q.Set("path", path)
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/fs/path", q, nil, nil)
}

func (c *Client) ListMounts(ctx context.Context, volID string) ([]api.MountInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	var out []api.MountInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/mounts", nil, nil, &out)
	return out, err
}
