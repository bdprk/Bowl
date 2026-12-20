package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/starsrc/bowl/internal/control/api"
)

func mountBasePath(volID, mountID string) (string, error) {
	if err := requireID("volume id", volID); err != nil {
		return "", err
	}
	if err := requireID("mount id", mountID); err != nil {
		return "", err
	}
	return "/v1/volumes/" + url.PathEscape(volID) + "/mounts/" + url.PathEscape(mountID), nil
}

func (c *Client) AcquireMount(ctx context.Context, volID string, req api.AcquireMountRequest) (api.MountInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.MountInfo{}, err
	}
	var out api.MountInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/mounts", nil, req, &out)
	return out, err
}

func (c *Client) HeartbeatMount(ctx context.Context, volID, mountID string, req api.HeartbeatMountRequest) (api.MountInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.MountInfo{}, err
	}
	var out api.MountInfo
	err = c.doJSON(ctx, http.MethodPost, base+"/heartbeat", nil, req, &out)
	return out, err
}

func (c *Client) ReleaseMount(ctx context.Context, volID, mountID string) error {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, base, nil, nil, nil)
}

func (c *Client) MountStatFS(ctx context.Context, volID, mountID string) (api.MountStatFSResponse, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.MountStatFSResponse{}, err
	}
	var out api.MountStatFSResponse
	err = c.doJSON(ctx, http.MethodGet, base+"/fs/statfs", nil, nil, &out)
	return out, err
}

func (c *Client) MountLookup(ctx context.Context, volID, mountID string, dirIno uint64, name string) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	q := url.Values{}
	q.Set("dir_ino", strconv.FormatUint(dirIno, 10))
	q.Set("name", name)
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodGet, base+"/fs/lookup", q, nil, &out)
	return out, err
}

func (c *Client) MountGetAttr(ctx context.Context, volID, mountID string, ino uint64) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodGet, base+"/fs/attr", q, nil, &out)
	return out, err
}

func (c *Client) MountSetAttr(ctx context.Context, volID, mountID string, req api.MountSetAttrRequest) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodPatch, base+"/fs/attr", nil, req, &out)
	return out, err
}

func (c *Client) MountReadDir(ctx context.Context, volID, mountID string, dirIno uint64) ([]api.DirEntryInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Set("dir_ino", strconv.FormatUint(dirIno, 10))
	var out []api.DirEntryInfo
	err = c.doJSON(ctx, http.MethodGet, base+"/fs/readdir", q, nil, &out)
	return out, err
}

func (c *Client) MountReadLink(ctx context.Context, volID, mountID string, ino uint64) (string, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return "", err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	var out api.MountReadLinkResponse
	err = c.doJSON(ctx, http.MethodGet, base+"/fs/readlink", q, nil, &out)
	return out.Target, err
}

func (c *Client) MountCreate(ctx context.Context, volID, mountID string, req api.MountCreateRequest) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodPost, base+"/fs/create", nil, req, &out)
	return out, err
}

func (c *Client) MountMkdir(ctx context.Context, volID, mountID string, req api.MountCreateRequest) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodPost, base+"/fs/mkdir", nil, req, &out)
	return out, err
}

func (c *Client) MountSymlink(ctx context.Context, volID, mountID string, req api.MountCreateRequest) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodPost, base+"/fs/symlink", nil, req, &out)
	return out, err
}

func (c *Client) MountMknod(ctx context.Context, volID, mountID string, req api.MountCreateRequest) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodPost, base+"/fs/mknod", nil, req, &out)
	return out, err
}

func (c *Client) MountLink(ctx context.Context, volID, mountID string, req api.MountLinkRequest) (api.FileAttrInfo, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err = c.doJSON(ctx, http.MethodPost, base+"/fs/link", nil, req, &out)
	return out, err
}

func (c *Client) MountUnlink(ctx context.Context, volID, mountID string, req api.MountEntryRequest) error {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPost, base+"/fs/unlink", nil, req, nil)
}

func (c *Client) MountRmdir(ctx context.Context, volID, mountID string, req api.MountEntryRequest) error {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPost, base+"/fs/rmdir", nil, req, nil)
}

func (c *Client) MountRename(ctx context.Context, volID, mountID string, req api.MountRenameRequest) error {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPost, base+"/fs/rename", nil, req, nil)
}

func (c *Client) MountReadData(ctx context.Context, volID, mountID string, ino uint64, dst []byte, offset int64) (int, error) {
	if ctx == nil {
		return 0, errors.New("client: nil context")
	}
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return 0, err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	q.Set("offset", strconv.FormatInt(offset, 10))
	q.Set("size", strconv.Itoa(len(dst)))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL(base+"/fs/data", q), nil)
	if err != nil {
		return 0, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Accept", "application/octet-stream, application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 400 {
		return 0, decodeAPIError(resp)
	}
	n, err := io.ReadFull(resp.Body, dst)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return n, nil
	}
	return n, err
}

func (c *Client) MountWriteData(ctx context.Context, volID, mountID string, ino uint64, data []byte, offset int64) (int, error) {
	if ctx == nil {
		return 0, errors.New("client: nil context")
	}
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return 0, err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	q.Set("offset", strconv.FormatInt(offset, 10))

	var body io.Reader = http.NoBody
	if len(data) > 0 {
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.buildURL(base+"/fs/data", q), body)
	if err != nil {
		return 0, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 400 {
		return 0, decodeAPIError(resp)
	}
	var out api.MountWriteDataResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, fmt.Errorf("client: decode response: %w", err)
	}
	return out.Written, nil
}

func (c *Client) MountSync(ctx context.Context, volID, mountID string) error {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPost, base+"/fs/sync", nil, nil, nil)
}

func (c *Client) MountGetXattr(ctx context.Context, volID, mountID string, ino uint64, name string) ([]byte, error) {
	if ctx == nil {
		return nil, errors.New("client: nil context")
	}
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	q.Set("name", name)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL(base+"/fs/xattr", q), nil)
	if err != nil {
		return nil, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Accept", "application/octet-stream, application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 400 {
		return nil, decodeAPIError(resp)
	}
	return io.ReadAll(resp.Body)
}

func (c *Client) MountListXattr(ctx context.Context, volID, mountID string, ino uint64) ([]string, error) {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	var out api.MountListXattrResponse
	err = c.doJSON(ctx, http.MethodGet, base+"/fs/xattrs", q, nil, &out)
	return out.Names, err
}

func (c *Client) MountSetXattr(ctx context.Context, volID, mountID string, ino uint64, name string, value []byte, flags int) error {
	if ctx == nil {
		return errors.New("client: nil context")
	}
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	q.Set("name", name)
	q.Set("flags", strconv.Itoa(flags))

	var body io.Reader = http.NoBody
	if len(value) > 0 {
		body = bytes.NewReader(value)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.buildURL(base+"/fs/xattr", q), body)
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

func (c *Client) MountRemoveXattr(ctx context.Context, volID, mountID string, ino uint64, name string) error {
	base, err := mountBasePath(volID, mountID)
	if err != nil {
		return err
	}
	q := url.Values{}
	q.Set("ino", strconv.FormatUint(ino, 10))
	q.Set("name", name)
	return c.doJSON(ctx, http.MethodDelete, base+"/fs/xattr", q, nil, nil)
}
