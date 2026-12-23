package hostuds

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	baseURL          = "http://hostmount"
	maxResponseBytes = 1 << 20
	dialTimeout      = 5 * time.Second
)

type Client struct {
	transport  *http.Transport
	httpClient *http.Client
}

func ResolveSocketPath(flagValue string) string {
	if trimmed := strings.TrimSpace(flagValue); trimmed != "" {
		return trimmed
	}
	if envVal := strings.TrimSpace(os.Getenv(EnvHostSocket)); envVal != "" {
		return envVal
	}
	return DefaultSocketPath
}

func NewClient(socketPath string) *Client {
	dialer := &net.Dialer{Timeout: dialTimeout}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{
		transport:  transport,
		httpClient: &http.Client{Transport: transport},
	}
}

func (c *Client) CloseIdleConnections() {
	if c == nil || c.transport == nil {
		return
	}
	c.transport.CloseIdleConnections()
}

func (c *Client) Mount(ctx context.Context, req MountRequest) (MountInfo, error) {
	var resp MountResponse
	if err := c.doJSON(ctx, http.MethodPost, PathMounts, req, &resp); err != nil {
		return MountInfo{}, err
	}
	return resp.Mount, nil
}

func (c *Client) Unmount(ctx context.Context, req UnmountRequest) (UnmountResponse, error) {
	var resp UnmountResponse
	if err := c.doJSON(ctx, http.MethodPost, PathUnmount, req, &resp); err != nil {
		return UnmountResponse{}, err
	}
	return resp, nil
}

func (c *Client) ListMounts(ctx context.Context) ([]MountInfo, error) {
	var resp ListMountsResponse
	if err := c.doJSON(ctx, http.MethodGet, PathMounts, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Mounts, nil
}

func (c *Client) AttachBlock(ctx context.Context, req BlkAttachRequest) (BlkDeviceInfo, error) {
	var resp BlkAttachResponse
	if err := c.doJSON(ctx, http.MethodPost, PathBlkAttach, req, &resp); err != nil {
		return BlkDeviceInfo{}, err
	}
	return resp.Device, nil
}

func (c *Client) DetachBlock(ctx context.Context, req BlkDetachRequest) (BlkDetachResponse, error) {
	var resp BlkDetachResponse
	if err := c.doJSON(ctx, http.MethodPost, PathBlkDetach, req, &resp); err != nil {
		return BlkDetachResponse{}, err
	}
	return resp, nil
}

func (c *Client) ListBlockDevices(ctx context.Context) ([]BlkDeviceInfo, error) {
	var resp BlkListDevicesResponse
	if err := c.doJSON(ctx, http.MethodGet, PathBlkDevices, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Devices, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	if c == nil || c.httpClient == nil {
		return errors.New("hostmount client is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var body io.Reader = http.NoBody
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal hostmount request: %w", err)
		}
		body = bytes.NewReader(raw)
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, baseURL+path, body)
	if err != nil {
		return fmt.Errorf("build hostmount request: %w", err)
	}
	if reqBody != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	httpReq.Header.Set("Accept", "application/json")

	httpResp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return err
	}
	defer httpResp.Body.Close()

	limited, err := io.ReadAll(io.LimitReader(httpResp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("read hostmount response: %w", err)
	}

	if httpResp.StatusCode < http.StatusOK || httpResp.StatusCode >= http.StatusMultipleChoices {
		apiErr := &APIError{StatusCode: httpResp.StatusCode}
		if json.Unmarshal(limited, apiErr) != nil || (apiErr.Code == "" && apiErr.Message == "") {
			apiErr.Code = statusToCode(httpResp.StatusCode)
			apiErr.Message = strings.TrimSpace(string(limited))
			if apiErr.Message == "" {
				apiErr.Message = http.StatusText(httpResp.StatusCode)
			}
		}
		return apiErr
	}

	payload := bytes.TrimSpace(limited)
	if len(payload) == 0 || bytes.Equal(payload, []byte("null")) {
		return fmt.Errorf("decode hostmount response for %s %s: missing JSON object (HTTP %d)", method, path, httpResp.StatusCode)
	}
	if err := json.Unmarshal(limited, respBody); err != nil {
		return fmt.Errorf("decode hostmount response: %w", err)
	}
	return nil
}

func statusToCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return CodeInvalidArgument
	case http.StatusForbidden:
		return CodePermissionDenied
	case http.StatusNotFound:
		return CodeNotFound
	case http.StatusConflict:
		return CodeBusy
	case http.StatusServiceUnavailable:
		return CodeNoDevice
	default:
		return CodeInternal
	}
}
