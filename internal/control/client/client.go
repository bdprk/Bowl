package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
)

const (
	DefaultSocketPath = "/tmp/bowl/bowld.sock"
	maxErrorBodyBytes = 1 << 20
)

type Options struct {
	BaseURL    string
	SocketPath string
	HTTPClient *http.Client
}

type Client struct {
	baseURL    string
	httpClient *http.Client
}

type APIError struct {
	StatusCode int
	Code       string
	Message    string
	Errno      string
	Conflicts  []api.MergeConflict
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code != "" && e.Message != "" {
		return fmt.Sprintf("%s (HTTP %d): %s", e.Code, e.StatusCode, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
	}
	if e.Code != "" {
		return fmt.Sprintf("%s (HTTP %d)", e.Code, e.StatusCode)
	}
	return fmt.Sprintf("HTTP %d", e.StatusCode)
}

func New(opts Options) (*Client, error) {
	baseURL := strings.TrimSpace(opts.BaseURL)
	socketPath := strings.TrimSpace(opts.SocketPath)

	if baseURL != "" {
		u, err := url.Parse(baseURL)
		if err != nil {
			return nil, fmt.Errorf("client: invalid base URL %q: %w", baseURL, err)
		}
		if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("client: base URL must use http or https with a host: %q", baseURL)
		}
		hc := opts.HTTPClient
		if hc == nil {
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.MaxIdleConns = 128
			tr.MaxIdleConnsPerHost = 64
			hc = &http.Client{Transport: tr}
		}
		return &Client{
			baseURL:    strings.TrimRight(baseURL, "/"),
			httpClient: hc,
		}, nil
	}

	if socketPath == "" {
		return nil, errors.New("client: either BaseURL or SocketPath must be set")
	}

	dialer := &net.Dialer{}
	var tr *http.Transport
	if opts.HTTPClient != nil {
		if existing, ok := opts.HTTPClient.Transport.(*http.Transport); ok && existing != nil {
			tr = existing.Clone()
		}
	}
	if tr == nil {
		tr = http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConns = 128
		tr.MaxIdleConnsPerHost = 64
	}
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, "unix", socketPath)
	}
	tr.Proxy = nil

	var hc *http.Client
	if opts.HTTPClient != nil {
		cloned := *opts.HTTPClient
		cloned.Transport = tr
		hc = &cloned
	} else {
		hc = &http.Client{Transport: tr}
	}

	return &Client{
		baseURL:    "http://unix",
		httpClient: hc,
	}, nil
}

func (c *Client) buildURL(path string, query url.Values) string {
	u := c.baseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

func (c *Client) doJSON(ctx context.Context, method, path string, query url.Values, reqBody any, respBody any) error {
	if ctx == nil {
		return errors.New("client: nil context")
	}
	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("client: marshal request: %w", err)
		}
		body = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.buildURL(path, query), body)
	if err != nil {
		return fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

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
	if respBody == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(respBody); err != nil {
		return fmt.Errorf("client: decode response: %w", err)
	}
	return nil
}

func decodeAPIError(resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	var env api.ErrorResponse
	if len(data) > 0 && json.Unmarshal(data, &env) == nil {
		if env.Error.Code != "" || env.Error.Message != "" || env.Error.Errno != "" || len(env.Error.Conflicts) > 0 {
			return &APIError{
				StatusCode: resp.StatusCode,
				Code:       env.Error.Code,
				Message:    env.Error.Message,
				Errno:      env.Error.Errno,
				Conflicts:  env.Error.Conflicts,
			}
		}
	}
	msg := strings.TrimSpace(string(data))
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	return &APIError{
		StatusCode: resp.StatusCode,
		Code:       api.CodeInternal,
		Message:    msg,
	}
}

func requireID(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("client: %s must not be empty", name)
	}
	return nil
}
