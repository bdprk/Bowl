package oss

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	DefaultPartSize              int64 = 8 << 20
	MinPartSize                  int64 = 5 << 20
	DefaultMultipartThreshold    int64 = 16 << 20
	DefaultUploadConcurrency           = 4
	DefaultDialTimeout                 = 15 * time.Second
	DefaultTLSHandshakeTimeout         = 10 * time.Second
	DefaultResponseHeaderTimeout       = 30 * time.Second
	DefaultIdleConnTimeout             = 90 * time.Second
	DefaultMaxIdleConns                = 128
	DefaultMaxIdleConnsPerHost         = 64
	DefaultAbortTimeout                = 15 * time.Second
)

type Config struct {
	Endpoint              string
	Region                string
	Bucket                string
	Prefix                string
	AccessKeyID           string
	SecretAccessKey       string
	SessionToken          string
	UsePathStyle          bool
	PartSize              int64
	MultipartThreshold    int64
	UploadConcurrency     int
	ResponseHeaderTimeout time.Duration
	HTTPClient            *http.Client
}

func (c Config) Validate() error {
	_, err := c.normalize()
	return err
}

func (c Config) normalize() (Config, error) {
	endpoint, err := normalizeEndpoint(c.Endpoint)
	if err != nil {
		return Config{}, err
	}
	c.Endpoint = endpoint

	if hasControlChar(c.Region) {
		return Config{}, fmt.Errorf("%w: region contains control characters", objectstore.ErrInvalidInput)
	}
	c.Region = strings.TrimSpace(c.Region)
	if c.Region == "" {
		return Config{}, fmt.Errorf("%w: region must not be empty", objectstore.ErrInvalidInput)
	}

	if hasControlChar(c.Bucket) {
		return Config{}, fmt.Errorf("%w: bucket %q contains control characters", objectstore.ErrInvalidInput, c.Bucket)
	}
	c.Bucket = strings.TrimSpace(c.Bucket)
	if c.Bucket == "" {
		return Config{}, fmt.Errorf("%w: bucket must not be empty", objectstore.ErrInvalidInput)
	}
	if strings.ContainsAny(c.Bucket, "/ \t\r\n") {
		return Config{}, fmt.Errorf("%w: bucket %q contains invalid characters", objectstore.ErrInvalidInput, c.Bucket)
	}

	if hasControlChar(c.Prefix) {
		return Config{}, fmt.Errorf("%w: prefix contains control characters", objectstore.ErrInvalidInput)
	}
	c.Prefix = strings.Trim(strings.TrimSpace(c.Prefix), "/")

	c.AccessKeyID = strings.TrimSpace(c.AccessKeyID)
	c.SecretAccessKey = strings.TrimSpace(c.SecretAccessKey)
	c.SessionToken = strings.TrimSpace(c.SessionToken)
	if (c.AccessKeyID == "") != (c.SecretAccessKey == "") {
		return Config{}, fmt.Errorf("%w: access key id and secret access key must both be set or both be empty", objectstore.ErrInvalidInput)
	}
	if c.SessionToken != "" && c.AccessKeyID == "" {
		return Config{}, fmt.Errorf("%w: session token requires access key id and secret access key", objectstore.ErrInvalidInput)
	}

	if c.PartSize == 0 {
		c.PartSize = DefaultPartSize
	} else if c.PartSize < MinPartSize {
		return Config{}, fmt.Errorf("%w: part size %d must be >= %d", objectstore.ErrInvalidInput, c.PartSize, MinPartSize)
	}

	if c.MultipartThreshold == 0 {
		c.MultipartThreshold = DefaultMultipartThreshold
	} else if c.MultipartThreshold < MinPartSize {
		return Config{}, fmt.Errorf("%w: multipart threshold %d must be >= %d", objectstore.ErrInvalidInput, c.MultipartThreshold, MinPartSize)
	}

	if c.UploadConcurrency == 0 {
		c.UploadConcurrency = DefaultUploadConcurrency
	} else if c.UploadConcurrency < 0 {
		return Config{}, fmt.Errorf("%w: upload concurrency %d must be non-negative", objectstore.ErrInvalidInput, c.UploadConcurrency)
	}

	if c.ResponseHeaderTimeout == 0 {
		c.ResponseHeaderTimeout = DefaultResponseHeaderTimeout
	} else if c.ResponseHeaderTimeout < 0 {
		return Config{}, fmt.Errorf("%w: response header timeout %s must be non-negative", objectstore.ErrInvalidInput, c.ResponseHeaderTimeout)
	}

	return c, nil
}

func normalizeEndpoint(raw string) (string, error) {
	if hasControlChar(raw) {
		return "", fmt.Errorf("%w: endpoint contains control characters", objectstore.ErrInvalidInput)
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: endpoint must not be empty", objectstore.ErrInvalidInput)
	}

	candidate := trimmed
	if !strings.Contains(candidate, "://") {
		candidate = "https://" + candidate
	}

	parsed, err := url.Parse(candidate)
	if err != nil {
		return "", fmt.Errorf("%w: invalid endpoint %q: %v", objectstore.ErrInvalidInput, raw, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("%w: unsupported endpoint scheme %q", objectstore.ErrInvalidInput, parsed.Scheme)
	}
	if parsed.Hostname() == "" || strings.ContainsAny(parsed.Host, " \t\r\n") {
		return "", fmt.Errorf("%w: endpoint %q has invalid host", objectstore.ErrInvalidInput, raw)
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("%w: endpoint %q must not contain userinfo, query, or fragment", objectstore.ErrInvalidInput, raw)
	}

	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return parsed.String(), nil
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}
