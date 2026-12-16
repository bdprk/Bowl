package oss_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/backend"
	"github.com/starsrc/bowl/internal/objectstore/backend/oss"
)

type fakeS3Object struct {
	data []byte
	etag string
	meta map[string]string
}

type fakeS3Part struct {
	data []byte
	etag string
}

type fakeS3Upload struct {
	bucket string
	key    string
	meta   map[string]string
	parts  map[int32]fakeS3Part
}

type fakeS3Server struct {
	srv *httptest.Server

	mu                 sync.Mutex
	virtualBaseHost    string
	deleteMissingAs404 bool
	objects            map[string]fakeS3Object
	uploads            map[string]*fakeS3Upload
	abortedUploads     map[string]bool
	uploadSeq          int64
	singlePutCount     int64
	createMultipartCnt int64
	uploadPartCount    int64
	completeCount      int64
	abortCount         int64
	headerViolations   []string
	observedHosts      []string
	observedPaths      []string
	inFlightParts      int64
	maxInFlightParts   int64
	onRequest          func(w http.ResponseWriter, r *http.Request) bool
	onUploadPart       func(w http.ResponseWriter, r *http.Request, partNum int32, uploadID string) bool
}

func newFakeS3Server(virtualBaseHost string) *fakeS3Server {
	s := &fakeS3Server{
		virtualBaseHost: virtualBaseHost,
		objects:         make(map[string]fakeS3Object),
		uploads:         make(map[string]*fakeS3Upload),
		abortedUploads:  make(map[string]bool),
	}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	return s
}

func (s *fakeS3Server) Close() {
	s.srv.Close()
}

func (s *fakeS3Server) URL() string {
	return s.srv.URL
}

func (s *fakeS3Server) Addr() string {
	return s.srv.Listener.Addr().String()
}

func (s *fakeS3Server) storageKey(bucket, key string) string {
	return bucket + "/" + key
}

func (s *fakeS3Server) parseBucketAndKey(r *http.Request) (string, string, bool) {
	hostNoPort := r.Host
	if h, _, err := net.SplitHostPort(r.Host); err == nil {
		hostNoPort = h
	}
	if s.virtualBaseHost != "" {
		suffix := "." + strings.ToLower(s.virtualBaseHost)
		lowerHost := strings.ToLower(hostNoPort)
		if strings.HasSuffix(lowerHost, suffix) {
			bucket := strings.TrimSuffix(lowerHost, suffix)
			key := strings.TrimPrefix(r.URL.Path, "/")
			if bucket != "" && key != "" {
				return bucket, key, true
			}
		}
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, ok := strings.Cut(trimmed, "/")
	if !ok || bucket == "" || key == "" {
		return "", "", false
	}
	return bucket, key, true
}

func (s *fakeS3Server) checkForbiddenUploadHeaders(r *http.Request, op string) bool {
	var violations []string
	if v := r.Header.Get("X-Amz-Checksum-Crc32"); v != "" {
		violations = append(violations, fmt.Sprintf("%s sent X-Amz-Checksum-Crc32=%s", op, v))
	}
	if v := r.Header.Get("X-Amz-Sdk-Checksum-Algorithm"); v != "" {
		violations = append(violations, fmt.Sprintf("%s sent X-Amz-Sdk-Checksum-Algorithm=%s", op, v))
	}
	if v := r.Header.Get("X-Amz-Trailer"); v != "" {
		violations = append(violations, fmt.Sprintf("%s sent X-Amz-Trailer=%s", op, v))
	}
	if v := r.Header.Get("Content-Encoding"); strings.Contains(strings.ToLower(v), "aws-chunked") {
		violations = append(violations, fmt.Sprintf("%s sent Content-Encoding=%s", op, v))
	}
	if v := r.Header.Get("X-Amz-Content-Sha256"); strings.HasPrefix(v, "STREAMING-") {
		violations = append(violations, fmt.Sprintf("%s sent X-Amz-Content-Sha256=%s", op, v))
	}
	if len(violations) == 0 {
		return true
	}
	s.mu.Lock()
	s.headerViolations = append(s.headerViolations, violations...)
	s.mu.Unlock()
	return false
}

func (s *fakeS3Server) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.observedHosts = append(s.observedHosts, r.Host)
	s.observedPaths = append(s.observedPaths, r.URL.Path)
	hook := s.onRequest
	s.mu.Unlock()

	if hook != nil && hook(w, r) {
		return
	}

	bucket, key, ok := s.parseBucketAndKey(r)
	if !ok {
		writeS3Error(w, http.StatusBadRequest, "InvalidURI", "could not parse bucket and key")
		return
	}

	q := r.URL.Query()
	switch r.Method {
	case http.MethodHead:
		s.handleHead(w, bucket, key)
	case http.MethodGet:
		s.handleGet(w, r, bucket, key)
	case http.MethodPut:
		if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleUploadPart(w, r, bucket, key, uploadID, q.Get("partNumber"))
			return
		}
		s.handlePutObject(w, r, bucket, key)
	case http.MethodPost:
		if q.Has("uploads") {
			s.handleCreateMultipart(w, r, bucket, key)
			return
		}
		if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleCompleteMultipart(w, r, bucket, key, uploadID)
			return
		}
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "unsupported POST")
	case http.MethodDelete:
		if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleAbortMultipart(w, bucket, key, uploadID)
			return
		}
		s.handleDeleteObject(w, bucket, key)
	default:
		writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "method not allowed")
	}
}

func (s *fakeS3Server) handleHead(w http.ResponseWriter, bucket, key string) {
	s.mu.Lock()
	obj, ok := s.objects[s.storageKey(bucket, key)]
	s.mu.Unlock()

	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	for mk, mv := range obj.meta {
		w.Header().Set("X-Amz-Meta-"+mk, mv)
	}
	w.Header().Set("ETag", obj.etag)
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.WriteHeader(http.StatusOK)
}

func (s *fakeS3Server) handleGet(w http.ResponseWriter, r *http.Request, bucket, key string) {
	s.mu.Lock()
	obj, ok := s.objects[s.storageKey(bucket, key)]
	s.mu.Unlock()

	if !ok {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}

	for mk, mv := range obj.meta {
		w.Header().Set("X-Amz-Meta-"+mk, mv)
	}
	w.Header().Set("ETag", obj.etag)

	rangeHdr := r.Header.Get("Range")
	if rangeHdr == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)
		return
	}

	if !strings.HasPrefix(rangeHdr, "bytes=") {
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "invalid range header")
		return
	}
	spec := strings.TrimPrefix(rangeHdr, "bytes=")
	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "invalid range format")
		return
	}
	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 {
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "invalid range start")
		return
	}
	end, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < start {
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "invalid range end")
		return
	}

	total := int64(len(obj.data))
	if total == 0 || start >= total {
		writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable")
		return
	}
	if end >= total {
		end = total - 1
	}

	chunk := obj.data[start : end+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
	w.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(chunk)
}

func (s *fakeS3Server) handlePutObject(w http.ResponseWriter, r *http.Request, bucket, key string) {
	if !s.checkForbiddenUploadHeaders(r, "PutObject") {
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "forbidden checksum or chunked header")
		return
	}

	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error())
		return
	}

	sum := md5.Sum(data)
	etag := `"` + hex.EncodeToString(sum[:]) + `"`
	meta := extractAmzMetadata(r.Header)

	s.mu.Lock()
	s.objects[s.storageKey(bucket, key)] = fakeS3Object{
		data: data,
		etag: etag,
		meta: meta,
	}
	s.singlePutCount++
	s.mu.Unlock()

	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
}

func (s *fakeS3Server) handleCreateMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) {
	meta := extractAmzMetadata(r.Header)

	s.mu.Lock()
	s.uploadSeq++
	uploadID := fmt.Sprintf("upload-%d", s.uploadSeq)
	s.uploads[uploadID] = &fakeS3Upload{
		bucket: bucket,
		key:    key,
		meta:   meta,
		parts:  make(map[int32]fakeS3Part),
	}
	s.createMultipartCnt++
	s.mu.Unlock()

	type initResult struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		UploadID string   `xml:"UploadId"`
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(initResult{
		Bucket:   bucket,
		Key:      key,
		UploadID: uploadID,
	})
}

func (s *fakeS3Server) handleUploadPart(w http.ResponseWriter, r *http.Request, bucket, key, uploadID, partNumStr string) {
	if !s.checkForbiddenUploadHeaders(r, "UploadPart") {
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "forbidden checksum or chunked header")
		return
	}

	partNum64, err := strconv.ParseInt(partNumStr, 10, 32)
	if err != nil || partNum64 < 1 || partNum64 > 10000 {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "invalid partNumber")
		return
	}
	partNum := int32(partNum64)

	s.mu.Lock()
	s.inFlightParts++
	if s.inFlightParts > s.maxInFlightParts {
		s.maxInFlightParts = s.inFlightParts
	}
	hook := s.onUploadPart
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.inFlightParts--
		s.mu.Unlock()
	}()

	if hook != nil && hook(w, r, partNum, uploadID) {
		return
	}

	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error())
		return
	}

	sum := md5.Sum(data)
	etag := `"` + hex.EncodeToString(sum[:]) + `"`

	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.bucket != bucket || up.key != key {
		s.mu.Unlock()
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist.")
		return
	}
	up.parts[partNum] = fakeS3Part{
		data: data,
		etag: etag,
	}
	s.uploadPartCount++
	s.mu.Unlock()

	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
}

func (s *fakeS3Server) handleCompleteMultipart(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) {
	type reqPart struct {
		PartNumber int32  `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
	}
	type completeReq struct {
		Parts []reqPart `xml:"Part"`
	}

	var req completeReq
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}

	s.mu.Lock()
	up, ok := s.uploads[uploadID]
	if !ok || up.bucket != bucket || up.key != key {
		s.mu.Unlock()
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist.")
		return
	}

	var assembled bytes.Buffer
	var prevPart int32
	for _, p := range req.Parts {
		if p.PartNumber <= prevPart {
			s.mu.Unlock()
			writeS3Error(w, http.StatusBadRequest, "InvalidPartOrder", "parts must be in ascending order")
			return
		}
		prevPart = p.PartNumber
		stored, exists := up.parts[p.PartNumber]
		if !exists || stored.etag != p.ETag {
			s.mu.Unlock()
			writeS3Error(w, http.StatusBadRequest, "InvalidPart", "part missing or etag mismatch")
			return
		}
		assembled.Write(stored.data)
	}

	finalData := assembled.Bytes()
	sum := md5.Sum(finalData)
	etag := fmt.Sprintf(`"%s-%d"`, hex.EncodeToString(sum[:]), len(req.Parts))
	s.objects[s.storageKey(bucket, key)] = fakeS3Object{
		data: finalData,
		etag: etag,
		meta: up.meta,
	}
	delete(s.uploads, uploadID)
	s.completeCount++
	s.mu.Unlock()

	type completeResult struct {
		XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
		Bucket  string   `xml:"Bucket"`
		Key     string   `xml:"Key"`
		ETag    string   `xml:"ETag"`
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_ = xml.NewEncoder(w).Encode(completeResult{
		Bucket: bucket,
		Key:    key,
		ETag:   etag,
	})
}

func (s *fakeS3Server) handleAbortMultipart(w http.ResponseWriter, bucket, key, uploadID string) {
	s.mu.Lock()
	delete(s.uploads, uploadID)
	s.abortedUploads[uploadID] = true
	s.abortCount++
	s.mu.Unlock()

	w.WriteHeader(http.StatusNoContent)
}

func (s *fakeS3Server) handleDeleteObject(w http.ResponseWriter, bucket, key string) {
	s.mu.Lock()
	sk := s.storageKey(bucket, key)
	_, exists := s.objects[sk]
	delete(s.objects, sk)
	as404 := s.deleteMissingAs404
	s.mu.Unlock()

	if !exists && as404 {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func extractAmzMetadata(h http.Header) map[string]string {
	meta := make(map[string]string)
	for k, vals := range h {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-amz-meta-") && len(vals) > 0 {
			meta[strings.TrimPrefix(lower, "x-amz-meta-")] = vals[0]
		}
	}
	return meta
}

func writeS3Error(w http.ResponseWriter, status int, code, message string) {
	type errResp struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
		Message string   `xml:"Message"`
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_ = xml.NewEncoder(w).Encode(errResp{
		Code:    code,
		Message: message,
	})
}

func deterministicPayload(n int) []byte {
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = byte((i*31 + (i >> 8) + 17) & 0xff)
	}
	return buf
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestConfigValidationAndNormalization(t *testing.T) {
	if oss.DefaultPartSize != 8<<20 ||
		oss.MinPartSize != 5<<20 ||
		oss.DefaultMultipartThreshold != 100<<20 ||
		oss.DefaultUploadConcurrency != 4 ||
		oss.DefaultDialTimeout != 15*time.Second ||
		oss.DefaultTLSHandshakeTimeout != 10*time.Second ||
		oss.DefaultResponseHeaderTimeout != 30*time.Second ||
		oss.DefaultIdleConnTimeout != 90*time.Second ||
		oss.DefaultMaxIdleConns != 128 ||
		oss.DefaultMaxIdleConnsPerHost != 64 ||
		oss.DefaultAbortTimeout != 15*time.Second {
		t.Fatalf("unexpected default constants")
	}

	validBase := oss.Config{
		Endpoint: "oss-cn-hangzhou.aliyuncs.com",
		Region:   "cn-hangzhou",
		Bucket:   "bowl-bucket",
	}
	if validBase.UsePathStyle {
		t.Fatalf("default UsePathStyle = true, want false")
	}
	if err := validBase.Validate(); err != nil {
		t.Fatalf("validBase.Validate() error = %v", err)
	}
	if _, err := oss.New(validBase); err != nil {
		t.Fatalf("oss.New(validBase) error = %v", err)
	}

	withCreds := validBase
	withCreds.Endpoint = "https://oss-cn-hangzhou.aliyuncs.com/"
	withCreds.Prefix = "/prod/v2/"
	withCreds.AccessKeyID = "ak-id"
	withCreds.SecretAccessKey = "sk-secret"
	withCreds.SessionToken = "sts-token"
	withCreds.PartSize = oss.MinPartSize
	withCreds.MultipartThreshold = oss.MinPartSize
	withCreds.UploadConcurrency = 2
	withCreds.ResponseHeaderTimeout = 5 * time.Second
	if err := withCreds.Validate(); err != nil {
		t.Fatalf("withCreds.Validate() error = %v", err)
	}

	invalidCases := []struct {
		name string
		cfg  oss.Config
	}{
		{
			name: "missing endpoint",
			cfg: oss.Config{
				Region: "cn-hangzhou",
				Bucket: "bowl",
			},
		},
		{
			name: "whitespace endpoint",
			cfg: oss.Config{
				Endpoint: "   ",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
			},
		},
		{
			name: "malformed endpoint scheme",
			cfg: oss.Config{
				Endpoint: "://bad",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
			},
		},
		{
			name: "unsupported ftp scheme",
			cfg: oss.Config{
				Endpoint: "ftp://oss-cn-hangzhou.aliyuncs.com",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
			},
		},
		{
			name: "empty host after scheme",
			cfg: oss.Config{
				Endpoint: "https://",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
			},
		},
		{
			name: "invalid port",
			cfg: oss.Config{
				Endpoint: "http://oss-cn-hangzhou.aliyuncs.com:notaport",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
			},
		},
		{
			name: "endpoint with query",
			cfg: oss.Config{
				Endpoint: "https://oss-cn-hangzhou.aliyuncs.com?foo=bar",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
			},
		},
		{
			name: "endpoint with control char",
			cfg: oss.Config{
				Endpoint: "https://oss-cn-hangzhou.aliyuncs.com\n",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
			},
		},
		{
			name: "missing region",
			cfg: oss.Config{
				Endpoint: "oss-cn-hangzhou.aliyuncs.com",
				Bucket:   "bowl",
			},
		},
		{
			name: "missing bucket",
			cfg: oss.Config{
				Endpoint: "oss-cn-hangzhou.aliyuncs.com",
				Region:   "cn-hangzhou",
			},
		},
		{
			name: "bucket with slash",
			cfg: oss.Config{
				Endpoint: "oss-cn-hangzhou.aliyuncs.com",
				Region:   "cn-hangzhou",
				Bucket:   "bad/bucket",
			},
		},
		{
			name: "half creds access key only",
			cfg: oss.Config{
				Endpoint:    "oss-cn-hangzhou.aliyuncs.com",
				Region:      "cn-hangzhou",
				Bucket:      "bowl",
				AccessKeyID: "only-ak",
			},
		},
		{
			name: "half creds secret key only",
			cfg: oss.Config{
				Endpoint:        "oss-cn-hangzhou.aliyuncs.com",
				Region:          "cn-hangzhou",
				Bucket:          "bowl",
				SecretAccessKey: "only-sk",
			},
		},
		{
			name: "session token without ak sk",
			cfg: oss.Config{
				Endpoint:     "oss-cn-hangzhou.aliyuncs.com",
				Region:       "cn-hangzhou",
				Bucket:       "bowl",
				SessionToken: "only-token",
			},
		},
		{
			name: "part size below minimum",
			cfg: oss.Config{
				Endpoint: "oss-cn-hangzhou.aliyuncs.com",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
				PartSize: oss.MinPartSize - 1,
			},
		},
		{
			name: "negative part size",
			cfg: oss.Config{
				Endpoint: "oss-cn-hangzhou.aliyuncs.com",
				Region:   "cn-hangzhou",
				Bucket:   "bowl",
				PartSize: -1,
			},
		},
		{
			name: "multipart threshold below minimum",
			cfg: oss.Config{
				Endpoint:           "oss-cn-hangzhou.aliyuncs.com",
				Region:             "cn-hangzhou",
				Bucket:             "bowl",
				MultipartThreshold: oss.MinPartSize - 1,
			},
		},
		{
			name: "negative upload concurrency",
			cfg: oss.Config{
				Endpoint:          "oss-cn-hangzhou.aliyuncs.com",
				Region:            "cn-hangzhou",
				Bucket:            "bowl",
				UploadConcurrency: -1,
			},
		},
		{
			name: "negative response header timeout",
			cfg: oss.Config{
				Endpoint:              "oss-cn-hangzhou.aliyuncs.com",
				Region:                "cn-hangzhou",
				Bucket:                "bowl",
				ResponseHeaderTimeout: -time.Second,
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); !errors.Is(err, backend.ErrInvalidInput) {
				t.Fatalf("Validate() error = %v, want ErrInvalidInput", err)
			}
			if _, err := oss.New(tc.cfg); !errors.Is(err, backend.ErrInvalidInput) {
				t.Fatalf("New() error = %v, want ErrInvalidInput", err)
			}
		})
	}
}

type hostCapturingTransport struct {
	targetAddr      string
	wantScheme      string
	wantHost        string
	mu              sync.Mutex
	capturedSchemes []string
	capturedHosts   []string
	base            *http.Transport
}

func (tr *hostCapturingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.mu.Lock()
	tr.capturedSchemes = append(tr.capturedSchemes, req.URL.Scheme)
	tr.capturedHosts = append(tr.capturedHosts, req.URL.Host)
	tr.mu.Unlock()

	cloned := req.Clone(req.Context())
	cloned.Host = req.URL.Host
	cloned.URL.Scheme = "http"
	cloned.URL.Host = tr.targetAddr
	return tr.base.RoundTrip(cloned)
}

func TestVirtualHostedAndPathStyleRouting(t *testing.T) {
	ctx := context.Background()

	t.Run("virtual-hosted default with https scheme prepend", func(t *testing.T) {
		srv := newFakeS3Server("oss-cn-hangzhou.aliyuncs.com")
		defer srv.Close()

		tr := &hostCapturingTransport{
			targetAddr: srv.Addr(),
			wantScheme: "https",
			wantHost:   "my-bowl-bucket.oss-cn-hangzhou.aliyuncs.com",
			base:       &http.Transport{},
		}
		defer tr.base.CloseIdleConnections()

		b, err := oss.New(oss.Config{
			Endpoint:        "oss-cn-hangzhou.aliyuncs.com",
			Region:          "cn-hangzhou",
			Bucket:          "my-bowl-bucket",
			AccessKeyID:     "test-ak",
			SecretAccessKey: "test-sk",
			HTTPClient:      &http.Client{Transport: tr},
		})
		if err != nil {
			t.Fatalf("oss.New() error = %v", err)
		}

		payload := []byte("virtual-hosted-payload")
		if err := b.Put(ctx, "objects/aa/bb/vh-key", bytes.NewReader(payload), int64(len(payload)), map[string]string{
			backend.MetaSHA256Key: sha256Hex(payload),
		}); err != nil {
			t.Fatalf("Put() error = %v", err)
		}

		meta, err := b.Head(ctx, "objects/aa/bb/vh-key")
		if err != nil {
			t.Fatalf("Head() error = %v", err)
		}
		if meta.Size != int64(len(payload)) || meta.SHA256 != sha256Hex(payload) {
			t.Fatalf("Head() meta = %+v, want size=%d sha=%s", meta, len(payload), sha256Hex(payload))
		}

		tr.mu.Lock()
		schemes := append([]string(nil), tr.capturedSchemes...)
		hosts := append([]string(nil), tr.capturedHosts...)
		tr.mu.Unlock()

		if len(schemes) < 2 {
			t.Fatalf("expected at least 2 requests, got %d", len(schemes))
		}
		for i := range schemes {
			if schemes[i] != "https" {
				t.Fatalf("request %d scheme = %q, want https", i, schemes[i])
			}
			if hosts[i] != "my-bowl-bucket.oss-cn-hangzhou.aliyuncs.com" {
				t.Fatalf("request %d host = %q, want my-bowl-bucket.oss-cn-hangzhou.aliyuncs.com", i, hosts[i])
			}
		}

		srv.mu.Lock()
		violations := append([]string(nil), srv.headerViolations...)
		srv.mu.Unlock()
		if len(violations) > 0 {
			t.Fatalf("unexpected upload header violations: %v", violations)
		}
	})

	t.Run("virtual-hosted with custom DialContext", func(t *testing.T) {
		srv := newFakeS3Server("oss-cn-hangzhou.aliyuncs.com")
		defer srv.Close()

		tr := &http.Transport{
			DialContext: func(dialCtx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(dialCtx, network, srv.Addr())
			},
		}
		defer tr.CloseIdleConnections()

		b, err := oss.New(oss.Config{
			Endpoint:        "http://oss-cn-hangzhou.aliyuncs.com",
			Region:          "cn-hangzhou",
			Bucket:          "dial-bucket",
			AccessKeyID:     "test-ak",
			SecretAccessKey: "test-sk",
			HTTPClient:      &http.Client{Transport: tr},
		})
		if err != nil {
			t.Fatalf("oss.New() error = %v", err)
		}

		if err := b.Put(ctx, "k1", strings.NewReader("hello"), 5, nil); err != nil {
			t.Fatalf("Put() error = %v", err)
		}

		srv.mu.Lock()
		observedHost := srv.observedHosts[0]
		observedPath := srv.observedPaths[0]
		srv.mu.Unlock()

		if observedHost != "dial-bucket.oss-cn-hangzhou.aliyuncs.com" {
			t.Fatalf("observed Host = %q, want dial-bucket.oss-cn-hangzhou.aliyuncs.com", observedHost)
		}
		if observedPath != "/k1" {
			t.Fatalf("observed Path = %q, want /k1", observedPath)
		}
	})

	t.Run("path-style mode", func(t *testing.T) {
		srv := newFakeS3Server("")
		defer srv.Close()

		b, err := oss.New(oss.Config{
			Endpoint:        srv.URL(),
			Region:          "cn-hangzhou",
			Bucket:          "path-bucket",
			UsePathStyle:    true,
			AccessKeyID:     "test-ak",
			SecretAccessKey: "test-sk",
		})
		if err != nil {
			t.Fatalf("oss.New() error = %v", err)
		}

		if err := b.Put(ctx, "objects/01/02/p1", strings.NewReader("path-data"), 9, nil); err != nil {
			t.Fatalf("Put() error = %v", err)
		}

		srv.mu.Lock()
		observedPath := srv.observedPaths[0]
		srv.mu.Unlock()
		if observedPath != "/path-bucket/objects/01/02/p1" {
			t.Fatalf("observed Path = %q, want /path-bucket/objects/01/02/p1", observedPath)
		}

		rc, err := b.GetRange(ctx, "objects/01/02/p1", 0, 9)
		if err != nil {
			t.Fatalf("GetRange() error = %v", err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll() error = %v", err)
		}
		if string(got) != "path-data" {
			t.Fatalf("GetRange() = %q, want path-data", string(got))
		}
	})
}

func TestHeadAndMetadata(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	b, err := oss.New(oss.Config{
		Endpoint:     srv.URL(),
		Region:       "cn-hangzhou",
		Bucket:       "meta-bucket",
		UsePathStyle: true,
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	payload := []byte("metadata-test-payload")
	wantSHA := sha256Hex(payload)
	if err := b.Put(ctx, "objects/11/22/meta-key", bytes.NewReader(payload), int64(len(payload)), map[string]string{
		backend.MetaSHA256Key: wantSHA,
	}); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	meta, err := b.Head(ctx, "objects/11/22/meta-key")
	if err != nil {
		t.Fatalf("Head() error = %v", err)
	}
	if meta.Size != int64(len(payload)) {
		t.Fatalf("meta.Size = %d, want %d", meta.Size, len(payload))
	}
	if meta.ETag == "" {
		t.Fatalf("meta.ETag is empty")
	}
	if meta.SHA256 != wantSHA {
		t.Fatalf("meta.SHA256 = %q, want %q", meta.SHA256, wantSHA)
	}

	if _, err := b.Head(ctx, "objects/11/22/missing"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Head(missing) error = %v, want ErrNotFound", err)
	}

	for _, badKey := range []string{"", "   ", "/", "///", "bad\nkey", "bad\x00key"} {
		if _, err := b.Head(ctx, badKey); !errors.Is(err, backend.ErrInvalidInput) {
			t.Fatalf("Head(%q) error = %v, want ErrInvalidInput", badKey, err)
		}
	}

	srv.mu.Lock()
	srv.onRequest = func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "nosuchbucket") {
			writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "bucket does not exist")
			return true
		}
		return false
	}
	srv.mu.Unlock()

	if _, err := b.GetRange(ctx, "nosuchbucket", 0, 1); !errors.Is(err, backend.ErrUnavailable) {
		t.Fatalf("GetRange(NoSuchBucket) error = %v, want ErrRemoteUnavailable", err)
	}
}

func TestGetRange(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	b, err := oss.New(oss.Config{
		Endpoint:     srv.URL(),
		Region:       "cn-hangzhou",
		Bucket:       "range-bucket",
		UsePathStyle: true,
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	payload := deterministicPayload(1024)
	if err := b.Put(ctx, "obj", bytes.NewReader(payload), int64(len(payload)), nil); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if err := b.Put(ctx, "empty", bytes.NewReader(nil), 0, nil); err != nil {
		t.Fatalf("Put(empty) error = %v", err)
	}

	rc, err := b.GetRange(ctx, "obj", 100, 250)
	if err != nil {
		t.Fatalf("GetRange(100, 250) error = %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll() error = %v", err)
	}
	if !bytes.Equal(got, payload[100:350]) {
		t.Fatalf("GetRange(100, 250) bytes mismatch")
	}

	rc, err = b.GetRange(ctx, "obj", 900, 500)
	if err != nil {
		t.Fatalf("GetRange(clamped tail) error = %v", err)
	}
	tail, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll(tail) error = %v", err)
	}
	if !bytes.Equal(tail, payload[900:]) {
		t.Fatalf("GetRange(clamped tail) got %d bytes, want %d", len(tail), len(payload[900:]))
	}

	if _, err := b.GetRange(ctx, "missing", 0, 10); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("GetRange(missing) error = %v, want ErrNotFound", err)
	}
	if _, err := b.GetRange(ctx, "obj", 1024, 10); !errors.Is(err, backend.ErrOutOfRange) {
		t.Fatalf("GetRange(offset==size) error = %v, want ErrOutOfRange", err)
	}
	if _, err := b.GetRange(ctx, "empty", 0, 1); !errors.Is(err, backend.ErrOutOfRange) {
		t.Fatalf("GetRange(empty, 0, 1) error = %v, want ErrOutOfRange", err)
	}

	invalidRanges := []struct {
		key    string
		offset int64
		length int64
	}{
		{"", 0, 1},
		{"obj", -1, 10},
		{"obj", 0, 0},
		{"obj", 0, -5},
		{"obj", math.MaxInt64, 2},
		{"obj", 2, math.MaxInt64},
	}
	for _, tc := range invalidRanges {
		if _, err := b.GetRange(ctx, tc.key, tc.offset, tc.length); !errors.Is(err, backend.ErrInvalidInput) {
			t.Fatalf("GetRange(%q, %d, %d) error = %v, want ErrInvalidInput", tc.key, tc.offset, tc.length, err)
		}
	}
}

func TestPutSingleAndSizeValidation(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	b, err := oss.New(oss.Config{
		Endpoint:           srv.URL(),
		Region:             "cn-hangzhou",
		Bucket:             "put-bucket",
		UsePathStyle:       true,
		AccessKeyID:        "ak",
		SecretAccessKey:    "sk",
		MultipartThreshold: oss.MinPartSize,
		PartSize:           oss.MinPartSize,
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	if err := b.Put(ctx, "nil-reader", nil, 0, nil); !errors.Is(err, backend.ErrInvalidInput) {
		t.Fatalf("Put(nil) error = %v, want ErrInvalidInput", err)
	}
	if err := b.Put(ctx, "   ", strings.NewReader("a"), 1, nil); !errors.Is(err, backend.ErrInvalidInput) {
		t.Fatalf("Put(blank key) error = %v, want ErrInvalidInput", err)
	}

	if err := b.Put(ctx, "zero", bytes.NewReader(nil), 0, map[string]string{
		backend.MetaSHA256Key: sha256Hex(nil),
	}); err != nil {
		t.Fatalf("Put(0-byte) error = %v", err)
	}
	meta, err := b.Head(ctx, "zero")
	if err != nil {
		t.Fatalf("Head(zero) error = %v", err)
	}
	if meta.Size != 0 || meta.SHA256 != sha256Hex(nil) {
		t.Fatalf("Head(zero) meta = %+v", meta)
	}

	if err := b.Put(ctx, "zero-extra", strings.NewReader("x"), 0, nil); !errors.Is(err, backend.ErrInvalidInput) {
		t.Fatalf("Put(zero-extra) error = %v, want ErrInvalidInput", err)
	}
	if err := b.Put(ctx, "short", strings.NewReader("abc"), 5, nil); !errors.Is(err, backend.ErrInvalidInput) {
		t.Fatalf("Put(short) error = %v, want ErrInvalidInput", err)
	}
	if err := b.Put(ctx, "long", strings.NewReader("abcdef"), 5, nil); !errors.Is(err, backend.ErrInvalidInput) {
		t.Fatalf("Put(long) error = %v, want ErrInvalidInput", err)
	}

	smallUnknown := deterministicPayload(128 << 10)
	if err := b.Put(ctx, "unknown-small", bytes.NewReader(smallUnknown), -1, map[string]string{
		backend.MetaSHA256Key: sha256Hex(smallUnknown),
	}); err != nil {
		t.Fatalf("Put(unknown-small) error = %v", err)
	}

	srv.mu.Lock()
	singlePuts := srv.singlePutCount
	multiparts := srv.createMultipartCnt
	violations := append([]string(nil), srv.headerViolations...)
	srv.mu.Unlock()

	if singlePuts != 2 || multiparts != 0 {
		t.Fatalf("singlePutCount=%d createMultipartCnt=%d, want 2 and 0", singlePuts, multiparts)
	}
	if len(violations) > 0 {
		t.Fatalf("forbidden upload headers detected: %v", violations)
	}

	rc, err := b.GetRange(ctx, "unknown-small", 0, int64(len(smallUnknown)))
	if err != nil {
		t.Fatalf("GetRange(unknown-small) error = %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll(unknown-small) error = %v", err)
	}
	if !bytes.Equal(got, smallUnknown) {
		t.Fatalf("unknown-small payload mismatch")
	}
}

func TestPutMultipartParallelStreamingAndAbort(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	b, err := oss.New(oss.Config{
		Endpoint:           srv.URL(),
		Region:             "cn-hangzhou",
		Bucket:             "mp-bucket",
		UsePathStyle:       true,
		AccessKeyID:        "ak",
		SecretAccessKey:    "sk",
		MultipartThreshold: oss.MinPartSize,
		PartSize:           oss.MinPartSize,
		UploadConcurrency:  3,
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	t.Run("known size parallel multipart", func(t *testing.T) {
		twoInFlight := make(chan struct{})
		var releaseOnce sync.Once
		var concurrent atomic.Int64

		srv.mu.Lock()
		srv.maxInFlightParts = 0
		srv.onUploadPart = func(w http.ResponseWriter, r *http.Request, partNum int32, uploadID string) bool {
			if concurrent.Add(1) >= 2 {
				releaseOnce.Do(func() { close(twoInFlight) })
			}
			select {
			case <-twoInFlight:
			case <-time.After(2 * time.Second):
			}
			return false
		}
		srv.mu.Unlock()
		defer func() {
			srv.mu.Lock()
			srv.onUploadPart = nil
			srv.mu.Unlock()
		}()

		payload := deterministicPayload(int(2*oss.MinPartSize) + 12345)
		wantSHA := sha256Hex(payload)

		if err := b.Put(ctx, "mp-known", bytes.NewReader(payload), int64(len(payload)), map[string]string{
			backend.MetaSHA256Key: wantSHA,
		}); err != nil {
			t.Fatalf("Put(mp-known) error = %v", err)
		}

		srv.mu.Lock()
		peak := srv.maxInFlightParts
		srv.mu.Unlock()
		if peak < 2 || peak > 3 {
			t.Fatalf("maxInFlightParts = %d, want in [2, 3]", peak)
		}

		meta, err := b.Head(ctx, "mp-known")
		if err != nil {
			t.Fatalf("Head(mp-known) error = %v", err)
		}
		if meta.Size != int64(len(payload)) || meta.SHA256 != wantSHA {
			t.Fatalf("Head(mp-known) = %+v, want size=%d sha=%s", meta, len(payload), wantSHA)
		}

		rc, err := b.GetRange(ctx, "mp-known", 0, int64(len(payload)))
		if err != nil {
			t.Fatalf("GetRange(mp-known) error = %v", err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll(mp-known) error = %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("mp-known assembled bytes mismatch")
		}

		crossOffset := oss.MinPartSize - 1024
		rc, err = b.GetRange(ctx, "mp-known", crossOffset, 4096)
		if err != nil {
			t.Fatalf("GetRange(cross-boundary) error = %v", err)
		}
		cross, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll(cross-boundary) error = %v", err)
		}
		if !bytes.Equal(cross, payload[crossOffset:crossOffset+4096]) {
			t.Fatalf("cross-boundary range bytes mismatch")
		}
	})

	t.Run("known size exact multiple of part size", func(t *testing.T) {
		payload := deterministicPayload(int(2 * oss.MinPartSize))
		if err := b.Put(ctx, "mp-exact-multiple", bytes.NewReader(payload), int64(len(payload)), nil); err != nil {
			t.Fatalf("Put(mp-exact-multiple) error = %v", err)
		}
		meta, err := b.Head(ctx, "mp-exact-multiple")
		if err != nil {
			t.Fatalf("Head(mp-exact-multiple) error = %v", err)
		}
		if meta.Size != int64(len(payload)) {
			t.Fatalf("meta.Size = %d, want %d", meta.Size, len(payload))
		}
	})

	t.Run("unknown size streaming large triggers multipart", func(t *testing.T) {
		srv.mu.Lock()
		beforeMP := srv.createMultipartCnt
		srv.mu.Unlock()

		payload := deterministicPayload(int(2*oss.MinPartSize) + 777)
		wantSHA := sha256Hex(payload)

		if err := b.Put(ctx, "mp-unknown", bytes.NewReader(payload), -1, map[string]string{
			backend.MetaSHA256Key: wantSHA,
		}); err != nil {
			t.Fatalf("Put(mp-unknown) error = %v", err)
		}

		srv.mu.Lock()
		afterMP := srv.createMultipartCnt
		srv.mu.Unlock()
		if afterMP != beforeMP+1 {
			t.Fatalf("createMultipartCnt delta = %d, want 1", afterMP-beforeMP)
		}

		rc, err := b.GetRange(ctx, "mp-unknown", 0, int64(len(payload)))
		if err != nil {
			t.Fatalf("GetRange(mp-unknown) error = %v", err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll(mp-unknown) error = %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("mp-unknown assembled bytes mismatch")
		}
	})

	t.Run("known size mismatch short aborts multipart", func(t *testing.T) {
		srv.mu.Lock()
		beforeAbort := srv.abortCount
		srv.mu.Unlock()

		payload := deterministicPayload(int(oss.MinPartSize) + 100)
		declared := int64(2*oss.MinPartSize + 100)
		err := b.Put(ctx, "mp-short", bytes.NewReader(payload), declared, nil)
		if !errors.Is(err, backend.ErrInvalidInput) {
			t.Fatalf("Put(mp-short) error = %v, want ErrInvalidInput", err)
		}

		srv.mu.Lock()
		afterAbort := srv.abortCount
		srv.mu.Unlock()
		if afterAbort != beforeAbort+1 {
			t.Fatalf("abortCount delta = %d, want 1", afterAbort-beforeAbort)
		}
		if _, err := b.Head(ctx, "mp-short"); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("Head(mp-short) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("known size mismatch trailing byte aborts multipart", func(t *testing.T) {
		srv.mu.Lock()
		beforeAbort := srv.abortCount
		srv.mu.Unlock()

		declared := int64(2 * oss.MinPartSize)
		payload := deterministicPayload(int(declared) + 1)
		err := b.Put(ctx, "mp-extra", bytes.NewReader(payload), declared, nil)
		if !errors.Is(err, backend.ErrInvalidInput) {
			t.Fatalf("Put(mp-extra) error = %v, want ErrInvalidInput", err)
		}

		srv.mu.Lock()
		afterAbort := srv.abortCount
		srv.mu.Unlock()
		if afterAbort != beforeAbort+1 {
			t.Fatalf("abortCount delta = %d, want 1", afterAbort-beforeAbort)
		}
		if _, err := b.Head(ctx, "mp-extra"); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("Head(mp-extra) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("known size mismatch non-multiple trailing byte aborts multipart", func(t *testing.T) {
		srv.mu.Lock()
		beforeAbort := srv.abortCount
		srv.mu.Unlock()

		declared := int64(2*oss.MinPartSize + 100)
		payload := deterministicPayload(int(declared) + 1)
		err := b.Put(ctx, "mp-extra-non-mult", bytes.NewReader(payload), declared, nil)
		if !errors.Is(err, backend.ErrInvalidInput) {
			t.Fatalf("Put(mp-extra-non-mult) error = %v, want ErrInvalidInput", err)
		}

		srv.mu.Lock()
		afterAbort := srv.abortCount
		srv.mu.Unlock()
		if afterAbort != beforeAbort+1 {
			t.Fatalf("abortCount delta = %d, want 1", afterAbort-beforeAbort)
		}
		if _, err := b.Head(ctx, "mp-extra-non-mult"); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("Head(mp-extra-non-mult) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("mid-upload server error triggers AbortMultipartUpload", func(t *testing.T) {
		srv.mu.Lock()
		beforeAbort := srv.abortCount
		var failedUploadID string
		srv.onUploadPart = func(w http.ResponseWriter, r *http.Request, partNum int32, uploadID string) bool {
			if partNum == 2 {
				srv.mu.Lock()
				failedUploadID = uploadID
				srv.mu.Unlock()
				writeS3Error(w, http.StatusInternalServerError, "InternalError", "injected part failure")
				return true
			}
			return false
		}
		srv.mu.Unlock()

		defer func() {
			srv.mu.Lock()
			srv.onUploadPart = nil
			srv.mu.Unlock()
		}()

		payload := deterministicPayload(int(2*oss.MinPartSize) + 1024)
		err := b.Put(ctx, "mp-fail-part2", bytes.NewReader(payload), int64(len(payload)), nil)
		if !errors.Is(err, backend.ErrUnavailable) {
			t.Fatalf("Put(mp-fail-part2) error = %v, want ErrRemoteUnavailable", err)
		}

		srv.mu.Lock()
		afterAbort := srv.abortCount
		aborted := srv.abortedUploads[failedUploadID]
		pending := len(srv.uploads)
		srv.mu.Unlock()

		if afterAbort != beforeAbort+1 || !aborted {
			t.Fatalf("abortCount delta=%d aborted(%q)=%v, want 1 and true", afterAbort-beforeAbort, failedUploadID, aborted)
		}
		if pending != 0 {
			t.Fatalf("pending uploads = %d, want 0", pending)
		}
		if _, err := b.Head(ctx, "mp-fail-part2"); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("Head(mp-fail-part2) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("context cancel mid-upload still aborts multipart", func(t *testing.T) {
		part2Entered := make(chan struct{})
		releasePart2 := make(chan struct{})
		var enteredOnce sync.Once
		defer close(releasePart2)

		srv.mu.Lock()
		beforeAbort := srv.abortCount
		srv.onUploadPart = func(w http.ResponseWriter, r *http.Request, partNum int32, uploadID string) bool {
			if partNum == 2 {
				enteredOnce.Do(func() { close(part2Entered) })
				select {
				case <-r.Context().Done():
				case <-releasePart2:
				}
				return true
			}
			return false
		}
		srv.mu.Unlock()

		defer func() {
			srv.mu.Lock()
			srv.onUploadPart = nil
			srv.mu.Unlock()
		}()

		cancelCtx, cancel := context.WithCancel(ctx)
		payload := deterministicPayload(int(2*oss.MinPartSize) + 1024)
		errCh := make(chan error, 1)
		go func() {
			errCh <- b.Put(cancelCtx, "mp-cancel", bytes.NewReader(payload), int64(len(payload)), nil)
		}()

		<-part2Entered
		cancel()

		err := <-errCh
		if !errors.Is(err, backend.ErrUnavailable) || !errors.Is(err, context.Canceled) {
			t.Fatalf("Put(canceled) error = %v, want ErrRemoteUnavailable wrapping context.Canceled", err)
		}

		srv.mu.Lock()
		afterAbort := srv.abortCount
		pending := len(srv.uploads)
		violations := append([]string(nil), srv.headerViolations...)
		srv.mu.Unlock()

		if afterAbort != beforeAbort+1 {
			t.Fatalf("abortCount delta = %d, want 1", afterAbort-beforeAbort)
		}
		if pending != 0 {
			t.Fatalf("pending uploads = %d, want 0", pending)
		}
		if len(violations) > 0 {
			t.Fatalf("forbidden upload headers detected: %v", violations)
		}
	})
}

func TestDeleteIdempotency(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	b, err := oss.New(oss.Config{
		Endpoint:     srv.URL(),
		Region:       "cn-hangzhou",
		Bucket:       "del-bucket",
		UsePathStyle: true,
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	if err := b.Put(ctx, "k", strings.NewReader("val"), 3, nil); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if err := b.Delete(ctx, "k"); err != nil {
		t.Fatalf("Delete(existing) error = %v", err)
	}
	if _, err := b.Head(ctx, "k"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Head(after delete) error = %v, want ErrNotFound", err)
	}
	if err := b.Delete(ctx, "k"); err != nil {
		t.Fatalf("Delete(missing 204) error = %v", err)
	}

	srv.mu.Lock()
	srv.deleteMissingAs404 = true
	srv.mu.Unlock()

	if err := b.Delete(ctx, "never-existed"); err != nil {
		t.Fatalf("Delete(missing 404 NoSuchKey) error = %v, want nil", err)
	}

	if err := b.Delete(ctx, ""); !errors.Is(err, backend.ErrInvalidInput) {
		t.Fatalf("Delete(empty) error = %v, want ErrInvalidInput", err)
	}
}

func TestPrefixIsolation5xxAndResponseHeaderTimeout(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	bA, err := oss.New(oss.Config{
		Endpoint:     srv.URL(),
		Region:       "cn-hangzhou",
		Bucket:       "shared-bucket",
		Prefix:       "tenant-a",
		UsePathStyle: true,
	})
	if err != nil {
		t.Fatalf("oss.New(A) error = %v", err)
	}
	bB, err := oss.New(oss.Config{
		Endpoint:     srv.URL(),
		Region:       "cn-hangzhou",
		Bucket:       "shared-bucket",
		Prefix:       "/tenant-b/",
		UsePathStyle: true,
	})
	if err != nil {
		t.Fatalf("oss.New(B) error = %v", err)
	}

	if err := bA.Put(ctx, "/same-key", strings.NewReader("alpha"), 5, nil); err != nil {
		t.Fatalf("bA.Put() error = %v", err)
	}
	if err := bB.Put(ctx, "same-key", strings.NewReader("bravo-2"), 7, nil); err != nil {
		t.Fatalf("bB.Put() error = %v", err)
	}

	metaA, err := bA.Head(ctx, "same-key")
	if err != nil || metaA.Size != 5 {
		t.Fatalf("bA.Head() = (%+v, %v), want size=5", metaA, err)
	}
	metaB, err := bB.Head(ctx, "same-key")
	if err != nil || metaB.Size != 7 {
		t.Fatalf("bB.Head() = (%+v, %v), want size=7", metaB, err)
	}
	if err := bA.Delete(ctx, "same-key"); err != nil {
		t.Fatalf("bA.Delete() error = %v", err)
	}
	if _, err := bA.Head(ctx, "same-key"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("bA.Head() after delete = %v, want ErrNotFound", err)
	}
	if metaB, err := bB.Head(ctx, "same-key"); err != nil || metaB.Size != 7 {
		t.Fatalf("bB.Head() impacted by bA delete: (%+v, %v)", metaB, err)
	}

	srv.mu.Lock()
	srv.onRequest = func(w http.ResponseWriter, r *http.Request) bool {
		writeS3Error(w, http.StatusServiceUnavailable, "ServiceUnavailable", "overloaded")
		return true
	}
	srv.mu.Unlock()

	if _, err := bA.Head(ctx, "same-key"); !errors.Is(err, backend.ErrUnavailable) {
		t.Fatalf("Head(503) error = %v, want ErrRemoteUnavailable", err)
	}
	if _, err := bA.GetRange(ctx, "same-key", 0, 4); !errors.Is(err, backend.ErrUnavailable) {
		t.Fatalf("GetRange(503) error = %v, want ErrRemoteUnavailable", err)
	}
	if err := bA.Put(ctx, "same-key", strings.NewReader("x"), 1, nil); !errors.Is(err, backend.ErrUnavailable) {
		t.Fatalf("Put(503) error = %v, want ErrRemoteUnavailable", err)
	}
	if err := bA.Delete(ctx, "same-key"); !errors.Is(err, backend.ErrUnavailable) {
		t.Fatalf("Delete(503) error = %v, want ErrRemoteUnavailable", err)
	}

	unblock := make(chan struct{})
	var attempts atomic.Int64
	srv.mu.Lock()
	srv.onRequest = func(w http.ResponseWriter, r *http.Request) bool {
		attempts.Add(1)
		select {
		case <-unblock:
		case <-r.Context().Done():
		}
		return true
	}
	srv.mu.Unlock()
	defer close(unblock)

	timeoutBackend, err := oss.New(oss.Config{
		Endpoint:              srv.URL(),
		Region:                "cn-hangzhou",
		Bucket:                "timeout-bucket",
		UsePathStyle:          true,
		ResponseHeaderTimeout: 60 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("oss.New(timeout) error = %v", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	_, err = timeoutBackend.Head(reqCtx, "slow-key")
	elapsed := time.Since(start)
	if !errors.Is(err, backend.ErrUnavailable) {
		t.Fatalf("Head(timeout) error = %v, want ErrRemoteUnavailable", err)
	}
	if reqCtx.Err() != nil {
		t.Fatalf("Head(timeout) hit outer context deadline instead of ResponseHeaderTimeout: %v", err)
	}
	if !strings.Contains(err.Error(), "timeout awaiting response headers") {
		t.Fatalf("Head(timeout) error = %v, want response header timeout", err)
	}
	if elapsed > 4*time.Second {
		t.Fatalf("Head(timeout) took %s, expected bounded ResponseHeaderTimeout", elapsed)
	}
	if attempts.Load() == 0 {
		t.Fatalf("expected server to receive request")
	}
}

func TestBackendConcurrentRace(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	b, err := oss.New(oss.Config{
		Endpoint:        srv.URL(),
		Region:          "cn-hangzhou",
		Bucket:          "race-bucket",
		Prefix:          "race",
		UsePathStyle:    true,
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	const (
		workers    = 8
		iterations = 20
		keySpace   = 4
	)

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range iterations {
				key := fmt.Sprintf("objects/0%d/ff/k-%d", (id+i)%keySpace, (id+i)%keySpace)
				payload := fmt.Sprintf("worker-%02d-iter-%02d-body", id, i)
				switch (id + i) % 4 {
				case 0:
					if err := b.Put(ctx, key, strings.NewReader(payload), int64(len(payload)), map[string]string{
						backend.MetaSHA256Key: sha256Hex([]byte(payload)),
					}); err != nil {
						t.Errorf("Put(%q) error = %v", key, err)
					}
				case 1:
					if _, err := b.Head(ctx, key); err != nil && !errors.Is(err, backend.ErrNotFound) {
						t.Errorf("Head(%q) unexpected error = %v", key, err)
					}
				case 2:
					rc, err := b.GetRange(ctx, key, 0, 16)
					if err != nil {
						if !errors.Is(err, backend.ErrNotFound) && !errors.Is(err, backend.ErrOutOfRange) {
							t.Errorf("GetRange(%q) unexpected error = %v", key, err)
						}
						continue
					}
					if _, err := io.ReadAll(rc); err != nil {
						t.Errorf("ReadAll(%q) error = %v", key, err)
					}
					_ = rc.Close()
				case 3:
					if err := b.Delete(ctx, key); err != nil {
						t.Errorf("Delete(%q) error = %v", key, err)
					}
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestStoreWithOSSBackend(t *testing.T) {
	ctx := context.Background()
	const chunkSize int64 = 64 << 10

	srv := newFakeS3Server("")
	defer srv.Close()

	var (
		reqMu       sync.Mutex
		headCount   int
		getCount    int
		putCount    int
		deleteCount int
		rangeHdrs   []string
	)
	resetCounters := func() {
		reqMu.Lock()
		headCount = 0
		getCount = 0
		putCount = 0
		deleteCount = 0
		rangeHdrs = nil
		reqMu.Unlock()
	}
	snapshotCounters := func() (int, int, int, int, []string) {
		reqMu.Lock()
		defer reqMu.Unlock()
		cp := append([]string(nil), rangeHdrs...)
		return headCount, getCount, putCount, deleteCount, cp
	}

	srv.mu.Lock()
	srv.onRequest = func(w http.ResponseWriter, r *http.Request) bool {
		reqMu.Lock()
		switch r.Method {
		case http.MethodHead:
			headCount++
		case http.MethodGet:
			getCount++
			if rng := r.Header.Get("Range"); rng != "" {
				rangeHdrs = append(rangeHdrs, rng)
			}
		case http.MethodPut, http.MethodPost:
			putCount++
		case http.MethodDelete:
			deleteCount++
		}
		reqMu.Unlock()
		return false
	}
	srv.mu.Unlock()

	ossBackend, err := oss.New(oss.Config{
		Endpoint:        srv.URL(),
		Region:          "cn-hangzhou",
		Bucket:          "integration-bucket",
		Prefix:          "bowl-e2e",
		UsePathStyle:    true,
		AccessKeyID:     "ak-e2e",
		SecretAccessKey: "sk-e2e",
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	store, err := objectstore.Open(objectstore.Options{
		DataDir:     t.TempDir(),
		Backend:     ossBackend,
		ChunkSize:   chunkSize,
		SyncOnWrite: objectstore.BoolPtr(false),
	})
	if err != nil {
		t.Fatalf("objectstore.Open() error = %v", err)
	}
	defer func() {
		_ = store.Close()
	}()

	remoteObjKey := objectstore.ObjectKey("e2e-remote-object-01")
	s3Key, err := objectstore.RemoteObjectKey(remoteObjKey)
	if err != nil {
		t.Fatalf("RemoteObjectKey() error = %v", err)
	}
	remotePayload := deterministicPayload(int(4*chunkSize + 12345))
	remoteDigest := sha256Hex(remotePayload)
	if err := ossBackend.Put(
		ctx,
		s3Key,
		bytes.NewReader(remotePayload),
		int64(len(remotePayload)),
		map[string]string{backend.MetaSHA256Key: remoteDigest},
	); err != nil {
		t.Fatalf("ossBackend.Put() error = %v", err)
	}

	resetCounters()

	meta, err := store.Stat(ctx, remoteObjKey)
	if err != nil {
		t.Fatalf("store.Stat(remote) error = %v", err)
	}

	h, g, p, d, _ := snapshotCounters()
	if h != 1 || g != 0 || p != 0 || d != 0 {
		t.Fatalf("Stat(remote) HTTP counts = (HEAD=%d GET=%d PUT=%d DEL=%d), want (1,0,0,0)", h, g, p, d)
	}
	if meta.Size != int64(len(remotePayload)) || meta.SHA256 != remoteDigest || meta.CacheState != objectstore.CacheNone || meta.LocalCachedBytes != 0 {
		t.Fatalf("initial store.Stat() = %+v", meta)
	}

	chunk3Off := 3*chunkSize + 100
	chunk3Buf := make([]byte, 4096)
	n, err := store.ReadAt(ctx, remoteObjKey, chunk3Buf, chunk3Off)
	if err != nil || n != len(chunk3Buf) || !bytes.Equal(chunk3Buf, remotePayload[chunk3Off:chunk3Off+int64(len(chunk3Buf))]) {
		t.Fatalf("store.ReadAt(chunk3) = (%d, %v), match=%v", n, err, bytes.Equal(chunk3Buf, remotePayload[chunk3Off:chunk3Off+int64(len(chunk3Buf))]))
	}

	h, g, _, _, ranges := snapshotCounters()
	wantChunk3Range := fmt.Sprintf("bytes=%d-%d", 3*chunkSize, 4*chunkSize-1)
	if h != 1 || g != 1 || len(ranges) != 1 || ranges[0] != wantChunk3Range {
		t.Fatalf("after chunk3 read: HEAD=%d GET=%d ranges=%v, want HEAD=1 GET=1 ranges=[%s]", h, g, ranges, wantChunk3Range)
	}

	meta, err = store.Stat(ctx, remoteObjKey)
	if err != nil {
		t.Fatalf("store.Stat() after chunk3 error = %v", err)
	}
	if meta.CacheState != objectstore.CachePartial || meta.LocalCachedBytes != chunkSize {
		t.Fatalf("store.Stat() after chunk3 = %+v, want PARTIAL/%d", meta, chunkSize)
	}

	rereadChunk3 := make([]byte, 4096)
	if n, err := store.ReadAt(ctx, remoteObjKey, rereadChunk3, chunk3Off); err != nil || n != len(rereadChunk3) || !bytes.Equal(rereadChunk3, chunk3Buf) {
		t.Fatalf("second read of chunk3 mismatch: n=%d err=%v", n, err)
	}

	h, g, _, _, _ = snapshotCounters()
	if h != 1 || g != 1 {
		t.Fatalf("cached chunk3 re-read triggered extra HTTP requests: HEAD=%d GET=%d, want 1/1", h, g)
	}

	chunk0Buf := make([]byte, 512)
	if n, err := store.ReadAt(ctx, remoteObjKey, chunk0Buf, 0); err != nil || n != len(chunk0Buf) || !bytes.Equal(chunk0Buf, remotePayload[:512]) {
		t.Fatalf("ReadAt(chunk0) = (%d, %v)", n, err)
	}
	chunk4Off := int64(len(remotePayload) - 512)
	chunk4Buf := make([]byte, 512)
	if n, err := store.ReadAt(ctx, remoteObjKey, chunk4Buf, chunk4Off); err != nil || n != len(chunk4Buf) || !bytes.Equal(chunk4Buf, remotePayload[chunk4Off:]) {
		t.Fatalf("ReadAt(chunk4) = (%d, %v)", n, err)
	}

	_, g, _, _, ranges = snapshotCounters()
	if g != 3 || len(ranges) != 3 {
		t.Fatalf("after chunk0+chunk4 reads: GET=%d ranges=%v, want 3", g, ranges)
	}
	wantChunk0Range := fmt.Sprintf("bytes=0-%d", chunkSize-1)
	wantChunk4Range := fmt.Sprintf("bytes=%d-%d", 4*chunkSize, len(remotePayload)-1)
	if ranges[1] != wantChunk0Range || ranges[2] != wantChunk4Range {
		t.Fatalf("unexpected fetched ranges = %v, want [%s %s %s]", ranges, wantChunk3Range, wantChunk0Range, wantChunk4Range)
	}

	fullRead := make([]byte, len(remotePayload))
	if n, err := store.ReadAt(ctx, remoteObjKey, fullRead, 0); err != nil || n != len(remotePayload) || !bytes.Equal(fullRead, remotePayload) {
		t.Fatalf("full ReadAt(remote) n=%d err=%v, want len=%d", n, err, len(remotePayload))
	}
	_, g, _, _, _ = snapshotCounters()
	if g != 5 {
		t.Fatalf("full read total GET count = %d, want 5 (1 per chunk)", g)
	}

	fullRead2 := make([]byte, len(remotePayload))
	if n, err := store.ReadAt(ctx, remoteObjKey, fullRead2, 0); err != nil || n != len(remotePayload) || !bytes.Equal(fullRead2, remotePayload) {
		t.Fatalf("second full ReadAt(remote) n=%d err=%v", n, err)
	}
	_, g, _, _, _ = snapshotCounters()
	if g != 5 {
		t.Fatalf("cached full re-read triggered extra GETs: got %d, want 5", g)
	}

	resetCounters()
	localPayload := deterministicPayload(int(2*chunkSize + 999))
	localExts, err := store.Put(ctx, bytes.NewReader(localPayload))
	if err != nil {
		t.Fatalf("store.Put(local) error = %v", err)
	}
	if len(localExts) != 1 || localExts[0].Offset != 0 || localExts[0].Length != int64(len(localPayload)) {
		t.Fatalf("store.Put(local) extents = %+v, want single extent [0,%d)", localExts, len(localPayload))
	}
	localKey := localExts[0].Key
	parsedUUID, err := uuid.Parse(string(localKey))
	if err != nil || parsedUUID.Version() != 7 {
		t.Fatalf("store.Put() key = %q (err=%v, ver=%v), want valid UUIDv7", localKey, err, parsedUUID.Version())
	}

	packedPayload := deterministicPayload(int(chunkSize + 777))
	packedExts, err := store.Put(ctx, bytes.NewReader(packedPayload))
	if err != nil {
		t.Fatalf("store.Put(packed) error = %v", err)
	}
	if len(packedExts) != 1 || packedExts[0].Key != localKey || packedExts[0].Offset != int64(len(localPayload)) || packedExts[0].Length != int64(len(packedPayload)) {
		t.Fatalf("store.Put(packed) extents = %+v, want packed into %q at offset %d", packedExts, localKey, len(localPayload))
	}

	isolatedPayload := deterministicPayload(int(chunkSize + 333))
	isolatedExts, err := store.Put(ctx, bytes.NewReader(isolatedPayload), objectstore.WithNewObject())
	if err != nil {
		t.Fatalf("store.Put(isolated) error = %v", err)
	}
	if len(isolatedExts) != 1 || isolatedExts[0].Key == localKey || isolatedExts[0].Offset != 0 || isolatedExts[0].Length != int64(len(isolatedPayload)) {
		t.Fatalf("store.Put(isolated) extents = %+v, want fresh object", isolatedExts)
	}
	isolatedKey := isolatedExts[0].Key

	h, g, p, d, _ = snapshotCounters()
	if h != 0 || g != 0 || p != 0 || d != 0 {
		t.Fatalf("store.Put() made remote HTTP calls: (HEAD=%d GET=%d PUT=%d DEL=%d)", h, g, p, d)
	}

	localSlice := make([]byte, 1024)
	if n, err := store.ReadAt(ctx, localKey, localSlice, chunkSize-200); err != nil || n != len(localSlice) || !bytes.Equal(localSlice, localPayload[chunkSize-200:chunkSize+824]) {
		t.Fatalf("ReadAt(local) = (%d, %v)", n, err)
	}

	gotPacked := make([]byte, len(packedPayload))
	if n, err := objectstore.ReadExtents(ctx, store, packedExts, gotPacked, 0); err != nil || n != len(packedPayload) || !bytes.Equal(gotPacked, packedPayload) {
		t.Fatalf("ReadExtents(packed) = (%d, %v)", n, err)
	}

	gotIsolated := make([]byte, len(isolatedPayload))
	if n, err := objectstore.ReadExtents(ctx, store, isolatedExts, gotIsolated, 0); err != nil || n != len(isolatedPayload) || !bytes.Equal(gotIsolated, isolatedPayload) {
		t.Fatalf("ReadExtents(isolated) = (%d, %v)", n, err)
	}

	h, g, p, d, _ = snapshotCounters()
	if h != 0 || g != 0 || p != 0 || d != 0 {
		t.Fatalf("reading local objects made remote HTTP calls: (HEAD=%d GET=%d PUT=%d DEL=%d)", h, g, p, d)
	}

	resetCounters()
	if err := store.Delete(ctx, localKey); err != nil {
		t.Fatalf("store.Delete(local) error = %v", err)
	}
	if err := store.Delete(ctx, isolatedKey); err != nil {
		t.Fatalf("store.Delete(isolated) error = %v", err)
	}
	h, g, p, d, _ = snapshotCounters()
	if h != 0 || g != 0 || p != 0 || d != 0 {
		t.Fatalf("deleting local-only object made remote HTTP calls: (HEAD=%d GET=%d PUT=%d DEL=%d)", h, g, p, d)
	}
	if _, err := store.Stat(ctx, localKey); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("store.Stat(deleted local) = %v, want ErrNotFound", err)
	}
	if _, err := store.Stat(ctx, isolatedKey); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("store.Stat(deleted isolated) = %v, want ErrNotFound", err)
	}

	resetCounters()
	if err := store.Delete(ctx, remoteObjKey); err != nil {
		t.Fatalf("store.Delete(remote) error = %v", err)
	}
	h, g, p, d, _ = snapshotCounters()
	if d != 1 || h != 0 || g != 0 || p != 0 {
		t.Fatalf("deleting remote-backed object HTTP counts = (HEAD=%d GET=%d PUT=%d DEL=%d), want (0,0,0,1)", h, g, p, d)
	}
	if _, err := store.Stat(ctx, remoteObjKey); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("store.Stat(deleted remote) = %v, want ErrNotFound", err)
	}
	if _, err := ossBackend.Head(ctx, s3Key); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("ossBackend.Head(deleted remote) = %v, want ErrNotFound", err)
	}

	srv.mu.Lock()
	violations := append([]string(nil), srv.headerViolations...)
	srv.mu.Unlock()
	if len(violations) > 0 {
		t.Fatalf("unexpected S3 header violations: %v", violations)
	}
}

func TestPut64MiBUsesSinglePutWithDefaultThreshold(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server("")
	defer srv.Close()

	b, err := oss.New(oss.Config{
		Endpoint:        srv.URL(),
		Region:          "cn-hangzhou",
		Bucket:          "single-64m-bucket",
		UsePathStyle:    true,
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	const payloadSize = objectstore.DefaultMaxObjectSize
	payload := make([]byte, payloadSize)
	copy(payload[:16], []byte("bowl-64m-header!"))
	copy(payload[payloadSize/2:payloadSize/2+16], []byte("bowl-64m-middle!"))
	copy(payload[payloadSize-16:], []byte("bowl-64m-footer!"))

	if err := b.Put(ctx, "obj-64m", bytes.NewReader(payload), payloadSize, nil); err != nil {
		t.Fatalf("Put(64MiB) error = %v", err)
	}

	srv.mu.Lock()
	singlePuts := srv.singlePutCount
	multiparts := srv.createMultipartCnt
	violations := append([]string(nil), srv.headerViolations...)
	srv.mu.Unlock()

	if singlePuts != 1 || multiparts != 0 {
		t.Fatalf("singlePutCount=%d createMultipartCnt=%d, want 1 and 0", singlePuts, multiparts)
	}
	if len(violations) > 0 {
		t.Fatalf("forbidden upload headers detected: %v", violations)
	}

	meta, err := b.Head(ctx, "obj-64m")
	if err != nil {
		t.Fatalf("Head(64MiB) error = %v", err)
	}
	if meta.Size != payloadSize {
		t.Fatalf("Head(64MiB).Size = %d, want %d", meta.Size, payloadSize)
	}

	rc, err := b.GetRange(ctx, "obj-64m", payloadSize-16, 16)
	if err != nil {
		t.Fatalf("GetRange(tail) error = %v", err)
	}
	tail, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll(tail) error = %v", err)
	}
	if !bytes.Equal(tail, []byte("bowl-64m-footer!")) {
		t.Fatalf("tail = %q, want %q", tail, "bowl-64m-footer!")
	}
}
