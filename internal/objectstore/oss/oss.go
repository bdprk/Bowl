package oss

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/starsrc/bowl/internal/objectstore"
)

var _ objectstore.RemoteBackend = (*Backend)(nil)

const maxMultipartParts = 10000

type Backend struct {
	cfg    Config
	client *s3.Client
}

func New(cfg Config) (*Backend, error) {
	normalized, err := cfg.normalize()
	if err != nil {
		return nil, err
	}

	httpClient := normalized.HTTPClient
	if httpClient == nil {
		dialer := &net.Dialer{
			Timeout:   DefaultDialTimeout,
			KeepAlive: 30 * time.Second,
		}
		transport := &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           dialer.DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          DefaultMaxIdleConns,
			MaxIdleConnsPerHost:   DefaultMaxIdleConnsPerHost,
			IdleConnTimeout:       DefaultIdleConnTimeout,
			TLSHandshakeTimeout:   DefaultTLSHandshakeTimeout,
			ResponseHeaderTimeout: normalized.ResponseHeaderTimeout,
			ExpectContinueTimeout: time.Second,
		}
		httpClient = &http.Client{
			Transport: transport,
		}
	}

	var creds aws.CredentialsProvider = aws.AnonymousCredentials{}
	if normalized.AccessKeyID != "" {
		creds = credentials.NewStaticCredentialsProvider(
			normalized.AccessKeyID,
			normalized.SecretAccessKey,
			normalized.SessionToken,
		)
	}

	client := s3.New(s3.Options{
		Region:                     normalized.Region,
		BaseEndpoint:               aws.String(normalized.Endpoint),
		UsePathStyle:               normalized.UsePathStyle,
		Credentials:                creds,
		HTTPClient:                 httpClient,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})

	return &Backend{
		cfg:    normalized,
		client: client,
	}, nil
}

func (b *Backend) Head(ctx context.Context, key string) (objectstore.RemoteMeta, error) {
	ctx = ensureContext(ctx)

	objectKey, err := b.formatKey(key)
	if err != nil {
		return objectstore.RemoteMeta{}, err
	}

	out, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(b.cfg.Bucket),
		Key:    aws.String(objectKey),
	})
	if err != nil {
		if isNotFoundError(err) {
			return objectstore.RemoteMeta{}, fmt.Errorf("%w: %w", objectstore.ErrNotFound, err)
		}
		return objectstore.RemoteMeta{}, mapUnavailableError(err)
	}

	return objectstore.RemoteMeta{
		Size:   aws.ToInt64(out.ContentLength),
		ETag:   aws.ToString(out.ETag),
		SHA256: lookupMetadata(out.Metadata, objectstore.RemoteMetaSHA256Key),
	}, nil
}

func (b *Backend) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	ctx = ensureContext(ctx)

	objectKey, err := b.formatKey(key)
	if err != nil {
		return nil, err
	}
	if offset < 0 || length <= 0 {
		return nil, fmt.Errorf(
			"%w: invalid range offset=%d length=%d",
			objectstore.ErrInvalidInput,
			offset,
			length,
		)
	}
	if offset > math.MaxInt64-(length-1) {
		return nil, fmt.Errorf(
			"%w: range overflow offset=%d length=%d",
			objectstore.ErrInvalidInput,
			offset,
			length,
		)
	}

	end := offset + (length - 1)
	rangeHeader := fmt.Sprintf("bytes=%d-%d", offset, end)

	out, err := b.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(b.cfg.Bucket),
		Key:    aws.String(objectKey),
		Range:  aws.String(rangeHeader),
	})
	if err != nil {
		if isNotFoundError(err) {
			return nil, fmt.Errorf("%w: %w", objectstore.ErrNotFound, err)
		}
		if isOutOfRangeError(err) {
			return nil, fmt.Errorf("%w: %w", objectstore.ErrOutOfRange, err)
		}
		return nil, mapUnavailableError(err)
	}
	if out.Body == nil {
		return nil, fmt.Errorf("%w: empty get response body", objectstore.ErrRemoteUnavailable)
	}

	return out.Body, nil
}

func (b *Backend) Put(ctx context.Context, key string, r io.Reader, size int64, meta map[string]string) error {
	ctx = ensureContext(ctx)

	objectKey, err := b.formatKey(key)
	if err != nil {
		return err
	}
	if r == nil {
		return fmt.Errorf("%w: payload reader must not be nil", objectstore.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return mapUnavailableError(err)
	}

	metaCopy := cloneMetadata(meta)

	if size >= 0 && size <= b.cfg.MultipartThreshold {
		data, readErr := readExact(r, size)
		if readErr != nil {
			return readErr
		}
		return b.putSingle(ctx, objectKey, data, metaCopy)
	}

	if size > b.cfg.MultipartThreshold {
		return b.putMultipart(ctx, objectKey, r, size, metaCopy)
	}

	limit := b.cfg.MultipartThreshold + 1
	if limit <= 0 {
		limit = math.MaxInt64
	}
	initial, err := io.ReadAll(io.LimitReader(r, limit))
	if err != nil {
		return fmt.Errorf("oss put read %q: %w", key, err)
	}
	if int64(len(initial)) <= b.cfg.MultipartThreshold {
		return b.putSingle(ctx, objectKey, initial, metaCopy)
	}

	combined := io.MultiReader(bytes.NewReader(initial), r)
	return b.putMultipart(ctx, objectKey, combined, -1, metaCopy)
}

func (b *Backend) Delete(ctx context.Context, key string) error {
	ctx = ensureContext(ctx)

	objectKey, err := b.formatKey(key)
	if err != nil {
		return err
	}

	_, err = b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.cfg.Bucket),
		Key:    aws.String(objectKey),
	})
	if err != nil {
		if isNotFoundError(err) {
			return nil
		}
		return mapUnavailableError(err)
	}

	return nil
}

func (b *Backend) putSingle(ctx context.Context, objectKey string, data []byte, meta map[string]string) error {
	_, err := b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(b.cfg.Bucket),
		Key:           aws.String(objectKey),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
		Metadata:      meta,
	})
	if err != nil {
		return mapUnavailableError(err)
	}
	return nil
}

func (b *Backend) putMultipart(
	ctx context.Context,
	objectKey string,
	r io.Reader,
	size int64,
	meta map[string]string,
) error {
	if size > 0 && (size-1)/b.cfg.PartSize+1 > maxMultipartParts {
		return fmt.Errorf(
			"%w: payload size %d requires more than %d parts at part size %d",
			objectstore.ErrInvalidInput,
			size,
			maxMultipartParts,
			b.cfg.PartSize,
		)
	}

	createOut, err := b.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:   aws.String(b.cfg.Bucket),
		Key:      aws.String(objectKey),
		Metadata: meta,
	})
	if err != nil {
		return mapUnavailableError(err)
	}
	if createOut.UploadId == nil || *createOut.UploadId == "" {
		return fmt.Errorf("%w: create multipart upload returned empty upload id", objectstore.ErrRemoteUnavailable)
	}

	uploadID := *createOut.UploadId
	completed := false
	defer func() {
		if !completed {
			b.abortMultipart(objectKey, uploadID)
		}
	}()

	uploadCtx, cancelUpload := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancelUpload()

	var (
		errMu    sync.Mutex
		firstErr error
		partsMu  sync.Mutex
		parts    []types.CompletedPart
	)

	recordErr := func(e error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
		cancelUpload()
	}

	getFirstErr := func() error {
		errMu.Lock()
		defer errMu.Unlock()
		return firstErr
	}

	sem := make(chan struct{}, b.cfg.UploadConcurrency)

	var (
		totalRead  int64
		partNumber int
	)

readLoop:
	for {
		if uploadCtx.Err() != nil {
			break readLoop
		}
		select {
		case sem <- struct{}{}:
		case <-uploadCtx.Done():
			break readLoop
		}

		var (
			partData []byte
			done     bool
		)

		if size >= 0 {
			remaining := size - totalRead
			if remaining == 0 {
				var extra [1]byte
				n, readErr := io.ReadFull(r, extra[:])
				<-sem
				if n > 0 {
					recordErr(fmt.Errorf(
						"%w: payload exceeds declared size %d",
						objectstore.ErrInvalidInput,
						size,
					))
					break readLoop
				}
				if readErr != nil && !errors.Is(readErr, io.EOF) {
					recordErr(fmt.Errorf("oss multipart read %q: %w", objectKey, readErr))
				}
				break readLoop
			}

			if remaining < b.cfg.PartSize {
				buf := make([]byte, remaining+1)
				n, readErr := io.ReadFull(r, buf)
				if readErr == nil {
					<-sem
					recordErr(fmt.Errorf(
						"%w: payload exceeds declared size %d",
						objectstore.ErrInvalidInput,
						size,
					))
					break readLoop
				}
				if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
					if int64(n) < remaining {
						<-sem
						recordErr(fmt.Errorf(
							"%w: payload shorter than declared size %d (read %d)",
							objectstore.ErrInvalidInput,
							size,
							totalRead+int64(n),
						))
						break readLoop
					}
					partData = buf[:n]
					totalRead += int64(n)
					done = true
				} else {
					<-sem
					recordErr(fmt.Errorf("oss multipart read %q: %w", objectKey, readErr))
					break readLoop
				}
			} else {
				buf := make([]byte, b.cfg.PartSize)
				n, readErr := io.ReadFull(r, buf)
				if readErr == nil {
					partData = buf[:n]
					totalRead += int64(n)
				} else if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
					<-sem
					recordErr(fmt.Errorf(
						"%w: payload shorter than declared size %d (read %d)",
						objectstore.ErrInvalidInput,
						size,
						totalRead+int64(n),
					))
					break readLoop
				} else {
					<-sem
					recordErr(fmt.Errorf("oss multipart read %q: %w", objectKey, readErr))
					break readLoop
				}
			}
		} else {
			buf := make([]byte, b.cfg.PartSize)
			n, readErr := io.ReadFull(r, buf)
			if readErr == nil {
				partData = buf[:n]
				totalRead += int64(n)
			} else if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				if n == 0 {
					<-sem
					break readLoop
				}
				partData = buf[:n]
				totalRead += int64(n)
				done = true
			} else {
				<-sem
				recordErr(fmt.Errorf("oss multipart read %q: %w", objectKey, readErr))
				break readLoop
			}
		}

		partNumber++
		if partNumber > maxMultipartParts {
			<-sem
			recordErr(fmt.Errorf(
				"%w: upload exceeds max multipart parts %d",
				objectstore.ErrInvalidInput,
				maxMultipartParts,
			))
			break readLoop
		}

		wg.Add(1)
		go func(partNum int32, payload []byte) {
			defer wg.Done()
			defer func() { <-sem }()

			out, uploadErr := b.client.UploadPart(uploadCtx, &s3.UploadPartInput{
				Bucket:        aws.String(b.cfg.Bucket),
				Key:           aws.String(objectKey),
				UploadId:      aws.String(uploadID),
				PartNumber:    aws.Int32(partNum),
				Body:          bytes.NewReader(payload),
				ContentLength: aws.Int64(int64(len(payload))),
			})
			if uploadErr != nil {
				recordErr(mapUnavailableError(uploadErr))
				return
			}
			if out.ETag == nil || *out.ETag == "" {
				recordErr(fmt.Errorf("%w: upload part %d returned empty etag", objectstore.ErrRemoteUnavailable, partNum))
				return
			}

			partsMu.Lock()
			parts = append(parts, types.CompletedPart{
				ETag:       out.ETag,
				PartNumber: aws.Int32(partNum),
			})
			partsMu.Unlock()
		}(int32(partNumber), partData)

		if done {
			break readLoop
		}
	}

	wg.Wait()

	if first := getFirstErr(); first != nil {
		return first
	}
	if err := ctx.Err(); err != nil {
		return mapUnavailableError(err)
	}
	if size >= 0 && totalRead != size {
		return fmt.Errorf(
			"%w: payload size mismatch: expected %d, read %d",
			objectstore.ErrInvalidInput,
			size,
			totalRead,
		)
	}
	if len(parts) == 0 {
		return fmt.Errorf("%w: multipart upload produced zero parts", objectstore.ErrInvalidInput)
	}

	sort.Slice(parts, func(i, j int) bool {
		return aws.ToInt32(parts[i].PartNumber) < aws.ToInt32(parts[j].PartNumber)
	})

	_, err = b.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(b.cfg.Bucket),
		Key:      aws.String(objectKey),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: parts,
		},
	})
	if err != nil {
		return mapUnavailableError(err)
	}

	completed = true
	return nil
}

func (b *Backend) abortMultipart(objectKey, uploadID string) {
	abortCtx, cancel := context.WithTimeout(context.Background(), DefaultAbortTimeout)
	defer cancel()

	_, _ = b.client.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(b.cfg.Bucket),
		Key:      aws.String(objectKey),
		UploadId: aws.String(uploadID),
	})
}

func (b *Backend) formatKey(key string) (string, error) {
	if hasControlChar(key) {
		return "", fmt.Errorf("%w: remote key contains control characters", objectstore.ErrInvalidInput)
	}
	trimmed := strings.Trim(strings.TrimSpace(key), "/")
	if trimmed == "" {
		return "", fmt.Errorf("%w: remote key must not be empty", objectstore.ErrInvalidInput)
	}
	if b.cfg.Prefix == "" {
		return trimmed, nil
	}
	return b.cfg.Prefix + "/" + trimmed, nil
}

func readExact(r io.Reader, size int64) ([]byte, error) {
	limit := size + 1
	if limit <= size {
		limit = size
	}
	data, err := io.ReadAll(io.LimitReader(r, limit))
	if err != nil {
		return nil, fmt.Errorf("oss put read payload: %w", err)
	}
	if int64(len(data)) < size {
		return nil, fmt.Errorf(
			"%w: payload shorter than declared size %d (read %d)",
			objectstore.ErrInvalidInput,
			size,
			len(data),
		)
	}
	if int64(len(data)) > size {
		return nil, fmt.Errorf("%w: payload exceeds declared size %d", objectstore.ErrInvalidInput, size)
	}
	if limit == size {
		var extra [1]byte
		n, extraErr := io.ReadFull(r, extra[:])
		if n > 0 {
			return nil, fmt.Errorf("%w: payload exceeds declared size %d", objectstore.ErrInvalidInput, size)
		}
		if extraErr != nil && !errors.Is(extraErr, io.EOF) {
			return nil, fmt.Errorf("oss put verify trailing bytes: %w", extraErr)
		}
	}
	return data, nil
}

func ensureContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func cloneMetadata(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(meta))
	for k, v := range meta {
		cloned[k] = v
	}
	return cloned
}

func lookupMetadata(meta map[string]string, key string) string {
	if v, ok := meta[key]; ok {
		return v
	}
	for k, v := range meta {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

func isNotFoundError(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchBucket":
			return false
		case "NotFound", "NoSuchKey", "404":
			return true
		}
	}

	var notFound *types.NotFound
	if errors.As(err, &notFound) {
		return true
	}

	var noSuchKey *types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}

	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
		return true
	}

	return false
}

func isOutOfRangeError(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "InvalidRange", "RequestedRangeNotSatisfiable":
			return true
		}
	}

	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusRequestedRangeNotSatisfiable {
		return true
	}

	return false
}

func mapUnavailableError(err error) error {
	return fmt.Errorf("%w: %w", objectstore.ErrRemoteUnavailable, err)
}
