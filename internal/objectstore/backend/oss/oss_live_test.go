package oss_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/backend"
	"github.com/starsrc/bowl/internal/objectstore/backend/oss"
)

func TestLiveOSS(t *testing.T) {
	endpoint := os.Getenv("BOWL_OSS_ENDPOINT")
	region := os.Getenv("BOWL_OSS_REGION")
	bucket := os.Getenv("BOWL_OSS_BUCKET")
	accessKeyID := os.Getenv("BOWL_OSS_ACCESS_KEY_ID")
	accessKeySecret := os.Getenv("BOWL_OSS_ACCESS_KEY_SECRET")
	prefix := os.Getenv("BOWL_OSS_PREFIX")

	if endpoint == "" || region == "" || bucket == "" || accessKeyID == "" || accessKeySecret == "" {
		t.Skip("skipping live OSS test: set BOWL_OSS_ENDPOINT, BOWL_OSS_REGION, BOWL_OSS_BUCKET, BOWL_OSS_ACCESS_KEY_ID, and BOWL_OSS_ACCESS_KEY_SECRET")
	}

	b, err := oss.New(oss.Config{
		Endpoint:           endpoint,
		Region:             region,
		Bucket:             bucket,
		Prefix:             prefix,
		AccessKeyID:        accessKeyID,
		SecretAccessKey:    accessKeySecret,
		PartSize:           oss.MinPartSize,
		MultipartThreshold: oss.MinPartSize,
		UploadConcurrency:  4,
	})
	if err != nil {
		t.Fatalf("oss.New() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	smallObjKey, err := objectstore.GenerateObjectKey()
	if err != nil {
		t.Fatalf("GenerateObjectKey(small) error = %v", err)
	}
	smallRemoteKey, err := objectstore.RemoteObjectKey(smallObjKey)
	if err != nil {
		t.Fatalf("RemoteObjectKey(small) error = %v", err)
	}

	largeObjKey, err := objectstore.GenerateObjectKey()
	if err != nil {
		t.Fatalf("GenerateObjectKey(large) error = %v", err)
	}
	largeRemoteKey, err := objectstore.RemoteObjectKey(largeObjKey)
	if err != nil {
		t.Fatalf("RemoteObjectKey(large) error = %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_ = b.Delete(cleanupCtx, smallRemoteKey)
		_ = b.Delete(cleanupCtx, largeRemoteKey)
	})

	smallPayload := deterministicPayload(64 << 10)
	smallSHA := sha256Hex(smallPayload)
	if err := b.Put(ctx, smallRemoteKey, bytes.NewReader(smallPayload), int64(len(smallPayload)), map[string]string{
		backend.MetaSHA256Key: smallSHA,
	}); err != nil {
		t.Fatalf("Put(small) error = %v", err)
	}

	smallMeta, err := b.Head(ctx, smallRemoteKey)
	if err != nil {
		t.Fatalf("Head(small) error = %v", err)
	}
	if smallMeta.Size != int64(len(smallPayload)) || smallMeta.SHA256 != smallSHA || smallMeta.ETag == "" {
		t.Fatalf("Head(small) = %+v, want size=%d sha=%s", smallMeta, len(smallPayload), smallSHA)
	}

	rc, err := b.GetRange(ctx, smallRemoteKey, 1024, 4096)
	if err != nil {
		t.Fatalf("GetRange(small) error = %v", err)
	}
	gotSmall, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll(small) error = %v", err)
	}
	if !bytes.Equal(gotSmall, smallPayload[1024:1024+4096]) {
		t.Fatalf("GetRange(small) mismatch")
	}

	if err := b.Delete(ctx, smallRemoteKey); err != nil {
		t.Fatalf("Delete(small) error = %v", err)
	}
	if _, err := b.Head(ctx, smallRemoteKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Head(small after delete) error = %v, want ErrNotFound", err)
	}

	largePayload := deterministicPayload(int(oss.MinPartSize) + (1 << 20) + 12345)
	largeSHA := sha256Hex(largePayload)
	if err := b.Put(ctx, largeRemoteKey, bytes.NewReader(largePayload), int64(len(largePayload)), map[string]string{
		backend.MetaSHA256Key: largeSHA,
	}); err != nil {
		t.Fatalf("Put(large multipart) error = %v", err)
	}

	largeMeta, err := b.Head(ctx, largeRemoteKey)
	if err != nil {
		t.Fatalf("Head(large) error = %v", err)
	}
	if largeMeta.Size != int64(len(largePayload)) || largeMeta.SHA256 != largeSHA || largeMeta.ETag == "" {
		t.Fatalf("Head(large) = %+v, want size=%d sha=%s", largeMeta, len(largePayload), largeSHA)
	}

	type rangeReq struct {
		offset int64
		length int64
	}
	ranges := []rangeReq{
		{offset: 0, length: 64 << 10},
		{offset: oss.MinPartSize - (32 << 10), length: 64 << 10},
		{offset: int64(len(largePayload)) - 4096, length: 8192},
		{offset: 1 << 20, length: 128 << 10},
	}

	var wg sync.WaitGroup
	errCh := make(chan error, len(ranges))
	for _, rr := range ranges {
		wg.Add(1)
		go func(req rangeReq) {
			defer wg.Done()
			reader, getErr := b.GetRange(ctx, largeRemoteKey, req.offset, req.length)
			if getErr != nil {
				errCh <- getErr
				return
			}
			got, readErr := io.ReadAll(reader)
			_ = reader.Close()
			if readErr != nil {
				errCh <- readErr
				return
			}
			end := req.offset + req.length
			if end > int64(len(largePayload)) {
				end = int64(len(largePayload))
			}
			if !bytes.Equal(got, largePayload[req.offset:end]) {
				errCh <- errors.New("parallel range content mismatch")
			}
		}(rr)
	}
	wg.Wait()
	close(errCh)

	for rangeErr := range errCh {
		t.Fatalf("parallel GetRange(large) error = %v", rangeErr)
	}

	if err := b.Delete(ctx, largeRemoteKey); err != nil {
		t.Fatalf("Delete(large) error = %v", err)
	}
	if _, err := b.Head(ctx, largeRemoteKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Head(large after delete) error = %v, want ErrNotFound", err)
	}
}
