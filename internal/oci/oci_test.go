package oci

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
)

type testLayer struct {
	compressed   []byte
	uncompressed []byte
	mediaType    types.MediaType
	digest       v1.Hash
	diffID       v1.Hash
}

func (l *testLayer) Digest() (v1.Hash, error)       { return l.digest, nil }
func (l *testLayer) DiffID() (v1.Hash, error)       { return l.diffID, nil }
func (l *testLayer) Compressed() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(l.compressed)), nil
}
func (l *testLayer) Uncompressed() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(l.uncompressed)), nil
}
func (l *testLayer) Size() (int64, error)             { return int64(len(l.compressed)), nil }
func (l *testLayer) MediaType() (types.MediaType, error) { return l.mediaType, nil }

func makeHash(data []byte) v1.Hash {
	sum := sha256.Sum256(data)
	return v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(sum[:])}
}

func makeTestLayer(t *testing.T, tarBytes []byte, comp layerCompression, mediaType types.MediaType) *testLayer {
	t.Helper()
	var compBytes []byte
	switch comp {
	case compressionGzip:
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		if _, err := gw.Write(tarBytes); err != nil {
			t.Fatalf("gzip write error = %v", err)
		}
		if err := gw.Close(); err != nil {
			t.Fatalf("gzip close error = %v", err)
		}
		compBytes = buf.Bytes()
		if mediaType == "" {
			mediaType = types.OCILayer
		}
	case compressionZstd:
		var buf bytes.Buffer
		zw, err := zstd.NewWriter(&buf)
		if err != nil {
			t.Fatalf("zstd new writer error = %v", err)
		}
		if _, err := zw.Write(tarBytes); err != nil {
			t.Fatalf("zstd write error = %v", err)
		}
		if err := zw.Close(); err != nil {
			t.Fatalf("zstd close error = %v", err)
		}
		compBytes = buf.Bytes()
		if mediaType == "" {
			mediaType = types.OCILayerZStd
		}
	default:
		compBytes = slices.Clone(tarBytes)
		if mediaType == "" {
			mediaType = types.OCIUncompressedLayer
		}
	}
	return &testLayer{
		compressed:   compBytes,
		uncompressed: slices.Clone(tarBytes),
		mediaType:    mediaType,
		digest:       makeHash(compBytes),
		diffID:       makeHash(tarBytes),
	}
}

type testRegistry struct {
	server        *httptest.Server
	host          string
	totalReqs     atomic.Int64
	mu            sync.Mutex
	blobGetCounts map[string]int
	tamperBlob    map[string]func([]byte) []byte
	blobHooks     map[string]func(context.Context)
}

func newTestRegistry(t *testing.T) *testRegistry {
	t.Helper()
	tr := &testRegistry{
		blobGetCounts: make(map[string]int),
		tamperBlob:    make(map[string]func([]byte) []byte),
		blobHooks:     make(map[string]func(context.Context)),
	}
	baseHandler := registry.New(registry.Logger(log.New(io.Discard, "", 0)))

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.totalReqs.Add(1)
		var digest string
		if r.Method == http.MethodGet {
			if idx := strings.Index(r.URL.Path, "/blobs/sha256:"); idx >= 0 {
				digest = r.URL.Path[idx+len("/blobs/"):]
				tr.mu.Lock()
				tr.blobGetCounts[digest]++
				tamperFn := tr.tamperBlob[digest]
				hookFn := tr.blobHooks[digest]
				tr.mu.Unlock()

				if hookFn != nil {
					hookFn(r.Context())
					if r.Context().Err() != nil {
						return
					}
				}

				if tamperFn != nil {
					rec := httptest.NewRecorder()
					baseHandler.ServeHTTP(rec, r)
					for k, vals := range rec.Header() {
						for _, v := range vals {
							w.Header().Add(k, v)
						}
					}
					body := tamperFn(rec.Body.Bytes())
					w.Header().Del("Content-Length")
					w.WriteHeader(rec.Code)
					_, _ = w.Write(body)
					return
				}
			}
		}
		baseHandler.ServeHTTP(w, r)
	})

	tr.server = httptest.NewServer(handler)
	t.Cleanup(tr.server.Close)
	u, err := url.Parse(tr.server.URL)
	if err != nil {
		t.Fatalf("parse registry server url: %v", err)
	}
	tr.host = u.Host
	return tr
}

func (tr *testRegistry) ref(repoTag string) string {
	return tr.host + "/" + repoTag
}

func (tr *testRegistry) blobGets(digest string) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.blobGetCounts[digest]
}

func (tr *testRegistry) setTamper(digest string, fn func([]byte) []byte) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if fn == nil {
		delete(tr.tamperBlob, digest)
		return
	}
	tr.tamperBlob[digest] = fn
}

func (tr *testRegistry) setBlobHook(digest string, fn func(context.Context)) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if fn == nil {
		delete(tr.blobHooks, digest)
		return
	}
	tr.blobHooks[digest] = fn
}

func (tr *testRegistry) pushImage(t *testing.T, repoTag string, img v1.Image) v1.Hash {
	t.Helper()
	ref, err := name.ParseReference(tr.ref(repoTag), name.Insecure)
	if err != nil {
		t.Fatalf("parse push ref %q: %v", repoTag, err)
	}
	if err := remote.Write(ref, img, remote.WithTransport(tr.server.Client().Transport)); err != nil {
		t.Fatalf("remote.Write(%q) error = %v", repoTag, err)
	}
	d, err := img.Digest()
	if err != nil {
		t.Fatalf("img.Digest() error = %v", err)
	}
	return d
}

func (tr *testRegistry) pushIndex(t *testing.T, repoTag string, idx v1.ImageIndex) v1.Hash {
	t.Helper()
	ref, err := name.ParseReference(tr.ref(repoTag), name.Insecure)
	if err != nil {
		t.Fatalf("parse push index ref %q: %v", repoTag, err)
	}
	if err := remote.WriteIndex(ref, idx, remote.WithTransport(tr.server.Client().Transport)); err != nil {
		t.Fatalf("remote.WriteIndex(%q) error = %v", repoTag, err)
	}
	d, err := idx.Digest()
	if err != nil {
		t.Fatalf("idx.Digest() error = %v", err)
	}
	return d
}

func buildImage(t *testing.T, platform Platform, cfg v1.Config, created time.Time, layers ...v1.Layer) v1.Image {
	t.Helper()
	img := mutate.MediaType(empty.Image, types.OCIManifestSchema1)
	img = mutate.ConfigMediaType(img, types.OCIConfigJSON)
	var err error
	if len(layers) > 0 {
		img, err = mutate.AppendLayers(img, layers...)
		if err != nil {
			t.Fatalf("mutate.AppendLayers error = %v", err)
		}
	}
	cf, err := img.ConfigFile()
	if err != nil {
		t.Fatalf("img.ConfigFile error = %v", err)
	}
	cf = cf.DeepCopy()
	cf.OS = platform.OS
	cf.Architecture = platform.Architecture
	cf.Variant = platform.Variant
	cf.Config = cfg
	if !created.IsZero() {
		cf.Created = v1.Time{Time: created.UTC()}
	}
	img, err = mutate.ConfigFile(img, cf)
	if err != nil {
		t.Fatalf("mutate.ConfigFile error = %v", err)
	}
	return img
}

type testOCIEnv struct {
	pool   *pgxpool.Pool
	layers layer.Store
	store  Store
	reg    *testRegistry
}

func newTestOCIEnv(t *testing.T, optsOverride func(*Options)) *testOCIEnv {
	t.Helper()
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objects, err := objectstore.New(ctx, objectstore.Options{
		DB:      pool,
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	layers, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objects,
	})
	if err != nil {
		t.Fatalf("layer.New() error = %v", err)
	}
	reg := newTestRegistry(t)

	opts := Options{
		DB:              pool,
		Layers:          layers,
		DefaultPlatform: Platform{OS: "linux", Architecture: "amd64"},
		Transport:       reg.server.Client().Transport,
		Insecure:        true,
		InflightTTL:     time.Hour,
	}
	if optsOverride != nil {
		optsOverride(&opts)
	}
	st, err := New(ctx, opts)
	if err != nil {
		t.Fatalf("oci.New() error = %v", err)
	}
	return &testOCIEnv{
		pool:   pool,
		layers: layers,
		store:  st,
		reg:    reg,
	}
}

func countTableRows(t *testing.T, pool *pgxpool.Pool, table string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s error = %v", table, err)
	}
	return n
}

func TestConstructorAndValidationErrors(t *testing.T) {
	if err := Migrate(nil, nil); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Migrate(nil, nil) = %v, want ErrNilContext", err)
	}
	if err := Migrate(context.Background(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Migrate(bg, nil) = %v, want ErrInvalidInput", err)
	}
	if _, err := New(nil, Options{}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("New(nil) = %v, want ErrNilContext", err)
	}
	if _, err := New(context.Background(), Options{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("New(empty) = %v, want ErrInvalidInput", err)
	}
	if _, err := New(context.Background(), Options{DB: &pgxpool.Pool{}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("New(nil Layers) = %v, want ErrInvalidInput", err)
	}
	if _, err := New(context.Background(), Options{
		DB:          &pgxpool.Pool{},
		Layers:      dummyLayerStore{},
		InflightTTL: -time.Second,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("New(negative InflightTTL) = %v, want ErrInvalidInput", err)
	}
	if _, err := New(context.Background(), Options{
		DB:              &pgxpool.Pool{},
		Layers:          dummyLayerStore{},
		DefaultPlatform: Platform{OS: "bad/os", Architecture: "amd64"},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("New(bad DefaultPlatform) = %v, want ErrInvalidInput", err)
	}
}

type dummyLayerStore struct {
	layer.Store
}

func TestPullSingleAndMultiLayerWithChainIDSharing(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()

	l0Tar := buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "etc/os-release", Mode: 0o644}, body: []byte("ID=bowl\n")},
		{hdr: tar.Header{Name: "usr/bin/base", Mode: 0o755}, body: []byte("base-bin")},
	})
	l1aTar := buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "app/service", Mode: 0o755}, body: []byte("python-app")},
	})
	l1bTar := buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "app/node", Mode: 0o755}, body: []byte("node-app")},
	})

	l0 := makeTestLayer(t, l0Tar, compressionGzip, types.OCILayer)
	l1a := makeTestLayer(t, l1aTar, compressionGzip, types.OCILayer)
	l1b := makeTestLayer(t, l1bTar, compressionGzip, types.OCILayer)

	createdAt := time.Date(2025, 5, 1, 10, 20, 30, 0, time.UTC)
	imgAObj := buildImage(t, Platform{OS: "linux", Architecture: "amd64"}, v1.Config{
		User:         "1000:1000",
		Env:          []string{"PATH=/usr/bin", "APP=py"},
		Entrypoint:   []string{"/app/service"},
		Cmd:          []string{"--serve"},
		WorkingDir:   "/app",
		StopSignal:   "SIGTERM",
		ExposedPorts: map[string]struct{}{"8080/tcp": {}, "443/tcp": {}},
		Volumes:      map[string]struct{}{"/data": {}, "/cache": {}},
		Labels:       map[string]string{"org.bowl.role": "python"},
	}, createdAt, l0, l1a)

	imgBObj := buildImage(t, Platform{OS: "linux", Architecture: "amd64"}, v1.Config{
		Env:        []string{"APP=node"},
		Entrypoint: []string{"/app/node"},
	}, createdAt, l0, l1b)

	digestA := env.reg.pushImage(t, "test/python:3.12", imgAObj)
	digestB := env.reg.pushImage(t, "test/node:22", imgBObj)

	pulledA, err := env.store.Pull(ctx, env.reg.ref("test/python:3.12"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull(python) error = %v", err)
	}
	if pulledA.Digest != digestA.String() {
		t.Fatalf("pulledA.Digest = %q, want %q", pulledA.Digest, digestA.String())
	}
	if len(pulledA.DiffIDs) != 2 || len(pulledA.ChainIDs) != 2 {
		t.Fatalf("pulledA diff/chain len = %d/%d, want 2/2", len(pulledA.DiffIDs), len(pulledA.ChainIDs))
	}
	if pulledA.ChainIDs[0] != l0.diffID.String() || pulledA.ChainIDs[1] != ComputeChainID(l0.diffID.String(), l1a.diffID.String()) {
		t.Fatalf("pulledA.ChainIDs = %v", pulledA.ChainIDs)
	}
	if pulledA.Config.User != "1000:1000" ||
		pulledA.Config.WorkingDir != "/app" ||
		pulledA.Config.StopSignal != "SIGTERM" ||
		!slices.Equal(pulledA.Config.Entrypoint, []string{"/app/service"}) ||
		!slices.Equal(pulledA.Config.Cmd, []string{"--serve"}) ||
		!slices.Equal(pulledA.Config.ExposedPorts, []string{"443/tcp", "8080/tcp"}) ||
		!slices.Equal(pulledA.Config.Volumes, []string{"/cache", "/data"}) ||
		pulledA.Config.Labels["org.bowl.role"] != "python" {
		t.Fatalf("pulledA.Config = %+v", pulledA.Config)
	}
	if !pulledA.CreatedAt.Equal(createdAt) {
		t.Fatalf("pulledA.CreatedAt = %v, want %v", pulledA.CreatedAt, createdAt)
	}

	metaA, err := env.layers.StatLayer(ctx, pulledA.LayerID)
	if err != nil || metaA.State != layer.StateSealed {
		t.Fatalf("StatLayer(pulledA) = %+v, %v; want sealed", metaA, err)
	}
	if got, _ := readLayerFile(t, env.layers, pulledA.LayerID, "/etc/os-release"); string(got) != "ID=bowl\n" {
		t.Fatalf("/etc/os-release = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, pulledA.LayerID, "/app/service"); string(got) != "python-app" {
		t.Fatalf("/app/service = %q", got)
	}

	wantUsageA := Usage{Bytes: int64(len("ID=bowl\n") + len("base-bin") + len("python-app")), Files: 7}
	if pulledA.Usage != wantUsageA {
		t.Fatalf("pulledA.Usage = %+v, want %+v", pulledA.Usage, wantUsageA)
	}

	if gets := env.reg.blobGets(l0.digest.String()); gets != 1 {
		t.Fatalf("L0 blob gets after imgA = %d, want 1", gets)
	}

	pulledB, err := env.store.Pull(ctx, env.reg.ref("test/node:22"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull(node) error = %v", err)
	}
	if pulledB.Digest != digestB.String() {
		t.Fatalf("pulledB.Digest = %q, want %q", pulledB.Digest, digestB.String())
	}
	if pulledB.ChainIDs[0] != pulledA.ChainIDs[0] {
		t.Fatalf("shared base ChainID mismatch: %q vs %q", pulledB.ChainIDs[0], pulledA.ChainIDs[0])
	}
	if gets := env.reg.blobGets(l0.digest.String()); gets != 1 {
		t.Fatalf("L0 blob gets after imgB = %d, want 1 (zero re-download)", gets)
	}
	if gets := env.reg.blobGets(l1b.digest.String()); gets != 1 {
		t.Fatalf("L1b blob gets = %d, want 1", gets)
	}

	if got, _ := readLayerFile(t, env.layers, pulledB.LayerID, "/etc/os-release"); string(got) != "ID=bowl\n" {
		t.Fatalf("imgB /etc/os-release = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, pulledB.LayerID, "/app/node"); string(got) != "node-app" {
		t.Fatalf("imgB /app/node = %q", got)
	}
	if _, err := env.layers.ResolvePath(ctx, pulledB.LayerID, "/app/service", false); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("imgB /app/service err = %v, want ErrNotFound", err)
	}
	wantUsageB := Usage{Bytes: int64(len("ID=bowl\n") + len("base-bin") + len("node-app")), Files: 7}
	if pulledB.Usage != wantUsageB {
		t.Fatalf("pulledB.Usage = %+v, want %+v", pulledB.Usage, wantUsageB)
	}
}

func TestPullCompressionFormats(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	cases := []struct {
		name      string
		repoTag   string
		comp      layerCompression
		mediaType types.MediaType
		body      string
	}{
		{
			name:      "gzip",
			repoTag:   "comp/gzip:v1",
			comp:      compressionGzip,
			mediaType: types.OCILayer,
			body:      "gzip-payload",
		},
		{
			name:      "zstd",
			repoTag:   "comp/zstd:v1",
			comp:      compressionZstd,
			mediaType: types.OCILayerZStd,
			body:      "zstd-payload",
		},
		{
			name:      "raw",
			repoTag:   "comp/raw:v1",
			comp:      compressionRaw,
			mediaType: types.OCIUncompressedLayer,
			body:      "raw-payload",
		},
		{
			name:      "magic-zstd-fallback",
			repoTag:   "comp/magic-zstd:v1",
			comp:      compressionZstd,
			mediaType: types.MediaType("application/octet-stream"),
			body:      "magic-zstd-payload",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tarBytes := buildTar(t, []tarEntrySpec{
				{hdr: tar.Header{Name: "payload.txt", Mode: 0o644}, body: []byte(tc.body)},
			})
			lyr := makeTestLayer(t, tarBytes, tc.comp, tc.mediaType)
			img := buildImage(t, plat, v1.Config{}, time.Time{}, lyr)
			env.reg.pushImage(t, tc.repoTag, img)

			pulled, err := env.store.Pull(ctx, env.reg.ref(tc.repoTag), PullOptions{})
			if err != nil {
				t.Fatalf("Pull(%s) error = %v", tc.name, err)
			}
			got, _ := readLayerFile(t, env.layers, pulled.LayerID, "/payload.txt")
			if string(got) != tc.body {
				t.Fatalf("payload = %q, want %q", got, tc.body)
			}
		})
	}

	t.Run("scratch-0-layer", func(t *testing.T) {
		scratchImg := buildImage(t, plat, v1.Config{Cmd: []string{"/hello"}}, time.Time{})
		env.reg.pushImage(t, "comp/scratch:v1", scratchImg)

		pulled, err := env.store.Pull(ctx, env.reg.ref("comp/scratch:v1"), PullOptions{})
		if err != nil {
			t.Fatalf("Pull(scratch) error = %v", err)
		}
		if len(pulled.DiffIDs) != 0 || len(pulled.ChainIDs) != 0 {
			t.Fatalf("scratch diff/chain = %v/%v, want empty", pulled.DiffIDs, pulled.ChainIDs)
		}
		if pulled.Usage != (Usage{Bytes: 0, Files: 0}) {
			t.Fatalf("scratch usage = %+v, want zero", pulled.Usage)
		}
		meta, err := env.layers.StatLayer(ctx, pulled.LayerID)
		if err != nil || meta.State != layer.StateSealed {
			t.Fatalf("scratch StatLayer = %+v, %v; want sealed", meta, err)
		}
		entries, err := env.layers.ReadDir(ctx, pulled.LayerID, layer.RootIno)
		if err != nil || len(entries) != 0 {
			t.Fatalf("scratch root entries = %+v, %v; want empty", entries, err)
		}
	})
}

func TestPullMultiArchAndPullPolicy(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()

	amd64Plat := Platform{OS: "linux", Architecture: "amd64"}
	arm64Plat := Platform{OS: "linux", Architecture: "arm64"}

	sharedBase := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "common.txt", Mode: 0o644}, body: []byte("shared")},
	}), compressionGzip, types.OCILayer)

	amd64Layer := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "arch.txt", Mode: 0o644}, body: []byte("amd64-v1")},
	}), compressionGzip, types.OCILayer)
	arm64Layer := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "arch.txt", Mode: 0o644}, body: []byte("arm64-v1")},
	}), compressionGzip, types.OCILayer)

	amd64Img := buildImage(t, amd64Plat, v1.Config{}, time.Time{}, sharedBase, amd64Layer)
	arm64Img := buildImage(t, arm64Plat, v1.Config{}, time.Time{}, sharedBase, arm64Layer)

	idx := mutate.IndexMediaType(empty.Index, types.OCIImageIndex)
	idx = mutate.AppendManifests(idx,
		mutate.IndexAddendum{
			Add: amd64Img,
			Descriptor: v1.Descriptor{
				Platform: &v1.Platform{OS: "linux", Architecture: "amd64"},
			},
		},
		mutate.IndexAddendum{
			Add: arm64Img,
			Descriptor: v1.Descriptor{
				Platform: &v1.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"},
			},
		},
	)
	env.reg.pushIndex(t, "multi/app:v1", idx)

	pulledAmd64, err := env.store.Pull(ctx, env.reg.ref("multi/app:v1"), PullOptions{Platform: amd64Plat})
	if err != nil {
		t.Fatalf("Pull amd64 error = %v", err)
	}
	pulledArm64, err := env.store.Pull(ctx, env.reg.ref("multi/app:v1"), PullOptions{Platform: arm64Plat})
	if err != nil {
		t.Fatalf("Pull arm64 error = %v", err)
	}
	if pulledAmd64.Digest == pulledArm64.Digest {
		t.Fatalf("expected distinct digests for amd64 and arm64")
	}
	if got, _ := readLayerFile(t, env.layers, pulledAmd64.LayerID, "/arch.txt"); string(got) != "amd64-v1" {
		t.Fatalf("amd64 /arch.txt = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, pulledArm64.LayerID, "/arch.txt"); string(got) != "arm64-v1" {
		t.Fatalf("arm64 /arch.txt = %q", got)
	}
	if gets := env.reg.blobGets(sharedBase.digest.String()); gets != 1 {
		t.Fatalf("sharedBase blob gets = %d, want 1", gets)
	}

	reqsBefore := env.reg.totalReqs.Load()
	cached, err := env.store.Pull(ctx, env.reg.ref("multi/app:v1"), PullOptions{
		Platform: amd64Plat,
		Policy:   PullIfNotPresent,
	})
	if err != nil {
		t.Fatalf("PullIfNotPresent cached error = %v", err)
	}
	if cached.Digest != pulledAmd64.Digest {
		t.Fatalf("cached digest = %q, want %q", cached.Digest, pulledAmd64.Digest)
	}
	if env.reg.totalReqs.Load() != reqsBefore {
		t.Fatalf("PullIfNotPresent made %d network requests, want 0", env.reg.totalReqs.Load()-reqsBefore)
	}

	amd64LayerV2 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "arch.txt", Mode: 0o644}, body: []byte("amd64-v2")},
	}), compressionGzip, types.OCILayer)
	amd64ImgV2 := buildImage(t, amd64Plat, v1.Config{}, time.Time{}, sharedBase, amd64LayerV2)
	idxV2 := mutate.IndexMediaType(empty.Index, types.OCIImageIndex)
	idxV2 = mutate.AppendManifests(idxV2,
		mutate.IndexAddendum{
			Add: amd64ImgV2,
			Descriptor: v1.Descriptor{
				Platform: &v1.Platform{OS: "linux", Architecture: "amd64"},
			},
		},
		mutate.IndexAddendum{
			Add: arm64Img,
			Descriptor: v1.Descriptor{
				Platform: &v1.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"},
			},
		},
	)
	env.reg.pushIndex(t, "multi/app:v1", idxV2)

	reqsBefore = env.reg.totalReqs.Load()
	stillOld, err := env.store.Pull(ctx, env.reg.ref("multi/app:v1"), PullOptions{
		Platform: amd64Plat,
		Policy:   PullIfNotPresent,
	})
	if err != nil || stillOld.Digest != pulledAmd64.Digest || env.reg.totalReqs.Load() != reqsBefore {
		t.Fatalf("PullIfNotPresent after remote update: digest=%q err=%v reqs=%d", stillOld.Digest, err, env.reg.totalReqs.Load()-reqsBefore)
	}

	updated, err := env.store.Pull(ctx, env.reg.ref("multi/app:v1"), PullOptions{
		Platform: amd64Plat,
		Policy:   PullAlways,
	})
	if err != nil {
		t.Fatalf("PullAlways error = %v", err)
	}
	if updated.Digest == pulledAmd64.Digest {
		t.Fatalf("PullAlways did not update to new digest")
	}
	if got, _ := readLayerFile(t, env.layers, updated.LayerID, "/arch.txt"); string(got) != "amd64-v2" {
		t.Fatalf("updated /arch.txt = %q, want amd64-v2", got)
	}
	if gets := env.reg.blobGets(sharedBase.digest.String()); gets != 1 {
		t.Fatalf("sharedBase re-downloaded on PullAlways: gets = %d, want 1", gets)
	}

	arm64Resolved, err := env.store.Resolve(ctx, env.reg.ref("multi/app:v1"), arm64Plat)
	if err != nil || arm64Resolved.Digest != pulledArm64.Digest {
		t.Fatalf("arm64 tag corrupted after amd64 PullAlways: %+v, %v", arm64Resolved, err)
	}

	if _, err := env.store.Pull(ctx, env.reg.ref("multi/app:v1"), PullOptions{
		Platform: Platform{OS: "linux", Architecture: "s390x"},
	}); !errors.Is(err, ErrPlatformNotFound) {
		t.Fatalf("missing platform error = %v, want ErrPlatformNotFound", err)
	}

	if _, err := env.store.Pull(ctx, env.reg.ref("multi/does-not-exist:v9"), PullOptions{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing image error = %v, want ErrNotFound", err)
	}

	digestOnlyImg := buildImage(t, amd64Plat, v1.Config{}, time.Time{}, makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "bydigest.txt", Mode: 0o644}, body: []byte("digest-pull")},
	}), compressionGzip, types.OCILayer))
	byDigestHash := env.reg.pushImage(t, "multi/bydigest:temp", digestOnlyImg)
	digestRef := env.reg.ref("multi/bydigest@" + byDigestHash.String())

	pulledByDigest, err := env.store.Pull(ctx, digestRef, PullOptions{})
	if err != nil {
		t.Fatalf("Pull by digest error = %v", err)
	}
	if pulledByDigest.Digest != byDigestHash.String() {
		t.Fatalf("pulledByDigest.Digest = %q, want %q", pulledByDigest.Digest, byDigestHash.String())
	}
	tags, err := env.store.ListTags(ctx)
	if err != nil {
		t.Fatalf("ListTags error = %v", err)
	}
	for _, tg := range tags {
		if tg.ImageDigest == byDigestHash.String() {
			t.Fatalf("unexpected tag created for digest pull: %+v", tg)
		}
	}

	reqsBefore = env.reg.totalReqs.Load()
	cachedByDigest, err := env.store.Pull(ctx, digestRef, PullOptions{Policy: PullIfNotPresent})
	if err != nil || cachedByDigest.Digest != byDigestHash.String() || env.reg.totalReqs.Load() != reqsBefore {
		t.Fatalf("cached digest pull failed: %+v, err=%v, reqs=%d", cachedByDigest, err, env.reg.totalReqs.Load()-reqsBefore)
	}
}

func TestDigestVerificationAndSecurityRejection(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	t.Run("tampered-compressed-blob", func(t *testing.T) {
		tarBytes := buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "hello.txt", Mode: 0o644}, body: []byte("authentic-content")},
		})
		lyr := makeTestLayer(t, tarBytes, compressionGzip, types.OCILayer)
		img := buildImage(t, plat, v1.Config{}, time.Time{}, lyr)
		env.reg.pushImage(t, "sec/tamper-blob:v1", img)

		env.reg.setTamper(lyr.digest.String(), func(b []byte) []byte {
			out := slices.Clone(b)
			if len(out) > 10 {
				out[len(out)-1] ^= 0xff
			}
			return out
		})
		defer env.reg.setTamper(lyr.digest.String(), nil)

		if _, err := env.store.Pull(ctx, env.reg.ref("sec/tamper-blob:v1"), PullOptions{}); !errors.Is(err, ErrDigestMismatch) {
			t.Fatalf("tampered compressed blob error = %v, want ErrDigestMismatch", err)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 0 {
			t.Fatalf("leaked chain_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})

	t.Run("tampered-diff-id", func(t *testing.T) {
		tarBytes := buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "hello.txt", Mode: 0o644}, body: []byte("real-content")},
		})
		lyr := makeTestLayer(t, tarBytes, compressionGzip, types.OCILayer)
		lyr.diffID = v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("b", 64)}
		img := buildImage(t, plat, v1.Config{}, time.Time{}, lyr)
		env.reg.pushImage(t, "sec/tamper-diff:v1", img)

		if _, err := env.store.Pull(ctx, env.reg.ref("sec/tamper-diff:v1"), PullOptions{}); !errors.Is(err, ErrDigestMismatch) {
			t.Fatalf("tampered diffID error = %v, want ErrDigestMismatch", err)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 0 {
			t.Fatalf("leaked chain_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})

	t.Run("zip-slip-rejected", func(t *testing.T) {
		badTar := buildRawHeaderTar(t, "../../etc/passwd", tar.TypeReg, "")
		lyr := makeTestLayer(t, badTar, compressionGzip, types.OCILayer)
		img := buildImage(t, plat, v1.Config{}, time.Time{}, lyr)
		env.reg.pushImage(t, "sec/zipslip:v1", img)

		if _, err := env.store.Pull(ctx, env.reg.ref("sec/zipslip:v1"), PullOptions{}); !errors.Is(err, ErrInvalidImage) {
			t.Fatalf("zip-slip error = %v, want ErrInvalidImage", err)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})

	t.Run("non-utf8-rejected", func(t *testing.T) {
		badTar := buildRawHeaderTar(t, "bad-\xff-file", tar.TypeReg, "")
		lyr := makeTestLayer(t, badTar, compressionGzip, types.OCILayer)
		img := buildImage(t, plat, v1.Config{}, time.Time{}, lyr)
		env.reg.pushImage(t, "sec/nonutf8:v1", img)

		if _, err := env.store.Pull(ctx, env.reg.ref("sec/nonutf8:v1"), PullOptions{}); !errors.Is(err, ErrInvalidImage) {
			t.Fatalf("non-utf8 error = %v, want ErrInvalidImage", err)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})

	t.Run("zstd-tampered-compressed-blob", func(t *testing.T) {
		tarBytes := buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "big.bin", Mode: 0o644}, body: bytes.Repeat([]byte("zstd-test-data-"), 4096)},
		})
		lyr := makeTestLayer(t, tarBytes, compressionZstd, types.OCILayerZStd)
		img := buildImage(t, plat, v1.Config{}, time.Time{}, lyr)
		env.reg.pushImage(t, "sec/zstd-tamper:v1", img)

		env.reg.setTamper(lyr.digest.String(), func(b []byte) []byte {
			out := slices.Clone(b)
			if len(out) > 20 {
				out[len(out)/2] ^= 0xff
			}
			return out
		})
		defer env.reg.setTamper(lyr.digest.String(), nil)

		if _, err := env.store.Pull(ctx, env.reg.ref("sec/zstd-tamper:v1"), PullOptions{}); !errors.Is(err, ErrDigestMismatch) {
			t.Fatalf("zstd tampered compressed blob error = %v, want ErrDigestMismatch", err)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})

	t.Run("zstd-zip-slip-rejected", func(t *testing.T) {
		badTar := buildRawHeaderTar(t, "../../etc/shadow", tar.TypeReg, "")
		lyr := makeTestLayer(t, badTar, compressionZstd, types.OCILayerZStd)
		img := buildImage(t, plat, v1.Config{}, time.Time{}, lyr)
		env.reg.pushImage(t, "sec/zstd-zipslip:v1", img)

		if _, err := env.store.Pull(ctx, env.reg.ref("sec/zstd-zipslip:v1"), PullOptions{}); !errors.Is(err, ErrInvalidImage) {
			t.Fatalf("zstd zip-slip error = %v, want ErrInvalidImage", err)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})
}

func TestCatalogTagUntagDeleteAndGC(t *testing.T) {
	env := newTestOCIEnv(t, func(o *Options) {
		o.InflightTTL = 10 * time.Minute
	})
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	l0 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "base.txt", Mode: 0o644}, body: []byte("base-data")},
	}), compressionGzip, types.OCILayer)
	l1a := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "a.txt", Mode: 0o644}, body: []byte("from-a")},
	}), compressionGzip, types.OCILayer)
	l1b := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "b.txt", Mode: 0o644}, body: []byte("from-b")},
	}), compressionGzip, types.OCILayer)

	env.reg.pushImage(t, "gc/imga:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1a))
	env.reg.pushImage(t, "gc/imgb:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1b))

	imgA, err := env.store.Pull(ctx, env.reg.ref("gc/imga:v1"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull imgA error = %v", err)
	}
	imgB, err := env.store.Pull(ctx, env.reg.ref("gc/imgb:v1"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull imgB error = %v", err)
	}

	aliasTag, err := env.store.Tag(ctx, imgA.Digest, "local/alias:latest", plat)
	if err != nil {
		t.Fatalf("Tag alias error = %v", err)
	}
	if aliasTag.ImageDigest != imgA.Digest {
		t.Fatalf("aliasTag.ImageDigest = %q, want %q", aliasTag.ImageDigest, imgA.Digest)
	}

	gotTag, err := env.store.GetTag(ctx, "local/alias:latest", plat)
	if err != nil || gotTag.ImageDigest != imgA.Digest {
		t.Fatalf("GetTag = %+v, %v", gotTag, err)
	}

	for _, ref := range []string{"local/alias:latest", imgA.Digest, env.reg.ref("gc/imga@" + imgA.Digest)} {
		resolved, err := env.store.Resolve(ctx, ref, plat)
		if err != nil || resolved.Digest != imgA.Digest {
			t.Fatalf("Resolve(%q) = %+v, %v; want %q", ref, resolved, err, imgA.Digest)
		}
	}

	imgs, err := env.store.ListImages(ctx)
	if err != nil || len(imgs) != 2 {
		t.Fatalf("ListImages len=%d err=%v, want 2", len(imgs), err)
	}
	tags, err := env.store.ListTags(ctx)
	if err != nil || len(tags) != 3 {
		t.Fatalf("ListTags len=%d err=%v, want 3", len(tags), err)
	}

	if err := env.store.DeleteImage(ctx, imgA.Digest, DeleteImageOptions{Force: false}); !errors.Is(err, ErrImageInUse) {
		t.Fatalf("DeleteImage(Force:false) = %v, want ErrImageInUse", err)
	}

	volClone, err := env.layers.Clone(ctx, imgA.LayerID)
	if err != nil {
		t.Fatalf("Clone volume layer from imgA error = %v", err)
	}
	if _, err := env.layers.Seal(ctx, volClone.ID); err != nil {
		t.Fatalf("Seal volume layer error = %v", err)
	}

	if err := env.store.DeleteImage(ctx, imgA.Digest, DeleteImageOptions{Force: true}); err != nil {
		t.Fatalf("DeleteImage(Force:true) error = %v", err)
	}
	if _, err := env.store.GetImage(ctx, imgA.Digest); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetImage(imgA) after force delete = %v, want ErrNotFound", err)
	}

	gc1, err := env.store.GC(ctx)
	if err != nil {
		t.Fatalf("GC1 error = %v", err)
	}
	if gc1.DeletedImages != 0 || gc1.DeletedChainLayers != 1 || gc1.DeletedInflightLayers != 0 {
		t.Fatalf("GC1 result = %+v, want {Images:0 ChainLayers:1 Inflight:0}", gc1)
	}
	if !slices.Contains(gc1.DeletedLayerIDs, imgA.LayerID) {
		t.Fatalf("GC1 DeletedLayerIDs = %v, want contains %q", gc1.DeletedLayerIDs, imgA.LayerID)
	}
	if _, err := env.layers.StatLayer(ctx, imgA.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(imgA.LayerID) after GC1 = %v, want layer.ErrNotFound", err)
	}

	if got, _ := readLayerFile(t, env.layers, imgB.LayerID, "/base.txt"); string(got) != "base-data" {
		t.Fatalf("imgB /base.txt corrupted after GC1: %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/base.txt"); string(got) != "base-data" {
		t.Fatalf("volClone /base.txt corrupted after GC1: %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/a.txt"); string(got) != "from-a" {
		t.Fatalf("volClone /a.txt corrupted after GC1: %q", got)
	}

	staleLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create stale inflight layer error = %v", err)
	}
	freshLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create fresh inflight layer error = %v", err)
	}
	staleTime := time.Now().Add(-2 * time.Hour).UTC().UnixNano()
	freshTime := time.Now().Add(-1 * time.Minute).UTC().UnixNano()
	if _, err := env.pool.Exec(ctx,
		`INSERT INTO oci.inflight_layers (layer_id, owner_id, created_at_ns) VALUES ($1, $2, $3), ($4, $5, $6)`,
		string(staleLayer.ID), "crashed-peer", staleTime,
		string(freshLayer.ID), "active-peer", freshTime,
	); err != nil {
		t.Fatalf("insert simulated inflight_layers error = %v", err)
	}

	if err := env.store.Untag(ctx, env.reg.ref("gc/imgb:v1"), plat); err != nil {
		t.Fatalf("Untag(imgB) error = %v", err)
	}
	if err := env.store.Untag(ctx, env.reg.ref("gc/imgb:v1"), plat); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Untag(imgB) = %v, want ErrNotFound", err)
	}

	gc2, err := env.store.GC(ctx)
	if err != nil {
		t.Fatalf("GC2 error = %v", err)
	}
	if gc2.DeletedImages != 1 || gc2.DeletedChainLayers != 2 || gc2.DeletedInflightLayers != 1 {
		t.Fatalf("GC2 result = %+v, want {Images:1 ChainLayers:2 Inflight:1}", gc2)
	}
	if _, err := env.layers.StatLayer(ctx, imgB.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(imgB.LayerID) after GC2 = %v, want layer.ErrNotFound", err)
	}
	if _, err := env.layers.StatLayer(ctx, staleLayer.ID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(staleLayer) after GC2 = %v, want layer.ErrNotFound", err)
	}
	if _, err := env.layers.StatLayer(ctx, freshLayer.ID); err != nil {
		t.Fatalf("StatLayer(freshLayer) after GC2 = %v, want still alive", err)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/base.txt"); string(got) != "base-data" {
		t.Fatalf("volClone /base.txt corrupted after GC2: %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/a.txt"); string(got) != "from-a" {
		t.Fatalf("volClone /a.txt corrupted after GC2: %q", got)
	}
}

func TestConcurrentPullSingleflight(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	sharedL0 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "shared.bin", Mode: 0o644}, body: bytes.Repeat([]byte("s"), 4096)},
	}), compressionGzip, types.OCILayer)
	l1a := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "a.bin", Mode: 0o644}, body: []byte("alpha")},
	}), compressionGzip, types.OCILayer)
	l1b := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "b.bin", Mode: 0o644}, body: []byte("beta")},
	}), compressionGzip, types.OCILayer)

	env.reg.pushImage(t, "conc/a:v1", buildImage(t, plat, v1.Config{}, time.Time{}, sharedL0, l1a))
	env.reg.pushImage(t, "conc/b:v1", buildImage(t, plat, v1.Config{}, time.Time{}, sharedL0, l1b))

	const workers = 8
	var wg sync.WaitGroup
	errs := make([]error, workers*2)
	results := make([]Image, workers*2)

	for i := 0; i < workers; i++ {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = env.store.Pull(ctx, env.reg.ref("conc/a:v1"), PullOptions{})
		}(i)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = env.store.Pull(ctx, env.reg.ref("conc/b:v1"), PullOptions{})
		}(workers + i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent pull[%d] error = %v", i, err)
		}
	}

	firstA := results[0]
	firstB := results[workers]
	for i := 0; i < workers; i++ {
		if results[i].Digest != firstA.Digest || results[i].LayerID != firstA.LayerID {
			t.Fatalf("results[%d] mismatch with firstA", i)
		}
		if results[workers+i].Digest != firstB.Digest || results[workers+i].LayerID != firstB.LayerID {
			t.Fatalf("results[%d] mismatch with firstB", workers+i)
		}
	}

	if gets := env.reg.blobGets(sharedL0.digest.String()); gets != 1 {
		t.Fatalf("sharedL0 blob gets under concurrent pulls = %d, want 1", gets)
	}
	if gets := env.reg.blobGets(l1a.digest.String()); gets != 1 {
		t.Fatalf("l1a blob gets under concurrent pulls = %d, want 1", gets)
	}
	if gets := env.reg.blobGets(l1b.digest.String()); gets != 1 {
		t.Fatalf("l1b blob gets under concurrent pulls = %d, want 1", gets)
	}
}

func TestSingleflightContextCancellation(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	plat := Platform{OS: "linux", Architecture: "amd64"}

	t.Run("leader-cancel-same-pull", func(t *testing.T) {
		lyr := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "leader.txt", Mode: 0o644}, body: []byte("leader-cancel")},
		}), compressionGzip, types.OCILayer)
		env.reg.pushImage(t, "cancel/leader:v1", buildImage(t, plat, v1.Config{}, time.Time{}, lyr))

		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		env.reg.setBlobHook(lyr.digest.String(), func(reqCtx context.Context) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-reqCtx.Done():
			}
		})
		defer env.reg.setBlobHook(lyr.digest.String(), nil)

		leaderCtx, cancelLeader := context.WithCancel(context.Background())
		defer cancelLeader()

		type pullRes struct {
			img Image
			err error
		}
		leaderCh := make(chan pullRes, 1)
		waiterCh := make(chan pullRes, 1)

		go func() {
			img, err := env.store.Pull(leaderCtx, env.reg.ref("cancel/leader:v1"), PullOptions{})
			leaderCh <- pullRes{img: img, err: err}
		}()

		<-entered

		go func() {
			img, err := env.store.Pull(context.Background(), env.reg.ref("cancel/leader:v1"), PullOptions{})
			waiterCh <- pullRes{img: img, err: err}
		}()

		pgs := env.store.(*pgStore)
		sfKey := env.reg.ref("cancel/leader:v1") + "|linux/amd64|" + string(PullIfNotPresent)
		deadline := time.Now().Add(5 * time.Second)
		for {
			pgs.pullGroup.mu.Lock()
			c := pgs.pullGroup.calls[sfKey]
			waiters := 0
			if c != nil {
				waiters = c.waiters
			}
			pgs.pullGroup.mu.Unlock()
			if waiters >= 2 {
				break
			}
			if time.Now().After(deadline) {
				close(release)
				t.Fatalf("waiter did not join pullGroup in time")
			}
			time.Sleep(5 * time.Millisecond)
		}

		cancelLeader()

		select {
		case res := <-leaderCh:
			if !errors.Is(res.err, context.Canceled) {
				close(release)
				t.Fatalf("leader err = %v, want context.Canceled", res.err)
			}
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatalf("leader did not return promptly after cancel")
		}

		close(release)

		select {
		case res := <-waiterCh:
			if res.err != nil {
				t.Fatalf("waiter err = %v, want nil", res.err)
			}
			if got, _ := readLayerFile(t, env.layers, res.img.LayerID, "/leader.txt"); string(got) != "leader-cancel" {
				t.Fatalf("waiter file = %q, want leader-cancel", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("waiter did not finish after release")
		}

		if gets := env.reg.blobGets(lyr.digest.String()); gets != 1 {
			t.Fatalf("blob gets = %d, want 1", gets)
		}
	})

	t.Run("waiter-cancel-same-pull", func(t *testing.T) {
		lyr := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "waiter.txt", Mode: 0o644}, body: []byte("waiter-cancel")},
		}), compressionGzip, types.OCILayer)
		env.reg.pushImage(t, "cancel/waiter:v1", buildImage(t, plat, v1.Config{}, time.Time{}, lyr))

		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		env.reg.setBlobHook(lyr.digest.String(), func(reqCtx context.Context) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-reqCtx.Done():
			}
		})
		defer env.reg.setBlobHook(lyr.digest.String(), nil)

		type pullRes struct {
			img Image
			err error
		}
		leaderCh := make(chan pullRes, 1)
		waiterCh := make(chan pullRes, 1)

		go func() {
			img, err := env.store.Pull(context.Background(), env.reg.ref("cancel/waiter:v1"), PullOptions{})
			leaderCh <- pullRes{img: img, err: err}
		}()

		<-entered

		waiterCtx, cancelWaiter := context.WithCancel(context.Background())
		go func() {
			img, err := env.store.Pull(waiterCtx, env.reg.ref("cancel/waiter:v1"), PullOptions{})
			waiterCh <- pullRes{img: img, err: err}
		}()

		pgs := env.store.(*pgStore)
		sfKey := env.reg.ref("cancel/waiter:v1") + "|linux/amd64|" + string(PullIfNotPresent)
		deadline := time.Now().Add(5 * time.Second)
		for {
			pgs.pullGroup.mu.Lock()
			c := pgs.pullGroup.calls[sfKey]
			waiters := 0
			if c != nil {
				waiters = c.waiters
			}
			pgs.pullGroup.mu.Unlock()
			if waiters >= 2 {
				break
			}
			if time.Now().After(deadline) {
				close(release)
				t.Fatalf("waiter did not join pullGroup in time")
			}
			time.Sleep(5 * time.Millisecond)
		}

		cancelWaiter()

		select {
		case res := <-waiterCh:
			if !errors.Is(res.err, context.Canceled) {
				close(release)
				t.Fatalf("waiter err = %v, want context.Canceled", res.err)
			}
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatalf("waiter hung after cancel while leader still running")
		}

		close(release)

		select {
		case res := <-leaderCh:
			if res.err != nil {
				t.Fatalf("leader err = %v, want nil", res.err)
			}
			if got, _ := readLayerFile(t, env.layers, res.img.LayerID, "/waiter.txt"); string(got) != "waiter-cancel" {
				t.Fatalf("leader file = %q, want waiter-cancel", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("leader did not finish after release")
		}
	})

	t.Run("leader-cancel-shared-chain-layer", func(t *testing.T) {
		sharedL0 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "base.txt", Mode: 0o644}, body: []byte("shared-chain-base")},
		}), compressionGzip, types.OCILayer)
		l1a := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "a.txt", Mode: 0o644}, body: []byte("a")},
		}), compressionGzip, types.OCILayer)
		l1b := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "b.txt", Mode: 0o644}, body: []byte("b")},
		}), compressionGzip, types.OCILayer)

		env.reg.pushImage(t, "cancel/chain-a:v1", buildImage(t, plat, v1.Config{}, time.Time{}, sharedL0, l1a))
		env.reg.pushImage(t, "cancel/chain-b:v1", buildImage(t, plat, v1.Config{}, time.Time{}, sharedL0, l1b))

		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		env.reg.setBlobHook(sharedL0.digest.String(), func(reqCtx context.Context) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-reqCtx.Done():
			}
		})
		defer env.reg.setBlobHook(sharedL0.digest.String(), nil)

		leaderCtx, cancelLeader := context.WithCancel(context.Background())
		defer cancelLeader()

		type pullRes struct {
			img Image
			err error
		}
		leaderCh := make(chan pullRes, 1)
		waiterCh := make(chan pullRes, 1)

		go func() {
			img, err := env.store.Pull(leaderCtx, env.reg.ref("cancel/chain-a:v1"), PullOptions{})
			leaderCh <- pullRes{img: img, err: err}
		}()

		<-entered

		go func() {
			img, err := env.store.Pull(context.Background(), env.reg.ref("cancel/chain-b:v1"), PullOptions{})
			waiterCh <- pullRes{img: img, err: err}
		}()

		pgs := env.store.(*pgStore)
		chainKey := sharedL0.diffID.String()
		deadline := time.Now().Add(5 * time.Second)
		for {
			pgs.chainGroup.mu.Lock()
			c := pgs.chainGroup.calls[chainKey]
			waiters := 0
			if c != nil {
				waiters = c.waiters
			}
			pgs.chainGroup.mu.Unlock()
			if waiters >= 2 {
				break
			}
			if time.Now().After(deadline) {
				close(release)
				t.Fatalf("waiter did not join chainGroup in time")
			}
			time.Sleep(5 * time.Millisecond)
		}

		cancelLeader()

		select {
		case res := <-leaderCh:
			if !errors.Is(res.err, context.Canceled) {
				close(release)
				t.Fatalf("leader err = %v, want context.Canceled", res.err)
			}
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatalf("leader did not return promptly after cancel")
		}

		close(release)

		select {
		case res := <-waiterCh:
			if res.err != nil {
				t.Fatalf("waiter chain-b err = %v, want nil", res.err)
			}
			if got, _ := readLayerFile(t, env.layers, res.img.LayerID, "/base.txt"); string(got) != "shared-chain-base" {
				t.Fatalf("waiter /base.txt = %q", got)
			}
			if got, _ := readLayerFile(t, env.layers, res.img.LayerID, "/b.txt"); string(got) != "b" {
				t.Fatalf("waiter /b.txt = %q", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("waiter chain-b did not finish after release")
		}

		if gets := env.reg.blobGets(sharedL0.digest.String()); gets != 1 {
			t.Fatalf("sharedL0 blob gets = %d, want 1", gets)
		}
	})
}

func TestConcurrentPullAndGC(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	sharedBase := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "base.txt", Mode: 0o644}, body: []byte("gc-race-base")},
	}), compressionGzip, types.OCILayer)

	const numImages = 6
	refs := make([]string, numImages)
	for i := 0; i < numImages; i++ {
		upper := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: fmt.Sprintf("img-%d.txt", i), Mode: 0o644}, body: []byte(fmt.Sprintf("payload-%d", i))},
		}), compressionGzip, types.OCILayer)
		repoTag := fmt.Sprintf("gcrace/img-%d:v1", i)
		env.reg.pushImage(t, repoTag, buildImage(t, plat, v1.Config{}, time.Time{}, sharedBase, upper))
		refs[i] = env.reg.ref(repoTag)
	}

	stopGC := make(chan struct{})
	gcErrCh := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stopGC:
				gcErrCh <- nil
				return
			default:
				if _, err := env.store.GC(ctx); err != nil {
					gcErrCh <- err
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, numImages*3)
	for i := 0; i < numImages; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for round := 0; round < 3; round++ {
				img, err := env.store.Pull(ctx, refs[idx], PullOptions{Policy: PullAlways})
				if err != nil {
					errCh <- fmt.Errorf("img %d round %d pull: %w", idx, round, err)
					return
				}
				if _, err := env.layers.StatLayer(ctx, img.LayerID); err != nil {
					errCh <- fmt.Errorf("img %d round %d stat: %w", idx, round, err)
					return
				}
				if round < 2 {
					if err := env.store.Untag(ctx, refs[idx], plat); err != nil && !errors.Is(err, ErrNotFound) {
						errCh <- fmt.Errorf("img %d round %d untag: %w", idx, round, err)
						return
					}
				}
			}
		}(i)
	}

	wg.Wait()
	close(stopGC)
	if err := <-gcErrCh; err != nil {
		t.Fatalf("concurrent GC error = %v", err)
	}
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Pull+GC worker error = %v", err)
	}

	for i := 0; i < numImages; i++ {
		img, err := env.store.Resolve(ctx, refs[i], plat)
		if err != nil {
			t.Fatalf("Resolve(%q) after Pull+GC error = %v", refs[i], err)
		}
		got, _ := readLayerFile(t, env.layers, img.LayerID, fmt.Sprintf("/img-%d.txt", i))
		if string(got) != fmt.Sprintf("payload-%d", i) {
			t.Fatalf("img %d payload = %q", i, got)
		}
	}
}
