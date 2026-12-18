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

func chainRefCount(t *testing.T, pool *pgxpool.Pool, chainID string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), "SELECT ref_count FROM oci.chain_layers WHERE chain_id = $1", chainID).Scan(&n); err != nil {
		t.Fatalf("query ref_count for %s error = %v", chainID, err)
	}
	return n
}

func chainLayerID(t *testing.T, pool *pgxpool.Pool, chainID string) layer.LayerID {
	t.Helper()
	var lid string
	if err := pool.QueryRow(context.Background(), "SELECT layer_id FROM oci.chain_layers WHERE chain_id = $1", chainID).Scan(&lid); err != nil {
		t.Fatalf("query layer_id for %s error = %v", chainID, err)
	}
	return layer.LayerID(lid)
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
	digestTag, err := env.store.GetTag(ctx, digestRef, amd64Plat)
	if err != nil {
		t.Fatalf("GetTag(%q) error = %v", digestRef, err)
	}
	if digestTag.Ref != digestRef || digestTag.ImageDigest != byDigestHash.String() {
		t.Fatalf("digestTag = %+v, want ref=%q digest=%q", digestTag, digestRef, byDigestHash.String())
	}
	tags, err := env.store.ListTags(ctx)
	if err != nil {
		t.Fatalf("ListTags error = %v", err)
	}
	foundDigestTag := false
	for _, tg := range tags {
		if tg.Ref == digestRef && tg.ImageDigest == byDigestHash.String() {
			foundDigestTag = true
			break
		}
	}
	if !foundDigestTag {
		t.Fatalf("expected digest pull reference %q in ListTags, got %+v", digestRef, tags)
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

func TestCatalogTagAndRemoveByTag(t *testing.T) {
	env := newTestOCIEnv(t, nil)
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

	env.reg.pushImage(t, "rm/imga:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1a))
	env.reg.pushImage(t, "rm/imgb:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1b))

	imgA, err := env.store.Pull(ctx, env.reg.ref("rm/imga:v1"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull imgA error = %v", err)
	}
	imgB, err := env.store.Pull(ctx, env.reg.ref("rm/imgb:v1"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull imgB error = %v", err)
	}

	baseLayerID := chainLayerID(t, env.pool, imgA.ChainIDs[0])
	if rc := chainRefCount(t, env.pool, imgA.ChainIDs[0]); rc != 2 {
		t.Fatalf("shared base ref_count = %d, want 2", rc)
	}

	if _, err := env.store.Tag(ctx, imgA.Digest, env.reg.ref("rm/imga@"+imgA.Digest), plat); !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("Tag with digest ref = %v, want ErrInvalidReference", err)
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

	for _, ref := range []string{"local/alias:latest", imgA.Digest, env.reg.ref("rm/imga@" + imgA.Digest)} {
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

	volClone, err := env.layers.Clone(ctx, imgA.LayerID)
	if err != nil {
		t.Fatalf("Clone volume layer from imgA error = %v", err)
	}
	if _, err := env.layers.Seal(ctx, volClone.ID); err != nil {
		t.Fatalf("Seal volume layer error = %v", err)
	}

	rmAlias, err := env.store.Remove(ctx, "local/alias:latest", RemoveOptions{Platform: plat})
	if err != nil {
		t.Fatalf("Remove(alias) error = %v", err)
	}
	if rmAlias.Digest != imgA.Digest || rmAlias.Deleted || len(rmAlias.DeletedLayerIDs) != 0 || !slices.Equal(rmAlias.Untagged, []string{"index.docker.io/local/alias:latest"}) {
		t.Fatalf("Remove(alias) = %+v, want digest=%q deleted=false 0 layers untagged=[index.docker.io/local/alias:latest]", rmAlias, imgA.Digest)
	}
	if _, err := env.store.GetTag(ctx, "local/alias:latest", plat); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetTag(alias) after Remove = %v, want ErrNotFound", err)
	}
	if _, err := env.store.GetImage(ctx, imgA.Digest); err != nil {
		t.Fatalf("GetImage(imgA) after removing one of two tags = %v, want nil", err)
	}
	if _, err := env.layers.StatLayer(ctx, imgA.LayerID); err != nil {
		t.Fatalf("StatLayer(imgA) after removing one of two tags = %v, want nil", err)
	}

	if _, err := env.store.Remove(ctx, "local/alias:latest", RemoveOptions{Platform: plat}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Remove(alias) = %v, want ErrNotFound", err)
	}

	rmA, err := env.store.Remove(ctx, env.reg.ref("rm/imga:v1"), RemoveOptions{Platform: plat})
	if err != nil {
		t.Fatalf("Remove(imgA) error = %v", err)
	}
	if rmA.Digest != imgA.Digest || !rmA.Deleted || !slices.Equal(rmA.Untagged, []string{env.reg.ref("rm/imga:v1")}) {
		t.Fatalf("Remove(imgA) = %+v", rmA)
	}
	if !slices.Equal(rmA.DeletedLayerIDs, []layer.LayerID{imgA.LayerID}) {
		t.Fatalf("Remove(imgA).DeletedLayerIDs = %v, want [%q]", rmA.DeletedLayerIDs, imgA.LayerID)
	}
	if _, err := env.store.GetImage(ctx, imgA.Digest); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetImage(imgA) after Remove = %v, want ErrNotFound", err)
	}
	if _, err := env.layers.StatLayer(ctx, imgA.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(imgA.LayerID) after Remove = %v, want layer.ErrNotFound", err)
	}
	if rc := chainRefCount(t, env.pool, imgB.ChainIDs[0]); rc != 1 {
		t.Fatalf("shared base ref_count after Remove(imgA) = %d, want 1", rc)
	}
	if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 2 {
		t.Fatalf("chain_layers after Remove(imgA) = %d, want 2", n)
	}
	if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
		t.Fatalf("inflight_layers after Remove(imgA) = %d, want 0", n)
	}

	if got, _ := readLayerFile(t, env.layers, imgB.LayerID, "/base.txt"); string(got) != "base-data" {
		t.Fatalf("imgB /base.txt corrupted after Remove(imgA): %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, imgB.LayerID, "/b.txt"); string(got) != "from-b" {
		t.Fatalf("imgB /b.txt corrupted after Remove(imgA): %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/base.txt"); string(got) != "base-data" {
		t.Fatalf("volClone /base.txt corrupted after Remove(imgA): %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/a.txt"); string(got) != "from-a" {
		t.Fatalf("volClone /a.txt corrupted after Remove(imgA): %q", got)
	}

	rmB, err := env.store.Remove(ctx, env.reg.ref("rm/imgb:v1"), RemoveOptions{Platform: plat})
	if err != nil {
		t.Fatalf("Remove(imgB) error = %v", err)
	}
	if rmB.Digest != imgB.Digest || !rmB.Deleted || len(rmB.DeletedLayerIDs) != 2 ||
		!slices.Contains(rmB.DeletedLayerIDs, imgB.LayerID) ||
		!slices.Contains(rmB.DeletedLayerIDs, baseLayerID) {
		t.Fatalf("Remove(imgB) = %+v, want deleted=true with layers [%q, %q]", rmB, imgB.LayerID, baseLayerID)
	}
	if _, err := env.layers.StatLayer(ctx, imgB.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(imgB.LayerID) after Remove(imgB) = %v, want layer.ErrNotFound", err)
	}
	if _, err := env.layers.StatLayer(ctx, baseLayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(baseLayerID) after Remove(imgB) = %v, want layer.ErrNotFound", err)
	}
	if n := countTableRows(t, env.pool, "oci.images"); n != 0 {
		t.Fatalf("oci.images after Remove(imgB) = %d, want 0", n)
	}
	if n := countTableRows(t, env.pool, "oci.tags"); n != 0 {
		t.Fatalf("oci.tags after Remove(imgB) = %d, want 0", n)
	}
	if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 0 {
		t.Fatalf("oci.chain_layers after Remove(imgB) = %d, want 0", n)
	}
	if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
		t.Fatalf("oci.inflight_layers after Remove(imgB) = %d, want 0", n)
	}

	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/base.txt"); string(got) != "base-data" {
		t.Fatalf("volClone /base.txt corrupted after Remove(imgB): %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/a.txt"); string(got) != "from-a" {
		t.Fatalf("volClone /a.txt corrupted after Remove(imgB): %q", got)
	}
}

func TestRemoveByDigestRefAndBareDigest(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	if _, err := env.store.Remove(nil, "local/a:v1", RemoveOptions{}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Remove(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := env.store.Remove(ctx, "", RemoveOptions{}); !errors.Is(err, ErrInvalidReference) {
		t.Fatalf("Remove(empty) = %v, want ErrInvalidReference", err)
	}
	if _, err := env.store.Remove(ctx, "local/a:v1", RemoveOptions{Platform: Platform{OS: "bad/os", Architecture: "amd64"}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Remove(bad platform) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Remove(ctx, "sha256:"+strings.Repeat("0", 64), RemoveOptions{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Remove(missing bare digest) = %v, want ErrNotFound", err)
	}

	t.Run("digest-pull-survives-prune-and-remove-by-digest-ref", func(t *testing.T) {
		lyr := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "d.txt", Mode: 0o644}, body: []byte("digest-only")},
		}), compressionGzip, types.OCILayer)
		dHash := env.reg.pushImage(t, "dig/only:temp", buildImage(t, plat, v1.Config{}, time.Time{}, lyr))
		digestRef := env.reg.ref("dig/only@" + dHash.String())

		pulled, err := env.store.Pull(ctx, digestRef, PullOptions{})
		if err != nil {
			t.Fatalf("Pull(%q) error = %v", digestRef, err)
		}
		gotTag, err := env.store.GetTag(ctx, digestRef, plat)
		if err != nil || gotTag.Ref != digestRef || gotTag.ImageDigest != pulled.Digest {
			t.Fatalf("GetTag(%q) = %+v, %v", digestRef, gotTag, err)
		}
		pruned, err := env.store.Prune(ctx)
		if err != nil || pruned.DeletedImages != 0 || len(pruned.DeletedLayerIDs) != 0 {
			t.Fatalf("Prune() = %+v, %v; want 0 deleted", pruned, err)
		}
		if _, err := env.store.GetImage(ctx, pulled.Digest); err != nil {
			t.Fatalf("digest-pulled image missing after Prune: %v", err)
		}

		rmRes, err := env.store.Remove(ctx, digestRef, RemoveOptions{Platform: plat})
		if err != nil {
			t.Fatalf("Remove(%q) error = %v", digestRef, err)
		}
		if rmRes.Digest != pulled.Digest || !rmRes.Deleted ||
			!slices.Equal(rmRes.Untagged, []string{digestRef}) ||
			!slices.Equal(rmRes.DeletedLayerIDs, []layer.LayerID{pulled.LayerID}) {
			t.Fatalf("Remove(%q) = %+v", digestRef, rmRes)
		}
		if _, err := env.store.GetTag(ctx, digestRef, plat); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetTag after Remove = %v, want ErrNotFound", err)
		}
		if _, err := env.store.GetImage(ctx, pulled.Digest); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetImage after Remove = %v, want ErrNotFound", err)
		}
		if _, err := env.layers.StatLayer(ctx, pulled.LayerID); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("StatLayer after Remove = %v, want layer.ErrNotFound", err)
		}
	})

	t.Run("bare-digest-single-ref-multi-ref-and-force", func(t *testing.T) {
		lyr := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "m.txt", Mode: 0o644}, body: []byte("multi-ref")},
		}), compressionGzip, types.OCILayer)
		env.reg.pushImage(t, "dig/multi:v1", buildImage(t, plat, v1.Config{}, time.Time{}, lyr))

		tagRef := env.reg.ref("dig/multi:v1")
		img, err := env.store.Pull(ctx, tagRef, PullOptions{})
		if err != nil {
			t.Fatalf("Pull(dig/multi:v1) error = %v", err)
		}
		digestRef := env.reg.ref("dig/multi@" + img.Digest)

		reqsBefore := env.reg.totalReqs.Load()
		img2, err := env.store.Pull(ctx, digestRef, PullOptions{Policy: PullIfNotPresent})
		if err != nil || img2.Digest != img.Digest || env.reg.totalReqs.Load() != reqsBefore {
			t.Fatalf("local digest pull hit failed: img=%+v err=%v reqs=%d", img2, err, env.reg.totalReqs.Load()-reqsBefore)
		}
		if _, err := env.store.GetTag(ctx, digestRef, plat); err != nil {
			t.Fatalf("GetTag(%q) after local digest pull hit = %v", digestRef, err)
		}

		if _, err := env.store.Remove(ctx, img.Digest, RemoveOptions{Force: false}); !errors.Is(err, ErrImageInUse) {
			t.Fatalf("Remove(bare digest with 2 refs, Force:false) = %v, want ErrImageInUse", err)
		}

		rmDigRef, err := env.store.Remove(ctx, digestRef, RemoveOptions{Platform: plat})
		if err != nil {
			t.Fatalf("Remove(%q) error = %v", digestRef, err)
		}
		if rmDigRef.Deleted || len(rmDigRef.DeletedLayerIDs) != 0 || !slices.Equal(rmDigRef.Untagged, []string{digestRef}) {
			t.Fatalf("Remove(digestRef while tag remains) = %+v", rmDigRef)
		}

		rmSingle, err := env.store.Remove(ctx, img.Digest, RemoveOptions{Force: false})
		if err != nil {
			t.Fatalf("Remove(bare digest with 1 ref, Force:false) error = %v", err)
		}
		if rmSingle.Digest != img.Digest || !rmSingle.Deleted ||
			!slices.Equal(rmSingle.Untagged, []string{tagRef}) ||
			!slices.Equal(rmSingle.DeletedLayerIDs, []layer.LayerID{img.LayerID}) {
			t.Fatalf("Remove(bare digest with 1 ref) = %+v", rmSingle)
		}
		if _, err := env.store.GetImage(ctx, img.Digest); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetImage after 1-ref bare digest Remove = %v, want ErrNotFound", err)
		}

		imgForce, err := env.store.Pull(ctx, tagRef, PullOptions{})
		if err != nil {
			t.Fatalf("re-Pull(dig/multi:v1) error = %v", err)
		}
		if _, err := env.store.Tag(ctx, imgForce.Digest, "local/force-alias:v1", plat); err != nil {
			t.Fatalf("Tag force-alias error = %v", err)
		}
		if _, err := env.store.Remove(ctx, imgForce.Digest, RemoveOptions{Force: false}); !errors.Is(err, ErrImageInUse) {
			t.Fatalf("Remove(bare digest with 2 tags, Force:false) = %v, want ErrImageInUse", err)
		}
		rmForce, err := env.store.Remove(ctx, imgForce.Digest, RemoveOptions{Force: true})
		if err != nil {
			t.Fatalf("Remove(bare digest, Force:true) error = %v", err)
		}
		if rmForce.Digest != imgForce.Digest || !rmForce.Deleted || len(rmForce.Untagged) != 2 ||
			!slices.Contains(rmForce.Untagged, tagRef) ||
			!slices.Contains(rmForce.Untagged, "index.docker.io/local/force-alias:v1") ||
			!slices.Equal(rmForce.DeletedLayerIDs, []layer.LayerID{imgForce.LayerID}) {
			t.Fatalf("Remove(bare digest, Force:true) = %+v", rmForce)
		}
		if _, err := env.store.GetImage(ctx, imgForce.Digest); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetImage after Force Remove = %v, want ErrNotFound", err)
		}
		if _, err := env.layers.StatLayer(ctx, imgForce.LayerID); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("StatLayer after Force Remove = %v, want layer.ErrNotFound", err)
		}
	})

	t.Run("bare-digest-zero-refs-dangling", func(t *testing.T) {
		l1 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "ver.txt", Mode: 0o644}, body: []byte("v1")},
		}), compressionGzip, types.OCILayer)
		l2 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "ver.txt", Mode: 0o644}, body: []byte("v2")},
		}), compressionGzip, types.OCILayer)

		env.reg.pushImage(t, "dig/dangle:latest", buildImage(t, plat, v1.Config{}, time.Time{}, l1))
		img1, err := env.store.Pull(ctx, env.reg.ref("dig/dangle:latest"), PullOptions{})
		if err != nil {
			t.Fatalf("Pull v1 error = %v", err)
		}
		env.reg.pushImage(t, "dig/dangle:latest", buildImage(t, plat, v1.Config{}, time.Time{}, l2))
		img2, err := env.store.Pull(ctx, env.reg.ref("dig/dangle:latest"), PullOptions{Policy: PullAlways})
		if err != nil {
			t.Fatalf("PullAlways v2 error = %v", err)
		}

		rmDangling, err := env.store.Remove(ctx, img1.Digest, RemoveOptions{Force: false})
		if err != nil {
			t.Fatalf("Remove(dangling bare digest) error = %v", err)
		}
		if rmDangling.Digest != img1.Digest || !rmDangling.Deleted || len(rmDangling.Untagged) != 0 ||
			!slices.Equal(rmDangling.DeletedLayerIDs, []layer.LayerID{img1.LayerID}) {
			t.Fatalf("Remove(dangling) = %+v", rmDangling)
		}
		if _, err := env.store.GetImage(ctx, img1.Digest); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetImage(img1) = %v, want ErrNotFound", err)
		}
		if got, _ := readLayerFile(t, env.layers, img2.LayerID, "/ver.txt"); string(got) != "v2" {
			t.Fatalf("img2 /ver.txt = %q, want v2", got)
		}
	})
}

func TestPruneDanglingImages(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	if _, err := env.store.Prune(nil); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Prune(nil) = %v, want ErrNilContext", err)
	}

	sharedBase := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "base.txt", Mode: 0o644}, body: []byte("prune-base")},
	}), compressionGzip, types.OCILayer)
	lV1 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "ver.txt", Mode: 0o644}, body: []byte("v1")},
	}), compressionGzip, types.OCILayer)
	lV2 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "ver.txt", Mode: 0o644}, body: []byte("v2")},
	}), compressionGzip, types.OCILayer)
	lPinned := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "pinned.txt", Mode: 0o644}, body: []byte("digest-pinned")},
	}), compressionGzip, types.OCILayer)

	env.reg.pushImage(t, "prune/app:latest", buildImage(t, plat, v1.Config{}, time.Time{}, sharedBase, lV1))
	pinnedHash := env.reg.pushImage(t, "prune/pinned:temp", buildImage(t, plat, v1.Config{}, time.Time{}, sharedBase, lPinned))

	imgV1, err := env.store.Pull(ctx, env.reg.ref("prune/app:latest"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull v1 error = %v", err)
	}
	imgPinned, err := env.store.Pull(ctx, env.reg.ref("prune/pinned@"+pinnedHash.String()), PullOptions{})
	if err != nil {
		t.Fatalf("Pull pinned by digest error = %v", err)
	}

	volClone, err := env.layers.Clone(ctx, imgV1.LayerID)
	if err != nil {
		t.Fatalf("Clone volume from imgV1 error = %v", err)
	}
	if _, err := env.layers.Seal(ctx, volClone.ID); err != nil {
		t.Fatalf("Seal volume error = %v", err)
	}

	env.reg.pushImage(t, "prune/app:latest", buildImage(t, plat, v1.Config{}, time.Time{}, sharedBase, lV2))
	imgV2, err := env.store.Pull(ctx, env.reg.ref("prune/app:latest"), PullOptions{Policy: PullAlways})
	if err != nil {
		t.Fatalf("PullAlways v2 error = %v", err)
	}
	if imgV2.Digest == imgV1.Digest {
		t.Fatalf("expected distinct digest after PullAlways overwrite")
	}

	if _, err := env.store.GetImage(ctx, imgV1.Digest); err != nil {
		t.Fatalf("dangling imgV1 should still exist before Prune: %v", err)
	}

	pruned, err := env.store.Prune(ctx)
	if err != nil {
		t.Fatalf("Prune() error = %v", err)
	}
	if pruned.DeletedImages != 1 || !slices.Equal(pruned.DeletedLayerIDs, []layer.LayerID{imgV1.LayerID}) {
		t.Fatalf("Prune() = %+v, want DeletedImages=1 DeletedLayerIDs=[%q]", pruned, imgV1.LayerID)
	}
	if _, err := env.store.GetImage(ctx, imgV1.Digest); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetImage(imgV1) after Prune = %v, want ErrNotFound", err)
	}
	if _, err := env.layers.StatLayer(ctx, imgV1.LayerID); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("StatLayer(imgV1) after Prune = %v, want layer.ErrNotFound", err)
	}
	if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
		t.Fatalf("inflight_layers after Prune = %d, want 0", n)
	}

	if got, _ := readLayerFile(t, env.layers, imgV2.LayerID, "/base.txt"); string(got) != "prune-base" {
		t.Fatalf("imgV2 /base.txt = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, imgV2.LayerID, "/ver.txt"); string(got) != "v2" {
		t.Fatalf("imgV2 /ver.txt = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, imgPinned.LayerID, "/pinned.txt"); string(got) != "digest-pinned" {
		t.Fatalf("imgPinned /pinned.txt = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/base.txt"); string(got) != "prune-base" {
		t.Fatalf("volClone /base.txt after Prune = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, volClone.ID, "/ver.txt"); string(got) != "v1" {
		t.Fatalf("volClone /ver.txt after Prune = %q", got)
	}

	prunedAgain, err := env.store.Prune(ctx)
	if err != nil {
		t.Fatalf("second Prune() error = %v", err)
	}
	if prunedAgain.DeletedImages != 0 || len(prunedAgain.DeletedLayerIDs) != 0 {
		t.Fatalf("second Prune() = %+v, want empty", prunedAgain)
	}
}

func TestPartialMultiLayerPullFailureCleanup(t *testing.T) {
	plat := Platform{OS: "linux", Architecture: "amd64"}

	t.Run("layer2-tampered-cleans-layer1", func(t *testing.T) {
		env := newTestOCIEnv(t, nil)
		ctx := context.Background()

		l0 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "l0.txt", Mode: 0o644}, body: []byte("layer-0")},
		}), compressionGzip, types.OCILayer)
		l1 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "l1.txt", Mode: 0o644}, body: []byte("layer-1")},
		}), compressionGzip, types.OCILayer)
		env.reg.pushImage(t, "partial/tamper:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1))

		var l0Committed atomic.Bool
		env.reg.setBlobHook(l1.digest.String(), func(_ context.Context) {
			var n int64
			if err := env.pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM oci.chain_layers").Scan(&n); err == nil && n == 1 {
				l0Committed.Store(true)
			}
		})
		defer env.reg.setBlobHook(l1.digest.String(), nil)

		env.reg.setTamper(l1.digest.String(), func(b []byte) []byte {
			out := slices.Clone(b)
			if len(out) > 10 {
				out[len(out)-1] ^= 0xff
			}
			return out
		})
		defer env.reg.setTamper(l1.digest.String(), nil)

		if _, err := env.store.Pull(ctx, env.reg.ref("partial/tamper:v1"), PullOptions{}); !errors.Is(err, ErrDigestMismatch) {
			t.Fatalf("Pull tampered layer2 = %v, want ErrDigestMismatch", err)
		}
		if !l0Committed.Load() {
			t.Fatalf("expected layer 1 to be committed before layer 2 failed")
		}
		if n := countTableRows(t, env.pool, "oci.images"); n != 0 {
			t.Fatalf("leaked oci.images = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.tags"); n != 0 {
			t.Fatalf("leaked oci.tags = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 0 {
			t.Fatalf("leaked oci.chain_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked oci.inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})

	t.Run("layer2-canceled-cleans-layer1", func(t *testing.T) {
		env := newTestOCIEnv(t, nil)

		l0 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "l0.txt", Mode: 0o644}, body: []byte("layer-0")},
		}), compressionGzip, types.OCILayer)
		l1 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "l1.txt", Mode: 0o644}, body: []byte("layer-1")},
		}), compressionGzip, types.OCILayer)
		env.reg.pushImage(t, "partial/cancel:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1))

		pullCtx, cancelPull := context.WithCancel(context.Background())
		defer cancelPull()

		var l0Committed atomic.Bool
		env.reg.setBlobHook(l1.digest.String(), func(reqCtx context.Context) {
			var n int64
			if err := env.pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM oci.chain_layers").Scan(&n); err == nil && n == 1 {
				l0Committed.Store(true)
			}
			cancelPull()
			<-reqCtx.Done()
		})
		defer env.reg.setBlobHook(l1.digest.String(), nil)

		if _, err := env.store.Pull(pullCtx, env.reg.ref("partial/cancel:v1"), PullOptions{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("Pull canceled layer2 = %v, want context.Canceled", err)
		}
		if !l0Committed.Load() {
			t.Fatalf("expected layer 1 to be committed before layer 2 was canceled")
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			if countTableRows(t, env.pool, "oci.chain_layers") == 0 &&
				countTableRows(t, env.pool, "oci.inflight_layers") == 0 &&
				countTableRows(t, env.pool, "layer.layers") == 0 {
				break
			}
			if time.Now().After(deadline) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if n := countTableRows(t, env.pool, "oci.images"); n != 0 {
			t.Fatalf("leaked oci.images = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.tags"); n != 0 {
			t.Fatalf("leaked oci.tags = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 0 {
			t.Fatalf("leaked oci.chain_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("leaked oci.inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 0 {
			t.Fatalf("leaked layer.layers = %d, want 0", n)
		}
	})

	t.Run("partial-failure-preserves-shared-base", func(t *testing.T) {
		env := newTestOCIEnv(t, nil)
		ctx := context.Background()

		l0 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "base.txt", Mode: 0o644}, body: []byte("shared-base")},
		}), compressionGzip, types.OCILayer)
		l1Live := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "live.txt", Mode: 0o644}, body: []byte("live")},
		}), compressionGzip, types.OCILayer)
		l1Mid := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "mid.txt", Mode: 0o644}, body: []byte("mid")},
		}), compressionGzip, types.OCILayer)
		l2Bad := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "bad.txt", Mode: 0o644}, body: []byte("bad")},
		}), compressionGzip, types.OCILayer)

		env.reg.pushImage(t, "partial/live:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1Live))
		env.reg.pushImage(t, "partial/fail:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1Mid, l2Bad))

		liveImg, err := env.store.Pull(ctx, env.reg.ref("partial/live:v1"), PullOptions{})
		if err != nil {
			t.Fatalf("Pull live image error = %v", err)
		}

		env.reg.setTamper(l2Bad.digest.String(), func(b []byte) []byte {
			out := slices.Clone(b)
			if len(out) > 10 {
				out[len(out)-1] ^= 0xff
			}
			return out
		})
		defer env.reg.setTamper(l2Bad.digest.String(), nil)

		if _, err := env.store.Pull(ctx, env.reg.ref("partial/fail:v1"), PullOptions{}); !errors.Is(err, ErrDigestMismatch) {
			t.Fatalf("Pull partial/fail = %v, want ErrDigestMismatch", err)
		}
		if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 2 {
			t.Fatalf("oci.chain_layers = %d, want 2", n)
		}
		if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
			t.Fatalf("oci.inflight_layers = %d, want 0", n)
		}
		if n := countTableRows(t, env.pool, "layer.layers"); n != 2 {
			t.Fatalf("layer.layers = %d, want 2", n)
		}
		if rc := chainRefCount(t, env.pool, liveImg.ChainIDs[0]); rc != 1 {
			t.Fatalf("shared base ref_count = %d, want 1", rc)
		}
		if got, _ := readLayerFile(t, env.layers, liveImg.LayerID, "/base.txt"); string(got) != "shared-base" {
			t.Fatalf("liveImg /base.txt = %q", got)
		}
		if got, _ := readLayerFile(t, env.layers, liveImg.LayerID, "/live.txt"); string(got) != "live" {
			t.Fatalf("liveImg /live.txt = %q", got)
		}
	})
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

func TestConcurrentPullRemoveAndPrune(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	sharedBase := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "base.txt", Mode: 0o644}, body: []byte("race-base")},
	}), compressionGzip, types.OCILayer)

	const numImages = 6
	refs := make([]string, numImages)
	for i := 0; i < numImages; i++ {
		upper := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: fmt.Sprintf("img-%d.txt", i), Mode: 0o644}, body: []byte(fmt.Sprintf("payload-%d", i))},
		}), compressionGzip, types.OCILayer)
		repoTag := fmt.Sprintf("race/img-%d:v1", i)
		env.reg.pushImage(t, repoTag, buildImage(t, plat, v1.Config{}, time.Time{}, sharedBase, upper))
		refs[i] = env.reg.ref(repoTag)
	}

	churnImgs := make([]v1.Image, 2)
	for i := 0; i < 2; i++ {
		upper := makeTestLayer(t, buildTar(t, []tarEntrySpec{
			{hdr: tar.Header{Name: "churn.txt", Mode: 0o644}, body: []byte(fmt.Sprintf("churn-%d", i))},
		}), compressionGzip, types.OCILayer)
		churnImgs[i] = buildImage(t, plat, v1.Config{}, time.Time{}, sharedBase, upper)
	}
	env.reg.pushImage(t, "race/churn:v1", churnImgs[0])
	churnRefStr := env.reg.ref("race/churn:v1")
	churnParsedRef, err := name.ParseReference(churnRefStr, name.Insecure)
	if err != nil {
		t.Fatalf("parse churn ref: %v", err)
	}

	stopPrune := make(chan struct{})
	pruneErrCh := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stopPrune:
				pruneErrCh <- nil
				return
			default:
				if _, err := env.store.Prune(ctx); err != nil {
					pruneErrCh <- err
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, numImages*4+8)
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
					if _, err := env.store.Remove(ctx, refs[idx], RemoveOptions{Platform: plat}); err != nil && !errors.Is(err, ErrNotFound) {
						errCh <- fmt.Errorf("img %d round %d remove: %w", idx, round, err)
						return
					}
				}
			}
		}(i)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; round < 4; round++ {
			if err := remote.Write(churnParsedRef, churnImgs[round%2], remote.WithTransport(env.reg.server.Client().Transport)); err != nil {
				errCh <- fmt.Errorf("churn round %d write: %w", round, err)
				return
			}
			if _, err := env.store.Pull(ctx, churnRefStr, PullOptions{Policy: PullAlways}); err != nil {
				errCh <- fmt.Errorf("churn round %d pull: %w", round, err)
				return
			}
		}
	}()

	wg.Wait()
	close(stopPrune)
	if err := <-pruneErrCh; err != nil {
		t.Fatalf("concurrent Prune error = %v", err)
	}
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Pull+Remove+Prune worker error = %v", err)
	}

	if _, err := env.store.Prune(ctx); err != nil {
		t.Fatalf("final Prune error = %v", err)
	}

	for i := 0; i < numImages; i++ {
		img, err := env.store.Resolve(ctx, refs[i], plat)
		if err != nil {
			t.Fatalf("Resolve(%q) after stress error = %v", refs[i], err)
		}
		if got, _ := readLayerFile(t, env.layers, img.LayerID, "/base.txt"); string(got) != "race-base" {
			t.Fatalf("img %d /base.txt = %q", i, got)
		}
		if got, _ := readLayerFile(t, env.layers, img.LayerID, fmt.Sprintf("/img-%d.txt", i)); string(got) != fmt.Sprintf("payload-%d", i) {
			t.Fatalf("img %d payload = %q", i, got)
		}
	}

	if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
		t.Fatalf("leaked inflight_layers after stress = %d, want 0", n)
	}
	var zeroRefChains int64
	if err := env.pool.QueryRow(ctx, "SELECT COUNT(*) FROM oci.chain_layers WHERE ref_count = 0").Scan(&zeroRefChains); err != nil {
		t.Fatalf("count zero-ref chains error = %v", err)
	}
	if zeroRefChains != 0 {
		t.Fatalf("leaked zero-ref chain_layers after stress = %d, want 0", zeroRefChains)
	}
}

func TestStartupRecovery(t *testing.T) {
	env := newTestOCIEnv(t, nil)
	ctx := context.Background()
	plat := Platform{OS: "linux", Architecture: "amd64"}

	l0 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "base.txt", Mode: 0o644}, body: []byte("live-base")},
	}), compressionGzip, types.OCILayer)
	l1 := makeTestLayer(t, buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "live.txt", Mode: 0o644}, body: []byte("live-app")},
	}), compressionGzip, types.OCILayer)
	env.reg.pushImage(t, "recover/live:v1", buildImage(t, plat, v1.Config{}, time.Time{}, l0, l1))

	liveImg, err := env.store.Pull(ctx, env.reg.ref("recover/live:v1"), PullOptions{})
	if err != nil {
		t.Fatalf("Pull live image error = %v", err)
	}

	inflightUnsealed, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create inflightUnsealed error = %v", err)
	}
	inflightSealed, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create inflightSealed error = %v", err)
	}
	if _, err := env.layers.Seal(ctx, inflightSealed.ID); err != nil {
		t.Fatalf("Seal inflightSealed error = %v", err)
	}

	orphanParentLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create orphanParentLayer error = %v", err)
	}
	if _, err := env.layers.Seal(ctx, orphanParentLayer.ID); err != nil {
		t.Fatalf("Seal orphanParentLayer error = %v", err)
	}
	orphanChildLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create orphanChildLayer error = %v", err)
	}
	if _, err := env.layers.Seal(ctx, orphanChildLayer.ID); err != nil {
		t.Fatalf("Seal orphanChildLayer error = %v", err)
	}
	orphanLiveChildLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create orphanLiveChildLayer error = %v", err)
	}
	if _, err := env.layers.Seal(ctx, orphanLiveChildLayer.ID); err != nil {
		t.Fatalf("Seal orphanLiveChildLayer error = %v", err)
	}

	nowNS := time.Now().UTC().UnixNano()
	orphanParentChainID := "sha256:" + strings.Repeat("1", 64)
	orphanChildChainID := "sha256:" + strings.Repeat("2", 64)
	orphanLiveChildChainID := "sha256:" + strings.Repeat("3", 64)

	if _, err := env.pool.Exec(ctx,
		`INSERT INTO oci.inflight_layers (layer_id, created_at_ns) VALUES ($1, $2), ($3, $4)`,
		string(inflightUnsealed.ID), nowNS,
		string(inflightSealed.ID), nowNS,
	); err != nil {
		t.Fatalf("insert simulated inflight_layers error = %v", err)
	}

	if _, err := env.pool.Exec(ctx,
		`INSERT INTO oci.chain_layers (chain_id, parent_chain_id, diff_id, layer_id, usage_bytes, usage_files, created_at_ns, ref_count)
		 VALUES ($1, NULL, $1, $2, 0, 0, $3, 1),
		        ($4, $1, $4, $5, 0, 0, $6, 0),
		        ($7, $8, $7, $9, 0, 0, $10, 0)`,
		orphanParentChainID, string(orphanParentLayer.ID), nowNS,
		orphanChildChainID, string(orphanChildLayer.ID), nowNS+1,
		orphanLiveChildChainID, liveImg.ChainIDs[0], string(orphanLiveChildLayer.ID), nowNS+2,
	); err != nil {
		t.Fatalf("insert simulated orphan chain_layers error = %v", err)
	}
	if _, err := env.pool.Exec(ctx,
		`UPDATE oci.chain_layers SET ref_count = ref_count + 1 WHERE chain_id = $1`,
		liveImg.ChainIDs[0],
	); err != nil {
		t.Fatalf("increment live base ref_count error = %v", err)
	}

	recoveredStore, err := New(ctx, Options{
		DB:              env.pool,
		Layers:          env.layers,
		DefaultPlatform: plat,
		Transport:       env.reg.server.Client().Transport,
		Insecure:        true,
	})
	if err != nil {
		t.Fatalf("oci.New() startup recovery error = %v", err)
	}

	for name, lid := range map[string]layer.LayerID{
		"inflightUnsealed":     inflightUnsealed.ID,
		"inflightSealed":       inflightSealed.ID,
		"orphanParentLayer":    orphanParentLayer.ID,
		"orphanChildLayer":     orphanChildLayer.ID,
		"orphanLiveChildLayer": orphanLiveChildLayer.ID,
	} {
		if _, err := env.layers.StatLayer(ctx, lid); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("StatLayer(%s=%q) after startup recovery = %v, want layer.ErrNotFound", name, lid, err)
		}
	}

	if n := countTableRows(t, env.pool, "oci.inflight_layers"); n != 0 {
		t.Fatalf("oci.inflight_layers after recovery = %d, want 0", n)
	}
	if n := countTableRows(t, env.pool, "oci.chain_layers"); n != 2 {
		t.Fatalf("oci.chain_layers after recovery = %d, want 2", n)
	}
	if rc := chainRefCount(t, env.pool, liveImg.ChainIDs[0]); rc != 1 {
		t.Fatalf("live base ref_count after recovery = %d, want 1", rc)
	}
	if rc := chainRefCount(t, env.pool, liveImg.ChainIDs[1]); rc != 1 {
		t.Fatalf("live top ref_count after recovery = %d, want 1", rc)
	}

	resolved, err := recoveredStore.Resolve(ctx, env.reg.ref("recover/live:v1"), plat)
	if err != nil || resolved.Digest != liveImg.Digest {
		t.Fatalf("Resolve live image after recovery = %+v, %v", resolved, err)
	}
	if got, _ := readLayerFile(t, env.layers, resolved.LayerID, "/base.txt"); string(got) != "live-base" {
		t.Fatalf("live /base.txt after recovery = %q", got)
	}
	if got, _ := readLayerFile(t, env.layers, resolved.LayerID, "/live.txt"); string(got) != "live-app" {
		t.Fatalf("live /live.txt after recovery = %q", got)
	}
}
