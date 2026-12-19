package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func TestNewValidation(t *testing.T) {
	if _, err := client.New(client.Options{}); err == nil {
		t.Fatalf("expected error when neither BaseURL nor SocketPath is set")
	}
	if _, err := client.New(client.Options{BaseURL: "ftp://example.com"}); err == nil {
		t.Fatalf("expected error for unsupported scheme")
	}
	if _, err := client.New(client.Options{BaseURL: "http://"}); err == nil {
		t.Fatalf("expected error for empty host")
	}
	if _, err := client.New(client.Options{BaseURL: "http://127.0.0.1:8080/"}); err != nil {
		t.Fatalf("unexpected error for valid BaseURL: %v", err)
	}
	if _, err := client.New(client.Options{SocketPath: "/tmp/bowl-test.sock"}); err != nil {
		t.Fatalf("unexpected error for valid SocketPath: %v", err)
	}
}

func TestUDSTransport(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "bowl-uds-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	sockPath := filepath.Join(tmpDir, "bowld.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.HealthResponse{
			Status:         "ok",
			Driver:         "mock",
			Database:       "ok",
			EgressEnabled:  true,
			IngressEnabled: true,
			SandboxDomain:  "sandbox.local",
		})
	})

	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	c, err := client.New(client.Options{
		SocketPath: sockPath,
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	got, err := c.Health(context.Background())
	if err != nil {
		t.Fatalf("Health over UDS: %v", err)
	}
	if got.Status != "ok" || got.Driver != "mock" || got.SandboxDomain != "sandbox.local" || !got.EgressEnabled || !got.IngressEnabled {
		t.Fatalf("unexpected health response: %+v", got)
	}
}

func TestQueryEncodingWithSlashes(t *testing.T) {
	var (
		gotRef      string
		gotPlatform string
		gotForce    string
		gotBranch   string
		gotTag      string
		gotBase     string
		gotTarget   string
		gotSubpath  string
		gotStatRef  string
		gotStatPath string
	)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/images/inspect", func(w http.ResponseWriter, r *http.Request) {
		gotRef = r.URL.Query().Get("ref")
		gotPlatform = r.URL.Query().Get("platform")
		writeJSON(t, w, http.StatusOK, api.ImageInfo{Digest: "sha256:abc", Platform: gotPlatform})
	})
	mux.HandleFunc("DELETE /v1/images", func(w http.ResponseWriter, r *http.Request) {
		gotRef = r.URL.Query().Get("ref")
		gotPlatform = r.URL.Query().Get("platform")
		gotForce = r.URL.Query().Get("force")
		writeJSON(t, w, http.StatusOK, api.RemoveImageResponse{Digest: "sha256:abc", Deleted: true})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/branch", func(w http.ResponseWriter, r *http.Request) {
		gotBranch = r.URL.Query().Get("name")
		writeJSON(t, w, http.StatusOK, api.BranchInfo{VolumeID: r.PathValue("id"), Name: gotBranch})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/tag", func(w http.ResponseWriter, r *http.Request) {
		gotTag = r.URL.Query().Get("name")
		writeJSON(t, w, http.StatusOK, api.TagInfo{VolumeID: r.PathValue("id"), Name: gotTag})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/diff", func(w http.ResponseWriter, r *http.Request) {
		gotBase = r.URL.Query().Get("base")
		gotTarget = r.URL.Query().Get("target")
		gotSubpath = r.URL.Query().Get("subpath")
		writeJSON(t, w, http.StatusOK, []api.DiffEntryInfo{{Path: "/etc/app.conf", Kind: "modified"}})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/fs/stat", func(w http.ResponseWriter, r *http.Request) {
		gotStatRef = r.URL.Query().Get("ref")
		gotStatPath = r.URL.Query().Get("path")
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{Ino: 42, Kind: "regular", Mode: 0o644, Size: 128})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	const (
		ociRef     = "docker.io/library/alpine:3.20"
		platform   = "linux/arm64/v8"
		branchName = "feat/auth/v2"
		tagName    = "releases/v1.0.0"
		filePath   = "/etc/my app/config.toml"
	)

	if _, err := c.InspectImage(ctx, ociRef, platform); err != nil {
		t.Fatalf("InspectImage: %v", err)
	}
	if gotRef != ociRef || gotPlatform != platform {
		t.Fatalf("InspectImage query mismatch: ref=%q platform=%q", gotRef, gotPlatform)
	}

	if _, err := c.RemoveImage(ctx, ociRef, platform, true); err != nil {
		t.Fatalf("RemoveImage: %v", err)
	}
	if gotRef != ociRef || gotPlatform != platform || gotForce != "true" {
		t.Fatalf("RemoveImage query mismatch: ref=%q platform=%q force=%q", gotRef, gotPlatform, gotForce)
	}

	if _, err := c.GetBranch(ctx, "vol-1", branchName); err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if gotBranch != branchName {
		t.Fatalf("GetBranch name=%q, want %q", gotBranch, branchName)
	}

	if _, err := c.GetTag(ctx, "vol-1", tagName); err != nil {
		t.Fatalf("GetTag: %v", err)
	}
	if gotTag != tagName {
		t.Fatalf("GetTag name=%q, want %q", gotTag, tagName)
	}

	if _, err := c.DiffVolume(ctx, "vol-1", branchName, tagName, "/src/pkg"); err != nil {
		t.Fatalf("DiffVolume: %v", err)
	}
	if gotBase != branchName || gotTarget != tagName || gotSubpath != "/src/pkg" {
		t.Fatalf("DiffVolume mismatch: base=%q target=%q subpath=%q", gotBase, gotTarget, gotSubpath)
	}

	if _, err := c.StatPath(ctx, "vol-1", branchName, filePath); err != nil {
		t.Fatalf("StatPath: %v", err)
	}
	if gotStatRef != branchName || gotStatPath != filePath {
		t.Fatalf("StatPath mismatch: ref=%q path=%q", gotStatRef, gotStatPath)
	}
}

func TestStructuredAPIErrors(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/volumes/{id}/merge", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusConflict, api.ErrorResponse{
			Error: api.ErrorBody{
				Code:    api.CodeConflict,
				Message: "merge conflict on 2 paths",
				Conflicts: []api.MergeConflict{
					{Path: "/a.txt", Reason: "both_modified"},
					{Path: "/b.txt", Reason: "type_mismatch"},
				},
			},
		})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusConflict, api.ErrorResponse{
			Error: api.ErrorBody{
				Code:    api.CodeMountActive,
				Message: "branch main is mounted rw by sandbox sb-1",
			},
		})
	})
	mux.HandleFunc("GET /v1/volumes/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("upstream proxy unavailable"))
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	_, err = c.MergeVolume(ctx, "vol-1", api.MergeRequest{TargetBranch: "main", SourceRef: "feat/a"}, false)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *client.APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeConflict {
		t.Fatalf("unexpected error fields: %+v", apiErr)
	}
	wantConflicts := []api.MergeConflict{
		{Path: "/a.txt", Reason: "both_modified"},
		{Path: "/b.txt", Reason: "type_mismatch"},
	}
	if !reflect.DeepEqual(apiErr.Conflicts, wantConflicts) {
		t.Fatalf("conflicts mismatch: got %+v, want %+v", apiErr.Conflicts, wantConflicts)
	}

	err = c.DeleteVolume(ctx, "vol-1")
	apiErr = nil
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *client.APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeMountActive {
		t.Fatalf("unexpected mount_active error: %+v", apiErr)
	}

	_, err = c.GetVolume(ctx, "vol-1")
	apiErr = nil
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *client.APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusBadGateway || apiErr.Message != "upstream proxy unavailable" {
		t.Fatalf("unexpected plain-text fallback error: %+v", apiErr)
	}
}

func TestBinaryFileStreaming(t *testing.T) {
	payload := []byte{0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff, 'h', 'e', 'l', 'l', 'o', '\n'}
	var stored []byte
	var gotMode, gotBranch, gotPath, gotContentType string

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/volumes/{id}/fs/file", func(w http.ResponseWriter, r *http.Request) {
		gotBranch = r.URL.Query().Get("branch")
		gotPath = r.URL.Query().Get("path")
		gotMode = r.URL.Query().Get("mode")
		gotContentType = r.Header.Get("Content-Type")
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read upload body: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		stored = data
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/fs/file", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("path") == "/missing" {
			writeJSON(t, w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Message: "file not found"},
			})
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(stored)
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	if err := c.WriteFile(ctx, "vol-1", "feat/bin", "/bin/tool", 0o755, bytes.NewReader(payload)); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if gotBranch != "feat/bin" || gotPath != "/bin/tool" || gotMode != "0755" || gotContentType != "application/octet-stream" {
		t.Fatalf("WriteFile headers/query mismatch: branch=%q path=%q mode=%q ct=%q", gotBranch, gotPath, gotMode, gotContentType)
	}
	if !bytes.Equal(stored, payload) {
		t.Fatalf("WriteFile payload mismatch: got %x, want %x", stored, payload)
	}

	rc, err := c.ReadFile(ctx, "vol-1", "feat/bin", "/bin/tool")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read stream: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("ReadFile payload mismatch: got %x, want %x", got, payload)
	}

	_, err = c.ReadFile(ctx, "vol-1", "feat/bin", "/missing")
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound || apiErr.Code != api.CodeNotFound {
		t.Fatalf("expected 404 not_found from ReadFile, got %v", err)
	}
}

func TestAllResourceGroupRoutesAndDTOs(t *testing.T) {
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/gc", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.GCResponse{DeletedImages: 2, DeletedLayerIDs: []string{"l-1"}})
	})
	mux.HandleFunc("POST /v1/images/pull", func(w http.ResponseWriter, r *http.Request) {
		var req api.PullImageRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.ImageInfo{Digest: "sha256:111", Platform: req.Platform, PulledAt: now})
	})
	mux.HandleFunc("GET /v1/images", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.ImageInfo{{Digest: "sha256:111", PulledAt: now}})
	})
	mux.HandleFunc("POST /v1/images/tag", func(w http.ResponseWriter, r *http.Request) {
		var req api.TagImageRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.ImageTagInfo{Ref: req.Ref, ImageDigest: req.Digest, UpdatedAt: now})
	})
	mux.HandleFunc("GET /v1/images/tags", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.ImageTagInfo{{Ref: "alpine:latest", ImageDigest: "sha256:111", UpdatedAt: now}})
	})
	mux.HandleFunc("POST /v1/images/prune", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.PruneImagesResponse{DeletedImages: 1})
	})

	mux.HandleFunc("POST /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("wait") != "true" {
			t.Errorf("CreateVolume expected wait=true")
		}
		writeJSON(t, w, http.StatusCreated, api.CreateVolumeResponse{
			Volume: api.VolumeInfo{ID: "vol-1", Kind: "rootfs", CreatedAt: now, UpdatedAt: now},
			Commit: api.CommitInfo{ID: "c-1", Status: "success", CreatedAt: now},
		})
	})
	mux.HandleFunc("GET /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.VolumeInfo{{ID: "vol-1"}})
	})
	mux.HandleFunc("PATCH /v1/volumes/{id}/quota", func(w http.ResponseWriter, r *http.Request) {
		var req api.UpdateQuotaRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.VolumeInfo{ID: r.PathValue("id"), Quota: api.QuotaInfo{MaxBytes: req.MaxBytes, MaxFiles: req.MaxFiles}})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/branches", func(w http.ResponseWriter, r *http.Request) {
		var req api.CreateBranchRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusCreated, api.BranchInfo{VolumeID: r.PathValue("id"), Name: req.Name})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/branches", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.BranchInfo{{VolumeID: r.PathValue("id"), Name: "main"}})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/branch", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/volumes/{id}/branch/reset", func(w http.ResponseWriter, r *http.Request) {
		var req api.ResetBranchRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.BranchInfo{VolumeID: r.PathValue("id"), Name: req.Name})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/branch/discard", func(w http.ResponseWriter, r *http.Request) {
		var req api.DiscardUpperRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.BranchInfo{VolumeID: r.PathValue("id"), Name: req.Name})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/commit", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: "c-2", Status: "processing"})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/commits/{commit_id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: r.PathValue("commit_id"), Status: "success"})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/commits/{commit_id}/wait", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: r.PathValue("commit_id"), Status: "success"})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/commits/{commit_id}/retry-cache", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: r.PathValue("commit_id"), Status: "processing"})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/log", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("limit") != "10" || r.URL.Query().Get("offset") != "2" {
			t.Errorf("unexpected log query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, []api.CommitInfo{{ID: "c-2"}})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/resolve", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: "c-2"})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/tags", func(w http.ResponseWriter, r *http.Request) {
		var req api.CreateTagRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusCreated, api.TagInfo{Name: req.Name})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/tags", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.TagInfo{{Name: "v1"}})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/tag", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/fs/ls", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.DirEntryInfo{{Name: "etc", Ino: 2, Kind: "dir"}})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/fs/path", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.MountInfo{{ID: "m-1", Mode: "rw"}})
	})

	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusCreated, api.SandboxInfo{ID: "sb-1", Status: "running", CreatedAt: now})
	})
	mux.HandleFunc("GET /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("all") != "true" {
			t.Errorf("expected all=true")
		}
		writeJSON(t, w, http.StatusOK, []api.SandboxInfo{{ID: "sb-1", Status: "running"}})
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.SandboxInfo{ID: r.PathValue("id"), Status: "running"})
	})
	mux.HandleFunc("DELETE /v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		var req api.ExecRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.ExecResponse{
			ExitCode: 7,
			Stdout:   req.Stdin,
			Stderr:   []byte("warn\n"),
		})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/commit", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("wait") != "true" {
			t.Errorf("expected wait=true")
		}
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: "c-3", Status: "success"})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/fork", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusCreated, api.SandboxInfo{ID: "sb-2", Branch: "fork-1"})
	})
	mux.HandleFunc("POST /v1/sandboxes/{id}/ingress-token", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.IngressTokenResponse{
			SandboxID:    r.PathValue("id"),
			Token:        "tok-123",
			ExpiresAt:    now.Add(15 * time.Minute),
			ExposedPorts: []uint16{8080},
			URLs:         map[uint16]string{8080: "https://8080-sb-1.sandbox.local/_bowl/auth?token=tok-123"},
		})
	})

	mux.HandleFunc("POST /v1/egress/policies", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusCreated, api.EgressPolicyInfo{ID: "pol-1", Name: "default"})
	})
	mux.HandleFunc("GET /v1/egress/policies", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.EgressPolicyInfo{{ID: "pol-1"}})
	})
	mux.HandleFunc("GET /v1/egress/policies/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.EgressPolicyInfo{ID: r.PathValue("id")})
	})
	mux.HandleFunc("PUT /v1/egress/policies/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.EgressPolicyInfo{ID: r.PathValue("id"), DefaultAction: "allow"})
	})
	mux.HandleFunc("DELETE /v1/egress/policies/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/egress/policies/{id}/secrets/{secret_id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /v1/egress/policies/{id}/secrets/{secret_id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/egress/secrets", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusCreated, api.EgressSecretInfo{ID: "sec-1"})
	})
	mux.HandleFunc("GET /v1/egress/secrets", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.EgressSecretInfo{{ID: "sec-1"}})
	})
	mux.HandleFunc("GET /v1/egress/secrets/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.EgressSecretInfo{ID: r.PathValue("id")})
	})
	mux.HandleFunc("PUT /v1/egress/secrets/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.EgressSecretInfo{ID: r.PathValue("id"), Name: "rotated"})
	})
	mux.HandleFunc("DELETE /v1/egress/secrets/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/egress/audit", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("sandbox_id") != "sb-1" || r.URL.Query().Get("decision") != "deny" || r.URL.Query().Get("limit") != "5" || r.URL.Query().Get("offset") != "1" {
			t.Errorf("unexpected audit query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, []api.EgressAuditEventInfo{{ID: 1, SandboxID: "sb-1", Decision: "deny"}})
	})

	mux.HandleFunc("GET /v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("module") != "volume" || r.URL.Query().Get("kind") != "build_layer_cache" || r.URL.Query().Get("status") != "failed" {
			t.Errorf("unexpected tasks query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, []api.TaskInfo{{ID: "t-1", Status: "failed"}})
	})
	mux.HandleFunc("GET /v1/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.TaskInfo{ID: r.PathValue("id"), Status: "failed"})
	})
	mux.HandleFunc("GET /v1/tasks/{id}/logs", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("limit") != "20" {
			t.Errorf("unexpected task logs query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, []api.TaskLogInfo{{ID: 1, TaskID: r.PathValue("id")}})
	})
	mux.HandleFunc("POST /v1/tasks/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.TaskInfo{ID: r.PathValue("id"), Status: "pending"})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	if gc, err := c.GC(ctx); err != nil || gc.DeletedImages != 2 {
		t.Fatalf("GC: %+v, %v", gc, err)
	}

	if _, err := c.PullImage(ctx, api.PullImageRequest{Ref: "alpine:latest", Platform: "linux/amd64"}); err != nil {
		t.Fatalf("PullImage: %v", err)
	}
	if imgs, err := c.ListImages(ctx); err != nil || len(imgs) != 1 {
		t.Fatalf("ListImages: %+v, %v", imgs, err)
	}
	if _, err := c.TagImage(ctx, api.TagImageRequest{Digest: "sha256:111", Ref: "my/alpine:v1"}); err != nil {
		t.Fatalf("TagImage: %v", err)
	}
	if tags, err := c.ListImageTags(ctx); err != nil || len(tags) != 1 {
		t.Fatalf("ListImageTags: %+v, %v", tags, err)
	}
	if _, err := c.PruneImages(ctx); err != nil {
		t.Fatalf("PruneImages: %v", err)
	}

	if _, err := c.CreateVolume(ctx, api.CreateVolumeRequest{Kind: "rootfs", ImageRef: "alpine:latest"}, true); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if vols, err := c.ListVolumes(ctx); err != nil || len(vols) != 1 {
		t.Fatalf("ListVolumes: %+v, %v", vols, err)
	}
	if v, err := c.UpdateVolumeQuota(ctx, "vol-1", api.UpdateQuotaRequest{MaxBytes: 1024, MaxFiles: 10}); err != nil || v.Quota.MaxBytes != 1024 {
		t.Fatalf("UpdateVolumeQuota: %+v, %v", v, err)
	}
	if _, err := c.CreateBranch(ctx, "vol-1", api.CreateBranchRequest{Name: "feat/1", FromRef: "main"}); err != nil {
		t.Fatalf("CreateBranch: %v", err)
	}
	if _, err := c.ListBranches(ctx, "vol-1"); err != nil {
		t.Fatalf("ListBranches: %v", err)
	}
	if err := c.DeleteBranch(ctx, "vol-1", "feat/1"); err != nil {
		t.Fatalf("DeleteBranch: %v", err)
	}
	if _, err := c.ResetBranch(ctx, "vol-1", api.ResetBranchRequest{Name: "main", TargetRef: "c-1", Prune: true}); err != nil {
		t.Fatalf("ResetBranch: %v", err)
	}
	if _, err := c.DiscardUpper(ctx, "vol-1", api.DiscardUpperRequest{Name: "main"}); err != nil {
		t.Fatalf("DiscardUpper: %v", err)
	}
	if _, err := c.CommitVolume(ctx, "vol-1", api.CommitRequest{Branch: "main"}, false); err != nil {
		t.Fatalf("CommitVolume: %v", err)
	}
	if _, err := c.GetCommit(ctx, "vol-1", "c-2"); err != nil {
		t.Fatalf("GetCommit: %v", err)
	}
	if _, err := c.WaitCommitReady(ctx, "vol-1", "c-2"); err != nil {
		t.Fatalf("WaitCommitReady: %v", err)
	}
	if _, err := c.RetryCommitCache(ctx, "vol-1", "c-2", api.RetryCommitCacheRequest{ResetAttempts: true}); err != nil {
		t.Fatalf("RetryCommitCache: %v", err)
	}
	if _, err := c.LogCommits(ctx, "vol-1", "main", 10, 2); err != nil {
		t.Fatalf("LogCommits: %v", err)
	}
	if _, err := c.ResolveRef(ctx, "vol-1", "main"); err != nil {
		t.Fatalf("ResolveRef: %v", err)
	}
	if _, err := c.CreateTag(ctx, "vol-1", api.CreateTagRequest{Name: "v1", TargetRef: "main"}); err != nil {
		t.Fatalf("CreateTag: %v", err)
	}
	if _, err := c.ListTags(ctx, "vol-1"); err != nil {
		t.Fatalf("ListTags: %v", err)
	}
	if err := c.DeleteTag(ctx, "vol-1", "v1"); err != nil {
		t.Fatalf("DeleteTag: %v", err)
	}
	if _, err := c.ReadDir(ctx, "vol-1", "main", "/"); err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if err := c.DeletePath(ctx, "vol-1", "main", "/tmp/x"); err != nil {
		t.Fatalf("DeletePath: %v", err)
	}
	if _, err := c.ListMounts(ctx, "vol-1"); err != nil {
		t.Fatalf("ListMounts: %v", err)
	}

	if _, err := c.CreateSandbox(ctx, api.CreateSandboxRequest{Existing: &api.ExistingVolumeSpec{VolumeID: "vol-1"}}); err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}
	if _, err := c.ListSandboxes(ctx, true); err != nil {
		t.Fatalf("ListSandboxes: %v", err)
	}
	if _, err := c.GetSandbox(ctx, "sb-1"); err != nil {
		t.Fatalf("GetSandbox: %v", err)
	}
	execRes, err := c.ExecSandbox(ctx, "sb-1", api.ExecRequest{Command: "cat", Stdin: []byte{0x00, 'o', 'k'}})
	if err != nil || execRes.ExitCode != 7 || !bytes.Equal(execRes.Stdout, []byte{0x00, 'o', 'k'}) {
		t.Fatalf("ExecSandbox: %+v, %v", execRes, err)
	}
	if _, err := c.CommitSandbox(ctx, "sb-1", api.SandboxCommitRequest{Message: "snap"}, true); err != nil {
		t.Fatalf("CommitSandbox: %v", err)
	}
	if _, err := c.ForkSandbox(ctx, "sb-1", api.ForkSandboxRequest{NewBranch: "fork-1"}); err != nil {
		t.Fatalf("ForkSandbox: %v", err)
	}
	tok, err := c.MintIngressToken(ctx, "sb-1", api.IngressTokenRequest{TTLSeconds: 900})
	if err != nil || tok.Token != "tok-123" || tok.URLs[8080] == "" {
		t.Fatalf("MintIngressToken: %+v, %v", tok, err)
	}
	if err := c.DestroySandbox(ctx, "sb-1"); err != nil {
		t.Fatalf("DestroySandbox: %v", err)
	}

	if _, err := c.CreateEgressPolicy(ctx, api.CreateEgressPolicyRequest{Name: "default"}); err != nil {
		t.Fatalf("CreateEgressPolicy: %v", err)
	}
	if _, err := c.ListEgressPolicies(ctx); err != nil {
		t.Fatalf("ListEgressPolicies: %v", err)
	}
	if _, err := c.GetEgressPolicy(ctx, "pol-1"); err != nil {
		t.Fatalf("GetEgressPolicy: %v", err)
	}
	if _, err := c.UpdateEgressPolicy(ctx, "pol-1", api.UpdateEgressPolicyRequest{Name: "default", DefaultAction: "allow"}); err != nil {
		t.Fatalf("UpdateEgressPolicy: %v", err)
	}
	if err := c.BindEgressSecret(ctx, "pol-1", "sec-1"); err != nil {
		t.Fatalf("BindEgressSecret: %v", err)
	}
	if err := c.UnbindEgressSecret(ctx, "pol-1", "sec-1"); err != nil {
		t.Fatalf("UnbindEgressSecret: %v", err)
	}
	if err := c.DeleteEgressPolicy(ctx, "pol-1"); err != nil {
		t.Fatalf("DeleteEgressPolicy: %v", err)
	}
	if _, err := c.CreateEgressSecret(ctx, api.CreateEgressSecretRequest{Name: "api-key", Placeholder: "p", Value: "v", AllowedHosts: []string{"api.example.com"}}); err != nil {
		t.Fatalf("CreateEgressSecret: %v", err)
	}
	if _, err := c.ListEgressSecrets(ctx); err != nil {
		t.Fatalf("ListEgressSecrets: %v", err)
	}
	if _, err := c.GetEgressSecret(ctx, "sec-1"); err != nil {
		t.Fatalf("GetEgressSecret: %v", err)
	}
	newVal := "v2"
	if _, err := c.UpdateEgressSecret(ctx, "sec-1", api.UpdateEgressSecretRequest{Name: "rotated", Placeholder: "p", Value: &newVal, AllowedHosts: []string{"api.example.com"}}); err != nil {
		t.Fatalf("UpdateEgressSecret: %v", err)
	}
	if err := c.DeleteEgressSecret(ctx, "sec-1"); err != nil {
		t.Fatalf("DeleteEgressSecret: %v", err)
	}
	if evs, err := c.ListEgressAudit(ctx, client.EgressAuditFilter{SandboxID: "sb-1", Decision: "deny", Limit: 5, Offset: 1}); err != nil || len(evs) != 1 {
		t.Fatalf("ListEgressAudit: %+v, %v", evs, err)
	}

	if tasks, err := c.ListTasks(ctx, client.TaskListFilter{Module: "volume", Kind: "build_layer_cache", Status: "failed"}); err != nil || len(tasks) != 1 {
		t.Fatalf("ListTasks: %+v, %v", tasks, err)
	}
	if _, err := c.GetTask(ctx, "t-1"); err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if logs, err := c.ListTaskLogs(ctx, "t-1", 20); err != nil || len(logs) != 1 {
		t.Fatalf("ListTaskLogs: %+v, %v", logs, err)
	}
	if _, err := c.RetryTask(ctx, "t-1", api.RetryTaskRequest{ResetAttempts: true}); err != nil {
		t.Fatalf("RetryTask: %v", err)
	}

	if _, err := c.GetVolume(ctx, ""); err == nil {
		t.Fatalf("expected error for empty volume id")
	}
	var nilCtx context.Context
	if _, err := c.Health(nilCtx); err == nil {
		t.Fatalf("expected error for nil context")
	}
}

func TestOmitZeroTimestamps(t *testing.T) {
	raw, err := json.Marshal(api.SandboxInfo{
		ID:        "sb-1",
		Status:    "running",
		CreatedAt: time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if bytes.Contains(raw, []byte("stopped_at")) {
		t.Fatalf("expected zero stopped_at to be omitted, got: %s", string(raw))
	}
}

func writeJSON(t *testing.T, w http.ResponseWriter, status int, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode json: %v", err)
	}
}

func decodeJSON(t *testing.T, r *http.Request, dst any) {
	t.Helper()
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		t.Errorf("decode json: %v", err)
	}
}
