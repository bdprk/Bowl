package mount

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func writeJSON(t *testing.T, w http.ResponseWriter, status int, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode json: %v", err)
	}
}

func TestToErrnoMapping(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want syscall.Errno
	}{
		{"nil", nil, 0},
		{"canceled", context.Canceled, syscall.EINTR},
		{"errno_enoent", &client.APIError{StatusCode: 404, Code: api.CodeNotFound, Errno: "ENOENT"}, syscall.ENOENT},
		{"errno_enodata", &client.APIError{StatusCode: 404, Code: api.CodeNotFound, Errno: "ENODATA"}, errnoNoData},
		{"errno_eexist", &client.APIError{StatusCode: 409, Code: api.CodeAlreadyExists, Errno: "EEXIST"}, syscall.EEXIST},
		{"errno_enotdir", &client.APIError{StatusCode: 400, Code: api.CodeInvalidInput, Errno: "ENOTDIR"}, syscall.ENOTDIR},
		{"errno_eisdir", &client.APIError{StatusCode: 400, Code: api.CodeInvalidInput, Errno: "EISDIR"}, syscall.EISDIR},
		{"errno_enotempty", &client.APIError{StatusCode: 409, Code: api.CodeConflict, Errno: "ENOTEMPTY"}, syscall.ENOTEMPTY},
		{"errno_eloop", &client.APIError{StatusCode: 400, Code: api.CodeInvalidInput, Errno: "ELOOP"}, syscall.ELOOP},
		{"errno_enametoolong", &client.APIError{StatusCode: 400, Code: api.CodeInvalidInput, Errno: "ENAMETOOLONG"}, syscall.ENAMETOOLONG},
		{"errno_erofs", &client.APIError{StatusCode: 403, Code: api.CodeForbidden, Errno: "EROFS"}, syscall.EROFS},
		{"errno_edquot", &client.APIError{StatusCode: 409, Code: api.CodeQuotaExceeded, Errno: "EDQUOT"}, syscall.EDQUOT},
		{"errno_einval", &client.APIError{StatusCode: 400, Code: api.CodeInvalidInput, Errno: "EINVAL"}, syscall.EINVAL},
		{"code_not_found", &client.APIError{StatusCode: 404, Code: api.CodeNotFound}, syscall.ENOENT},
		{"code_already_exists", &client.APIError{StatusCode: 409, Code: api.CodeAlreadyExists}, syscall.EEXIST},
		{"code_quota", &client.APIError{StatusCode: 409, Code: api.CodeQuotaExceeded}, syscall.EDQUOT},
		{"code_invalid", &client.APIError{StatusCode: 400, Code: api.CodeInvalidInput}, syscall.EINVAL},
		{"http_500", &client.APIError{StatusCode: 500, Code: api.CodeInternal}, syscall.EIO},
		{"transport_err", errors.New("connection reset"), syscall.EIO},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ToErrno(tc.err); got != tc.want {
				t.Fatalf("ToErrno(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestSessionLifecycleHeartbeatAndReleaseAfterCancel(t *testing.T) {
	var (
		acquireReq api.AcquireMountRequest
		heartbeats atomic.Int32
		released   atomic.Int32
	)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/volumes/{id}/mounts", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&acquireReq)
		writeJSON(t, w, http.StatusCreated, api.MountInfo{
			ID:         "mnt-42",
			VolumeID:   r.PathValue("id"),
			Branch:     acquireReq.Branch,
			Subpath:    acquireReq.Subpath,
			RootIno:    77,
			Mode:       acquireReq.Mode,
			HolderKind: acquireReq.HolderKind,
			HolderID:   acquireReq.HolderID,
			ExpiresAt:  time.Now().UTC().Add(time.Minute),
		})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		n := heartbeats.Add(1)
		writeJSON(t, w, http.StatusOK, api.MountInfo{
			ID:        r.PathValue("mount_id"),
			VolumeID:  r.PathValue("id"),
			Branch:    "main",
			Subpath:   "/",
			RootIno:   77,
			ExpiresAt: time.Now().UTC().Add(time.Duration(n) * time.Minute),
		})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}", func(w http.ResponseWriter, r *http.Request) {
		released.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	sess, err := OpenSession(ctx, c, Options{
		VolumeID: "vol-1",
		LeaseTTL: 90 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	if acquireReq.Branch != "main" || acquireReq.Subpath != "/" || acquireReq.Mode != "rw" || acquireReq.HolderKind != "fuse" || acquireReq.HolderID == "" {
		t.Fatalf("unexpected default acquire request: %+v", acquireReq)
	}
	if sess.RootIno() != 77 || sess.MountID() != "mnt-42" || sess.ReadOnly() {
		t.Fatalf("unexpected session state: rootIno=%d mountID=%q ro=%v", sess.RootIno(), sess.MountID(), sess.ReadOnly())
	}

	deadline := time.Now().Add(2 * time.Second)
	for heartbeats.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if heartbeats.Load() < 2 {
		t.Fatalf("expected at least 2 heartbeats, got %d", heartbeats.Load())
	}

	cancel()
	if err := sess.Close(); err != nil {
		t.Fatalf("Close after parent ctx cancel: %v", err)
	}
	if err := sess.Close(); err != nil {
		t.Fatalf("second Close should be idempotent: %v", err)
	}
	if released.Load() != 1 {
		t.Fatalf("expected exactly 1 release call, got %d", released.Load())
	}
}

func TestSessionWaitReadyRetriesAfterCommitReady(t *testing.T) {
	var (
		acquireCalls atomic.Int32
		resolveCalls atomic.Int32
		waitCalls    atomic.Int32
	)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/volumes/{id}/mounts", func(w http.ResponseWriter, r *http.Request) {
		if acquireCalls.Add(1) == 1 {
			writeJSON(t, w, http.StatusConflict, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeCommitNotReady, Message: "commit building"},
			})
			return
		}
		writeJSON(t, w, http.StatusCreated, api.MountInfo{
			ID:       "mnt-ready",
			VolumeID: r.PathValue("id"),
			Branch:   "feat",
			Subpath:  "/sub",
			Mode:     "ro",
		})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/resolve", func(w http.ResponseWriter, r *http.Request) {
		resolveCalls.Add(1)
		if r.URL.Query().Get("ref") != "feat" {
			t.Errorf("unexpected resolve ref: %q", r.URL.Query().Get("ref"))
		}
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: "c-9", Status: "pending"})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/commits/{cid}/wait", func(w http.ResponseWriter, r *http.Request) {
		waitCalls.Add(1)
		if r.PathValue("cid") != "c-9" {
			t.Errorf("unexpected wait commit id: %q", r.PathValue("cid"))
		}
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: "c-9", Status: "ready"})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	sess, err := OpenSession(context.Background(), c, Options{
		VolumeID:  "vol-1",
		Branch:    "feat",
		Subpath:   "/sub",
		ReadOnly:  true,
		WaitReady: true,
	})
	if err != nil {
		t.Fatalf("OpenSession with WaitReady: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if acquireCalls.Load() != 2 || resolveCalls.Load() != 1 || waitCalls.Load() != 1 {
		t.Fatalf("unexpected call counts: acquire=%d resolve=%d wait=%d", acquireCalls.Load(), resolveCalls.Load(), waitCalls.Load())
	}
	if sess.RootIno() != 1 || !sess.ReadOnly() {
		t.Fatalf("expected default root ino 1 and readonly=true, got ino=%d ro=%v", sess.RootIno(), sess.ReadOnly())
	}
}

func TestRunPreFlightAndNonLinuxNoLeaseLeak(t *testing.T) {
	var acquireCalls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acquireCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	missingPath := filepath.Join(t.TempDir(), "does-not-exist")
	if err := Run(context.Background(), c, Options{VolumeID: "vol-1", Mountpoint: missingPath}); err == nil {
		t.Fatalf("expected error for missing mountpoint")
	}

	filePath := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := Run(context.Background(), c, Options{VolumeID: "vol-1", Mountpoint: filePath}); err == nil {
		t.Fatalf("expected error for file mountpoint")
	}

	if runtime.GOOS != "linux" {
		err := Run(context.Background(), c, Options{VolumeID: "vol-1", Mountpoint: t.TempDir()})
		if !errors.Is(err, ErrUnsupportedPlatform) {
			t.Fatalf("expected ErrUnsupportedPlatform on %s, got %v", runtime.GOOS, err)
		}
	}

	if acquireCalls.Load() != 0 {
		t.Fatalf("expected 0 acquire calls on preflight/unsupported failure, got %d", acquireCalls.Load())
	}
}
