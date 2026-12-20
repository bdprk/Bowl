package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func TestMountClientRPCs(t *testing.T) {
	now := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)
	modeVal := uint32(0o750)
	uidVal := uint32(1000)
	gidVal := uint32(1000)
	sizeVal := int64(42)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/volumes/{id}/mounts", func(w http.ResponseWriter, r *http.Request) {
		var req api.AcquireMountRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode acquire: %v", err)
		}
		if req.Branch != "dev" || req.Subpath != "/app" || req.Mode != "rw" || req.HolderKind != "fuse" || req.HolderID != "host:1" || req.TTLSeconds != 60 {
			t.Errorf("unexpected acquire req: %+v", req)
		}
		writeJSON(t, w, http.StatusCreated, api.MountInfo{
			ID:         "mnt-1",
			VolumeID:   r.PathValue("id"),
			Branch:     req.Branch,
			Subpath:    req.Subpath,
			RootIno:    99,
			Mode:       req.Mode,
			HolderKind: req.HolderKind,
			HolderID:   req.HolderID,
			ExpiresAt:  now.Add(time.Minute),
		})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		var req api.HeartbeatMountRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode heartbeat: %v", err)
		}
		if req.TTLSeconds != 60 {
			t.Errorf("unexpected heartbeat ttl: %d", req.TTLSeconds)
		}
		writeJSON(t, w, http.StatusOK, api.MountInfo{
			ID:        r.PathValue("mount_id"),
			VolumeID:  r.PathValue("id"),
			Subpath:   "/app",
			RootIno:   99,
			ExpiresAt: now.Add(2 * time.Minute),
		})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/statfs", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.MountStatFSResponse{
			Quota:      api.QuotaInfo{MaxBytes: 1 << 20, MaxFiles: 1000},
			Usage:      api.UsageInfo{Bytes: 4096, Files: 5},
			BlockSize:  4096,
			MaxNameLen: 255,
		})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/lookup", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("dir_ino") != "99" || r.URL.Query().Get("name") != "a.txt" {
			t.Errorf("unexpected lookup query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{Ino: 100, Kind: "regular", Mode: 0o644, Size: 5})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/attr", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "100" {
			t.Errorf("unexpected attr query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{Ino: 100, Kind: "regular", Mode: 0o644, Size: 5})
	})
	mux.HandleFunc("PATCH /v1/volumes/{id}/mounts/{mount_id}/fs/attr", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountSetAttrRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode setattr: %v", err)
		}
		if req.Ino != 100 || req.Mode == nil || *req.Mode != modeVal || req.Size == nil || *req.Size != sizeVal {
			t.Errorf("unexpected setattr req: %+v", req)
		}
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{Ino: 100, Kind: "regular", Mode: modeVal, UID: uidVal, GID: gidVal, Size: sizeVal})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/readdir", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("dir_ino") != "99" {
			t.Errorf("unexpected readdir query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, []api.DirEntryInfo{{Name: "a.txt", Ino: 100, Kind: "regular"}})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/readlink", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "101" {
			t.Errorf("unexpected readlink query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, api.MountReadLinkResponse{Target: "/etc/hosts"})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/create", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		writeJSON(t, w, http.StatusCreated, api.FileAttrInfo{Ino: 102, Kind: "regular", Mode: req.Mode, UID: req.UID, GID: req.GID})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/mkdir", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		writeJSON(t, w, http.StatusCreated, api.FileAttrInfo{Ino: 103, Kind: "dir", Mode: req.Mode})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/symlink", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Target != "a.txt" {
			t.Errorf("unexpected symlink target: %q", req.Target)
		}
		writeJSON(t, w, http.StatusCreated, api.FileAttrInfo{Ino: 104, Kind: "symlink", Mode: 0o777})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/mknod", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Kind != "fifo" {
			t.Errorf("unexpected mknod kind: %q", req.Kind)
		}
		writeJSON(t, w, http.StatusCreated, api.FileAttrInfo{Ino: 105, Kind: "fifo", Mode: req.Mode, Rdev: req.Rdev})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/link", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountLinkRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.TargetIno != 100 {
			t.Errorf("unexpected link target: %+v", req)
		}
		writeJSON(t, w, http.StatusCreated, api.FileAttrInfo{Ino: 100, Kind: "regular", Nlink: 2})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/unlink", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountEntryRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.DirIno != 99 || req.Name != "a.txt" {
			t.Errorf("unexpected unlink req: %+v", req)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/rmdir", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountEntryRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.DirIno != 99 || req.Name != "sub" {
			t.Errorf("unexpected rmdir req: %+v", req)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/rename", func(w http.ResponseWriter, r *http.Request) {
		var req api.MountRenameRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.OldDirIno != 99 || req.OldName != "a" || req.NewDirIno != 103 || req.NewName != "b" {
			t.Errorf("unexpected rename req: %+v", req)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/data", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "100" {
			t.Errorf("unexpected read data query: %s", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		if r.URL.Query().Get("offset") == "5" {
			return
		}
		_, _ = w.Write([]byte("hello"))
	})
	mux.HandleFunc("PUT /v1/volumes/{id}/mounts/{mount_id}/fs/data", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "100" || r.URL.Query().Get("offset") != "4" {
			t.Errorf("unexpected write data query: %s", r.URL.RawQuery)
		}
		body, _ := io.ReadAll(r.Body)
		writeJSON(t, w, http.StatusOK, api.MountWriteDataResponse{Written: len(body)})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/sync", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattr", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "100" || r.URL.Query().Get("name") != "user.k" {
			t.Errorf("unexpected getxattr query: %s", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte{0x01, 0x02, 0x03})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattrs", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "100" {
			t.Errorf("unexpected listxattr query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, api.MountListXattrResponse{Names: []string{"user.k", "user.v"}})
	})
	mux.HandleFunc("PUT /v1/volumes/{id}/mounts/{mount_id}/fs/xattr", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "100" || r.URL.Query().Get("name") != "user.k" || r.URL.Query().Get("flags") != "1" {
			t.Errorf("unexpected setxattr query: %s", r.URL.RawQuery)
		}
		body, _ := io.ReadAll(r.Body)
		if !bytes.Equal(body, []byte("val")) {
			t.Errorf("unexpected xattr value: %q", body)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}/fs/xattr", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") != "100" || r.URL.Query().Get("name") != "user.k" {
			t.Errorf("unexpected removexattr query: %s", r.URL.RawQuery)
		}
		w.WriteHeader(http.StatusNoContent)
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	mi, err := c.AcquireMount(ctx, "vol-1", api.AcquireMountRequest{
		Branch:     "dev",
		Subpath:    "/app",
		Mode:       "rw",
		HolderKind: "fuse",
		HolderID:   "host:1",
		TTLSeconds: 60,
	})
	if err != nil || mi.ID != "mnt-1" || mi.RootIno != 99 || mi.Subpath != "/app" {
		t.Fatalf("AcquireMount: mi=%+v err=%v", mi, err)
	}

	hb, err := c.HeartbeatMount(ctx, "vol-1", "mnt-1", api.HeartbeatMountRequest{TTLSeconds: 60})
	if err != nil || hb.ID != "mnt-1" {
		t.Fatalf("HeartbeatMount: hb=%+v err=%v", hb, err)
	}

	st, err := c.MountStatFS(ctx, "vol-1", "mnt-1")
	if err != nil || st.BlockSize != 4096 || st.Quota.MaxFiles != 1000 {
		t.Fatalf("MountStatFS: st=%+v err=%v", st, err)
	}

	attr, err := c.MountLookup(ctx, "vol-1", "mnt-1", 99, "a.txt")
	if err != nil || attr.Ino != 100 {
		t.Fatalf("MountLookup: attr=%+v err=%v", attr, err)
	}

	attr, err = c.MountGetAttr(ctx, "vol-1", "mnt-1", 100)
	if err != nil || attr.Ino != 100 {
		t.Fatalf("MountGetAttr: attr=%+v err=%v", attr, err)
	}

	attr, err = c.MountSetAttr(ctx, "vol-1", "mnt-1", api.MountSetAttrRequest{
		Ino:  100,
		Mode: &modeVal,
		UID:  &uidVal,
		GID:  &gidVal,
		Size: &sizeVal,
	})
	if err != nil || attr.Mode != modeVal || attr.Size != sizeVal {
		t.Fatalf("MountSetAttr: attr=%+v err=%v", attr, err)
	}

	entries, err := c.MountReadDir(ctx, "vol-1", "mnt-1", 99)
	if err != nil || len(entries) != 1 || entries[0].Name != "a.txt" {
		t.Fatalf("MountReadDir: entries=%+v err=%v", entries, err)
	}

	target, err := c.MountReadLink(ctx, "vol-1", "mnt-1", 101)
	if err != nil || target != "/etc/hosts" {
		t.Fatalf("MountReadLink: target=%q err=%v", target, err)
	}

	if attr, err := c.MountCreate(ctx, "vol-1", "mnt-1", api.MountCreateRequest{DirIno: 99, Name: "c.txt", Mode: 0o644}); err != nil || attr.Ino != 102 {
		t.Fatalf("MountCreate: attr=%+v err=%v", attr, err)
	}
	if attr, err := c.MountMkdir(ctx, "vol-1", "mnt-1", api.MountCreateRequest{DirIno: 99, Name: "sub", Mode: 0o755}); err != nil || attr.Ino != 103 {
		t.Fatalf("MountMkdir: attr=%+v err=%v", attr, err)
	}
	if attr, err := c.MountSymlink(ctx, "vol-1", "mnt-1", api.MountCreateRequest{DirIno: 99, Name: "ln", Target: "a.txt", Mode: 0o777}); err != nil || attr.Ino != 104 {
		t.Fatalf("MountSymlink: attr=%+v err=%v", attr, err)
	}
	if attr, err := c.MountMknod(ctx, "vol-1", "mnt-1", api.MountCreateRequest{DirIno: 99, Name: "p", Kind: "fifo", Mode: 0o600}); err != nil || attr.Ino != 105 {
		t.Fatalf("MountMknod: attr=%+v err=%v", attr, err)
	}
	if attr, err := c.MountLink(ctx, "vol-1", "mnt-1", api.MountLinkRequest{DirIno: 99, Name: "hl", TargetIno: 100}); err != nil || attr.Nlink != 2 {
		t.Fatalf("MountLink: attr=%+v err=%v", attr, err)
	}
	if err := c.MountUnlink(ctx, "vol-1", "mnt-1", api.MountEntryRequest{DirIno: 99, Name: "a.txt"}); err != nil {
		t.Fatalf("MountUnlink: %v", err)
	}
	if err := c.MountRmdir(ctx, "vol-1", "mnt-1", api.MountEntryRequest{DirIno: 99, Name: "sub"}); err != nil {
		t.Fatalf("MountRmdir: %v", err)
	}
	if err := c.MountRename(ctx, "vol-1", "mnt-1", api.MountRenameRequest{OldDirIno: 99, OldName: "a", NewDirIno: 103, NewName: "b"}); err != nil {
		t.Fatalf("MountRename: %v", err)
	}

	buf := make([]byte, 16)
	nr, err := c.MountReadData(ctx, "vol-1", "mnt-1", 100, buf, 0)
	if err != nil || nr != 5 || string(buf[:nr]) != "hello" {
		t.Fatalf("MountReadData short read: nr=%d data=%q err=%v", nr, buf[:nr], err)
	}
	nr, err = c.MountReadData(ctx, "vol-1", "mnt-1", 100, buf, 5)
	if err != nil || nr != 0 {
		t.Fatalf("MountReadData EOF: nr=%d err=%v", nr, err)
	}

	nw, err := c.MountWriteData(ctx, "vol-1", "mnt-1", 100, []byte("world!"), 4)
	if err != nil || nw != 6 {
		t.Fatalf("MountWriteData: nw=%d err=%v", nw, err)
	}
	if err := c.MountSync(ctx, "vol-1", "mnt-1"); err != nil {
		t.Fatalf("MountSync: %v", err)
	}

	xval, err := c.MountGetXattr(ctx, "vol-1", "mnt-1", 100, "user.k")
	if err != nil || !bytes.Equal(xval, []byte{0x01, 0x02, 0x03}) {
		t.Fatalf("MountGetXattr: val=%x err=%v", xval, err)
	}
	xnames, err := c.MountListXattr(ctx, "vol-1", "mnt-1", 100)
	if err != nil || !reflect.DeepEqual(xnames, []string{"user.k", "user.v"}) {
		t.Fatalf("MountListXattr: names=%v err=%v", xnames, err)
	}
	if err := c.MountSetXattr(ctx, "vol-1", "mnt-1", 100, "user.k", []byte("val"), 1); err != nil {
		t.Fatalf("MountSetXattr: %v", err)
	}
	if err := c.MountRemoveXattr(ctx, "vol-1", "mnt-1", 100, "user.k"); err != nil {
		t.Fatalf("MountRemoveXattr: %v", err)
	}
	if err := c.ReleaseMount(ctx, "vol-1", "mnt-1"); err != nil {
		t.Fatalf("ReleaseMount: %v", err)
	}
}

func TestAPIErrorErrnoDecoding(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusNotFound, api.ErrorResponse{
			Error: api.ErrorBody{
				Code:    api.CodeNotFound,
				Message: "attribute not found",
				Errno:   "ENODATA",
			},
		})
	}))
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	_, err = c.MountGetXattr(context.Background(), "vol-1", "mnt-1", 10, "user.missing")
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *client.APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusNotFound || apiErr.Code != api.CodeNotFound || apiErr.Errno != "ENODATA" {
		t.Fatalf("unexpected APIError: %+v", apiErr)
	}
}
