//go:build linux

package mount

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func TestLinuxFuseNodeOps(t *testing.T) {
	var lastSetAttr api.MountSetAttrRequest
	var lastRename api.MountRenameRequest
	var syncCalls int

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/attr", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("ino") == "50" {
			writeJSON(t, w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Errno: "ENOENT"},
			})
			return
		}
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{
			Ino:   10,
			Kind:  "regular",
			Mode:  0o640,
			UID:   1000,
			GID:   1000,
			Nlink: 1,
			Size:  12,
			Mtime: time.Unix(1700000000, 0).UTC(),
		})
	})
	mux.HandleFunc("PATCH /v1/volumes/{id}/mounts/{mount_id}/fs/attr", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastSetAttr)
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{
			Ino:  lastSetAttr.Ino,
			Kind: "regular",
			Mode: *lastSetAttr.Mode,
			Size: *lastSetAttr.Size,
		})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/readdir", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("dir_ino") == "50" {
			writeJSON(t, w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Errno: "ENOENT"},
			})
			return
		}
		writeJSON(t, w, http.StatusOK, []api.DirEntryInfo{{Name: "f.txt", Ino: 10, Kind: "regular"}})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/rename", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&lastRename)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/fs/sync", func(w http.ResponseWriter, r *http.Request) {
		syncCalls++
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattr", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("abc"))
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattrs", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.MountListXattrResponse{Names: []string{"user.a", "user.bb"}})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts/{mount_id}/fs/statfs", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.MountStatFSResponse{
			Quota:      api.QuotaInfo{MaxBytes: 4096 * 10, MaxFiles: 100},
			Usage:      api.UsageInfo{Bytes: 4096 * 3, Files: 20},
			BlockSize:  4096,
			MaxNameLen: 255,
		})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	ctx := context.Background()
	rwFS := &mountFS{client: c, volID: "vol-1", mountID: "mnt-1", rootIno: 50, readOnly: false}
	rootNode := &mountNode{mfs: rwFS, ino: 50}
	fileNode := &mountNode{mfs: rwFS, ino: 10}

	var attrOut fuse.AttrOut
	if errno := rootNode.Getattr(ctx, nil, &attrOut); errno != syscall.ESTALE {
		t.Fatalf("expected ESTALE for deleted subpath root Getattr, got %v", errno)
	}
	if _, errno := rootNode.Readdir(ctx); errno != syscall.ESTALE {
		t.Fatalf("expected ESTALE for deleted subpath root Readdir, got %v", errno)
	}

	if errno := fileNode.Getattr(ctx, nil, &attrOut); errno != 0 || attrOut.Mode != (syscall.S_IFREG|0o640) || attrOut.Size != 12 {
		t.Fatalf("Getattr file: errno=%v attr=%+v", errno, attrOut.Attr)
	}

	setIn := &fuse.SetAttrIn{}
	setIn.Valid = fuse.FATTR_MODE | fuse.FATTR_SIZE
	setIn.Mode = syscall.S_IFREG | 0o755
	setIn.Size = 99
	if errno := fileNode.Setattr(ctx, nil, setIn, &attrOut); errno != 0 {
		t.Fatalf("Setattr failed: %v", errno)
	}
	if lastSetAttr.Mode == nil || *lastSetAttr.Mode != 0o755 || lastSetAttr.Size == nil || *lastSetAttr.Size != 99 {
		t.Fatalf("unexpected SetAttr request: %+v", lastSetAttr)
	}

	if errno := rootNode.Rename(ctx, "a", fileNode, "b", 1); errno != syscall.EINVAL {
		t.Fatalf("expected EINVAL for nonzero rename flags, got %v", errno)
	}
	if errno := rootNode.Rename(ctx, "a", fileNode, "b", 0); errno != 0 || lastRename.OldDirIno != 50 || lastRename.NewDirIno != 10 {
		t.Fatalf("Rename failed: errno=%v req=%+v", errno, lastRename)
	}

	if sz, errno := fileNode.Getxattr(ctx, "user.a", nil); errno != 0 || sz != 3 {
		t.Fatalf("Getxattr size query: sz=%d errno=%v", sz, errno)
	}
	if sz, errno := fileNode.Getxattr(ctx, "user.a", make([]byte, 2)); errno != syscall.ERANGE || sz != 3 {
		t.Fatalf("Getxattr ERANGE: sz=%d errno=%v", sz, errno)
	}
	xbuf := make([]byte, 4)
	if sz, errno := fileNode.Getxattr(ctx, "user.a", xbuf); errno != 0 || sz != 3 || string(xbuf[:sz]) != "abc" {
		t.Fatalf("Getxattr read: sz=%d errno=%v val=%q", sz, errno, xbuf[:sz])
	}

	if sz, errno := fileNode.Listxattr(ctx, nil); errno != 0 || sz != 15 {
		t.Fatalf("Listxattr size query: sz=%d errno=%v", sz, errno)
	}
	lbuf := make([]byte, 15)
	if sz, errno := fileNode.Listxattr(ctx, lbuf); errno != 0 || sz != 15 || string(lbuf) != "user.a\x00user.bb\x00" {
		t.Fatalf("Listxattr read: sz=%d errno=%v val=%q", sz, errno, lbuf)
	}

	var sf fuse.StatfsOut
	if errno := fileNode.Statfs(ctx, &sf); errno != 0 || sf.Blocks != 10 || sf.Bfree != 7 || sf.Files != 100 || sf.Ffree != 80 {
		t.Fatalf("Statfs: errno=%v out=%+v", errno, sf)
	}

	fh, flags, errno := fileNode.Open(ctx, syscall.O_RDWR)
	if errno != 0 || flags != fuse.FOPEN_DIRECT_IO {
		t.Fatalf("Open: flags=%d errno=%v", flags, errno)
	}
	mfh := fh.(*mountFileHandle)
	if errno := mfh.Flush(ctx); errno != 0 {
		t.Fatalf("Flush: %v", errno)
	}
	if errno := mfh.Fsync(ctx, 0); errno != 0 || syncCalls != 1 {
		t.Fatalf("File Fsync: errno=%v syncCalls=%d", errno, syncCalls)
	}
	if errno := rootNode.Fsync(ctx, nil, 0); errno != 0 || syncCalls != 2 {
		t.Fatalf("Node Fsync (dir): errno=%v syncCalls=%d", errno, syncCalls)
	}

	roFS := &mountFS{client: c, volID: "vol-1", mountID: "mnt-1", rootIno: 1, readOnly: true}
	roNode := &mountNode{mfs: roFS, ino: 10}
	if errno := roNode.Setattr(ctx, nil, setIn, &attrOut); errno != syscall.EROFS {
		t.Fatalf("expected EROFS on RO Setattr, got %v", errno)
	}
	if errno := roNode.Unlink(ctx, "a"); errno != syscall.EROFS {
		t.Fatalf("expected EROFS on RO Unlink, got %v", errno)
	}
	if _, _, errno := roNode.Open(ctx, syscall.O_WRONLY); errno != syscall.EROFS {
		t.Fatalf("expected EROFS on RO Open(O_WRONLY), got %v", errno)
	}
	if _, errno := (&mountFileHandle{mfs: roFS, ino: 10}).Write(ctx, []byte("x"), 0); errno != syscall.EROFS {
		t.Fatalf("expected EROFS on RO Write, got %v", errno)
	}
}
