package volume

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
)

func TestFuseMountDataAndRootfsLifecycleAndCommit(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "fuse-data",
		Quota: Quota{MaxBytes: 1 << 20, MaxFiles: 100},
	})
	if err != nil {
		t.Fatalf("CreateVolume(data): %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, c0.ID); err != nil {
		t.Fatalf("MarkCommitReady(data c0): %v", err)
	}

	mRW, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-rw-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(fuse rw): %v", err)
	}
	if mRW.Subpath != "/" || mRW.RootIno != layer.RootIno {
		t.Fatalf("unexpected mRW subpath/rootIno: %+v", mRW)
	}

	mRO, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-ro-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(fuse ro coexist): %v", err)
	}

	fmRW, err := env.store.FuseMount(ctx, vol.ID, mRW.ID)
	if err != nil {
		t.Fatalf("FuseMount(rw): %v", err)
	}
	fmRO, err := env.store.FuseMount(ctx, vol.ID, mRO.ID)
	if err != nil {
		t.Fatalf("FuseMount(ro): %v", err)
	}
	if fmRW.RootIno() != layer.RootIno || fmRW.Subpath() != "/" {
		t.Fatalf("fmRW root/subpath = (%d, %q)", fmRW.RootIno(), fmRW.Subpath())
	}

	dirAttr, err := fmRW.Mkdir(ctx, layer.RootIno, "work", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(work): %v", err)
	}
	fileAttr, err := fmRW.CreateFile(ctx, dirAttr.Ino, "hello.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(hello.txt): %v", err)
	}
	n, err := fmRW.WriteAt(ctx, fileAttr.Ino, strings.NewReader("hello world"), 0)
	if err != nil || n != 11 {
		t.Fatalf("WriteAt() = (%d, %v), want (11, nil)", n, err)
	}

	buf := make([]byte, 32)
	rn, err := fmRO.ReadAt(ctx, fileAttr.Ino, buf, 0)
	if (err != nil && !errors.Is(err, io.EOF)) || string(buf[:rn]) != "hello world" {
		t.Fatalf("fmRO.ReadAt() = (%d, %q, %v), want hello world", rn, string(buf[:rn]), err)
	}

	if _, err := fmRO.CreateFile(ctx, layer.RootIno, "nope", layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("fmRO.CreateFile = %v, want ErrReadOnly", err)
	}
	if _, err := fmRO.WriteAt(ctx, fileAttr.Ino, strings.NewReader("x"), 0); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("fmRO.WriteAt = %v, want ErrReadOnly", err)
	}
	if err := fmRO.SetXattr(ctx, fileAttr.Ino, "user.ro", []byte("1"), 0); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("fmRO.SetXattr = %v, want ErrReadOnly", err)
	}
	if err := fmRO.Sync(ctx); err != nil {
		t.Fatalf("fmRO.Sync = %v, want nil", err)
	}

	wantMtime := time.Date(2025, 6, 1, 10, 20, 30, 0, time.UTC)
	newMode := uint32(0o600)
	newSize := int64(5)
	setAttrRes, err := fmRW.SetAttr(ctx, fileAttr.Ino, layer.SetAttrInput{
		Mode:  &newMode,
		Mtime: &wantMtime,
	}, &newSize)
	if err != nil {
		t.Fatalf("SetAttr(combined): %v", err)
	}
	if setAttrRes.Size != 5 || setAttrRes.Mode != 0o600 || !setAttrRes.Mtime.Equal(wantMtime) {
		t.Fatalf("SetAttr result = %+v, want size=5 mode=0600 mtime=%v", setAttrRes, wantMtime)
	}

	badMode := uint32(0o10000)
	if _, err := fmRW.SetAttr(ctx, fileAttr.Ino, layer.SetAttrInput{Mode: &badMode}, &newSize); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("SetAttr(bad mode) = %v, want layer.ErrInvalidInput", err)
	}
	if _, err := fmRW.SetAttr(ctx, dirAttr.Ino, layer.SetAttrInput{}, &newSize); !errors.Is(err, layer.ErrIsDir) {
		t.Fatalf("SetAttr(truncate dir) = %v, want layer.ErrIsDir", err)
	}

	symAttr, err := fmRW.Symlink(ctx, dirAttr.Ino, "link.txt", "hello.txt", layer.CreateMeta{Mode: 0o777})
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	target, err := fmRW.ReadLink(ctx, symAttr.Ino)
	if err != nil || target != "hello.txt" {
		t.Fatalf("ReadLink = (%q, %v), want hello.txt", target, err)
	}
	fifoAttr, err := fmRW.Mknod(ctx, dirAttr.Ino, "pipe", layer.KindFIFO, layer.CreateMeta{Mode: 0o644})
	if err != nil || fifoAttr.Kind != layer.KindFIFO {
		t.Fatalf("Mknod = (%+v, %v)", fifoAttr, err)
	}
	hlAttr, err := fmRW.Link(ctx, dirAttr.Ino, "hard.txt", fileAttr.Ino)
	if err != nil || hlAttr.Ino != fileAttr.Ino || hlAttr.Nlink != 2 {
		t.Fatalf("Link = (%+v, %v)", hlAttr, err)
	}

	if err := fmRW.SetXattr(ctx, fileAttr.Ino, "user.k", []byte("v"), layer.XattrReplace); !errors.Is(err, layer.ErrXattrNotFound) {
		t.Fatalf("SetXattr(replace missing) = %v, want layer.ErrXattrNotFound", err)
	}
	if err := fmRW.SetXattr(ctx, fileAttr.Ino, "user.k", []byte("v1"), layer.XattrCreate); err != nil {
		t.Fatalf("SetXattr(create): %v", err)
	}
	if err := fmRW.SetXattr(ctx, fileAttr.Ino, "user.k", []byte("v2"), layer.XattrCreate); !errors.Is(err, layer.ErrAlreadyExists) {
		t.Fatalf("SetXattr(create dup) = %v, want layer.ErrAlreadyExists", err)
	}
	if err := fmRW.SetXattr(ctx, fileAttr.Ino, "user.k", []byte("v2"), layer.XattrReplace); err != nil {
		t.Fatalf("SetXattr(replace): %v", err)
	}
	if err := fmRW.SetXattr(ctx, fileAttr.Ino, "user.k", []byte("v3"), 99); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("SetXattr(bad flags) = %v, want layer.ErrInvalidInput", err)
	}
	xval, err := fmRO.GetXattr(ctx, fileAttr.Ino, "user.k")
	if err != nil || string(xval) != "v2" {
		t.Fatalf("GetXattr = (%q, %v), want v2", string(xval), err)
	}
	xnames, err := fmRO.ListXattr(ctx, fileAttr.Ino)
	if err != nil || !slices.Equal(xnames, []string{"user.k"}) {
		t.Fatalf("ListXattr = (%v, %v)", xnames, err)
	}
	if err := fmRW.RemoveXattr(ctx, fileAttr.Ino, "user.k"); err != nil {
		t.Fatalf("RemoveXattr: %v", err)
	}
	if _, err := fmRW.GetXattr(ctx, fileAttr.Ino, "user.k"); !errors.Is(err, layer.ErrXattrNotFound) {
		t.Fatalf("GetXattr(removed) = %v, want layer.ErrXattrNotFound", err)
	}

	if err := fmRW.Rmdir(ctx, layer.RootIno, "work"); !errors.Is(err, layer.ErrNotEmpty) {
		t.Fatalf("Rmdir(non-empty) = %v, want layer.ErrNotEmpty", err)
	}
	if _, err := fmRW.Lookup(ctx, fileAttr.Ino, "x"); !errors.Is(err, layer.ErrNotDir) {
		t.Fatalf("Lookup(on regular file) = %v, want layer.ErrNotDir", err)
	}
	longName := strings.Repeat("x", layer.MaxEntryNameLength+1)
	if _, err := fmRW.CreateFile(ctx, dirAttr.Ino, longName, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, layer.ErrNameTooLong) {
		t.Fatalf("CreateFile(longName) = %v, want layer.ErrNameTooLong", err)
	}

	if err := fmRW.Rename(ctx, dirAttr.Ino, "hard.txt", dirAttr.Ino, "renamed.txt"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := fmRW.Unlink(ctx, dirAttr.Ino, "renamed.txt"); err != nil {
		t.Fatalf("Unlink(renamed.txt): %v", err)
	}

	qRW, uRW, err := fmRW.StatFS(ctx)
	if err != nil {
		t.Fatalf("fmRW.StatFS: %v", err)
	}
	if qRW.MaxBytes != 1<<20 || qRW.MaxFiles != 100 || uRW.Bytes != 5 || uRW.Files != 4 {
		t.Fatalf("fmRW.StatFS = (%+v, %+v), want bytes=5 files=4", qRW, uRW)
	}

	if _, err := env.store.HeartbeatMount(ctx, mRW.ID, 60*time.Second); err != nil {
		t.Fatalf("HeartbeatMount(rw): %v", err)
	}
	qRO, uRO, err := fmRO.StatFS(ctx)
	if err != nil {
		t.Fatalf("fmRO.StatFS after heartbeat sync: %v", err)
	}
	if qRO != qRW || uRO != uRW {
		t.Fatalf("fmRO.StatFS = (%+v, %+v), want (%+v, %+v)", qRO, uRO, qRW, uRW)
	}

	if err := env.store.ReleaseMount(ctx, mRO.ID); err != nil {
		t.Fatalf("ReleaseMount(ro): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, mRW.ID); err != nil {
		t.Fatalf("ReleaseMount(rw): %v", err)
	}

	c1, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "fuse writes"})
	if err != nil {
		t.Fatalf("Commit after ReleaseMount: %v", err)
	}
	if c1.Usage.Bytes != 5 || c1.Usage.Files != 4 {
		t.Fatalf("c1.Usage = %+v, want bytes=5 files=4", c1.Usage)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/work/hello.txt"); got != "hello" {
		t.Fatalf("/work/hello.txt = %q, want hello", got)
	}

	baseLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("layers.Create(rootfs base): %v", err)
	}
	etcDir, err := env.layers.Mkdir(ctx, baseLayer.ID, layer.RootIno, "etc", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("layers.Mkdir(etc): %v", err)
	}
	relFile, err := env.layers.CreateFile(ctx, baseLayer.ID, etcDir.Ino, "os-release", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("layers.CreateFile(os-release): %v", err)
	}
	if _, err := env.layers.WriteAt(ctx, baseLayer.ID, relFile.Ino, []byte("ID=bowl\n"), 0); err != nil {
		t.Fatalf("layers.WriteAt(os-release): %v", err)
	}
	if _, err := env.layers.Seal(ctx, baseLayer.ID); err != nil {
		t.Fatalf("layers.Seal(rootfs base): %v", err)
	}

	rVol, rc0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "fuse-rootfs",
		Kind:  VolumeKindRootfs,
		Quota: Quota{MaxBytes: 10 << 20, MaxFiles: 100},
		Rootfs: &RootfsSource{
			ImageRef:    "bowl:test",
			BaseLayerID: baseLayer.ID,
			BaseUsage:   Usage{Bytes: 8, Files: 2},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(rootfs): %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, rVol.ID, rc0.ID); err != nil {
		t.Fatalf("MarkCommitReady(rootfs): %v", err)
	}

	rm, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   rVol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-rootfs-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(rootfs fuse): %v", err)
	}
	rfm, err := env.store.FuseMount(ctx, rVol.ID, rm.ID)
	if err != nil {
		t.Fatalf("FuseMount(rootfs): %v", err)
	}
	gotEtc, err := rfm.Lookup(ctx, layer.RootIno, "etc")
	if err != nil {
		t.Fatalf("rootfs Lookup(etc): %v", err)
	}
	gotRel, err := rfm.Lookup(ctx, gotEtc.Ino, "os-release")
	if err != nil {
		t.Fatalf("rootfs Lookup(os-release): %v", err)
	}
	rbuf := make([]byte, 32)
	rn, err = rfm.ReadAt(ctx, gotRel.Ino, rbuf, 0)
	if (err != nil && !errors.Is(err, io.EOF)) || string(rbuf[:rn]) != "ID=bowl\n" {
		t.Fatalf("rootfs ReadAt(os-release) = (%d, %q, %v)", rn, string(rbuf[:rn]), err)
	}
	cfgFile, err := rfm.CreateFile(ctx, gotEtc.Ino, "app.conf", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("rootfs CreateFile(app.conf): %v", err)
	}
	if _, err := rfm.WriteAt(ctx, cfgFile.Ino, bytes.NewReader([]byte("ok=1")), 0); err != nil {
		t.Fatalf("rootfs WriteAt(app.conf): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, rm.ID); err != nil {
		t.Fatalf("ReleaseMount(rootfs): %v", err)
	}
	rc1, err := env.store.Commit(ctx, rVol.ID, "main", CommitOptions{Message: "rootfs edit"})
	if err != nil {
		t.Fatalf("Commit(rootfs): %v", err)
	}
	if rc1.Usage.Bytes != 12 || rc1.Usage.Files != 3 {
		t.Fatalf("rc1.Usage = %+v, want bytes=12 files=3", rc1.Usage)
	}
	if got := env.mustReadFile(t, rVol.ID, "main", "/etc/app.conf"); got != "ok=1" {
		t.Fatalf("/etc/app.conf = %q, want ok=1", got)
	}
}

func TestFuseMountSubpathContainmentAndLazyRecovery(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "fuse-subpath",
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, c0.ID); err != nil {
		t.Fatalf("MarkCommitReady(c0): %v", err)
	}

	u, err := env.store.Upper(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("Upper: %v", err)
	}
	outFile, err := u.CreateFile(ctx, layer.RootIno, "outside.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(outside.txt): %v", err)
	}
	if _, err := u.WriteAt(ctx, outFile.Ino, []byte("secret"), 0); err != nil {
		t.Fatalf("WriteAt(outside.txt): %v", err)
	}
	outDir, err := u.Mkdir(ctx, layer.RootIno, "outside_dir", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(outside_dir): %v", err)
	}
	appDir, err := u.Mkdir(ctx, layer.RootIno, "app", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(app): %v", err)
	}
	subDir, err := u.Mkdir(ctx, appDir.Ino, "sub", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(app/sub): %v", err)
	}
	insideFile, err := u.CreateFile(ctx, subDir.Ino, "a.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(app/sub/a.txt): %v", err)
	}
	if _, err := u.WriteAt(ctx, insideFile.Ino, []byte("inside-data"), 0); err != nil {
		t.Fatalf("WriteAt(app/sub/a.txt): %v", err)
	}
	if _, err := u.Symlink(ctx, layer.RootIno, "app-link", "/app", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(app-link): %v", err)
	}
	if _, err := u.Symlink(ctx, layer.RootIno, "loop-a", "/loop-b", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(loop-a): %v", err)
	}
	if _, err := u.Symlink(ctx, layer.RootIno, "loop-b", "/loop-a", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(loop-b): %v", err)
	}
	if err := u.Close(ctx); err != nil {
		t.Fatalf("u.Close: %v", err)
	}

	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-subpath",
		Subpath:    "/app",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("AcquireMount(sandbox subpath) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-missing",
		Subpath:    "/does-not-exist",
	}); !errors.Is(err, ErrNotFound) || !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("AcquireMount(missing subpath) = %v, want ErrNotFound/layer.ErrNotFound", err)
	}
	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-file",
		Subpath:    "/outside.txt",
	}); !errors.Is(err, layer.ErrNotDir) {
		t.Fatalf("AcquireMount(file subpath) = %v, want layer.ErrNotDir", err)
	}
	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-loop",
		Subpath:    "/loop-a",
	}); !errors.Is(err, layer.ErrLoop) {
		t.Fatalf("AcquireMount(loop subpath) = %v, want layer.ErrLoop", err)
	}

	mLink, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-symlink",
		Subpath:    "/app-link/",
	})
	if err != nil {
		t.Fatalf("AcquireMount(symlink subpath): %v", err)
	}
	if mLink.Subpath != "/app-link" || mLink.RootIno != appDir.Ino {
		t.Fatalf("mLink = (%q, %d), want (/app-link, %d)", mLink.Subpath, mLink.RootIno, appDir.Ino)
	}
	if err := env.store.ReleaseMount(ctx, mLink.ID); err != nil {
		t.Fatalf("ReleaseMount(mLink): %v", err)
	}

	m, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-subpath-rw",
		Subpath:    "app/",
		TTL:        60 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(subpath /app): %v", err)
	}
	if m.Subpath != "/app" || m.RootIno != appDir.Ino {
		t.Fatalf("m = (%q, %d), want (/app, %d)", m.Subpath, m.RootIno, appDir.Ino)
	}
	fm, err := env.store.FuseMount(ctx, vol.ID, m.ID)
	if err != nil {
		t.Fatalf("FuseMount: %v", err)
	}

	if _, err := fm.GetAttr(ctx, layer.RootIno); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("GetAttr(layer.RootIno) = %v, want layer.ErrNotFound", err)
	}
	if _, err := fm.GetAttr(ctx, outFile.Ino); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("GetAttr(outside.txt) = %v, want layer.ErrNotFound", err)
	}
	if _, err := fm.ReadAt(ctx, outFile.Ino, make([]byte, 8), 0); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("ReadAt(outside.txt) = %v, want layer.ErrNotFound", err)
	}
	if _, err := fm.WriteAt(ctx, outFile.Ino, strings.NewReader("pwn"), 0); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("WriteAt(outside.txt) = %v, want layer.ErrNotFound", err)
	}
	if _, err := fm.ReadDir(ctx, layer.RootIno); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("ReadDir(layer.RootIno) = %v, want layer.ErrNotFound", err)
	}
	if _, err := fm.Lookup(ctx, outDir.Ino, "x"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Lookup(outside_dir) = %v, want layer.ErrNotFound", err)
	}
	if err := fm.Rmdir(ctx, layer.RootIno, "app"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Rmdir(rootIno via parent) = %v, want layer.ErrNotFound", err)
	}
	if err := fm.Unlink(ctx, layer.RootIno, "outside.txt"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Unlink(outside via parent) = %v, want layer.ErrNotFound", err)
	}
	if err := fm.Rename(ctx, layer.RootIno, "app", outDir.Ino, "stolen"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Rename(rootIno via parent) = %v, want layer.ErrNotFound", err)
	}
	if _, err := fm.Link(ctx, appDir.Ino, "leak", outFile.Ino); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Link(outside targetIno) = %v, want layer.ErrNotFound", err)
	}

	gotSub, err := fm.Lookup(ctx, appDir.Ino, "sub")
	if err != nil || gotSub.Ino != subDir.Ino {
		t.Fatalf("Lookup(sub) = (%+v, %v)", gotSub, err)
	}
	gotA, err := fm.Lookup(ctx, subDir.Ino, "a.txt")
	if err != nil || gotA.Ino != insideFile.Ino {
		t.Fatalf("Lookup(a.txt) = (%+v, %v)", gotA, err)
	}
	if _, err := fm.Lookup(ctx, insideFile.Ino, "x"); !errors.Is(err, layer.ErrNotDir) {
		t.Fatalf("Lookup(inside regular file) = %v, want layer.ErrNotDir", err)
	}

	if err := env.store.Close(); err != nil {
		t.Fatalf("store.Close (simulate restart): %v", err)
	}

	restartedStore, err := New(ctx, Options{
		DB:          env.pool,
		Layers:      env.layers,
		Objects:     env.objects,
		Outbox:      env.outbox,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("New(restartedStore): %v", err)
	}
	defer func() {
		_ = restartedStore.Close()
	}()

	if _, err := restartedStore.FuseMount(ctx, "wrong-vol-id", m.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("FuseMount(wrong volID) = %v, want ErrNotFound", err)
	}

	recovered, err := restartedStore.FuseMount(ctx, vol.ID, m.ID)
	if err != nil {
		t.Fatalf("restartedStore.FuseMount(lazy recovery): %v", err)
	}
	if recovered.RootIno() != appDir.Ino || recovered.Subpath() != "/app" {
		t.Fatalf("recovered root/subpath = (%d, %q)", recovered.RootIno(), recovered.Subpath())
	}

	buf := make([]byte, 32)
	rn, err := recovered.ReadAt(ctx, insideFile.Ino, buf, 0)
	if (err != nil && !errors.Is(err, io.EOF)) || string(buf[:rn]) != "inside-data" {
		t.Fatalf("recovered.ReadAt(nested ino without Lookup) = (%d, %q, %v)", rn, string(buf[:rn]), err)
	}
	if _, err := recovered.GetAttr(ctx, outFile.Ino); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("recovered.GetAttr(outside.txt) = %v, want layer.ErrNotFound", err)
	}
	if err := recovered.Rmdir(ctx, layer.RootIno, "app"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("recovered.Rmdir(rootIno via parent) = %v, want layer.ErrNotFound", err)
	}

	if err := restartedStore.ReleaseMount(ctx, m.ID); err != nil {
		t.Fatalf("restartedStore.ReleaseMount: %v", err)
	}
}

func TestFuseMountLeaseExpiryAndEviction(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	env.store.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "fuse-expiry",
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, c0.ID); err != nil {
		t.Fatalf("MarkCommitReady: %v", err)
	}

	m1, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-1",
		TTL:        20 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(m1): %v", err)
	}
	fm1, err := env.store.FuseMount(ctx, vol.ID, m1.ID)
	if err != nil {
		t.Fatalf("FuseMount(m1): %v", err)
	}
	f, err := fm1.CreateFile(ctx, layer.RootIno, "f.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	if _, err := fm1.WriteAt(ctx, f.Ino, strings.NewReader("123456"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	advance(10 * time.Second)
	if _, err := env.store.HeartbeatMount(ctx, m1.ID, 30*time.Second); err != nil {
		t.Fatalf("HeartbeatMount(m1): %v", err)
	}
	advance(20 * time.Second)
	if _, err := fm1.GetAttr(ctx, f.Ino); err != nil {
		t.Fatalf("GetAttr before extended expiry = %v, want nil", err)
	}

	advance(15 * time.Second)
	if _, err := fm1.GetAttr(ctx, f.Ino); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetAttr after expiry = %v, want ErrNotFound", err)
	}
	if _, err := env.store.FuseMount(ctx, vol.ID, m1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("FuseMount(expired m1) = %v, want ErrNotFound", err)
	}

	m2, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-2",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(m2 after m1 expired): %v", err)
	}
	fm2, err := env.store.FuseMount(ctx, vol.ID, m2.ID)
	if err != nil {
		t.Fatalf("FuseMount(m2): %v", err)
	}
	_, u2, err := fm2.StatFS(ctx)
	if err != nil || u2.Bytes != 6 || u2.Files != 1 {
		t.Fatalf("fm2.StatFS = (%+v, %v), want bytes=6 files=1", u2, err)
	}

	mSB, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-blocked",
	})
	if !errors.Is(err, ErrMountActive) {
		t.Fatalf("AcquireMount(sandbox while fuse active) = (%+v, %v), want ErrMountActive", mSB, err)
	}
	if err := env.store.ReleaseMount(ctx, m2.ID); err != nil {
		t.Fatalf("ReleaseMount(m2): %v", err)
	}
	mSB, err = env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-ok",
	})
	if err != nil {
		t.Fatalf("AcquireMount(sandbox after fuse released): %v", err)
	}
	if _, err := env.store.FuseMount(ctx, vol.ID, mSB.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("FuseMount(sandbox mount ID) = %v, want ErrNotFound", err)
	}
	if err := env.store.ReleaseMount(ctx, mSB.ID); err != nil {
		t.Fatalf("ReleaseMount(mSB): %v", err)
	}
}

func TestFuseMountConcurrentReleaseAndColdRecoveryNoZombie(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "fuse-race",
		Quota: Quota{MaxBytes: 1 << 20, MaxFiles: 100},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, c0.ID); err != nil {
		t.Fatalf("MarkCommitReady: %v", err)
	}

	ps := env.store
	for iter := 0; iter < 8; iter++ {
		mnt, err := env.store.AcquireMount(ctx, AcquireMountOptions{
			VolumeID:   vol.ID,
			Branch:     "main",
			Mode:       MountModeRW,
			HolderKind: MountHolderFUSE,
			HolderID:   "fuse-race-holder",
			TTL:        30 * time.Second,
		})
		if err != nil {
			t.Fatalf("iter %d AcquireMount: %v", iter, err)
		}
		if iter%2 == 1 {
			if sess := ps.detachFuseSession(mnt.ID); sess != nil {
				if err := sess.close(ctx); err != nil {
					t.Fatalf("iter %d close cold session: %v", iter, err)
				}
			}
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		const readers = 6
		for g := 0; g < readers; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for j := 0; j < 8; j++ {
					fm, err := env.store.FuseMount(ctx, vol.ID, mnt.ID)
					if err != nil {
						continue
					}
					_, _ = fm.GetAttr(ctx, layer.RootIno)
				}
			}()
		}

		var releaseErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			releaseErr = env.store.ReleaseMount(ctx, mnt.ID)
		}()

		close(start)
		wg.Wait()

		if releaseErr != nil {
			t.Fatalf("iter %d ReleaseMount: %v", iter, releaseErr)
		}
		if sess := ps.getFuseSession(mnt.ID); sess != nil {
			t.Fatalf("iter %d zombie fuseSession left in cache after ReleaseMount", iter)
		}
		if _, err := env.store.FuseMount(ctx, vol.ID, mnt.ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("iter %d FuseMount after ReleaseMount = %v, want ErrNotFound", iter, err)
		}
	}
}

func TestFuseMountColdListHeartbeatReleaseAfterSubpathDeleted(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "fuse-deleted-subpath",
		Quota: Quota{MaxBytes: 1 << 20, MaxFiles: 100},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, c0.ID); err != nil {
		t.Fatalf("MarkCommitReady(c0): %v", err)
	}
	if err := env.store.WriteFile(ctx, vol.ID, "main", "/app/keep.txt", []byte("hi"), WritePathOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile(/app/keep.txt): %v", err)
	}
	c1, err := env.store.Commit(ctx, vol.ID, "main", CommitOptions{Message: "add app"})
	if err != nil {
		t.Fatalf("Commit(c1): %v", err)
	}
	if err := env.store.MarkCommitReady(ctx, vol.ID, c1.ID); err != nil {
		t.Fatalf("MarkCommitReady(c1): %v", err)
	}

	mRW, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Subpath:    "/",
		Mode:       MountModeRW,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-rw",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(rw): %v", err)
	}
	mRO, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Subpath:    "/app",
		Mode:       MountModeRO,
		HolderKind: MountHolderFUSE,
		HolderID:   "fuse-ro",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(ro /app): %v", err)
	}

	fmRW, err := env.store.FuseMount(ctx, vol.ID, mRW.ID)
	if err != nil {
		t.Fatalf("FuseMount(rw): %v", err)
	}
	appAttr, err := fmRW.Lookup(ctx, layer.RootIno, "app")
	if err != nil {
		t.Fatalf("Lookup(app): %v", err)
	}
	if err := fmRW.Unlink(ctx, appAttr.Ino, "keep.txt"); err != nil {
		t.Fatalf("Unlink(keep.txt): %v", err)
	}
	if err := fmRW.Rmdir(ctx, layer.RootIno, "app"); err != nil {
		t.Fatalf("Rmdir(app): %v", err)
	}
	if err := fmRW.Sync(ctx); err != nil {
		t.Fatalf("Sync(rw): %v", err)
	}
	if err := env.store.Close(); err != nil {
		t.Fatalf("env.store.Close (simulate restart): %v", err)
	}

	restarted, err := New(ctx, Options{
		DB:          env.pool,
		Layers:      env.layers,
		Objects:     env.objects,
		Outbox:      env.outbox,
		SkipMigrate: true,
	})
	if err != nil {
		t.Fatalf("New(restarted): %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })

	listed, err := restarted.ListMounts(ctx, vol.ID)
	if err != nil {
		t.Fatalf("restarted.ListMounts after deleted subpath: %v", err)
	}
	if len(listed) != 2 {
		t.Fatalf("restarted.ListMounts len = %d, want 2", len(listed))
	}
	foundRO := false
	foundRW := false
	for _, m := range listed {
		switch m.ID {
		case mRO.ID:
			foundRO = true
			if m.Subpath != "/app" || m.RootIno != 0 {
				t.Fatalf("deleted RO mount in ListMounts = %+v, want subpath=/app rootIno=0", m)
			}
		case mRW.ID:
			foundRW = true
			if m.Subpath != "/" || m.RootIno != layer.RootIno {
				t.Fatalf("RW mount in ListMounts = %+v, want subpath=/ rootIno=1", m)
			}
		}
	}
	if !foundRO || !foundRW {
		t.Fatalf("missing expected mounts in ListMounts: %+v", listed)
	}

	hbRO, err := restarted.HeartbeatMount(ctx, mRO.ID, 45*time.Second)
	if err != nil {
		t.Fatalf("restarted.HeartbeatMount(deleted subpath RO): %v", err)
	}
	if hbRO.RootIno != 0 || hbRO.Subpath != "/app" {
		t.Fatalf("restarted.HeartbeatMount(deleted subpath RO) = %+v, want subpath=/app rootIno=0", hbRO)
	}

	if err := restarted.ReleaseMount(ctx, mRO.ID); err != nil {
		t.Fatalf("restarted.ReleaseMount(mRO): %v", err)
	}
	if err := restarted.ReleaseMount(ctx, mRW.ID); err != nil {
		t.Fatalf("restarted.ReleaseMount(mRW): %v", err)
	}
	afterRelease, err := restarted.ListMounts(ctx, vol.ID)
	if err != nil || len(afterRelease) != 0 {
		t.Fatalf("ListMounts after release = (%+v, %v), want empty", afterRelease, err)
	}
}
