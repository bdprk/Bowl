//go:build linux

package mount

import (
	"context"
	"fmt"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

const (
	defaultBlockSize  = 4096
	defaultMaxNameLen = 255
	defaultFreeBlocks = 1 << 26
	defaultFreeFiles  = 1 << 20
	maxWriteBytes     = 1 << 20
)

type mountFS struct {
	client   *client.Client
	volID    string
	mountID  string
	rootIno  uint64
	readOnly bool
}

type mountNode struct {
	fs.Inode
	mfs *mountFS
	ino uint64
}

type mountFileHandle struct {
	mfs *mountFS
	ino uint64
}

var (
	_ fs.NodeLookuper      = (*mountNode)(nil)
	_ fs.NodeGetattrer     = (*mountNode)(nil)
	_ fs.NodeSetattrer     = (*mountNode)(nil)
	_ fs.NodeReaddirer     = (*mountNode)(nil)
	_ fs.NodeReadlinker    = (*mountNode)(nil)
	_ fs.NodeCreater       = (*mountNode)(nil)
	_ fs.NodeMkdirer       = (*mountNode)(nil)
	_ fs.NodeSymlinker     = (*mountNode)(nil)
	_ fs.NodeMknoder       = (*mountNode)(nil)
	_ fs.NodeLinker        = (*mountNode)(nil)
	_ fs.NodeUnlinker      = (*mountNode)(nil)
	_ fs.NodeRmdirer       = (*mountNode)(nil)
	_ fs.NodeRenamer       = (*mountNode)(nil)
	_ fs.NodeOpener        = (*mountNode)(nil)
	_ fs.NodeFsyncer       = (*mountNode)(nil)
	_ fs.NodeGetxattrer    = (*mountNode)(nil)
	_ fs.NodeSetxattrer    = (*mountNode)(nil)
	_ fs.NodeRemovexattrer = (*mountNode)(nil)
	_ fs.NodeListxattrer   = (*mountNode)(nil)
	_ fs.NodeStatfser      = (*mountNode)(nil)
	_ fs.FileReader        = (*mountFileHandle)(nil)
	_ fs.FileWriter        = (*mountFileHandle)(nil)
	_ fs.FileFlusher       = (*mountFileHandle)(nil)
	_ fs.FileFsyncer       = (*mountFileHandle)(nil)
)

func runMount(ctx context.Context, c *client.Client, opts Options) error {
	sess, err := OpenSession(ctx, c, opts)
	if err != nil {
		return err
	}
	defer func() {
		_ = sess.Close()
	}()

	info := sess.Info()
	rootIno := sess.RootIno()
	mfs := &mountFS{
		client:   c,
		volID:    sess.VolumeID(),
		mountID:  sess.MountID(),
		rootIno:  rootIno,
		readOnly: sess.ReadOnly(),
	}
	rootNode := &mountNode{
		mfs: mfs,
		ino: rootIno,
	}

	zero := time.Duration(0)
	mountOpts := fuse.MountOptions{
		FsName:             fmt.Sprintf("bowl:%s:%s", mfs.volID, info.Branch),
		Name:               "bowl",
		DisableReadDirPlus: true,
		MaxWrite:           maxWriteBytes,
		AllowOther:         false,
	}
	if opts.ReadOnly {
		mountOpts.Options = []string{"ro"}
	}
	fsOpts := &fs.Options{
		MountOptions:    mountOpts,
		AttrTimeout:     &zero,
		EntryTimeout:    &zero,
		NegativeTimeout: &zero,
		NullPermissions: true,
		RootStableAttr: &fs.StableAttr{
			Ino:  rootIno,
			Mode: fuse.S_IFDIR,
		},
	}

	server, err := fs.Mount(opts.Mountpoint, rootNode, fsOpts)
	if err != nil {
		return fmt.Errorf("mount: fuse mount %s: %w", opts.Mountpoint, err)
	}
	if opts.OnMounted != nil {
		opts.OnMounted(info)
	}

	waitDone := make(chan struct{})
	go func() {
		server.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		return nil
	case <-ctx.Done():
		if err := server.Unmount(); err != nil {
			select {
			case <-waitDone:
				return nil
			default:
				return fmt.Errorf("mount: unmount %s: %w", opts.Mountpoint, err)
			}
		}
		<-waitDone
		return nil
	}
}

func (n *mountNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	attr, err := n.mfs.client.MountLookup(ctx, n.mfs.volID, n.mfs.mountID, n.ino, name)
	if err != nil {
		return nil, ToErrno(err)
	}
	fillAttr(&out.Attr, attr)
	child := n.NewInode(ctx, &mountNode{mfs: n.mfs, ino: attr.Ino}, stableAttrFromAPI(attr))
	return child, 0
}

func (n *mountNode) Getattr(ctx context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	attr, err := n.mfs.client.MountGetAttr(ctx, n.mfs.volID, n.mfs.mountID, n.ino)
	if err != nil {
		errno := ToErrno(err)
		if n.ino == n.mfs.rootIno && (errno == syscall.ENOENT || errno == syscall.ENOTDIR) {
			return syscall.ESTALE
		}
		return errno
	}
	fillAttr(&out.Attr, attr)
	return 0
}

func (n *mountNode) Setattr(ctx context.Context, _ fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if n.mfs.readOnly {
		return syscall.EROFS
	}
	req := api.MountSetAttrRequest{Ino: n.ino}
	if mode, ok := in.GetMode(); ok {
		m := mode & 0o7777
		req.Mode = &m
	}
	if uid, ok := in.GetUID(); ok {
		u := uid
		req.UID = &u
	}
	if gid, ok := in.GetGID(); ok {
		g := gid
		req.GID = &g
	}
	if size, ok := in.GetSize(); ok {
		sz := int64(size)
		req.Size = &sz
	}
	if in.Valid&fuse.FATTR_ATIME_NOW != 0 {
		now := time.Now().UTC()
		req.Atime = &now
	} else if t, ok := in.GetATime(); ok {
		tu := t.UTC()
		req.Atime = &tu
	}
	if in.Valid&fuse.FATTR_MTIME_NOW != 0 {
		now := time.Now().UTC()
		req.Mtime = &now
	} else if t, ok := in.GetMTime(); ok {
		tu := t.UTC()
		req.Mtime = &tu
	}
	if t, ok := in.GetCTime(); ok {
		tu := t.UTC()
		req.Ctime = &tu
	}

	attr, err := n.mfs.client.MountSetAttr(ctx, n.mfs.volID, n.mfs.mountID, req)
	if err != nil {
		return ToErrno(err)
	}
	fillAttr(&out.Attr, attr)
	return 0
}

func (n *mountNode) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	entries, err := n.mfs.client.MountReadDir(ctx, n.mfs.volID, n.mfs.mountID, n.ino)
	if err != nil {
		errno := ToErrno(err)
		if n.ino == n.mfs.rootIno && (errno == syscall.ENOENT || errno == syscall.ENOTDIR) {
			return nil, syscall.ESTALE
		}
		return nil, errno
	}
	list := make([]fuse.DirEntry, len(entries))
	for i, e := range entries {
		list[i] = fuse.DirEntry{
			Name: e.Name,
			Ino:  e.Ino,
			Mode: kindToMode(e.Kind),
		}
	}
	return fs.NewListDirStream(list), 0
}

func (n *mountNode) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	target, err := n.mfs.client.MountReadLink(ctx, n.mfs.volID, n.mfs.mountID, n.ino)
	if err != nil {
		return nil, ToErrno(err)
	}
	return []byte(target), 0
}

func (n *mountNode) Create(ctx context.Context, name string, _ uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	if n.mfs.readOnly {
		return nil, nil, 0, syscall.EROFS
	}
	uid, gid := callerIDs(ctx)
	attr, err := n.mfs.client.MountCreate(ctx, n.mfs.volID, n.mfs.mountID, api.MountCreateRequest{
		DirIno: n.ino,
		Name:   name,
		Mode:   mode & 0o7777,
		UID:    uid,
		GID:    gid,
	})
	if err != nil {
		return nil, nil, 0, ToErrno(err)
	}
	fillAttr(&out.Attr, attr)
	child := n.NewInode(ctx, &mountNode{mfs: n.mfs, ino: attr.Ino}, stableAttrFromAPI(attr))
	fh := &mountFileHandle{mfs: n.mfs, ino: attr.Ino}
	return child, fh, fuse.FOPEN_DIRECT_IO, 0
}

func (n *mountNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if n.mfs.readOnly {
		return nil, syscall.EROFS
	}
	uid, gid := callerIDs(ctx)
	attr, err := n.mfs.client.MountMkdir(ctx, n.mfs.volID, n.mfs.mountID, api.MountCreateRequest{
		DirIno: n.ino,
		Name:   name,
		Mode:   mode & 0o7777,
		UID:    uid,
		GID:    gid,
	})
	if err != nil {
		return nil, ToErrno(err)
	}
	fillAttr(&out.Attr, attr)
	child := n.NewInode(ctx, &mountNode{mfs: n.mfs, ino: attr.Ino}, stableAttrFromAPI(attr))
	return child, 0
}

func (n *mountNode) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if n.mfs.readOnly {
		return nil, syscall.EROFS
	}
	uid, gid := callerIDs(ctx)
	attr, err := n.mfs.client.MountSymlink(ctx, n.mfs.volID, n.mfs.mountID, api.MountCreateRequest{
		DirIno: n.ino,
		Name:   name,
		Target: target,
		Mode:   0o777,
		UID:    uid,
		GID:    gid,
	})
	if err != nil {
		return nil, ToErrno(err)
	}
	fillAttr(&out.Attr, attr)
	child := n.NewInode(ctx, &mountNode{mfs: n.mfs, ino: attr.Ino}, stableAttrFromAPI(attr))
	return child, 0
}

func (n *mountNode) Mknod(ctx context.Context, name string, mode uint32, dev uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if n.mfs.readOnly {
		return nil, syscall.EROFS
	}
	kind, ok := modeToKind(mode)
	if !ok {
		return nil, syscall.EINVAL
	}
	uid, gid := callerIDs(ctx)
	attr, err := n.mfs.client.MountMknod(ctx, n.mfs.volID, n.mfs.mountID, api.MountCreateRequest{
		DirIno: n.ino,
		Name:   name,
		Kind:   kind,
		Mode:   mode & 0o7777,
		UID:    uid,
		GID:    gid,
		Rdev:   uint64(dev),
	})
	if err != nil {
		return nil, ToErrno(err)
	}
	fillAttr(&out.Attr, attr)
	child := n.NewInode(ctx, &mountNode{mfs: n.mfs, ino: attr.Ino}, stableAttrFromAPI(attr))
	return child, 0
}

func (n *mountNode) Link(ctx context.Context, target fs.InodeEmbedder, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if n.mfs.readOnly {
		return nil, syscall.EROFS
	}
	targetNode, ok := target.(*mountNode)
	if !ok {
		return nil, syscall.EXDEV
	}
	attr, err := n.mfs.client.MountLink(ctx, n.mfs.volID, n.mfs.mountID, api.MountLinkRequest{
		DirIno:    n.ino,
		Name:      name,
		TargetIno: targetNode.ino,
	})
	if err != nil {
		return nil, ToErrno(err)
	}
	fillAttr(&out.Attr, attr)
	child := n.NewInode(ctx, &mountNode{mfs: n.mfs, ino: attr.Ino}, stableAttrFromAPI(attr))
	return child, 0
}

func (n *mountNode) Unlink(ctx context.Context, name string) syscall.Errno {
	if n.mfs.readOnly {
		return syscall.EROFS
	}
	err := n.mfs.client.MountUnlink(ctx, n.mfs.volID, n.mfs.mountID, api.MountEntryRequest{
		DirIno: n.ino,
		Name:   name,
	})
	return ToErrno(err)
}

func (n *mountNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	if n.mfs.readOnly {
		return syscall.EROFS
	}
	err := n.mfs.client.MountRmdir(ctx, n.mfs.volID, n.mfs.mountID, api.MountEntryRequest{
		DirIno: n.ino,
		Name:   name,
	})
	return ToErrno(err)
}

func (n *mountNode) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if n.mfs.readOnly {
		return syscall.EROFS
	}
	if flags != 0 {
		return syscall.EINVAL
	}
	np, ok := newParent.(*mountNode)
	if !ok {
		return syscall.EXDEV
	}
	err := n.mfs.client.MountRename(ctx, n.mfs.volID, n.mfs.mountID, api.MountRenameRequest{
		OldDirIno: n.ino,
		OldName:   name,
		NewDirIno: np.ino,
		NewName:   newName,
	})
	return ToErrno(err)
}

func (n *mountNode) Open(_ context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if n.mfs.readOnly && (flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC)) != 0 {
		return nil, 0, syscall.EROFS
	}
	return &mountFileHandle{mfs: n.mfs, ino: n.ino}, fuse.FOPEN_DIRECT_IO, 0
}

func (n *mountNode) Fsync(ctx context.Context, _ fs.FileHandle, _ uint32) syscall.Errno {
	if n.mfs.readOnly {
		return 0
	}
	return ToErrno(n.mfs.client.MountSync(ctx, n.mfs.volID, n.mfs.mountID))
}

func (n *mountNode) Getxattr(ctx context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	val, err := n.mfs.client.MountGetXattr(ctx, n.mfs.volID, n.mfs.mountID, n.ino, attr)
	if err != nil {
		return 0, ToErrno(err)
	}
	if len(dest) == 0 {
		return uint32(len(val)), 0
	}
	if len(dest) < len(val) {
		return uint32(len(val)), syscall.ERANGE
	}
	copy(dest, val)
	return uint32(len(val)), 0
}

func (n *mountNode) Setxattr(ctx context.Context, attr string, data []byte, flags uint32) syscall.Errno {
	if n.mfs.readOnly {
		return syscall.EROFS
	}
	return ToErrno(n.mfs.client.MountSetXattr(ctx, n.mfs.volID, n.mfs.mountID, n.ino, attr, data, int(flags)))
}

func (n *mountNode) Removexattr(ctx context.Context, attr string) syscall.Errno {
	if n.mfs.readOnly {
		return syscall.EROFS
	}
	return ToErrno(n.mfs.client.MountRemoveXattr(ctx, n.mfs.volID, n.mfs.mountID, n.ino, attr))
}

func (n *mountNode) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	names, err := n.mfs.client.MountListXattr(ctx, n.mfs.volID, n.mfs.mountID, n.ino)
	if err != nil {
		return 0, ToErrno(err)
	}
	total := 0
	for _, name := range names {
		total += len(name) + 1
	}
	if len(dest) == 0 {
		return uint32(total), 0
	}
	if len(dest) < total {
		return uint32(total), syscall.ERANGE
	}
	pos := 0
	for _, name := range names {
		pos += copy(dest[pos:], name)
		dest[pos] = 0
		pos++
	}
	return uint32(total), 0
}

func (n *mountNode) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	st, err := n.mfs.client.MountStatFS(ctx, n.mfs.volID, n.mfs.mountID)
	if err != nil {
		return ToErrno(err)
	}
	bsize := st.BlockSize
	if bsize == 0 {
		bsize = defaultBlockSize
	}
	nameLen := st.MaxNameLen
	if nameLen == 0 {
		nameLen = defaultMaxNameLen
	}
	out.Bsize = bsize
	out.Frsize = bsize
	out.NameLen = nameLen

	var usedBlocks uint64
	if st.Usage.Bytes > 0 {
		usedBlocks = uint64((st.Usage.Bytes + int64(bsize) - 1) / int64(bsize))
	}
	if st.Quota.MaxBytes > 0 {
		totalBlocks := uint64((st.Quota.MaxBytes + int64(bsize) - 1) / int64(bsize))
		var freeBlocks uint64
		if totalBlocks > usedBlocks {
			freeBlocks = totalBlocks - usedBlocks
		}
		out.Blocks = totalBlocks
		out.Bfree = freeBlocks
		out.Bavail = freeBlocks
	} else {
		out.Blocks = usedBlocks + defaultFreeBlocks
		out.Bfree = defaultFreeBlocks
		out.Bavail = defaultFreeBlocks
	}

	var usedFiles uint64
	if st.Usage.Files > 0 {
		usedFiles = uint64(st.Usage.Files)
	}
	if st.Quota.MaxFiles > 0 {
		totalFiles := uint64(st.Quota.MaxFiles)
		var freeFiles uint64
		if totalFiles > usedFiles {
			freeFiles = totalFiles - usedFiles
		}
		out.Files = totalFiles
		out.Ffree = freeFiles
	} else {
		out.Files = usedFiles + defaultFreeFiles
		out.Ffree = defaultFreeFiles
	}
	return 0
}

func (h *mountFileHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	nr, err := h.mfs.client.MountReadData(ctx, h.mfs.volID, h.mfs.mountID, h.ino, dest, off)
	if err != nil {
		return nil, ToErrno(err)
	}
	return fuse.ReadResultData(dest[:nr]), 0
}

func (h *mountFileHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if h.mfs.readOnly {
		return 0, syscall.EROFS
	}
	nw, err := h.mfs.client.MountWriteData(ctx, h.mfs.volID, h.mfs.mountID, h.ino, data, off)
	if err != nil {
		return 0, ToErrno(err)
	}
	return uint32(nw), 0
}

func (h *mountFileHandle) Flush(_ context.Context) syscall.Errno {
	return 0
}

func (h *mountFileHandle) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	if h.mfs.readOnly {
		return 0
	}
	return ToErrno(h.mfs.client.MountSync(ctx, h.mfs.volID, h.mfs.mountID))
}

func callerIDs(ctx context.Context) (uint32, uint32) {
	caller, ok := fuse.FromContext(ctx)
	if !ok || caller == nil {
		return 0, 0
	}
	return caller.Uid, caller.Gid
}

func stableAttrFromAPI(attr api.FileAttrInfo) fs.StableAttr {
	return fs.StableAttr{
		Mode: kindToMode(attr.Kind),
		Ino:  attr.Ino,
	}
}

func fillAttr(dst *fuse.Attr, src api.FileAttrInfo) {
	dst.Ino = src.Ino
	dst.Mode = kindToMode(src.Kind) | (src.Mode & 0o7777)
	dst.Nlink = src.Nlink
	if dst.Nlink == 0 {
		dst.Nlink = 1
	}
	dst.Uid = src.UID
	dst.Gid = src.GID
	if src.Size > 0 {
		dst.Size = uint64(src.Size)
		dst.Blocks = (uint64(src.Size) + 511) / 512
	} else {
		dst.Size = 0
		dst.Blocks = 0
	}
	dst.Blksize = defaultBlockSize
	dst.Rdev = uint32(src.Rdev)

	var atime, mtime, ctime *time.Time
	if !src.Atime.IsZero() {
		t := src.Atime
		atime = &t
	}
	if !src.Mtime.IsZero() {
		t := src.Mtime
		mtime = &t
	}
	if !src.Ctime.IsZero() {
		t := src.Ctime
		ctime = &t
	}
	dst.SetTimes(atime, mtime, ctime)
}

func kindToMode(kind string) uint32 {
	switch kind {
	case "dir":
		return syscall.S_IFDIR
	case "regular", "file":
		return syscall.S_IFREG
	case "symlink":
		return syscall.S_IFLNK
	case "fifo":
		return syscall.S_IFIFO
	case "char":
		return syscall.S_IFCHR
	case "block":
		return syscall.S_IFBLK
	case "socket":
		return syscall.S_IFSOCK
	default:
		return syscall.S_IFREG
	}
}

func modeToKind(mode uint32) (string, bool) {
	switch mode & syscall.S_IFMT {
	case 0, syscall.S_IFREG:
		return "regular", true
	case syscall.S_IFIFO:
		return "fifo", true
	case syscall.S_IFCHR:
		return "char", true
	case syscall.S_IFBLK:
		return "block", true
	case syscall.S_IFSOCK:
		return "socket", true
	default:
		return "", false
	}
}
