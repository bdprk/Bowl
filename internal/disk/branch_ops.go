package disk

import (
	"context"
	"errors"
	"math"
	"strings"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
)

func WithWriterEpoch(ctx context.Context, epoch uint64) context.Context {
	return fsmodel.WithWriterEpoch(ctx, epoch)
}

func WriterEpochFromContext(ctx context.Context) uint64 {
	return fsmodel.WriterEpochFromContext(ctx)
}

func writerEpochFromContext(ctx context.Context) uint64 {
	return fsmodel.WriterEpochFromContext(ctx)
}

type WriteOptions = fsmodel.WriteOptions

type SetAttrReq = fsmodel.SetAttrReq

type RenameReq = fsmodel.RenameReq

type opQuotaTracker struct {
	disk           *DiskStore
	reserved       uint64
	released       uint64
	reservedInodes uint64
	releasedInodes uint64
}

func (q *opQuotaTracker) reserve(delta uint64) error {
	if delta == 0 {
		return nil
	}
	if delta <= q.released {
		q.released -= delta
		return nil
	}
	extra := delta - q.released
	if err := q.disk.reserveQuota(extra); err != nil {
		return err
	}
	q.released = 0
	q.reserved += extra
	return nil
}

func (q *opQuotaTracker) release(delta uint64) {
	q.released += delta
}

func (q *opQuotaTracker) reserveInodes(delta uint64) error {
	if delta == 0 {
		return nil
	}
	if delta <= q.releasedInodes {
		q.releasedInodes -= delta
		return nil
	}
	extra := delta - q.releasedInodes
	if err := q.disk.reserveInodes(extra); err != nil {
		return err
	}
	q.releasedInodes = 0
	q.reservedInodes += extra
	return nil
}

func (q *opQuotaTracker) releaseInodes(delta uint64) {
	q.releasedInodes += delta
}

func (q *opQuotaTracker) onCommit() {
	if q.released > 0 {
		q.disk.releaseQuota(q.released)
		q.released = 0
	}
	if q.releasedInodes > 0 {
		q.disk.releaseInodes(q.releasedInodes)
		q.releasedInodes = 0
	}
}

func (q *opQuotaTracker) onRollback() {
	if q.reserved > 0 {
		q.disk.releaseQuota(q.reserved)
		q.reserved = 0
	}
	q.released = 0
	if q.reservedInodes > 0 {
		q.disk.releaseInodes(q.reservedInodes)
		q.reservedInodes = 0
	}
	q.releasedInodes = 0
}

func (d *DiskStore) execBranchOp(
	ctx context.Context,
	branch string,
	syncCommit bool,
	checkEpoch bool,
	fn func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	mu, err := d.acquireBranchLock(branch)
	if err != nil {
		return err
	}
	defer mu.Unlock()

	batchGen := d.commitCacheGen.Load()
	batch := d.db.NewIndexedBatch()
	defer func() { _ = batch.Close() }()

	bm, err := readBranchMeta(batch, d.keys, branch)
	if err != nil {
		return err
	}
	if checkEpoch {
		if epoch := writerEpochFromContext(ctx); epoch != 0 && epoch != bm.WriterEpoch {
			return ErrStaleEpoch
		}
	}

	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, batch, bm, batchGen)
	quota := opQuotaTracker{disk: d}

	if err = fn(batch, &quota, bm, &cursor); err != nil {
		quota.onRollback()
		return err
	}

	var commitErr error
	if batch.Count() > 0 {
		if syncCommit {
			commitErr = d.commitBatchSync(ctx, batch)
		} else {
			commitErr = d.commitBatchNoSync(batch)
		}
	}
	if commitErr != nil {
		quota.onRollback()
		return commitErr
	}
	quota.onCommit()
	return nil
}

func (d *DiskStore) execBranchWrite(
	ctx context.Context,
	branch string,
	fn func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if d.closing.Load() {
		return ErrClosed
	}
	d.branchRegMu.RLock()
	defer d.branchRegMu.RUnlock()
	return d.execBranchOp(ctx, branch, false, true, fn)
}

func validateName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') || strings.ContainsRune(name, '\x00') {
		return ErrInvalid
	}
	if len(name) > MaxFileNameBytes {
		return ErrNameTooLong
	}
	return nil
}

func validateXattrName(name string) error {
	if name == "" || strings.ContainsRune(name, '\x00') {
		return ErrInvalid
	}
	if len(name) > MaxXattrNameBytes {
		return ErrNameTooLong
	}
	return nil
}

type childInodeSpec struct {
	parentIno       uint64
	name            string
	mode            uint32
	uid             uint32
	gid             uint32
	nlink           uint32
	size            uint64
	rdev            uint32
	writeSeq        uint64
	symlinkTarget   []byte
	extraQuotaBytes uint64
}

func (d *DiskStore) createChildInode(ctx context.Context, branch string, spec childInodeSpec) (Inode, error) {
	isDir := spec.mode&ModeTypeMask == ModeDir

	var child Inode
	err := d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		parent, err := cursor.getInode(spec.parentIno)
		if err != nil {
			return err
		}
		if parent.Mode&ModeTypeMask != ModeDir {
			return ErrNotDir
		}
		if parent.Nlink == 0 {
			return ErrNotFound
		}
		if _, entryErr := cursor.getEntry(spec.parentIno, []byte(spec.name)); entryErr == nil {
			return ErrExist
		} else if !errors.Is(entryErr, ErrNotFound) {
			return entryErr
		}
		if isDir && parent.Nlink >= MaxNlink {
			return ErrTooManyLinks
		}

		charge := entryQuotaBytes(spec.name) + spec.extraQuotaBytes
		if resErr := quota.reserve(charge); resErr != nil {
			return resErr
		}
		if resErr := quota.reserveInodes(1); resErr != nil {
			return resErr
		}

		inoNum, err := d.allocIno()
		if err != nil {
			return err
		}
		childMode := spec.mode
		childGID := spec.gid
		if parent.Mode&ModeSetGID != 0 {
			childGID = parent.GID
			if isDir {
				childMode |= ModeSetGID
			}
		}
		nowNano := d.now().UnixNano()
		child = Inode{
			Ino:           inoNum,
			ParentIno:     spec.parentIno,
			Mode:          childMode,
			Nlink:         spec.nlink,
			UID:           spec.uid,
			GID:           childGID,
			Rdev:          spec.rdev,
			Size:          spec.size,
			Atime:         nowNano,
			Mtime:         nowNano,
			Ctime:         nowNano,
			Generation:    1,
			WriteSeq:      spec.writeSeq,
			SymlinkTarget: spec.symlinkTarget,
		}
		if isDir {
			parent.Nlink++
		}
		parent.Mtime = nowNano
		parent.Ctime = nowNano

		childRaw, err := EncodeInode(child)
		if err != nil {
			return err
		}
		parentRaw, err := EncodeInode(parent)
		if err != nil {
			return err
		}

		work := bm.WorkDeltaID
		if setErr := batch.Set(dk.LayerInodeKey(work, child.Ino), EncodeLiveEnvelope(childRaw), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, parent.Ino), EncodeLiveEnvelope(parentRaw), nil); setErr != nil {
			return setErr
		}
		ent := Entry{Ino: child.Ino, Mode: child.Mode}
		if setErr := batch.Set(dk.LayerEntryKey(work, spec.parentIno, []byte(spec.name)), EncodeLiveEnvelope(EncodeEntry(ent)), nil); setErr != nil {
			return setErr
		}
		bm.WorkOwnedBytes += charge
		return batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil)
	})
	if err != nil {
		return Inode{}, err
	}
	return child, nil
}

func (d *DiskStore) Mkdir(ctx context.Context, branch string, parentIno uint64, name string, mode, uid, gid uint32) (Inode, error) {
	if err := d.requireWorkspace("Mkdir"); err != nil {
		return Inode{}, err
	}
	if parentIno == 0 || parentIno > math.MaxInt64 {
		return Inode{}, ErrInvalid
	}
	if err := validateName(name); err != nil {
		return Inode{}, err
	}
	if mode > 0o177777 || uid > math.MaxInt32 || gid > math.MaxInt32 {
		return Inode{}, ErrInvalid
	}
	modeType := mode & ModeTypeMask
	if modeType != 0 && modeType != ModeDir {
		return Inode{}, ErrInvalid
	}
	normMode := ModeDir | (mode & ModePermMask)

	return d.createChildInode(ctx, branch, childInodeSpec{
		parentIno: parentIno,
		name:      name,
		mode:      normMode,
		uid:       uid,
		gid:       gid,
		nlink:     2,
		size:      DefaultDirSize,
	})
}

func (d *DiskStore) Create(ctx context.Context, branch string, parentIno uint64, name string, mode, uid, gid uint32) (Inode, error) {
	if err := d.requireWorkspace("Create"); err != nil {
		return Inode{}, err
	}
	if parentIno == 0 || parentIno > math.MaxInt64 {
		return Inode{}, ErrInvalid
	}
	if err := validateName(name); err != nil {
		return Inode{}, err
	}
	if mode > 0o177777 || uid > math.MaxInt32 || gid > math.MaxInt32 {
		return Inode{}, ErrInvalid
	}
	modeType := mode & ModeTypeMask
	if modeType != 0 && modeType != ModeRegular {
		return Inode{}, ErrInvalid
	}
	normMode := ModeRegular | (mode & ModePermMask)

	return d.createChildInode(ctx, branch, childInodeSpec{
		parentIno: parentIno,
		name:      name,
		mode:      normMode,
		uid:       uid,
		gid:       gid,
		nlink:     1,
	})
}

func (d *DiskStore) Symlink(ctx context.Context, branch string, parentIno uint64, name, target string, uid, gid uint32) (Inode, error) {
	if err := d.requireWorkspace("Symlink"); err != nil {
		return Inode{}, err
	}
	if err := validateName(name); err != nil {
		return Inode{}, err
	}
	if target == "" || len(target) > MaxSymlinkTargetBytes || strings.ContainsRune(target, '\x00') {
		return Inode{}, ErrInvalid
	}

	return d.createChildInode(ctx, branch, childInodeSpec{
		parentIno:       parentIno,
		name:            name,
		mode:            ModeSymlink | 0o777,
		uid:             uid,
		gid:             gid,
		nlink:           1,
		size:            uint64(len(target)),
		symlinkTarget:   []byte(target),
		extraQuotaBytes: uint64(len(target)),
	})
}

func (d *DiskStore) Link(ctx context.Context, branch string, ino, newParentIno uint64, newName string) (Inode, error) {
	if err := d.requireWorkspace("Link"); err != nil {
		return Inode{}, err
	}
	if err := validateName(newName); err != nil {
		return Inode{}, err
	}

	var out Inode
	err := d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		parent, err := cursor.getInode(newParentIno)
		if err != nil {
			return err
		}
		if parent.Mode&ModeTypeMask != ModeDir {
			return ErrNotDir
		}
		if parent.Nlink == 0 {
			return ErrNotFound
		}
		target, err := cursor.getInode(ino)
		if err != nil {
			return err
		}
		if target.Mode&ModeTypeMask == ModeDir {
			return ErrPerm
		}
		if target.Nlink >= MaxNlink {
			return ErrTooManyLinks
		}

		work := bm.WorkDeltaID
		promoteOrphan := false
		if target.Nlink == 0 {
			if target.Mode&ModeTypeMask != ModeRegular {
				return ErrNotFound
			}
			kind, hasOrphan, orphanErr := readLayerOrphanKind(batch, dk, work, target.Ino)
			if orphanErr != nil {
				return orphanErr
			}
			if !hasOrphan || kind != OrphanTmpfileLinkable {
				return ErrNotFound
			}
			promoteOrphan = true
		}

		if _, entryErr := cursor.getEntry(newParentIno, []byte(newName)); entryErr == nil {
			return ErrExist
		} else if !errors.Is(entryErr, ErrNotFound) {
			return entryErr
		}

		charge := entryQuotaBytes(newName)
		if promoteOrphan {
			charge = uint64(len(newName))
		}
		if resErr := quota.reserve(charge); resErr != nil {
			return resErr
		}

		wasEverLinked := target.Flags&InodeFlagEverLinked != 0
		nowNano := d.now().UnixNano()
		if promoteOrphan {
			target.Nlink = 1
			target.ParentIno = newParentIno
		} else {
			target.Nlink++
			target.Flags |= InodeFlagEverLinked
		}
		target.Ctime = nowNano
		target.WriteSeq++
		parent.Mtime = nowNano
		parent.Ctime = nowNano

		targetRaw, err := EncodeInode(target)
		if err != nil {
			return err
		}
		parentRaw, err := EncodeInode(parent)
		if err != nil {
			return err
		}

		if setErr := batch.Set(dk.LayerInodeKey(work, target.Ino), EncodeLiveEnvelope(targetRaw), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, parent.Ino), EncodeLiveEnvelope(parentRaw), nil); setErr != nil {
			return setErr
		}
		ent := Entry{Ino: target.Ino, Mode: target.Mode}
		if setErr := batch.Set(dk.LayerEntryKey(work, newParentIno, []byte(newName)), EncodeLiveEnvelope(EncodeEntry(ent)), nil); setErr != nil {
			return setErr
		}
		out = target
		if promoteOrphan {
			if delErr := batch.Delete(dk.LayerOrphanKey(work, target.Ino), nil); delErr != nil {
				return delErr
			}
		} else {
			if !wasEverLinked && target.ParentIno != 0 {
				if setErr := batch.Set(dk.LayerParentKey(work, target.Ino, target.ParentIno), EncodeLiveEnvelope(nil), nil); setErr != nil {
					return setErr
				}
			}
			if setErr := batch.Set(dk.LayerParentKey(work, target.Ino, newParentIno), EncodeLiveEnvelope(nil), nil); setErr != nil {
				return setErr
			}
		}
		bm.WorkOwnedBytes += charge
		return batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil)
	})
	if err != nil {
		return Inode{}, err
	}
	return out, nil
}

func (d *DiskStore) Unlink(ctx context.Context, branch string, parentIno uint64, name string, openInClient bool) error {
	if err := d.requireWorkspace("Unlink"); err != nil {
		return err
	}
	if err := validateName(name); err != nil {
		return err
	}
	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		parent, err := cursor.getInode(parentIno)
		if err != nil {
			return err
		}
		if parent.Mode&ModeTypeMask != ModeDir {
			return ErrNotDir
		}
		if parent.Nlink == 0 {
			return ErrNotFound
		}
		ent, err := cursor.getEntry(parentIno, []byte(name))
		if err != nil {
			return err
		}
		target, err := cursor.getInode(ent.Ino)
		if err != nil {
			return err
		}
		if target.Nlink == 0 {
			return ErrNotFound
		}
		if target.Ino == RootIno {
			return ErrInvalid
		}
		if target.Flags&FlagImmutable != 0 {
			return ErrPerm
		}
		if target.Mode&ModeTypeMask == ModeDir {
			return ErrIsDir
		}

		work := bm.WorkDeltaID
		nowNano := d.now().UnixNano()
		parent.Mtime = nowNano
		parent.Ctime = nowNano
		parentRaw, err := EncodeInode(parent)
		if err != nil {
			return err
		}

		preserveOrphan := openInClient
		if target.Nlink <= 1 && !preserveOrphan {
			hasActiveRO, roErr := hasActiveMountOnReader(batch, dk, bm.Name, nowNano, activeMountROOnly)
			if roErr != nil {
				return roErr
			}
			preserveOrphan = hasActiveRO
		}

		freedMeta, freedInodes, metaErr := computeUnlinkWorkRelease(batch, dk, work, cursor, parentIno, name, target, preserveOrphan)
		if metaErr != nil {
			return metaErr
		}

		if setErr := batch.Set(dk.LayerEntryKey(work, parentIno, []byte(name)), EncodeTombstone(), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, parent.Ino), EncodeLiveEnvelope(parentRaw), nil); setErr != nil {
			return setErr
		}

		var freedWork uint64
		if target.Nlink <= 1 && preserveOrphan {
			target.Nlink = 0
			target.Ctime = nowNano
			target.WriteSeq++
			rawTarget, encErr := EncodeInode(target)
			if encErr != nil {
				return encErr
			}
			if setErr := batch.Set(dk.LayerInodeKey(work, target.Ino), EncodeLiveEnvelope(rawTarget), nil); setErr != nil {
				return setErr
			}
			if setErr := batch.Set(dk.LayerOrphanKey(work, target.Ino), []byte{OrphanUnlinked}, nil); setErr != nil {
				return setErr
			}
			freedWork = freedMeta
		} else {
			freedExtents, tbErr := tombstoneOrDecInode(batch, dk, work, target, nowNano)
			if tbErr != nil {
				return tbErr
			}
			freedWork = freedMeta + freedExtents
		}
		if freedWork > 0 {
			bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, freedWork)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
			quota.release(freedWork)
		}
		if freedInodes > 0 {
			quota.releaseInodes(freedInodes)
		}
		return nil
	})
}

func tombstoneOrDecInode(batch *pebble.Batch, dk diskKeys, work uuid.UUID, target Inode, nowNano int64) (freedWork uint64, err error) {
	if target.Nlink > 1 {
		target.Nlink--
		target.Ctime = nowNano
		raw, encErr := EncodeInode(target)
		if encErr != nil {
			return 0, encErr
		}
		return 0, batch.Set(dk.LayerInodeKey(work, target.Ino), EncodeLiveEnvelope(raw), nil)
	}

	if setErr := batch.Set(dk.LayerInodeKey(work, target.Ino), EncodeTombstone(), nil); setErr != nil {
		return 0, setErr
	}
	if delErr := deletePrefixRange(batch, dk.LayerXattrPrefix(work, target.Ino)); delErr != nil {
		return 0, delErr
	}
	return deleteAllWorkExtents(batch, dk, work, target.Ino)
}

func (d *DiskStore) Rmdir(ctx context.Context, branch string, parentIno uint64, name string) error {
	if err := d.requireWorkspace("Rmdir"); err != nil {
		return err
	}
	if name == ".." {
		return ErrNotEmpty
	}
	if err := validateName(name); err != nil {
		return err
	}
	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		parent, err := cursor.getInode(parentIno)
		if err != nil {
			return err
		}
		if parent.Mode&ModeTypeMask != ModeDir {
			return ErrNotDir
		}
		if parent.Nlink == 0 {
			return ErrNotFound
		}
		ent, err := cursor.getEntry(parentIno, []byte(name))
		if err != nil {
			return err
		}
		target, err := cursor.getInode(ent.Ino)
		if err != nil {
			return err
		}
		if target.Ino == RootIno {
			return ErrInvalid
		}
		if target.Flags&FlagImmutable != 0 {
			return ErrPerm
		}
		if target.Mode&ModeTypeMask != ModeDir {
			return ErrNotDir
		}
		layers, err := cursor.allLayers()
		if err != nil {
			return err
		}
		children, err := overlayReadDir(batch, dk, layers, target.Ino)
		if err != nil {
			return err
		}
		if len(children) > 0 {
			return ErrNotEmpty
		}

		work := bm.WorkDeltaID
		freedWork, freedInodes, metaErr := computeDirDestroyWorkRelease(batch, dk, work, cursor, parentIno, name, target.Ino)
		if metaErr != nil {
			return metaErr
		}

		nowNano := d.now().UnixNano()
		if parent.Nlink > 2 {
			parent.Nlink--
		}
		parent.Mtime = nowNano
		parent.Ctime = nowNano
		parentRaw, err := EncodeInode(parent)
		if err != nil {
			return err
		}
		if setErr := batch.Set(dk.LayerEntryKey(work, parentIno, []byte(name)), EncodeTombstone(), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, parent.Ino), EncodeLiveEnvelope(parentRaw), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, target.Ino), EncodeTombstone(), nil); setErr != nil {
			return setErr
		}
		xnames, err := overlayListXattr(batch, dk, layers, target.Ino)
		if err != nil {
			return err
		}
		for _, xname := range xnames {
			if setErr := batch.Set(dk.LayerXattrKey(work, target.Ino, []byte(xname)), EncodeTombstone(), nil); setErr != nil {
				return setErr
			}
		}
		if freedWork > 0 {
			bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, freedWork)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
			quota.release(freedWork)
		}
		if freedInodes > 0 {
			quota.releaseInodes(freedInodes)
		}
		return nil
	})
}

func isOverlaySubdirectory(cursor *branchLayerCursor, childIno, ancestorIno uint64) (bool, error) {
	seen := make(map[uint64]struct{})
	for cur := childIno; ; {
		if cur == ancestorIno {
			return true, nil
		}
		if cur == RootIno || cur == 0 {
			return false, nil
		}
		if _, ok := seen[cur]; ok {
			return false, ErrInvalid
		}
		seen[cur] = struct{}{}
		anc, err := cursor.getInode(cur)
		if err != nil {
			return false, err
		}
		if anc.ParentIno == cur {
			return false, nil
		}
		cur = anc.ParentIno
	}
}

func recordEverLinkedParent(batch *pebble.Batch, dk diskKeys, work uuid.UUID, ino *Inode, newParentIno uint64) error {
	if ino.Mode&ModeTypeMask == ModeDir {
		return nil
	}
	if ino.Flags&InodeFlagEverLinked == 0 && ino.Nlink <= 1 {
		return nil
	}
	if ino.Flags&InodeFlagEverLinked == 0 {
		ino.Flags |= InodeFlagEverLinked
		if ino.ParentIno != 0 && ino.ParentIno != newParentIno {
			if setErr := batch.Set(dk.LayerParentKey(work, ino.Ino, ino.ParentIno), EncodeLiveEnvelope(nil), nil); setErr != nil {
				return setErr
			}
		}
	}
	return batch.Set(dk.LayerParentKey(work, ino.Ino, newParentIno), EncodeLiveEnvelope(nil), nil)
}

func (d *DiskStore) Rename(ctx context.Context, branch string, req RenameReq) error {
	if err := d.requireWorkspace("Rename"); err != nil {
		return err
	}
	if req.OldParentIno == 0 || req.OldParentIno > math.MaxInt64 || req.NewParentIno == 0 || req.NewParentIno > math.MaxInt64 {
		return ErrInvalid
	}
	if req.Flags&^(RenameNoReplace|RenameExchange) != 0 || req.Flags == (RenameNoReplace|RenameExchange) {
		return ErrInvalid
	}
	if err := validateName(req.OldName); err != nil {
		return err
	}
	if err := validateName(req.NewName); err != nil {
		return err
	}
	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		oldParent, err := cursor.getInode(req.OldParentIno)
		if err != nil {
			return err
		}
		if oldParent.Mode&ModeTypeMask != ModeDir {
			return ErrNotDir
		}
		if oldParent.Nlink == 0 {
			return ErrNotFound
		}
		crossParent := req.OldParentIno != req.NewParentIno
		newParent := oldParent
		if crossParent {
			newParent, err = cursor.getInode(req.NewParentIno)
			if err != nil {
				return err
			}
			if newParent.Mode&ModeTypeMask != ModeDir {
				return ErrNotDir
			}
			if newParent.Nlink == 0 {
				return ErrNotFound
			}
		}

		srcEnt, err := cursor.getEntry(req.OldParentIno, []byte(req.OldName))
		if err != nil {
			return err
		}
		srcIno, err := cursor.getInode(srcEnt.Ino)
		if err != nil {
			return err
		}
		if srcIno.Nlink == 0 {
			return ErrNotFound
		}
		if srcIno.Ino == RootIno {
			return ErrInvalid
		}
		if !crossParent && req.OldName == req.NewName {
			if req.Flags == RenameNoReplace {
				return ErrExist
			}
			return nil
		}
		if srcIno.Flags&FlagImmutable != 0 {
			return ErrPerm
		}

		var dstEnt Entry
		var dstIno Inode
		hasDst := false
		dstEnt, dstErr := cursor.getEntry(req.NewParentIno, []byte(req.NewName))
		if dstErr == nil {
			dstIno, err = cursor.getInode(dstEnt.Ino)
			if err != nil {
				return err
			}
			if dstIno.Nlink == 0 {
				return ErrNotFound
			}
			if dstIno.Ino == RootIno {
				return ErrInvalid
			}
			if dstIno.Flags&FlagImmutable != 0 {
				return ErrPerm
			}
			if req.Flags == RenameNoReplace {
				return ErrExist
			}
			if dstIno.Ino == srcIno.Ino {
				return nil
			}
			hasDst = true
		} else if !errors.Is(dstErr, ErrNotFound) {
			return dstErr
		}

		if !hasDst && req.Flags == RenameExchange {
			return ErrNotFound
		}

		srcIsDir := srcIno.Mode&ModeTypeMask == ModeDir
		dstIsDir := hasDst && dstIno.Mode&ModeTypeMask == ModeDir

		if srcIsDir && crossParent {
			isSub, subErr := isOverlaySubdirectory(cursor, req.NewParentIno, srcIno.Ino)
			if subErr != nil {
				return subErr
			}
			if isSub {
				return ErrInvalid
			}
		}

		work := bm.WorkDeltaID
		nowNano := d.now().UnixNano()

		if req.Flags == RenameExchange {
			if dstIsDir && crossParent {
				isSub, subErr := isOverlaySubdirectory(cursor, req.OldParentIno, dstIno.Ino)
				if subErr != nil {
					return subErr
				}
				if isSub {
					return ErrInvalid
				}
			}
			if crossParent && srcIsDir && !dstIsDir && newParent.Nlink >= MaxNlink {
				return ErrTooManyLinks
			}
			if crossParent && !srcIsDir && dstIsDir && oldParent.Nlink >= MaxNlink {
				return ErrTooManyLinks
			}

			oldLiveInWork, liveErr := isEntryLiveInWork(batch, dk, work, req.OldParentIno, []byte(req.OldName))
			if liveErr != nil {
				return liveErr
			}
			newLiveInWork, liveErr := isEntryLiveInWork(batch, dk, work, req.NewParentIno, []byte(req.NewName))
			if liveErr != nil {
				return liveErr
			}
			var exchangeCharge uint64
			if !oldLiveInWork {
				exchangeCharge += entryQuotaBytes(req.OldName)
			}
			if !newLiveInWork {
				exchangeCharge += entryQuotaBytes(req.NewName)
			}
			if exchangeCharge > 0 {
				if resErr := quota.reserve(exchangeCharge); resErr != nil {
					return resErr
				}
			}

			if setErr := batch.Set(dk.LayerEntryKey(work, req.OldParentIno, []byte(req.OldName)), EncodeLiveEnvelope(EncodeEntry(Entry{Ino: dstIno.Ino, Mode: dstIno.Mode})), nil); setErr != nil {
				return setErr
			}
			if setErr := batch.Set(dk.LayerEntryKey(work, req.NewParentIno, []byte(req.NewName)), EncodeLiveEnvelope(EncodeEntry(Entry{Ino: srcIno.Ino, Mode: srcIno.Mode})), nil); setErr != nil {
				return setErr
			}
			if recErr := recordEverLinkedParent(batch, dk, work, &srcIno, req.NewParentIno); recErr != nil {
				return recErr
			}
			if recErr := recordEverLinkedParent(batch, dk, work, &dstIno, req.OldParentIno); recErr != nil {
				return recErr
			}
			if crossParent {
				if srcIsDir || srcIno.Nlink == 1 {
					srcIno.ParentIno = req.NewParentIno
				}
				if dstIsDir || dstIno.Nlink == 1 {
					dstIno.ParentIno = req.OldParentIno
				}
				if srcIsDir != dstIsDir {
					if srcIsDir {
						if oldParent.Nlink > 2 {
							oldParent.Nlink--
						}
						newParent.Nlink++
					} else {
						oldParent.Nlink++
						if newParent.Nlink > 2 {
							newParent.Nlink--
						}
					}
				}
			}
			srcIno.Ctime = nowNano
			srcIno.WriteSeq++
			dstIno.Ctime = nowNano
			dstIno.WriteSeq++
			srcRaw, encErr := EncodeInode(srcIno)
			if encErr != nil {
				return encErr
			}
			dstRaw, encErr := EncodeInode(dstIno)
			if encErr != nil {
				return encErr
			}
			if setErr := batch.Set(dk.LayerInodeKey(work, srcIno.Ino), EncodeLiveEnvelope(srcRaw), nil); setErr != nil {
				return setErr
			}
			if setErr := batch.Set(dk.LayerInodeKey(work, dstIno.Ino), EncodeLiveEnvelope(dstRaw), nil); setErr != nil {
				return setErr
			}
			oldParent.Mtime = nowNano
			oldParent.Ctime = nowNano
			oldParentRaw, encErr := EncodeInode(oldParent)
			if encErr != nil {
				return encErr
			}
			if setErr := batch.Set(dk.LayerInodeKey(work, oldParent.Ino), EncodeLiveEnvelope(oldParentRaw), nil); setErr != nil {
				return setErr
			}
			if crossParent {
				newParent.Mtime = nowNano
				newParent.Ctime = nowNano
				newParentRaw, newEncErr := EncodeInode(newParent)
				if newEncErr != nil {
					return newEncErr
				}
				if setErr := batch.Set(dk.LayerInodeKey(work, newParent.Ino), EncodeLiveEnvelope(newParentRaw), nil); setErr != nil {
					return setErr
				}
			}
			if exchangeCharge > 0 {
				bm.WorkOwnedBytes += exchangeCharge
				return batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil)
			}
			return nil
		}

		var dstLayers []uuid.UUID
		if hasDst {
			if srcIsDir && !dstIsDir {
				return ErrNotDir
			}
			if !srcIsDir && dstIsDir {
				return ErrIsDir
			}
			if dstIsDir {
				var lErr error
				dstLayers, lErr = cursor.allLayers()
				if lErr != nil {
					return lErr
				}
				children, dirErr := overlayReadDir(batch, dk, dstLayers, dstIno.Ino)
				if dirErr != nil {
					return dirErr
				}
				if len(children) > 0 {
					return ErrNotEmpty
				}
			}
		}
		if srcIsDir && crossParent && !hasDst && newParent.Nlink >= MaxNlink {
			return ErrTooManyLinks
		}

		oldLiveInWork, liveErr := isEntryLiveInWork(batch, dk, work, req.OldParentIno, []byte(req.OldName))
		if liveErr != nil {
			return liveErr
		}
		var moveDelta int64
		if oldLiveInWork {
			moveDelta = int64(len(req.NewName)) - int64(len(req.OldName))
		} else {
			moveDelta = int64(entryQuotaBytes(req.NewName))
		}

		var (
			preserveDstOrphan bool
			dstFreedWork      uint64
			dstFreedInodes    uint64
		)
		if hasDst {
			preserveDstOrphan = req.TargetOpenInClient
			if !dstIsDir && dstIno.Nlink <= 1 && !preserveDstOrphan {
				hasActiveRO, roErr := hasActiveMountOnReader(batch, dk, bm.Name, nowNano, activeMountROOnly)
				if roErr != nil {
					return roErr
				}
				preserveDstOrphan = hasActiveRO
			}
			if dstIsDir {
				var dirRelErr error
				dstFreedWork, dstFreedInodes, dirRelErr = computeDirDestroyWorkRelease(batch, dk, work, cursor, req.NewParentIno, req.NewName, dstIno.Ino)
				if dirRelErr != nil {
					return dirRelErr
				}
			} else {
				var unlRelErr error
				dstFreedWork, dstFreedInodes, unlRelErr = computeUnlinkWorkRelease(batch, dk, work, cursor, req.NewParentIno, req.NewName, dstIno, preserveDstOrphan)
				if unlRelErr != nil {
					return unlRelErr
				}
				if dstIno.Nlink <= 1 && !preserveDstOrphan {
					extBytes, extErr := sumLayerDataExtentBytes(batch, dk, work, dstIno.Ino)
					if extErr != nil {
						return extErr
					}
					dstFreedWork += extBytes
				}
			}
		}

		netDelta := moveDelta - int64(dstFreedWork)
		if netDelta > 0 {
			if resErr := quota.reserve(uint64(netDelta)); resErr != nil {
				return resErr
			}
		}

		if setErr := batch.Set(dk.LayerEntryKey(work, req.OldParentIno, []byte(req.OldName)), EncodeTombstone(), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerEntryKey(work, req.NewParentIno, []byte(req.NewName)), EncodeLiveEnvelope(EncodeEntry(srcEnt)), nil); setErr != nil {
			return setErr
		}

		if hasDst {
			switch {
			case dstIsDir:
				if setErr := batch.Set(dk.LayerInodeKey(work, dstIno.Ino), EncodeTombstone(), nil); setErr != nil {
					return setErr
				}
				xnames, xErr := overlayListXattr(batch, dk, dstLayers, dstIno.Ino)
				if xErr != nil {
					return xErr
				}
				for _, xname := range xnames {
					if setErr := batch.Set(dk.LayerXattrKey(work, dstIno.Ino, []byte(xname)), EncodeTombstone(), nil); setErr != nil {
						return setErr
					}
				}
			case dstIno.Nlink <= 1 && preserveDstOrphan:
				dstIno.Nlink = 0
				dstIno.Ctime = nowNano
				dstIno.WriteSeq++
				dstRaw, encErr := EncodeInode(dstIno)
				if encErr != nil {
					return encErr
				}
				if setErr := batch.Set(dk.LayerInodeKey(work, dstIno.Ino), EncodeLiveEnvelope(dstRaw), nil); setErr != nil {
					return setErr
				}
				if setErr := batch.Set(dk.LayerOrphanKey(work, dstIno.Ino), []byte{OrphanUnlinked}, nil); setErr != nil {
					return setErr
				}
			default:
				if _, tbErr := tombstoneOrDecInode(batch, dk, work, dstIno, nowNano); tbErr != nil {
					return tbErr
				}
			}
		}

		if netDelta != 0 {
			bm.WorkOwnedBytes = applySignedDelta(bm.WorkOwnedBytes, netDelta)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
		}
		if netDelta < 0 {
			quota.release(uint64(-netDelta))
		}
		if dstFreedInodes > 0 {
			quota.releaseInodes(dstFreedInodes)
		}

		if recErr := recordEverLinkedParent(batch, dk, work, &srcIno, req.NewParentIno); recErr != nil {
			return recErr
		}

		srcIno.ParentIno = req.NewParentIno
		srcIno.Ctime = nowNano
		srcIno.WriteSeq++
		srcRaw, err := EncodeInode(srcIno)
		if err != nil {
			return err
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, srcIno.Ino), EncodeLiveEnvelope(srcRaw), nil); setErr != nil {
			return setErr
		}

		if !crossParent {
			if hasDst && srcIsDir && oldParent.Nlink > 2 {
				oldParent.Nlink--
			}
			oldParent.Mtime = nowNano
			oldParent.Ctime = nowNano
			pRaw, encErr := EncodeInode(oldParent)
			if encErr != nil {
				return encErr
			}
			return batch.Set(dk.LayerInodeKey(work, oldParent.Ino), EncodeLiveEnvelope(pRaw), nil)
		}

		if srcIsDir {
			if oldParent.Nlink > 2 {
				oldParent.Nlink--
			}
			if !hasDst {
				newParent.Nlink++
			}
		}
		oldParent.Mtime = nowNano
		oldParent.Ctime = nowNano
		newParent.Mtime = nowNano
		newParent.Ctime = nowNano

		oldParentRaw, err := EncodeInode(oldParent)
		if err != nil {
			return err
		}
		newParentRaw, err := EncodeInode(newParent)
		if err != nil {
			return err
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, oldParent.Ino), EncodeLiveEnvelope(oldParentRaw), nil); setErr != nil {
			return setErr
		}
		return batch.Set(dk.LayerInodeKey(work, newParent.Ino), EncodeLiveEnvelope(newParentRaw), nil)
	})
}

func validateSetAttrReq(req SetAttrReq) error {
	if req.Mode == nil && req.UID == nil && req.GID == nil && req.Size == nil &&
		req.Atime == nil && req.Mtime == nil && req.Ctime == nil && !req.AtimeNow && !req.MtimeNow &&
		!req.CtimeNow && req.Flags == nil && (!req.ExplicitKillPriv || !req.KillSUIDGID) {
		return ErrInvalid
	}
	if (req.Atime != nil && req.AtimeNow) || (req.Mtime != nil && req.MtimeNow) || (req.Ctime != nil && req.CtimeNow) {
		return ErrInvalid
	}
	if req.Mode != nil && *req.Mode > 0o177777 {
		return ErrInvalid
	}
	if req.UID != nil && *req.UID > math.MaxInt32 {
		return ErrInvalid
	}
	if req.GID != nil && *req.GID > math.MaxInt32 {
		return ErrInvalid
	}
	if req.Size != nil && *req.Size > MaxFileSize {
		return ErrFileTooLarge
	}
	if req.Flags != nil && *req.Flags > math.MaxInt32 {
		return ErrInvalid
	}
	return nil
}

func validateSetAttrInode(inode Inode, req SetAttrReq) error {
	fileType := inode.Mode & ModeTypeMask
	if req.Size != nil {
		if fileType == ModeDir {
			return ErrIsDir
		}
		if fileType != ModeRegular {
			return ErrInvalid
		}
	}
	if inode.Flags&FlagImmutable != 0 && (req.Flags == nil || *req.Flags&FlagImmutable != 0) {
		return ErrPerm
	}
	if inode.Flags&FlagAppend != 0 && req.Size != nil {
		return ErrPerm
	}
	if req.Mode != nil {
		inputType := *req.Mode & ModeTypeMask
		if fileType == ModeSymlink || (inputType != 0 && inputType != fileType) {
			return ErrInvalid
		}
	}
	return nil
}

func (d *DiskStore) SetAttr(ctx context.Context, branch string, ino uint64, req SetAttrReq) (Inode, error) {
	if d.closing.Load() {
		return Inode{}, ErrClosed
	}
	if err := d.requireWorkspace("SetAttr"); err != nil {
		return Inode{}, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Inode{}, err
		}
	}
	if ino == 0 || ino > math.MaxInt64 {
		return Inode{}, ErrInvalid
	}
	if err := validateSetAttrReq(req); err != nil {
		return Inode{}, err
	}

	var out Inode
	err := d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		inode, err := cursor.getInode(ino)
		if err != nil {
			return err
		}
		if valErr := validateSetAttrInode(inode, req); valErr != nil {
			return valErr
		}
		nowNano := d.now().UnixNano()
		work := bm.WorkDeltaID
		fileType := inode.Mode & ModeTypeMask

		if req.Mode != nil {
			inode.Mode = fileType | (*req.Mode & ModePermMask)
		}
		shouldKillPriv := false
		if req.ExplicitKillPriv {
			shouldKillPriv = req.KillSUIDGID
		} else if req.Mode == nil && fileType != ModeDir && (req.UID != nil || req.GID != nil || req.Size != nil) {
			inode.Mode &^= ModeSetUID | ModeSetGID
		}
		if req.ExplicitKillPriv && shouldKillPriv && fileType != ModeDir {
			inode.Mode &^= ModeSetUID | ModeSetGID
		}
		if req.UID != nil {
			inode.UID = *req.UID
		}
		if req.GID != nil {
			inode.GID = *req.GID
		}
		if req.Flags != nil {
			inode.Flags = (*req.Flags) | (inode.Flags & InodeFlagEverLinked)
		}
		if req.AtimeNow {
			inode.Atime = nowNano
		} else if req.Atime != nil {
			inode.Atime = *req.Atime
		}
		if req.MtimeNow || (req.Size != nil && req.Mtime == nil) {
			inode.Mtime = nowNano
		} else if req.Mtime != nil {
			inode.Mtime = *req.Mtime
		}

		var freedWork uint64
		if req.Size != nil {
			newSize := *req.Size
			if newSize < inode.Size {
				var punchErr error
				freedWork, punchErr = punchWorkRangeWithHole(batch, dk, work, inode.Ino, newSize, inode.Size)
				if punchErr != nil {
					return punchErr
				}
			}
			inode.Size = newSize
		}

		clearCap := shouldKillPriv
		if !req.ExplicitKillPriv {
			clearCap = req.Size != nil || req.UID != nil || req.GID != nil || req.Mode != nil
		}
		if clearCap {
			freedCap, capErr := clearSecurityCapability(batch, dk, work, cursor, inode.Ino)
			if capErr != nil {
				return capErr
			}
			freedWork += freedCap
		}
		if req.Ctime != nil {
			inode.Ctime = *req.Ctime
		} else {
			inode.Ctime = nowNano
		}
		inode.WriteSeq++

		encoded, err := EncodeInode(inode)
		if err != nil {
			return err
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, inode.Ino), EncodeLiveEnvelope(encoded), nil); setErr != nil {
			return setErr
		}
		if freedWork > 0 {
			bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, freedWork)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
			quota.release(freedWork)
		}
		out = inode
		return nil
	})
	if err != nil {
		return Inode{}, err
	}
	return out, nil
}

func (d *DiskStore) SetXattr(ctx context.Context, branch string, ino uint64, name string, value []byte, flags uint32) error {
	if err := d.requireWorkspace("SetXattr"); err != nil {
		return err
	}
	if ino == 0 {
		return ErrInvalid
	}
	if err := validateXattrName(name); err != nil {
		return err
	}
	if len(value) > MaxXattrValueBytes {
		return ErrInvalid
	}
	if flags&^(XattrCreate|XattrReplace) != 0 || flags == (XattrCreate|XattrReplace) {
		return ErrInvalid
	}
	valCopy := append([]byte(nil), value...)
	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		inode, err := cursor.getInode(ino)
		if err != nil {
			return err
		}
		if strings.HasPrefix(name, "user.") && !isAllowedUserXattrFileType(inode.Mode) {
			return ErrPerm
		}
		_, curErr := cursor.getXattr(ino, []byte(name))
		exists := curErr == nil
		if curErr != nil && !errors.Is(curErr, ErrNoData) {
			return curErr
		}
		if flags&XattrCreate != 0 && exists {
			return ErrExist
		}
		if flags&XattrReplace != 0 && !exists {
			return ErrNoData
		}
		if !exists {
			layers, lErr := cursor.allLayers()
			if lErr != nil {
				return lErr
			}
			existingNames, listErr := overlayListXattr(batch, dk, layers, ino)
			if listErr != nil {
				return listErr
			}
			total := len(name) + 1
			for _, existingName := range existingNames {
				total += len(existingName) + 1
				if total > MaxXattrListBytes {
					return ErrNoSpace
				}
			}
			if total > MaxXattrListBytes {
				return ErrNoSpace
			}
		}

		work := bm.WorkDeltaID
		oldWorkLen, liveInWork, wlErr := readWorkXattrLiveLen(batch, dk, work, ino, []byte(name))
		if wlErr != nil {
			return wlErr
		}
		var byteDelta int64
		if liveInWork {
			byteDelta = int64(len(valCopy)) - int64(oldWorkLen)
		} else {
			byteDelta = int64(xattrQuotaBytes(name, len(valCopy)))
		}
		if byteDelta > 0 {
			if resErr := quota.reserve(uint64(byteDelta)); resErr != nil {
				return resErr
			}
		}

		if setErr := batch.Set(dk.LayerXattrKey(work, ino, []byte(name)), EncodeLiveEnvelope(valCopy), nil); setErr != nil {
			return setErr
		}
		inode.Ctime = d.now().UnixNano()
		inode.WriteSeq++
		encoded, err := EncodeInode(inode)
		if err != nil {
			return err
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, inode.Ino), EncodeLiveEnvelope(encoded), nil); setErr != nil {
			return setErr
		}
		if byteDelta != 0 {
			bm.WorkOwnedBytes = applySignedDelta(bm.WorkOwnedBytes, byteDelta)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
		}
		if byteDelta < 0 {
			quota.release(uint64(-byteDelta))
		}
		return nil
	})
}

func (d *DiskStore) RemoveXattr(ctx context.Context, branch string, ino uint64, name string) error {
	if err := d.requireWorkspace("RemoveXattr"); err != nil {
		return err
	}
	if ino == 0 {
		return ErrInvalid
	}
	if err := validateXattrName(name); err != nil {
		return err
	}
	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		inode, err := cursor.getInode(ino)
		if err != nil {
			return err
		}
		if strings.HasPrefix(name, "user.") && !isAllowedUserXattrFileType(inode.Mode) {
			return ErrPerm
		}
		if _, curErr := cursor.getXattr(ino, []byte(name)); curErr != nil {
			return curErr
		}
		work := bm.WorkDeltaID
		oldWorkLen, liveInWork, wlErr := readWorkXattrLiveLen(batch, dk, work, ino, []byte(name))
		if wlErr != nil {
			return wlErr
		}
		if setErr := batch.Set(dk.LayerXattrKey(work, ino, []byte(name)), EncodeTombstone(), nil); setErr != nil {
			return setErr
		}
		inode.Ctime = d.now().UnixNano()
		inode.WriteSeq++
		encoded, err := EncodeInode(inode)
		if err != nil {
			return err
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, inode.Ino), EncodeLiveEnvelope(encoded), nil); setErr != nil {
			return setErr
		}
		if liveInWork {
			freedWork := xattrQuotaBytes(name, int(oldWorkLen))
			bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, freedWork)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
			quota.release(freedWork)
		}
		return nil
	})
}

func validateWritableRegularInode(inode Inode, offset, dataLen uint64) error {
	switch inode.Mode & ModeTypeMask {
	case ModeDir:
		return ErrIsDir
	case ModeRegular:
	default:
		return ErrInvalid
	}
	if inode.Flags&FlagImmutable != 0 {
		return ErrPerm
	}
	if dataLen > 0 && inode.Flags&FlagAppend != 0 && offset != inode.Size {
		return ErrPerm
	}
	return nil
}

func (d *DiskStore) Write(ctx context.Context, branch string, ino uint64, offset int64, data []byte) (int, error) {
	n, _, err := d.WriteWithAttr(ctx, branch, ino, offset, data)
	return n, err
}

func (d *DiskStore) WriteWithAttr(ctx context.Context, branch string, ino uint64, offset int64, data []byte) (written int, updated Inode, writeErr error) {
	return d.WriteWithOptions(ctx, branch, ino, offset, data, WriteOptions{})
}

func (d *DiskStore) WriteWithOptions(ctx context.Context, branch string, ino uint64, offset int64, data []byte, opts WriteOptions) (written int, updated Inode, writeErr error) {
	if d.closing.Load() {
		return 0, Inode{}, ErrClosed
	}
	if err := d.requireWorkspace("Write"); err != nil {
		return 0, Inode{}, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, Inode{}, err
		}
	}
	if ino == 0 || ino > math.MaxInt64 || offset < 0 {
		return 0, Inode{}, ErrInvalid
	}
	if !opts.Append && (uint64(offset) > MaxFileSize || uint64(len(data)) > MaxFileSize-uint64(offset)) {
		return 0, Inode{}, ErrFileTooLarge
	}

	if len(data) == 0 {
		var out Inode
		err := d.execBranchWrite(ctx, branch, func(_ *pebble.Batch, _ *opQuotaTracker, _ BranchMeta, cursor *branchLayerCursor) error {
			inode, err := cursor.getInode(ino)
			if err != nil {
				return err
			}
			startOff := uint64(offset)
			if opts.Append {
				startOff = inode.Size
			}
			if valErr := validateWritableRegularInode(inode, startOff, 0); valErr != nil {
				return valErr
			}
			out = inode
			return nil
		})
		if err != nil {
			return 0, Inode{}, err
		}
		return 0, out, nil
	}

	maxChunk := d.packs.maxExtentChunkSize()
	chunks := splitDataChunks(data, maxChunk)
	shouldKillPriv := !opts.ExplicitKillPriv || opts.KillSUIDGID

	var outInode Inode
	err := d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		inode, getErr := cursor.getInode(ino)
		if getErr != nil {
			return getErr
		}
		startOff := uint64(offset)
		if opts.Append {
			startOff = inode.Size
			if startOff > MaxFileSize || uint64(len(data)) > MaxFileSize-startOff {
				return ErrFileTooLarge
			}
		}
		if valErr := validateWritableRegularInode(inode, startOff, uint64(len(data))); valErr != nil {
			return valErr
		}
		endOff := startOff + uint64(len(data))

		work := bm.WorkDeltaID
		overwrittenWork, ovErr := computeWorkLayerOverwriteBytes(batch, dk, work, ino, startOff, endOff)
		if ovErr != nil {
			return ovErr
		}
		var freedCap uint64
		if shouldKillPriv {
			var capErr error
			freedCap, capErr = clearSecurityCapability(batch, dk, work, cursor, inode.Ino)
			if capErr != nil {
				return capErr
			}
			quota.release(freedCap)
		}
		netDelta := int64(len(data)) - int64(overwrittenWork)
		if netDelta > 0 {
			if resErr := quota.reserve(uint64(netDelta)); resErr != nil {
				return resErr
			}
		}

		newVals, appErr := d.packs.AppendWork(ctx, work, chunks)
		if appErr != nil {
			return appErr
		}

		workOwnedDelta, extErr := applyWorkExtents(batch, dk, work, ino, startOff, newVals, maxChunk)
		if extErr != nil {
			return extErr
		}

		if endOff > inode.Size {
			inode.Size = endOff
		}
		if shouldKillPriv {
			inode.Mode &^= ModeSetUID | ModeSetGID
		}
		if !opts.WriteCache {
			nowNano := d.now().UnixNano()
			inode.Mtime = nowNano
			inode.Ctime = nowNano
		}
		inode.WriteSeq++

		encoded, encErr := EncodeInode(inode)
		if encErr != nil {
			return encErr
		}

		if setErr := batch.Set(dk.LayerInodeKey(work, inode.Ino), EncodeLiveEnvelope(encoded), nil); setErr != nil {
			return setErr
		}
		netWorkDelta := workOwnedDelta - int64(freedCap)
		if netWorkDelta != 0 {
			bm.WorkOwnedBytes = applySignedDelta(bm.WorkOwnedBytes, netWorkDelta)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
		}
		if workOwnedDelta < 0 {
			quota.release(uint64(-workOwnedDelta))
		}
		outInode = inode
		return nil
	})
	if err != nil {
		return 0, Inode{}, err
	}
	return len(data), outInode, nil
}
