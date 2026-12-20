package volume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type Upper struct {
	store        *pgStore
	layers       layer.Store
	volID        VolumeID
	branch       string
	baseCommitID CommitID
	baseLayerID  layer.LayerID
	layerID      layer.LayerID
	quota        Quota
	ephemeral    bool

	mu        sync.RWMutex
	usedBytes int64
	usedFiles int64
	dirty     bool
	mutated   bool
	needsSync bool
	closed    bool
}

func (u *Upper) VolumeID() VolumeID         { return u.volID }
func (u *Upper) Branch() string             { return u.branch }
func (u *Upper) BaseCommitID() CommitID     { return u.baseCommitID }
func (u *Upper) BaseLayerID() layer.LayerID { return u.baseLayerID }
func (u *Upper) LayerID() layer.LayerID     { return u.layerID }
func (u *Upper) Quota() Quota               { return u.quota }

func (u *Upper) QuotaLimits() (maxBytes, maxFiles int64) {
	return u.quota.MaxBytes, u.quota.MaxFiles
}

func (u *Upper) CurrentUsage() (bytes, files int64) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.usedBytes, u.usedFiles
}

func (u *Upper) Usage() Usage {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return Usage{Bytes: u.usedBytes, Files: u.usedFiles}
}

func (u *Upper) Dirty() bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.dirty
}

func (u *Upper) Mutated() bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.mutated
}

func (u *Upper) Sync(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	if !u.needsSync || u.ephemeral || u.store == nil {
		return nil
	}
	return u.persistUsageLocked(ctx)
}

func (u *Upper) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return nil
	}
	u.closed = true
	ephemeral := u.ephemeral
	layerID := u.layerID
	needsSync := u.needsSync
	usedBytes := u.usedBytes
	usedFiles := u.usedFiles
	dirty := u.dirty
	store := u.store
	volID := u.volID
	branch := u.branch
	u.needsSync = false
	u.mu.Unlock()

	if ephemeral {
		if err := u.layers.Delete(ctx, layerID); err != nil && !errors.Is(err, layer.ErrNotFound) {
			return err
		}
		return nil
	}
	if needsSync && store != nil {
		_, err := store.queries.UpdateBranchUpperUsage(ctx, sqlcgen.UpdateBranchUpperUsageParams{
			VolumeID:     string(volID),
			Name:         branch,
			UpperLayerID: string(layerID),
			UpperBytes:   usedBytes,
			UpperFiles:   usedFiles,
			UpperDirty:   dirty,
			UpdatedAtNs:  store.nowNS(),
		})
		return err
	}
	return nil
}

func (u *Upper) persistUsageLocked(ctx context.Context) error {
	if u.ephemeral || u.store == nil {
		u.needsSync = false
		return nil
	}
	_, err := u.store.queries.UpdateBranchUpperUsage(ctx, sqlcgen.UpdateBranchUpperUsageParams{
		VolumeID:     string(u.volID),
		Name:         u.branch,
		UpperLayerID: string(u.layerID),
		UpperBytes:   u.usedBytes,
		UpperFiles:   u.usedFiles,
		UpperDirty:   u.dirty,
		UpdatedAtNs:  u.store.nowNS(),
	})
	if err != nil {
		return err
	}
	u.needsSync = false
	return nil
}

func (u *Upper) markMutatedLocked(ctx context.Context) error {
	wasDirty := u.dirty
	u.dirty = true
	u.mutated = true
	u.needsSync = true
	if !wasDirty && !u.ephemeral && u.store != nil {
		if err := u.persistUsageLocked(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (u *Upper) ResolvePath(ctx context.Context, p string, followLastSymlink bool) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	return u.layers.ResolvePath(ctx, u.layerID, p, followLastSymlink)
}

func (u *Upper) Lookup(ctx context.Context, dirIno layer.Ino, name string) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	return u.layers.Lookup(ctx, u.layerID, dirIno, name)
}

func (u *Upper) GetAttr(ctx context.Context, ino layer.Ino) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	return u.layers.GetAttr(ctx, u.layerID, ino)
}

func (u *Upper) ReadDir(ctx context.Context, dirIno layer.Ino) ([]layer.DirEntry, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return nil, ErrUpperClosed
	}
	return u.layers.ReadDir(ctx, u.layerID, dirIno)
}

func (u *Upper) ReadLink(ctx context.Context, ino layer.Ino) (string, error) {
	if ctx == nil {
		return "", ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return "", ErrUpperClosed
	}
	return u.layers.ReadLink(ctx, u.layerID, ino)
}

func (u *Upper) ReadAt(ctx context.Context, ino layer.Ino, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return 0, ErrUpperClosed
	}
	return u.layers.ReadAt(ctx, u.layerID, ino, dst, off)
}

func (u *Upper) GetXattr(ctx context.Context, ino layer.Ino, name string) ([]byte, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return nil, ErrUpperClosed
	}
	return u.layers.GetXattr(ctx, u.layerID, ino, name)
}

func (u *Upper) ListXattr(ctx context.Context, ino layer.Ino) ([]string, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return nil, ErrUpperClosed
	}
	return u.layers.ListXattr(ctx, u.layerID, ino)
}

func (u *Upper) checkFileQuotaLocked() error {
	if u.quota.MaxFiles > 0 && u.usedFiles+1 > u.quota.MaxFiles {
		return ErrQuotaExceeded
	}
	return nil
}

func (u *Upper) checkByteDeltaLocked(delta int64) error {
	if delta > 0 && u.quota.MaxBytes > 0 && u.usedBytes+delta > u.quota.MaxBytes {
		return ErrQuotaExceeded
	}
	return nil
}

func (u *Upper) addBytesLocked(delta int64) {
	u.usedBytes += delta
	if u.usedBytes < 0 {
		u.usedBytes = 0
	}
}

func (u *Upper) addFilesLocked(delta int64) {
	u.usedFiles += delta
	if u.usedFiles < 0 {
		u.usedFiles = 0
	}
}

func (u *Upper) CreateFile(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	if err := u.checkFileQuotaLocked(); err != nil {
		return layer.Attr{}, err
	}
	attr, err := u.layers.CreateFile(ctx, u.layerID, dirIno, name, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	u.addFilesLocked(1)
	if err := u.markMutatedLocked(ctx); err != nil {
		return attr, err
	}
	return attr, nil
}

func (u *Upper) Mkdir(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	if err := u.checkFileQuotaLocked(); err != nil {
		return layer.Attr{}, err
	}
	attr, err := u.layers.Mkdir(ctx, u.layerID, dirIno, name, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	u.addFilesLocked(1)
	if err := u.markMutatedLocked(ctx); err != nil {
		return attr, err
	}
	return attr, nil
}

func (u *Upper) Symlink(ctx context.Context, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	if err := u.checkFileQuotaLocked(); err != nil {
		return layer.Attr{}, err
	}
	attr, err := u.layers.Symlink(ctx, u.layerID, dirIno, name, target, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	u.addFilesLocked(1)
	if err := u.markMutatedLocked(ctx); err != nil {
		return attr, err
	}
	return attr, nil
}

func (u *Upper) Mknod(ctx context.Context, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	if err := u.checkFileQuotaLocked(); err != nil {
		return layer.Attr{}, err
	}
	attr, err := u.layers.Mknod(ctx, u.layerID, dirIno, name, kind, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	u.addFilesLocked(1)
	if err := u.markMutatedLocked(ctx); err != nil {
		return attr, err
	}
	return attr, nil
}

func (u *Upper) Link(ctx context.Context, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	attr, err := u.layers.Link(ctx, u.layerID, dirIno, name, targetIno)
	if err != nil {
		return layer.Attr{}, err
	}
	if err := u.markMutatedLocked(ctx); err != nil {
		return attr, err
	}
	return attr, nil
}

func (u *Upper) Unlink(ctx context.Context, dirIno layer.Ino, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	attr, err := u.layers.Lookup(ctx, u.layerID, dirIno, name)
	if err != nil {
		return err
	}
	if err := u.layers.Unlink(ctx, u.layerID, dirIno, name); err != nil {
		return err
	}
	if attr.Nlink <= 1 {
		u.addFilesLocked(-1)
		if attr.Kind == layer.KindRegular {
			u.addBytesLocked(-attr.Size)
		}
	}
	return u.markMutatedLocked(ctx)
}

func (u *Upper) Rmdir(ctx context.Context, dirIno layer.Ino, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	if err := u.layers.Rmdir(ctx, u.layerID, dirIno, name); err != nil {
		return err
	}
	u.addFilesLocked(-1)
	return u.markMutatedLocked(ctx)
}

func (u *Upper) Rename(ctx context.Context, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	srcAttr, srcErr := u.layers.Lookup(ctx, u.layerID, oldDirIno, oldName)
	dstAttr, dstErr := u.layers.Lookup(ctx, u.layerID, newDirIno, newName)

	if err := u.layers.Rename(ctx, u.layerID, oldDirIno, oldName, newDirIno, newName); err != nil {
		return err
	}
	if srcErr == nil && dstErr == nil && srcAttr.Ino != dstAttr.Ino {
		if dstAttr.Kind == layer.KindDir || dstAttr.Nlink <= 1 {
			u.addFilesLocked(-1)
			if dstAttr.Kind == layer.KindRegular {
				u.addBytesLocked(-dstAttr.Size)
			}
		}
	}
	return u.markMutatedLocked(ctx)
}

func (u *Upper) WriteAt(ctx context.Context, ino layer.Ino, src []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return 0, ErrUpperClosed
	}
	if off < 0 {
		return u.layers.WriteAt(ctx, u.layerID, ino, src, off)
	}
	attr, err := u.layers.GetAttr(ctx, u.layerID, ino)
	if err != nil {
		return 0, err
	}
	if attr.Kind != layer.KindRegular {
		return u.layers.WriteAt(ctx, u.layerID, ino, src, off)
	}
	if int64(len(src)) > math.MaxInt64-off {
		return 0, fmt.Errorf("%w: write offset overflow", ErrInvalidInput)
	}
	newSize := off + int64(len(src))
	if delta := newSize - attr.Size; delta > 0 {
		if err := u.checkByteDeltaLocked(delta); err != nil {
			return 0, err
		}
	}
	n, err := u.layers.WriteAt(ctx, u.layerID, ino, src, off)
	if n > 0 {
		if actualDelta := off + int64(n) - attr.Size; actualDelta > 0 {
			u.addBytesLocked(actualDelta)
		}
		if markErr := u.markMutatedLocked(ctx); err == nil && markErr != nil {
			return n, markErr
		}
	}
	return n, err
}

func (u *Upper) Truncate(ctx context.Context, ino layer.Ino, size int64) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	if size < 0 {
		return u.layers.Truncate(ctx, u.layerID, ino, size)
	}
	attr, err := u.layers.GetAttr(ctx, u.layerID, ino)
	if err != nil {
		return err
	}
	if attr.Kind != layer.KindRegular {
		return u.layers.Truncate(ctx, u.layerID, ino, size)
	}
	delta := size - attr.Size
	if delta > 0 {
		if err := u.checkByteDeltaLocked(delta); err != nil {
			return err
		}
	}
	if err := u.layers.Truncate(ctx, u.layerID, ino, size); err != nil {
		return err
	}
	u.addBytesLocked(delta)
	return u.markMutatedLocked(ctx)
}

func (u *Upper) WriteFile(ctx context.Context, ino layer.Ino, r io.Reader) (int64, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if r == nil {
		return 0, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return 0, ErrUpperClosed
	}
	attr, err := u.layers.GetAttr(ctx, u.layerID, ino)
	if err != nil {
		return 0, err
	}
	if attr.Kind != layer.KindRegular {
		return u.layers.WriteFile(ctx, u.layerID, ino, r)
	}

	baseBytes := u.usedBytes - attr.Size
	if baseBytes < 0 {
		baseBytes = 0
	}

	src := r
	var qlr *quotaLimitReader
	if u.quota.MaxBytes > 0 {
		maxAllowed := u.quota.MaxBytes - baseBytes
		if maxAllowed < 0 {
			return 0, ErrQuotaExceeded
		}
		qlr = &quotaLimitReader{r: r, remaining: maxAllowed}
		src = qlr
	}

	written, err := u.layers.WriteFile(ctx, u.layerID, ino, src)
	if err != nil {
		if qlr != nil && qlr.exceeded {
			return 0, ErrQuotaExceeded
		}
		return 0, err
	}
	u.usedBytes = baseBytes + written
	if err := u.markMutatedLocked(ctx); err != nil {
		return written, err
	}
	return written, nil
}

func (u *Upper) WriteFilesBatch(ctx context.Context, writes []layer.FileDataWrite) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	if len(writes) == 0 {
		return u.layers.WriteFilesBatch(ctx, u.layerID, writes)
	}

	origSize := make(map[layer.Ino]int64, len(writes))
	curSize := make(map[layer.Ino]int64, len(writes))
	for _, w := range writes {
		if w.Offset < 0 || w.Size < 0 {
			return u.layers.WriteFilesBatch(ctx, u.layerID, writes)
		}
		if w.Offset > math.MaxInt64-w.Size {
			return fmt.Errorf("%w: write offset overflow", ErrInvalidInput)
		}
		if _, ok := origSize[w.Ino]; !ok {
			attr, err := u.layers.GetAttr(ctx, u.layerID, w.Ino)
			if err != nil {
				return err
			}
			if attr.Kind != layer.KindRegular {
				return u.layers.WriteFilesBatch(ctx, u.layerID, writes)
			}
			origSize[w.Ino] = attr.Size
			curSize[w.Ino] = attr.Size
		}
		if w.PunchHole {
			if w.Replace || w.Truncate || w.Size <= 0 || w.Reader != nil {
				return u.layers.WriteFilesBatch(ctx, u.layerID, writes)
			}
			continue
		}
		if w.Truncate {
			if w.Replace || w.Size != 0 || w.Reader != nil {
				return u.layers.WriteFilesBatch(ctx, u.layerID, writes)
			}
			curSize[w.Ino] = w.Offset
			continue
		}
		if w.Replace {
			if w.Size == 0 {
				curSize[w.Ino] = w.Offset
			} else {
				curSize[w.Ino] = w.Offset + w.Size
			}
		} else if w.Size > 0 {
			if writeEnd := w.Offset + w.Size; writeEnd > curSize[w.Ino] {
				curSize[w.Ino] = writeEnd
			}
		}
	}

	var netDelta int64
	for ino, finalSize := range curSize {
		delta := finalSize - origSize[ino]
		if delta > 0 && netDelta > math.MaxInt64-delta {
			return ErrQuotaExceeded
		}
		netDelta += delta
	}
	if err := u.checkByteDeltaLocked(netDelta); err != nil {
		return err
	}
	if err := u.layers.WriteFilesBatch(ctx, u.layerID, writes); err != nil {
		return err
	}
	u.addBytesLocked(netDelta)
	return u.markMutatedLocked(ctx)
}

func (u *Upper) SetAttr(ctx context.Context, ino layer.Ino, in layer.SetAttrInput) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return layer.Attr{}, ErrUpperClosed
	}
	attr, err := u.layers.SetAttr(ctx, u.layerID, ino, in)
	if err != nil {
		return layer.Attr{}, err
	}
	if err := u.markMutatedLocked(ctx); err != nil {
		return attr, err
	}
	return attr, nil
}

func (u *Upper) SetXattr(ctx context.Context, ino layer.Ino, name string, value []byte) error {
	return u.SetXattrWithFlags(ctx, ino, name, value, 0)
}

func (u *Upper) SetXattrWithFlags(ctx context.Context, ino layer.Ino, name string, value []byte, flags int) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	if err := u.layers.SetXattrWithFlags(ctx, u.layerID, ino, name, value, flags); err != nil {
		return err
	}
	return u.markMutatedLocked(ctx)
}

func (u *Upper) RemoveXattr(ctx context.Context, ino layer.Ino, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	if err := u.layers.RemoveXattr(ctx, u.layerID, ino, name); err != nil {
		return err
	}
	return u.markMutatedLocked(ctx)
}

type quotaLimitReader struct {
	r         io.Reader
	remaining int64
	exceeded  bool
}

func (q *quotaLimitReader) Read(p []byte) (int, error) {
	if q.remaining == 0 {
		var one [1]byte
		n, err := q.r.Read(one[:])
		if n > 0 {
			q.exceeded = true
			return 0, ErrQuotaExceeded
		}
		return 0, err
	}
	if q.remaining < math.MaxInt64 {
		limit := q.remaining + 1
		if int64(len(p)) > limit {
			p = p[:limit]
		}
	}
	n, err := q.r.Read(p)
	if int64(n) > q.remaining {
		q.exceeded = true
		return 0, ErrQuotaExceeded
	}
	q.remaining -= int64(n)
	return n, err
}
