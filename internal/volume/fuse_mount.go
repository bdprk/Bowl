package volume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type FuseMount interface {
	RootIno() layer.Ino
	Subpath() string
	StatFS(ctx context.Context) (Quota, Usage, error)
	Lookup(ctx context.Context, dirIno layer.Ino, name string) (layer.Attr, error)
	GetAttr(ctx context.Context, ino layer.Ino) (layer.Attr, error)
	SetAttr(ctx context.Context, ino layer.Ino, input layer.SetAttrInput, size *int64) (layer.Attr, error)
	ReadDir(ctx context.Context, dirIno layer.Ino) ([]layer.DirEntry, error)
	ReadLink(ctx context.Context, ino layer.Ino) (string, error)
	CreateFile(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Mkdir(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Symlink(ctx context.Context, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error)
	Mknod(ctx context.Context, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error)
	Link(ctx context.Context, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error)
	Unlink(ctx context.Context, dirIno layer.Ino, name string) error
	Rmdir(ctx context.Context, dirIno layer.Ino, name string) error
	Rename(ctx context.Context, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error
	ReadAt(ctx context.Context, ino layer.Ino, dst []byte, off int64) (int, error)
	WriteAt(ctx context.Context, ino layer.Ino, src io.Reader, off int64) (int, error)
	GetXattr(ctx context.Context, ino layer.Ino, name string) ([]byte, error)
	ListXattr(ctx context.Context, ino layer.Ino) ([]string, error)
	SetXattr(ctx context.Context, ino layer.Ino, name string, value []byte, flags int) error
	RemoveXattr(ctx context.Context, ino layer.Ino, name string) error
	Sync(ctx context.Context) error
}

var _ FuseMount = (*fuseSession)(nil)

type fuseSession struct {
	store   *pgStore
	id      MountID
	volID   VolumeID
	branch  string
	mode    MountMode
	layerID layer.LayerID
	subpath string
	rootIno layer.Ino
	upper   *Upper

	mu          sync.RWMutex
	expiresAt   time.Time
	closed      bool
	allowedInos map[layer.Ino]struct{}
}

func newFuseSession(
	store *pgStore,
	id MountID,
	volID VolumeID,
	branch string,
	mode MountMode,
	layerID layer.LayerID,
	subpath string,
	rootIno layer.Ino,
	expiresAt time.Time,
	upper *Upper,
) *fuseSession {
	var allowed map[layer.Ino]struct{}
	if rootIno != layer.RootIno {
		allowed = map[layer.Ino]struct{}{
			rootIno: {},
		}
	}
	return &fuseSession{
		store:       store,
		id:          id,
		volID:       volID,
		branch:      branch,
		mode:        mode,
		layerID:     layerID,
		subpath:     subpath,
		rootIno:     rootIno,
		upper:       upper,
		expiresAt:   expiresAt,
		allowedInos: allowed,
	}
}

func (s *pgStore) getFuseSession(id MountID) *fuseSession {
	s.fuseMu.RLock()
	sess := s.fuseMounts[id]
	s.fuseMu.RUnlock()
	return sess
}

func (s *pgStore) putFuseSession(id MountID, sess *fuseSession) {
	s.fuseMu.Lock()
	s.fuseMounts[id] = sess
	s.fuseMu.Unlock()
}

func (s *pgStore) detachFuseSession(id MountID) *fuseSession {
	s.fuseMu.Lock()
	sess := s.fuseMounts[id]
	if sess != nil {
		delete(s.fuseMounts, id)
	}
	s.fuseMu.Unlock()
	return sess
}

func (s *pgStore) detachFuseSessionIfMatch(id MountID, target *fuseSession) bool {
	s.fuseMu.Lock()
	cur := s.fuseMounts[id]
	matched := cur == target
	if matched {
		delete(s.fuseMounts, id)
	}
	s.fuseMu.Unlock()
	return matched
}

func (s *pgStore) evictExpiredFuseSessions(ctx context.Context) {
	now := s.now()
	var expired []*fuseSession
	s.fuseMu.Lock()
	for id, sess := range s.fuseMounts {
		if !now.Before(sess.getExpiresAt()) {
			expired = append(expired, sess)
			delete(s.fuseMounts, id)
		}
	}
	s.fuseMu.Unlock()

	if len(expired) == 0 {
		return
	}
	opCtx := ctx
	var cancel context.CancelFunc
	if opCtx == nil || opCtx.Err() != nil {
		opCtx, cancel = context.WithTimeout(context.Background(), blockCleanupTimeout)
		defer cancel()
	}
	for _, sess := range expired {
		_ = sess.close(opCtx)
	}
}

func (s *pgStore) FuseMount(ctx context.Context, volID VolumeID, id MountID) (FuseMount, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := ValidateMountID(id); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if sess := s.getFuseSession(id); sess != nil {
		if sess.volID != volID {
			return nil, ErrNotFound
		}
		if err := sess.checkActive(ctx); err != nil {
			return nil, err
		}
		return sess, nil
	}

	var (
		mountRow  sqlcgen.VolumeMount
		branchRow sqlcgen.VolumeBranch
		commitRow sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		mountRow, err = q.GetMount(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if VolumeID(mountRow.VolumeID) != volID || MountHolderKind(mountRow.HolderKind) != MountHolderFUSE {
			return ErrNotFound
		}
		expiresAt := time.Unix(0, mountRow.ExpiresAtNs).UTC()
		if !s.now().Before(expiresAt) {
			return ErrNotFound
		}
		branchRow, err = q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: mountRow.VolumeID,
			Name:     mountRow.Branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: mountRow.VolumeID,
			ID:       branchRow.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	cleanSubpath, err := NormalizePath(mountRow.Subpath)
	if err != nil {
		return nil, err
	}
	targetLayerID, rootIno, err := s.resolveFuseSubpath(
		ctx,
		layer.LayerID(branchRow.UpperLayerID),
		layer.LayerID(commitRow.LayerID),
		cleanSubpath,
	)
	if err != nil {
		return nil, err
	}

	var upper *Upper
	mode := MountMode(mountRow.Mode)
	if mode == MountModeRW {
		upper, err = s.Upper(ctx, volID, mountRow.Branch)
		if err != nil {
			return nil, err
		}
	}

	recovered := newFuseSession(
		s,
		id,
		volID,
		mountRow.Branch,
		mode,
		targetLayerID,
		cleanSubpath,
		rootIno,
		time.Unix(0, mountRow.ExpiresAtNs).UTC(),
		upper,
	)
	if recovered.isRestricted() {
		if err := recovered.populateSubtree(ctx); err != nil {
			if upper != nil {
				cleanCtx, cancel := context.WithTimeout(context.Background(), blockCleanupTimeout)
				_ = upper.Close(cleanCtx)
				cancel()
			}
			return nil, err
		}
	}

	s.fuseMu.Lock()
	if existing, ok := s.fuseMounts[id]; ok {
		if existing.volID == volID && !existing.isClosed() && s.now().Before(existing.getExpiresAt()) {
			s.fuseMu.Unlock()
			if upper != nil {
				cleanCtx, cancel := context.WithTimeout(context.Background(), blockCleanupTimeout)
				_ = upper.Close(cleanCtx)
				cancel()
			}
			return existing, nil
		}
	}
	s.fuseMounts[id] = recovered
	s.fuseMu.Unlock()
	return recovered, nil
}

func (f *fuseSession) RootIno() layer.Ino {
	return f.rootIno
}

func (f *fuseSession) Subpath() string {
	return f.subpath
}

func (f *fuseSession) isRestricted() bool {
	return f.rootIno != layer.RootIno
}

func (f *fuseSession) getExpiresAt() time.Time {
	f.mu.RLock()
	exp := f.expiresAt
	f.mu.RUnlock()
	return exp
}

func (f *fuseSession) setExpiresAt(exp time.Time) {
	f.mu.Lock()
	f.expiresAt = exp
	f.mu.Unlock()
}

func (f *fuseSession) isClosed() bool {
	f.mu.RLock()
	closed := f.closed
	f.mu.RUnlock()
	return closed
}

func (f *fuseSession) close(ctx context.Context) error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	upper := f.upper
	f.mu.Unlock()

	if upper != nil {
		return upper.Close(ctx)
	}
	return nil
}

func (f *fuseSession) checkActive(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.RLock()
	closed := f.closed
	expiresAt := f.expiresAt
	f.mu.RUnlock()
	if closed {
		return ErrNotFound
	}
	if !f.store.now().Before(expiresAt) {
		f.store.detachFuseSessionIfMatch(f.id, f)
		opCtx := ctx
		var cancel context.CancelFunc
		if opCtx.Err() != nil {
			opCtx, cancel = context.WithTimeout(context.Background(), blockCleanupTimeout)
			defer cancel()
		}
		_ = f.close(opCtx)
		return ErrNotFound
	}
	return nil
}

func (f *fuseSession) checkWritable() error {
	if f.mode != MountModeRW || f.upper == nil {
		return ErrReadOnly
	}
	return nil
}

func (f *fuseSession) checkAllowedIno(ino layer.Ino) error {
	if !f.isRestricted() {
		return nil
	}
	f.mu.RLock()
	_, ok := f.allowedInos[ino]
	f.mu.RUnlock()
	if !ok {
		return layer.ErrNotFound
	}
	return nil
}

func (f *fuseSession) recordAllowedIno(ino layer.Ino) {
	if !f.isRestricted() || ino == 0 {
		return
	}
	f.mu.Lock()
	f.allowedInos[ino] = struct{}{}
	f.mu.Unlock()
}

func (f *fuseSession) recordAllowedEntries(entries []layer.DirEntry) {
	if !f.isRestricted() || len(entries) == 0 {
		return
	}
	f.mu.Lock()
	for _, e := range entries {
		f.allowedInos[e.Ino] = struct{}{}
	}
	f.mu.Unlock()
}

func (f *fuseSession) populateSubtree(ctx context.Context) error {
	queue := []layer.Ino{f.rootIno}
	visited := map[layer.Ino]struct{}{f.rootIno: {}}
	inos := map[layer.Ino]struct{}{f.rootIno: {}}
	for len(queue) > 0 {
		dirIno := queue[0]
		queue = queue[1:]
		entries, err := f.store.layers.ReadDir(ctx, f.layerID, dirIno)
		if err != nil {
			return err
		}
		for _, e := range entries {
			inos[e.Ino] = struct{}{}
			if e.Kind == layer.KindDir {
				if _, seen := visited[e.Ino]; !seen {
					visited[e.Ino] = struct{}{}
					queue = append(queue, e.Ino)
				}
			}
		}
	}
	f.mu.Lock()
	f.allowedInos = inos
	f.mu.Unlock()
	return nil
}

func (f *fuseSession) StatFS(ctx context.Context) (Quota, Usage, error) {
	if err := f.checkActive(ctx); err != nil {
		return Quota{}, Usage{}, err
	}
	if f.upper != nil {
		return f.upper.Quota(), f.upper.Usage(), nil
	}
	var (
		quota Quota
		usage Usage
	)
	err := f.store.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		volRow, err := q.GetVolume(ctx, string(f.volID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(f.volID),
			Name:     f.branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		quota = Quota{MaxBytes: volRow.MaxBytes, MaxFiles: volRow.MaxFiles}
		usage = Usage{Bytes: branchRow.UpperBytes, Files: branchRow.UpperFiles}
		return nil
	})
	if err != nil {
		return Quota{}, Usage{}, err
	}
	return quota, usage, nil
}

func (f *fuseSession) Lookup(ctx context.Context, dirIno layer.Ino, name string) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return layer.Attr{}, err
	}
	var (
		attr layer.Attr
		err  error
	)
	if f.upper != nil {
		attr, err = f.upper.Lookup(ctx, dirIno, name)
	} else {
		attr, err = f.store.layers.Lookup(ctx, f.layerID, dirIno, name)
	}
	if err != nil {
		return layer.Attr{}, err
	}
	f.recordAllowedIno(attr.Ino)
	return attr, nil
}

func (f *fuseSession) GetAttr(ctx context.Context, ino layer.Ino) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return layer.Attr{}, err
	}
	if f.upper != nil {
		return f.upper.GetAttr(ctx, ino)
	}
	return f.store.layers.GetAttr(ctx, f.layerID, ino)
}

func (f *fuseSession) SetAttr(ctx context.Context, ino layer.Ino, input layer.SetAttrInput, size *int64) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkWritable(); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return layer.Attr{}, err
	}
	hasMeta := input.Mode != nil ||
		input.UID != nil ||
		input.GID != nil ||
		input.Rdev != nil ||
		input.Atime != nil ||
		input.Mtime != nil ||
		input.Ctime != nil

	if size != nil {
		if input.Mode != nil && *input.Mode > 0o7777 {
			return layer.Attr{}, fmt.Errorf("%w: mode 0%o exceeds 07777", layer.ErrInvalidInput, *input.Mode)
		}
		if err := f.upper.Truncate(ctx, ino, *size); err != nil {
			return layer.Attr{}, err
		}
	}
	if hasMeta {
		return f.upper.SetAttr(ctx, ino, input)
	}
	return f.upper.GetAttr(ctx, ino)
}

func (f *fuseSession) ReadDir(ctx context.Context, dirIno layer.Ino) ([]layer.DirEntry, error) {
	if err := f.checkActive(ctx); err != nil {
		return nil, err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return nil, err
	}
	var (
		entries []layer.DirEntry
		err     error
	)
	if f.upper != nil {
		entries, err = f.upper.ReadDir(ctx, dirIno)
	} else {
		entries, err = f.store.layers.ReadDir(ctx, f.layerID, dirIno)
	}
	if err != nil {
		return nil, err
	}
	f.recordAllowedEntries(entries)
	return entries, nil
}

func (f *fuseSession) ReadLink(ctx context.Context, ino layer.Ino) (string, error) {
	if err := f.checkActive(ctx); err != nil {
		return "", err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return "", err
	}
	if f.upper != nil {
		return f.upper.ReadLink(ctx, ino)
	}
	return f.store.layers.ReadLink(ctx, f.layerID, ino)
}

func (f *fuseSession) CreateFile(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkWritable(); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return layer.Attr{}, err
	}
	attr, err := f.upper.CreateFile(ctx, dirIno, name, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	f.recordAllowedIno(attr.Ino)
	return attr, nil
}

func (f *fuseSession) Mkdir(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkWritable(); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return layer.Attr{}, err
	}
	attr, err := f.upper.Mkdir(ctx, dirIno, name, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	f.recordAllowedIno(attr.Ino)
	return attr, nil
}

func (f *fuseSession) Symlink(ctx context.Context, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkWritable(); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return layer.Attr{}, err
	}
	attr, err := f.upper.Symlink(ctx, dirIno, name, target, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	f.recordAllowedIno(attr.Ino)
	return attr, nil
}

func (f *fuseSession) Mknod(ctx context.Context, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkWritable(); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return layer.Attr{}, err
	}
	attr, err := f.upper.Mknod(ctx, dirIno, name, kind, meta)
	if err != nil {
		return layer.Attr{}, err
	}
	f.recordAllowedIno(attr.Ino)
	return attr, nil
}

func (f *fuseSession) Link(ctx context.Context, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error) {
	if err := f.checkActive(ctx); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkWritable(); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return layer.Attr{}, err
	}
	if err := f.checkAllowedIno(targetIno); err != nil {
		return layer.Attr{}, err
	}
	attr, err := f.upper.Link(ctx, dirIno, name, targetIno)
	if err != nil {
		return layer.Attr{}, err
	}
	f.recordAllowedIno(attr.Ino)
	return attr, nil
}

func (f *fuseSession) Unlink(ctx context.Context, dirIno layer.Ino, name string) error {
	if err := f.checkActive(ctx); err != nil {
		return err
	}
	if err := f.checkWritable(); err != nil {
		return err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return err
	}
	return f.upper.Unlink(ctx, dirIno, name)
}

func (f *fuseSession) Rmdir(ctx context.Context, dirIno layer.Ino, name string) error {
	if err := f.checkActive(ctx); err != nil {
		return err
	}
	if err := f.checkWritable(); err != nil {
		return err
	}
	if err := f.checkAllowedIno(dirIno); err != nil {
		return err
	}
	return f.upper.Rmdir(ctx, dirIno, name)
}

func (f *fuseSession) Rename(ctx context.Context, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error {
	if err := f.checkActive(ctx); err != nil {
		return err
	}
	if err := f.checkWritable(); err != nil {
		return err
	}
	if err := f.checkAllowedIno(oldDirIno); err != nil {
		return err
	}
	if err := f.checkAllowedIno(newDirIno); err != nil {
		return err
	}
	return f.upper.Rename(ctx, oldDirIno, oldName, newDirIno, newName)
}

func (f *fuseSession) ReadAt(ctx context.Context, ino layer.Ino, dst []byte, off int64) (int, error) {
	if err := f.checkActive(ctx); err != nil {
		return 0, err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return 0, err
	}
	if f.upper != nil {
		return f.upper.ReadAt(ctx, ino, dst, off)
	}
	return f.store.layers.ReadAt(ctx, f.layerID, ino, dst, off)
}

func (f *fuseSession) WriteAt(ctx context.Context, ino layer.Ino, src io.Reader, off int64) (int, error) {
	if err := f.checkActive(ctx); err != nil {
		return 0, err
	}
	if err := f.checkWritable(); err != nil {
		return 0, err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return 0, err
	}
	if src == nil {
		return 0, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	data, err := io.ReadAll(src)
	if err != nil {
		return 0, err
	}
	return f.upper.WriteAt(ctx, ino, data, off)
}

func (f *fuseSession) GetXattr(ctx context.Context, ino layer.Ino, name string) ([]byte, error) {
	if err := f.checkActive(ctx); err != nil {
		return nil, err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return nil, err
	}
	if f.upper != nil {
		return f.upper.GetXattr(ctx, ino, name)
	}
	return f.store.layers.GetXattr(ctx, f.layerID, ino, name)
}

func (f *fuseSession) ListXattr(ctx context.Context, ino layer.Ino) ([]string, error) {
	if err := f.checkActive(ctx); err != nil {
		return nil, err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return nil, err
	}
	if f.upper != nil {
		return f.upper.ListXattr(ctx, ino)
	}
	return f.store.layers.ListXattr(ctx, f.layerID, ino)
}

func (f *fuseSession) SetXattr(ctx context.Context, ino layer.Ino, name string, value []byte, flags int) error {
	if err := f.checkActive(ctx); err != nil {
		return err
	}
	if err := f.checkWritable(); err != nil {
		return err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return err
	}
	return f.upper.SetXattrWithFlags(ctx, ino, name, value, flags)
}

func (f *fuseSession) RemoveXattr(ctx context.Context, ino layer.Ino, name string) error {
	if err := f.checkActive(ctx); err != nil {
		return err
	}
	if err := f.checkWritable(); err != nil {
		return err
	}
	if err := f.checkAllowedIno(ino); err != nil {
		return err
	}
	return f.upper.RemoveXattr(ctx, ino, name)
}

func (f *fuseSession) Sync(ctx context.Context) error {
	if err := f.checkActive(ctx); err != nil {
		return err
	}
	if f.upper == nil {
		return nil
	}
	return f.upper.Sync(ctx)
}
