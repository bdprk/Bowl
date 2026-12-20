package ext4blk

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type UpperWriter interface {
	CreateFile(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Mkdir(ctx context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Symlink(ctx context.Context, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error)
	Mknod(ctx context.Context, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error)
	Link(ctx context.Context, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error)
	Unlink(ctx context.Context, dirIno layer.Ino, name string) error
	Rmdir(ctx context.Context, dirIno layer.Ino, name string) error
	Rename(ctx context.Context, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error
	WriteFilesBatch(ctx context.Context, writes []layer.FileDataWrite) error
	SetAttr(ctx context.Context, ino layer.Ino, in layer.SetAttrInput) (layer.Attr, error)
	SetXattr(ctx context.Context, ino layer.Ino, name string, value []byte) error
	RemoveXattr(ctx context.Context, ino layer.Ino, name string) error
	QuotaLimits() (maxBytes, maxFiles int64)
	CurrentUsage() (usedBytes, usedFiles int64)
}

type upperLink struct {
	parent layer.Ino
	name   string
	child  layer.Ino
}

type upperTracker struct {
	dirChildren map[layer.Ino]map[string]layer.Ino
	dirParent   map[layer.Ino]layer.Ino
	inoKind     map[layer.Ino]layer.Kind
	inoLinks    map[layer.Ino][]upperLink
	stashed     map[layer.Ino]string
	stashNames  map[string]struct{}
	tmpSeq      int
}

func newUpperTracker(prev *ext4meta.BaseManifest) *upperTracker {
	t := &upperTracker{
		dirChildren: make(map[layer.Ino]map[string]layer.Ino),
		dirParent:   make(map[layer.Ino]layer.Ino),
		inoKind:     make(map[layer.Ino]layer.Kind),
		inoLinks:    make(map[layer.Ino][]upperLink),
		stashed:     make(map[layer.Ino]string),
		stashNames:  make(map[string]struct{}),
	}
	t.dirChildren[layer.RootIno] = make(map[string]layer.Ino)
	t.dirParent[layer.RootIno] = layer.RootIno
	t.inoKind[layer.RootIno] = layer.KindDir

	if prev == nil {
		return t
	}
	for i := range prev.Entries {
		e := &prev.Entries[i]
		t.inoKind[e.LayerIno] = e.Attr.Kind
		if e.Attr.Kind == layer.KindDir {
			if t.dirChildren[e.LayerIno] == nil {
				t.dirChildren[e.LayerIno] = make(map[string]layer.Ino, len(e.Entries))
			}
			for _, de := range e.Entries {
				if de.Name == "" || de.Name == "." || de.Name == ".." {
					continue
				}
				t.addLinkLocal(e.LayerIno, de.Name, de.Ino, de.Kind)
			}
		}
	}
	return t
}

func (t *upperTracker) addLinkLocal(parent layer.Ino, name string, child layer.Ino, kind layer.Kind) {
	if t.dirChildren[parent] == nil {
		t.dirChildren[parent] = make(map[string]layer.Ino)
	}
	t.dirChildren[parent][name] = child
	if kind != 0 {
		t.inoKind[child] = kind
	}
	if t.inoKind[child] == layer.KindDir {
		t.dirParent[child] = parent
		if t.dirChildren[child] == nil {
			t.dirChildren[child] = make(map[string]layer.Ino)
		}
	}
	t.inoLinks[child] = append(t.inoLinks[child], upperLink{
		parent: parent,
		name:   name,
		child:  child,
	})
}

func (t *upperTracker) removeLinkLocal(parent layer.Ino, name string, child layer.Ino) {
	if m := t.dirChildren[parent]; m != nil {
		delete(m, name)
	}
	links := t.inoLinks[child]
	for i := range links {
		if links[i].parent == parent && links[i].name == name {
			links = append(links[:i], links[i+1:]...)
			break
		}
	}
	if len(links) == 0 {
		delete(t.inoLinks, child)
		if t.inoKind[child] == layer.KindDir {
			delete(t.dirParent, child)
			delete(t.dirChildren, child)
		}
	} else {
		t.inoLinks[child] = links
	}
}

func (t *upperTracker) moveLinkLocal(oldParent layer.Ino, oldName string, newParent layer.Ino, newName string, child layer.Ino) {
	if m := t.dirChildren[oldParent]; m != nil {
		delete(m, oldName)
	}
	if t.dirChildren[newParent] == nil {
		t.dirChildren[newParent] = make(map[string]layer.Ino)
	}
	t.dirChildren[newParent][newName] = child
	if t.inoKind[child] == layer.KindDir {
		t.dirParent[child] = newParent
	}
	links := t.inoLinks[child]
	for i := range links {
		if links[i].parent == oldParent && links[i].name == oldName {
			links[i].parent = newParent
			links[i].name = newName
			break
		}
	}
	t.inoLinks[child] = links
}

func (t *upperTracker) allocTempName(ino layer.Ino) string {
	rootChildren := t.dirChildren[layer.RootIno]
	for {
		t.tmpSeq++
		cand := fmt.Sprintf(".bowl_replay_tmp_%d_%d", ino, t.tmpSeq)
		if _, exists := rootChildren[cand]; !exists {
			if _, used := t.stashNames[cand]; !used {
				return cand
			}
		}
	}
}

func (t *upperTracker) depthOfDir(dir layer.Ino) int {
	depth := 0
	cur := dir
	for cur != layer.RootIno && depth < 4096 {
		p, ok := t.dirParent[cur]
		if !ok || p == cur {
			break
		}
		cur = p
		depth++
	}
	return depth
}

func checkReplayQuota(upper UpperWriter, prevManifest *ext4meta.BaseManifest, curFS *ParsedFS) error {
	maxBytes, maxFiles := upper.QuotaLimits()
	if maxBytes <= 0 && maxFiles <= 0 {
		return nil
	}

	var curFiles, curBytes int64
	for ext4Ino, ino := range curFS.ByExt4Ino {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		curFiles++
		if ino.Kind == layer.KindRegular && ino.Size > 0 {
			curBytes += ino.Size
		}
	}

	var prevFiles, prevBytes int64
	if prevManifest != nil {
		for i := range prevManifest.Entries {
			e := &prevManifest.Entries[i]
			if e.Ext4Ino == ext4meta.RootIno || e.LayerIno == layer.RootIno {
				continue
			}
			prevFiles++
			if e.Attr.Kind == layer.KindRegular && e.Attr.Size > 0 {
				prevBytes += e.Attr.Size
			}
		}
	}

	usedBytes, usedFiles := upper.CurrentUsage()
	deltaFiles := curFiles - prevFiles
	if maxFiles > 0 && deltaFiles > 0 && (usedFiles >= maxFiles || deltaFiles > maxFiles-usedFiles) {
		return ErrQuotaExceeded
	}
	deltaBytes := curBytes - prevBytes
	if maxBytes > 0 && deltaBytes > 0 && (usedBytes >= maxBytes || deltaBytes > maxBytes-usedBytes) {
		return ErrQuotaExceeded
	}
	return nil
}

func ReplayDiffToUpper(
	ctx context.Context,
	upper UpperWriter,
	prevManifest *ext4meta.BaseManifest,
	snap *FrozenSnapshot,
) (*ext4meta.BaseManifest, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if upper == nil {
		return nil, fmt.Errorf("%w: upper must not be nil", ErrInvalidInput)
	}
	if snap == nil {
		return nil, fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	curFS, err := ReadFS(snap)
	if err != nil {
		return nil, err
	}
	if err := checkReplayQuota(upper, prevManifest, curFS); err != nil {
		return nil, err
	}

	prevByExt4 := prevManifest.ByExt4Ino()
	tracker := newUpperTracker(prevManifest)

	reusedExt4ToLayer := make(map[uint32]layer.Ino, len(curFS.ByExt4Ino))
	reusedLayerToExt4 := make(map[layer.Ino]uint32, len(curFS.ByExt4Ino))
	reusedExt4ToLayer[ext4meta.RootIno] = layer.RootIno
	reusedLayerToExt4[layer.RootIno] = ext4meta.RootIno

	for ext4Ino, curIno := range curFS.ByExt4Ino {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		prev, ok := prevByExt4[ext4Ino]
		if !ok || prev == nil {
			continue
		}
		if prev.Attr.Kind != curIno.Kind {
			continue
		}
		if curIno.Kind == layer.KindSymlink && prev.SymlinkTarget != curIno.SymlinkTarget {
			continue
		}
		if len(tracker.inoLinks[prev.LayerIno]) == 0 {
			continue
		}
		reusedExt4ToLayer[ext4Ino] = prev.LayerIno
		reusedLayerToExt4[prev.LayerIno] = ext4Ino
	}

	desiredSlots := make(map[layer.Ino]map[string]layer.Ino)
	for ext4Ino, parentLayer := range reusedExt4ToLayer {
		curDir := curFS.ByExt4Ino[ext4Ino]
		if curDir == nil || curDir.Kind != layer.KindDir {
			continue
		}
		slotMap := make(map[string]layer.Ino, len(curDir.Entries))
		for _, de := range curDir.Entries {
			if childLayer, ok := reusedExt4ToLayer[de.Ext4Ino]; ok {
				slotMap[de.Name] = childLayer
			}
		}
		desiredSlots[parentLayer] = slotMap
	}

	isDesiredSlot := func(parent layer.Ino, name string, child layer.Ino) bool {
		m, ok := desiredSlots[parent]
		if !ok {
			return false
		}
		want, ok := m[name]
		return ok && want == child
	}

	mutatedDirs := make(map[layer.Ino]bool)

	reusedLayerInos := make([]layer.Ino, 0, len(reusedLayerToExt4))
	for lIno := range reusedLayerToExt4 {
		if lIno != layer.RootIno {
			reusedLayerInos = append(reusedLayerInos, lIno)
		}
	}
	slices.Sort(reusedLayerInos)

	for _, lIno := range reusedLayerInos {
		links := slices.Clone(tracker.inoLinks[lIno])
		if len(links) == 0 {
			continue
		}
		hasDesired := false
		for _, lk := range links {
			if isDesiredSlot(lk.parent, lk.name, lIno) {
				hasDesired = true
				break
			}
		}
		if hasDesired {
			continue
		}
		src := links[0]
		tmpName := tracker.allocTempName(lIno)
		if err := upper.Rename(ctx, src.parent, src.name, layer.RootIno, tmpName); err != nil {
			return nil, err
		}
		tracker.moveLinkLocal(src.parent, src.name, layer.RootIno, tmpName, lIno)
		tracker.stashed[lIno] = tmpName
		tracker.stashNames[tmpName] = struct{}{}
		mutatedDirs[src.parent] = true
		mutatedDirs[layer.RootIno] = true
	}

	type staleEntry struct {
		parent layer.Ino
		name   string
		child  layer.Ino
		kind   layer.Kind
		depth  int
	}
	var stale []staleEntry
	for parent, children := range tracker.dirChildren {
		d := tracker.depthOfDir(parent)
		for name, child := range children {
			if parent == layer.RootIno {
				if _, isStash := tracker.stashNames[name]; isStash {
					continue
				}
			}
			if isDesiredSlot(parent, name, child) {
				continue
			}
			stale = append(stale, staleEntry{
				parent: parent,
				name:   name,
				child:  child,
				kind:   tracker.inoKind[child],
				depth:  d,
			})
		}
	}
	slices.SortFunc(stale, func(a, b staleEntry) int {
		if c := cmp.Compare(b.depth, a.depth); c != 0 {
			return c
		}
		if c := cmp.Compare(boolInt(a.kind == layer.KindDir), boolInt(b.kind == layer.KindDir)); c != 0 {
			return c
		}
		if c := cmp.Compare(a.parent, b.parent); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})

	for _, se := range stale {
		if se.kind == layer.KindDir {
			if err := upper.Rmdir(ctx, se.parent, se.name); err != nil {
				return nil, err
			}
		} else {
			if err := upper.Unlink(ctx, se.parent, se.name); err != nil {
				return nil, err
			}
		}
		tracker.removeLinkLocal(se.parent, se.name, se.child)
		mutatedDirs[se.parent] = true
	}

	placedExt4ToLayer := make(map[uint32]layer.Ino, len(curFS.ByExt4Ino))
	for ext4Ino, lIno := range reusedExt4ToLayer {
		placedExt4ToLayer[ext4Ino] = lIno
	}
	createdLayerInos := make(map[layer.Ino]bool)

	visitedDirs := map[uint32]bool{ext4meta.RootIno: true}
	queue := []*ParsedInode{curFS.Root}

	for len(queue) > 0 {
		curDir := queue[0]
		queue = queue[1:]
		parentLayer := placedExt4ToLayer[curDir.Ext4Ino]

		for _, de := range curDir.Entries {
			child := curFS.ByExt4Ino[de.Ext4Ino]
			if child == nil {
				return nil, fmt.Errorf("%w: missing parsed inode %d", ErrInvalidFormat, de.Ext4Ino)
			}

			if curChild, exists := tracker.dirChildren[parentLayer][de.Name]; exists {
				if curChild != placedExt4ToLayer[child.Ext4Ino] {
					return nil, fmt.Errorf("%w: unexpected existing entry %q in dir %d", ErrInvalidFormat, de.Name, parentLayer)
				}
			} else if existingLayer, placed := placedExt4ToLayer[child.Ext4Ino]; placed {
				if tmpName, isStashed := tracker.stashed[existingLayer]; isStashed {
					if err := upper.Rename(ctx, layer.RootIno, tmpName, parentLayer, de.Name); err != nil {
						return nil, err
					}
					tracker.moveLinkLocal(layer.RootIno, tmpName, parentLayer, de.Name, existingLayer)
					delete(tracker.stashed, existingLayer)
					delete(tracker.stashNames, tmpName)
					mutatedDirs[layer.RootIno] = true
					mutatedDirs[parentLayer] = true
				} else {
					if _, err := upper.Link(ctx, parentLayer, de.Name, existingLayer); err != nil {
						return nil, err
					}
					tracker.addLinkLocal(parentLayer, de.Name, existingLayer, child.Kind)
					mutatedDirs[parentLayer] = true
				}
			} else {
				meta := createMetaFromParsed(child)
				var attr layer.Attr
				switch child.Kind {
				case layer.KindDir:
					attr, err = upper.Mkdir(ctx, parentLayer, de.Name, meta)
				case layer.KindRegular:
					attr, err = upper.CreateFile(ctx, parentLayer, de.Name, meta)
				case layer.KindSymlink:
					attr, err = upper.Symlink(ctx, parentLayer, de.Name, child.SymlinkTarget, meta)
				case layer.KindFIFO, layer.KindChar, layer.KindBlock, layer.KindSocket:
					attr, err = upper.Mknod(ctx, parentLayer, de.Name, child.Kind, meta)
				default:
					return nil, fmt.Errorf("%w: unsupported inode kind %v", ErrInvalidFormat, child.Kind)
				}
				if err != nil {
					return nil, err
				}
				placedExt4ToLayer[child.Ext4Ino] = attr.Ino
				createdLayerInos[attr.Ino] = true
				tracker.addLinkLocal(parentLayer, de.Name, attr.Ino, child.Kind)
				mutatedDirs[parentLayer] = true
			}

			if child.Kind == layer.KindDir && !visitedDirs[child.Ext4Ino] {
				visitedDirs[child.Ext4Ino] = true
				queue = append(queue, child)
			}
		}
	}

	allInodes := make([]*ParsedInode, 0, len(curFS.ByExt4Ino))
	for _, ino := range curFS.ByExt4Ino {
		allInodes = append(allInodes, ino)
	}
	slices.SortFunc(allInodes, func(a, b *ParsedInode) int {
		return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
	})

	var (
		batchWrites  []layer.FileDataWrite
		dirtyRunsBuf []LBARun
	)
	contentWritten := make(map[layer.Ino]bool)
	for _, curIno := range allInodes {
		if curIno.Kind != layer.KindRegular {
			continue
		}
		lIno := placedExt4ToLayer[curIno.Ext4Ino]
		isNew := createdLayerInos[lIno]
		var prev *ext4meta.ManifestEntry
		if !isNew {
			prev = prevByExt4[curIno.Ext4Ino]
		}
		var wrote bool
		batchWrites, wrote = appendRegularFileWrites(
			batchWrites,
			lIno,
			isNew,
			curIno,
			prev,
			curFS,
			snap,
			&dirtyRunsBuf,
		)
		if wrote {
			contentWritten[lIno] = true
		}
	}

	if len(batchWrites) > 0 {
		if err := upper.WriteFilesBatch(ctx, batchWrites); err != nil {
			return nil, err
		}
	}

	metaOrder := slices.Clone(allInodes)
	slices.SortFunc(metaOrder, func(a, b *ParsedInode) int {
		da := maxPathDepth(a.Paths)
		db := maxPathDepth(b.Paths)
		if c := cmp.Compare(db, da); c != 0 {
			return c
		}
		return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
	})

	for _, curIno := range metaOrder {
		lIno := placedExt4ToLayer[curIno.Ext4Ino]
		isNew := createdLayerInos[lIno]
		var prev *ext4meta.ManifestEntry
		if !isNew {
			prev = prevByExt4[curIno.Ext4Ino]
		}

		var prevXattrs map[string][]byte
		if prev != nil {
			prevXattrs = prev.Xattrs
		}
		xattrChanged, err := syncXattrs(ctx, upper, lIno, prevXattrs, curIno.Xattrs)
		if err != nil {
			return nil, err
		}

		needSetAttr := isNew || contentWritten[lIno] || mutatedDirs[lIno] || xattrChanged || attrDiffers(prev, curIno)
		if needSetAttr {
			mode := curIno.Mode
			uid := curIno.UID
			gid := curIno.GID
			rdev := curIno.Rdev
			atime := curIno.Atime
			mtime := curIno.Mtime
			ctime := curIno.Ctime
			in := layer.SetAttrInput{
				Mode:  &mode,
				UID:   &uid,
				GID:   &gid,
				Atime: &atime,
				Mtime: &mtime,
				Ctime: &ctime,
			}
			if curIno.Kind == layer.KindChar || curIno.Kind == layer.KindBlock {
				in.Rdev = &rdev
			}
			if _, err := upper.SetAttr(ctx, lIno, in); err != nil {
				return nil, err
			}
		}
	}

	newEntries := make([]ext4meta.ManifestEntry, 0, len(allInodes))
	for _, curIno := range allInodes {
		lIno := placedExt4ToLayer[curIno.Ext4Ino]
		parentIno := layer.RootIno
		if curIno.Ext4Ino != ext4meta.RootIno && len(curIno.Paths) > 0 {
			parentPath := path.Dir(curIno.Paths[0])
			if pParsed, ok := curFS.ByPath[parentPath]; ok {
				parentIno = placedExt4ToLayer[pParsed.Ext4Ino]
			}
		}

		var dirEntries []layer.DirEntry
		if curIno.Kind == layer.KindDir {
			dirEntries = make([]layer.DirEntry, len(curIno.Entries))
			for i, de := range curIno.Entries {
				dirEntries[i] = layer.DirEntry{
					Name: de.Name,
					Ino:  placedExt4ToLayer[de.Ext4Ino],
					Kind: de.Kind,
				}
			}
		}

		var xattrsCopy map[string][]byte
		if len(curIno.Xattrs) > 0 {
			xattrsCopy = make(map[string][]byte, len(curIno.Xattrs))
			for k, v := range curIno.Xattrs {
				vc := make([]byte, len(v))
				copy(vc, v)
				xattrsCopy[k] = vc
			}
		}

		var ext4Leaves []ext4meta.ExtentLeaf
		if curIno.Kind == layer.KindRegular {
			ext4Leaves = slices.Clone(curIno.Leaves)
		}

		newEntries = append(newEntries, ext4meta.ManifestEntry{
			Ext4Ino:  curIno.Ext4Ino,
			LayerIno: lIno,
			Attr: layer.Attr{
				Ino:   lIno,
				Kind:  curIno.Kind,
				Mode:  curIno.Mode,
				UID:   curIno.UID,
				GID:   curIno.GID,
				Nlink: curIno.Nlink,
				Size:  curIno.Size,
				Rdev:  curIno.Rdev,
				Atime: curIno.Atime,
				Mtime: curIno.Mtime,
				Ctime: curIno.Ctime,
			},
			ParentIno:     parentIno,
			SymlinkTarget: curIno.SymlinkTarget,
			Xattrs:        xattrsCopy,
			Ext4Leaves:    ext4Leaves,
			Entries:       dirEntries,
			Paths:         slices.Clone(curIno.Paths),
		})
	}

	return &ext4meta.BaseManifest{Entries: newEntries}, nil
}

func createMetaFromParsed(ino *ParsedInode) layer.CreateMeta {
	atime := ino.Atime
	mtime := ino.Mtime
	ctime := ino.Ctime
	return layer.CreateMeta{
		Mode:  ino.Mode,
		UID:   ino.UID,
		GID:   ino.GID,
		Rdev:  ino.Rdev,
		Atime: &atime,
		Mtime: &mtime,
		Ctime: &ctime,
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

type byteRange struct {
	off int64
	end int64
}

func appendMergedRange(runs []byteRange, off, end int64) []byteRange {
	if off >= end {
		return runs
	}
	if n := len(runs); n > 0 && runs[n-1].end >= off {
		if end > runs[n-1].end {
			runs[n-1].end = end
		}
		return runs
	}
	return append(runs, byteRange{off: off, end: end})
}

func appendRegularFileWrites(
	dst []layer.FileDataWrite,
	lIno layer.Ino,
	isNew bool,
	curIno *ParsedInode,
	prev *ext4meta.ManifestEntry,
	curFS *ParsedFS,
	snap *FrozenSnapshot,
	dirtyRunsBuf *[]LBARun,
) ([]layer.FileDataWrite, bool) {
	bs := int64(curFS.blockSize)
	bsU64 := curFS.blockSize
	startLen := len(dst)

	if isNew || prev == nil {
		if curIno.Size <= 0 {
			if !isNew && prev == nil {
				dst = append(dst, layer.FileDataWrite{
					Ino:     lIno,
					Offset:  0,
					Size:    0,
					Replace: true,
				})
				return dst, true
			}
			return dst, false
		}
		var written []byteRange
		for _, lf := range curIno.Leaves {
			if lf.Unwritten || lf.Length == 0 {
				continue
			}
			start := int64(lf.LogicalBlock) * bs
			if start >= curIno.Size {
				break
			}
			end := min(int64(uint64(lf.LogicalBlock)+uint64(lf.Length))*bs, curIno.Size)
			written = appendMergedRange(written, start, end)
		}
		if len(written) == 1 && written[0].off == 0 && written[0].end == curIno.Size {
			dst = append(dst, layer.FileDataWrite{
				Ino:     lIno,
				Offset:  0,
				Size:    curIno.Size,
				Reader:  curFS.OpenFile(curIno),
				Replace: true,
			})
			return dst, true
		}
		var maxEnd int64
		for _, r := range written {
			dst = append(dst, layer.FileDataWrite{
				Ino:    lIno,
				Offset: r.off,
				Size:   r.end - r.off,
				Reader: curFS.OpenFileRange(curIno, r.off, r.end-r.off),
			})
			if r.end > maxEnd {
				maxEnd = r.end
			}
		}
		if maxEnd < curIno.Size {
			dst = append(dst, layer.FileDataWrite{
				Ino:      lIno,
				Offset:   curIno.Size,
				Truncate: true,
			})
		}
		return dst, len(dst) > startLen
	}

	prevSize := max(prev.Attr.Size, 0)
	curSize := curIno.Size
	if curSize <= 0 {
		if prevSize > 0 {
			dst = append(dst, layer.FileDataWrite{
				Ino:     lIno,
				Offset:  0,
				Size:    0,
				Replace: true,
			})
			return dst, true
		}
		return dst, false
	}

	totalCurBlocks := (uint64(curSize) + bsU64 - 1) / bsU64
	prevFullBlocks := uint64(prevSize) / bsU64
	prevTotalBlocks := (uint64(prevSize) + bsU64 - 1) / bsU64
	prevLeaves := prev.Ext4Leaves
	curLeaves := curIno.Leaves

	var (
		dirtyData  []byteRange
		punchHoles []byteRange
		pi, ci     int
	)

	for lBlk := uint64(0); lBlk < totalCurBlocks; {
		for pi < len(prevLeaves) && (prevLeaves[pi].Length == 0 || uint64(prevLeaves[pi].LogicalBlock)+uint64(prevLeaves[pi].Length) <= lBlk) {
			pi++
		}
		for ci < len(curLeaves) && (curLeaves[ci].Length == 0 || uint64(curLeaves[ci].LogicalBlock)+uint64(curLeaves[ci].Length) <= lBlk) {
			ci++
		}

		var (
			curWritten bool
			curPhys    uint64
			curSegEnd  uint64
		)
		if ci < len(curLeaves) && uint64(curLeaves[ci].LogicalBlock) <= lBlk {
			lf := curLeaves[ci]
			curWritten = !lf.Unwritten
			curPhys = lf.PhysicalBlock + (lBlk - uint64(lf.LogicalBlock))
			curSegEnd = min(uint64(lf.LogicalBlock)+uint64(lf.Length), totalCurBlocks)
		} else {
			curWritten = false
			if ci < len(curLeaves) {
				curSegEnd = min(uint64(curLeaves[ci].LogicalBlock), totalCurBlocks)
			} else {
				curSegEnd = totalCurBlocks
			}
		}

		var (
			prevWritten bool
			prevPhys    uint64
			prevSegEnd  uint64
		)
		if pi < len(prevLeaves) && uint64(prevLeaves[pi].LogicalBlock) <= lBlk {
			lf := prevLeaves[pi]
			prevWritten = !lf.Unwritten
			prevPhys = lf.PhysicalBlock + (lBlk - uint64(lf.LogicalBlock))
			prevSegEnd = min(uint64(lf.LogicalBlock)+uint64(lf.Length), totalCurBlocks)
		} else {
			prevWritten = false
			if pi < len(prevLeaves) {
				prevSegEnd = min(uint64(prevLeaves[pi].LogicalBlock), totalCurBlocks)
			} else {
				prevSegEnd = totalCurBlocks
			}
		}

		runEnd := min(curSegEnd, prevSegEnd)
		if lBlk < prevFullBlocks && prevFullBlocks < runEnd {
			runEnd = prevFullBlocks
		}
		if lBlk < prevTotalBlocks && prevTotalBlocks < runEnd {
			runEnd = prevTotalBlocks
		}

		step := runEnd - lBlk
		byteStart := int64(lBlk) * bs
		byteEnd := min(int64(runEnd)*bs, curSize)

		prevHasData := lBlk < prevTotalBlocks
		prevCoversCur := false
		if runEnd <= prevFullBlocks {
			prevCoversCur = true
		} else if prevHasData {

			prevValid := prevSize - byteStart
			curValid := byteEnd - byteStart
			prevCoversCur = curValid <= prevValid
		}

		if !curWritten {
			if prevHasData && prevWritten {
				punchHoles = appendMergedRange(punchHoles, byteStart, byteEnd)
			}
		} else {
			if !prevCoversCur || !prevWritten || prevPhys != curPhys {
				dirtyData = appendMergedRange(dirtyData, byteStart, byteEnd)
			} else if snap.IsRangeDirty(curPhys, step) {
				runs := snap.AppendDirtyRuns((*dirtyRunsBuf)[:0], curPhys, step)
				*dirtyRunsBuf = runs
				for _, dr := range runs {
					relStart := dr.StartLBA - curPhys
					dStart := int64(lBlk+relStart) * bs
					dEnd := min(int64(lBlk+relStart+dr.Count)*bs, curSize)
					dirtyData = appendMergedRange(dirtyData, dStart, dEnd)
				}
			}
		}

		lBlk = runEnd
	}

	if len(punchHoles) == 0 && len(dirtyData) == 1 && dirtyData[0].off == 0 && dirtyData[0].end == curSize {
		dst = append(dst, layer.FileDataWrite{
			Ino:     lIno,
			Offset:  0,
			Size:    curSize,
			Reader:  curFS.OpenFile(curIno),
			Replace: true,
		})
		return dst, true
	}

	for _, ph := range punchHoles {
		dst = append(dst, layer.FileDataWrite{
			Ino:       lIno,
			Offset:    ph.off,
			Size:      ph.end - ph.off,
			PunchHole: true,
		})
	}

	var maxWriteEnd int64
	for _, dr := range dirtyData {
		dst = append(dst, layer.FileDataWrite{
			Ino:    lIno,
			Offset: dr.off,
			Size:   dr.end - dr.off,
			Reader: curFS.OpenFileRange(curIno, dr.off, dr.end-dr.off),
		})
		if dr.end > maxWriteEnd {
			maxWriteEnd = dr.end
		}
	}

	projectedSize := max(prevSize, maxWriteEnd)
	if projectedSize != curSize {
		dst = append(dst, layer.FileDataWrite{
			Ino:      lIno,
			Offset:   curSize,
			Truncate: true,
		})
	}

	return dst, len(dst) > startLen
}

func syncXattrs(
	ctx context.Context,
	upper UpperWriter,
	ino layer.Ino,
	prev map[string][]byte,
	cur map[string][]byte,
) (bool, error) {
	changed := false
	if len(prev) > 0 {
		removeKeys := make([]string, 0)
		for k := range prev {
			if _, ok := cur[k]; !ok {
				removeKeys = append(removeKeys, k)
			}
		}
		slices.Sort(removeKeys)
		for _, k := range removeKeys {
			if err := upper.RemoveXattr(ctx, ino, k); err != nil {
				return false, err
			}
			changed = true
		}
	}
	if len(cur) > 0 {
		setKeys := make([]string, 0, len(cur))
		for k, v := range cur {
			if old, ok := prev[k]; !ok || !bytes.Equal(old, v) {
				setKeys = append(setKeys, k)
			}
		}
		slices.Sort(setKeys)
		for _, k := range setKeys {
			if err := upper.SetXattr(ctx, ino, k, cur[k]); err != nil {
				return false, err
			}
			changed = true
		}
	}
	return changed, nil
}

func attrDiffers(prev *ext4meta.ManifestEntry, cur *ParsedInode) bool {
	if prev == nil {
		return true
	}
	if prev.Attr.Mode != cur.Mode ||
		prev.Attr.UID != cur.UID ||
		prev.Attr.GID != cur.GID ||
		prev.Attr.Rdev != cur.Rdev {
		return true
	}
	if !prev.Attr.Atime.Equal(cur.Atime) ||
		!prev.Attr.Mtime.Equal(cur.Mtime) ||
		!prev.Attr.Ctime.Equal(cur.Ctime) {
		return true
	}
	return false
}

func maxPathDepth(paths []string) int {
	best := 0
	for _, p := range paths {
		if p == "/" {
			continue
		}
		d := strings.Count(p, "/")
		if d > best {
			best = d
		}
	}
	return best
}
