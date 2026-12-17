package oci

import (
	"archive/tar"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/starsrc/bowl/internal/layer"
)

const (
	paxXattrPrefix     = "SCHILY.xattr."
	whiteoutPrefix     = ".wh."
	whiteoutOpaque     = ".wh..wh..opq"
	whiteoutMetaPrefix = ".wh..wh."
)

type tarXattr struct {
	Name  string
	Value []byte
}

type deferredDirAttr struct {
	ino   layer.Ino
	depth int
	seq   int
	input layer.SetAttrInput
}

func unpackTarLayer(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	r io.Reader,
	baseUsage Usage,
) (Usage, error) {
	if ctx == nil {
		return Usage{}, ErrNilContext
	}
	if layers == nil {
		return Usage{}, fmt.Errorf("%w: layers store must not be nil", ErrInvalidInput)
	}
	if r == nil {
		return Usage{}, fmt.Errorf("%w: tar reader must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Usage{}, err
	}

	usage := clampUsage(baseUsage)
	tr := tar.NewReader(r)
	touchedInDir := make(map[layer.Ino]map[string]struct{})
	deferredDirs := make(map[layer.Ino]deferredDirAttr)
	deferredSeq := 0

	recordDeferredDir := func(ino layer.Ino, depth int, in layer.SetAttrInput) {
		deferredSeq++
		if prev, ok := deferredDirs[ino]; ok && prev.depth > depth {
			depth = prev.depth
		}
		deferredDirs[ino] = deferredDirAttr{
			ino:   ino,
			depth: depth,
			seq:   deferredSeq,
			input: in,
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			return Usage{}, err
		}

		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return Usage{}, err
			}
			return Usage{}, fmt.Errorf("%w: read tar header: %w", ErrInvalidImage, err)
		}

		switch hdr.Typeflag {
		case tar.TypeXHeader, tar.TypeXGlobalHeader, tar.TypeGNULongName, tar.TypeGNULongLink:
			continue
		}

		parts, isRoot, err := cleanTarPath(hdr.Name)
		if err != nil {
			return Usage{}, err
		}

		mode := uint32(hdr.Mode) & 0o7777
		uid := nonNegativeUint32(hdr.Uid)
		gid := nonNegativeUint32(hdr.Gid)
		atime := nonZeroTimePtr(hdr.AccessTime)
		mtime := nonZeroTimePtr(hdr.ModTime)

		if isRoot {
			if hdr.Typeflag != tar.TypeDir {
				return Usage{}, fmt.Errorf("%w: root entry %q must be a directory", ErrInvalidImage, hdr.Name)
			}
			xattrs, err := extractTarXattrs(hdr)
			if err != nil {
				return Usage{}, err
			}
			if err := applyTarXattrs(ctx, layers, layerID, layer.RootIno, xattrs); err != nil {
				return Usage{}, err
			}
			modeVal := mode
			uidVal := uid
			gidVal := gid
			recordDeferredDir(layer.RootIno, 0, layer.SetAttrInput{
				Mode:  &modeVal,
				UID:   &uidVal,
				GID:   &gidVal,
				Atime: atime,
				Mtime: mtime,
			})
			continue
		}

		parentParts := parts[:len(parts)-1]
		name := parts[len(parts)-1]

		if strings.HasPrefix(name, whiteoutPrefix) {
			if err := handleTarWhiteout(
				ctx,
				layers,
				layerID,
				parentParts,
				name,
				hdr.Name,
				touchedInDir,
				deferredDirs,
				&usage,
			); err != nil {
				return Usage{}, err
			}
			continue
		}

		xattrs, err := extractTarXattrs(hdr)
		if err != nil {
			return Usage{}, err
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			parentIno, err := ensureParentDirs(ctx, layers, layerID, parentParts, touchedInDir, &usage)
			if err != nil {
				return Usage{}, err
			}
			targetIno, err := applyTarDir(
				ctx,
				layers,
				layerID,
				parentIno,
				parts,
				name,
				mode,
				uid,
				gid,
				atime,
				mtime,
				touchedInDir,
				&usage,
			)
			if err != nil {
				return Usage{}, err
			}
			if err := applyTarXattrs(ctx, layers, layerID, targetIno, xattrs); err != nil {
				return Usage{}, err
			}
			modeVal := mode
			uidVal := uid
			gidVal := gid
			recordDeferredDir(targetIno, len(parts), layer.SetAttrInput{
				Mode:  &modeVal,
				UID:   &uidVal,
				GID:   &gidVal,
				Atime: atime,
				Mtime: mtime,
			})

		case tar.TypeReg, tar.TypeRegA:
			parentIno, err := ensureParentDirs(ctx, layers, layerID, parentParts, touchedInDir, &usage)
			if err != nil {
				return Usage{}, err
			}
			if err := removeEntryRecursive(ctx, layers, layerID, parentIno, name, deferredDirs, &usage); err != nil {
				return Usage{}, err
			}
			created, err := layers.CreateFile(ctx, layerID, parentIno, name, layer.CreateMeta{
				Mode:  mode,
				UID:   uid,
				GID:   gid,
				Atime: atime,
				Mtime: mtime,
			})
			if err != nil {
				return Usage{}, err
			}
			usage.Files++
			markTouched(touchedInDir, parentIno, name)

			if hdr.Size > 0 {
				written, err := layers.WriteFile(ctx, layerID, created.Ino, tr)
				if err != nil {
					return Usage{}, err
				}
				usage.Bytes += written
			}
			if err := applyTarXattrs(ctx, layers, layerID, created.Ino, xattrs); err != nil {
				return Usage{}, err
			}
			if hdr.Size > 0 && (atime != nil || mtime != nil) {
				if _, err := layers.SetAttr(ctx, layerID, created.Ino, layer.SetAttrInput{
					Atime: atime,
					Mtime: mtime,
				}); err != nil {
					return Usage{}, err
				}
			}

		case tar.TypeSymlink:
			if hdr.Linkname == "" || !utf8.ValidString(hdr.Linkname) || strings.IndexByte(hdr.Linkname, 0) >= 0 {
				return Usage{}, fmt.Errorf("%w: invalid symlink target %q", ErrInvalidImage, hdr.Linkname)
			}
			parentIno, err := ensureParentDirs(ctx, layers, layerID, parentParts, touchedInDir, &usage)
			if err != nil {
				return Usage{}, err
			}
			if err := removeEntryRecursive(ctx, layers, layerID, parentIno, name, deferredDirs, &usage); err != nil {
				return Usage{}, err
			}
			created, err := layers.Symlink(ctx, layerID, parentIno, name, hdr.Linkname, layer.CreateMeta{
				Mode:  mode,
				UID:   uid,
				GID:   gid,
				Atime: atime,
				Mtime: mtime,
			})
			if err != nil {
				return Usage{}, err
			}
			usage.Files++
			markTouched(touchedInDir, parentIno, name)
			if err := applyTarXattrs(ctx, layers, layerID, created.Ino, xattrs); err != nil {
				return Usage{}, err
			}

		case tar.TypeLink:
			targetParts, targetIsRoot, err := cleanTarPath(hdr.Linkname)
			if err != nil {
				return Usage{}, err
			}
			if targetIsRoot {
				return Usage{}, fmt.Errorf("%w: cannot hardlink root directory", ErrInvalidImage)
			}
			targetAttr, err := layers.ResolvePath(ctx, layerID, "/"+strings.Join(targetParts, "/"), false)
			if err != nil {
				if errors.Is(err, layer.ErrNotFound) || errors.Is(err, layer.ErrLoop) || errors.Is(err, layer.ErrNotDir) {
					return Usage{}, fmt.Errorf("%w: resolve hardlink target %q: %w", ErrInvalidImage, hdr.Linkname, err)
				}
				return Usage{}, err
			}
			if targetAttr.Kind == layer.KindDir {
				return Usage{}, fmt.Errorf("%w: cannot hardlink directory %q", ErrInvalidImage, hdr.Linkname)
			}

			parentIno, err := ensureParentDirs(ctx, layers, layerID, parentParts, touchedInDir, &usage)
			if err != nil {
				return Usage{}, err
			}
			existing, err := layers.Lookup(ctx, layerID, parentIno, name)
			if err == nil {
				if existing.Ino == targetAttr.Ino {
					markTouched(touchedInDir, parentIno, name)
					continue
				}
				if err := removeEntryRecursive(ctx, layers, layerID, parentIno, name, deferredDirs, &usage); err != nil {
					return Usage{}, err
				}
			} else if !errors.Is(err, layer.ErrNotFound) {
				return Usage{}, err
			}

			if _, err := layers.Link(ctx, layerID, parentIno, name, targetAttr.Ino); err != nil {
				return Usage{}, err
			}
			markTouched(touchedInDir, parentIno, name)

		case tar.TypeChar, tar.TypeBlock, tar.TypeFifo:
			var kind layer.Kind
			var rdev uint64
			switch hdr.Typeflag {
			case tar.TypeChar:
				if hdr.Devmajor < 0 || hdr.Devminor < 0 {
					return Usage{}, fmt.Errorf("%w: negative device numbers %d:%d for %q", ErrInvalidImage, hdr.Devmajor, hdr.Devminor, hdr.Name)
				}
				kind = layer.KindChar
				rdev = encodeLinuxDev(hdr.Devmajor, hdr.Devminor)
			case tar.TypeBlock:
				if hdr.Devmajor < 0 || hdr.Devminor < 0 {
					return Usage{}, fmt.Errorf("%w: negative device numbers %d:%d for %q", ErrInvalidImage, hdr.Devmajor, hdr.Devminor, hdr.Name)
				}
				kind = layer.KindBlock
				rdev = encodeLinuxDev(hdr.Devmajor, hdr.Devminor)
			case tar.TypeFifo:
				kind = layer.KindFIFO
			}
			parentIno, err := ensureParentDirs(ctx, layers, layerID, parentParts, touchedInDir, &usage)
			if err != nil {
				return Usage{}, err
			}
			if err := removeEntryRecursive(ctx, layers, layerID, parentIno, name, deferredDirs, &usage); err != nil {
				return Usage{}, err
			}
			created, err := layers.Mknod(ctx, layerID, parentIno, name, kind, layer.CreateMeta{
				Mode:  mode,
				UID:   uid,
				GID:   gid,
				Rdev:  rdev,
				Atime: atime,
				Mtime: mtime,
			})
			if err != nil {
				return Usage{}, err
			}
			usage.Files++
			markTouched(touchedInDir, parentIno, name)
			if err := applyTarXattrs(ctx, layers, layerID, created.Ino, xattrs); err != nil {
				return Usage{}, err
			}

		default:
			return Usage{}, fmt.Errorf("%w: unsupported tar entry type %q for %q", ErrInvalidImage, hdr.Typeflag, hdr.Name)
		}
	}

	if len(deferredDirs) > 0 {
		ordered := make([]deferredDirAttr, 0, len(deferredDirs))
		for _, d := range deferredDirs {
			ordered = append(ordered, d)
		}
		slices.SortFunc(ordered, func(a, b deferredDirAttr) int {
			if c := cmp.Compare(b.depth, a.depth); c != 0 {
				return c
			}
			return cmp.Compare(a.seq, b.seq)
		})
		for _, d := range ordered {
			if _, err := layers.SetAttr(ctx, layerID, d.ino, d.input); err != nil {
				return Usage{}, err
			}
		}
	}

	return clampUsage(usage), nil
}

func cleanTarPath(raw string) ([]string, bool, error) {
	if !utf8.ValidString(raw) {
		return nil, false, fmt.Errorf("%w: tar path is not valid UTF-8", ErrInvalidImage)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return nil, false, fmt.Errorf("%w: tar path contains NUL byte", ErrInvalidImage)
	}

	var parts []string
	for _, seg := range strings.Split(raw, "/") {
		switch seg {
		case "", ".":
			continue
		case "..":
			if len(parts) == 0 {
				return nil, false, fmt.Errorf("%w: tar path %q escapes root", ErrInvalidImage, raw)
			}
			parts = parts[:len(parts)-1]
		default:
			if err := layer.ValidateEntryName(seg); err != nil {
				return nil, false, fmt.Errorf("%w: invalid tar path component %q: %w", ErrInvalidImage, seg, err)
			}
			parts = append(parts, seg)
		}
	}

	if len(parts) == 0 {
		return nil, true, nil
	}
	return parts, false, nil
}

func encodeLinuxDev(major, minor int64) uint64 {
	maj := uint64(major)
	min := uint64(minor)
	return (min & 0xff) |
		((maj & 0xfff) << 8) |
		((min &^ uint64(0xff)) << 12) |
		((maj &^ uint64(0xfff)) << 32)
}

func extractTarXattrs(hdr *tar.Header) ([]tarXattr, error) {
	if hdr == nil || len(hdr.PAXRecords) == 0 {
		return nil, nil
	}
	var out []tarXattr
	for k, v := range hdr.PAXRecords {
		if !strings.HasPrefix(k, paxXattrPrefix) {
			continue
		}
		name := strings.TrimPrefix(k, paxXattrPrefix)
		if err := layer.ValidateXattrName(name); err != nil {
			return nil, fmt.Errorf("%w: invalid xattr name %q: %w", ErrInvalidImage, name, err)
		}
		out = append(out, tarXattr{
			Name:  name,
			Value: []byte(v),
		})
	}
	slices.SortFunc(out, func(a, b tarXattr) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

func applyTarXattrs(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	ino layer.Ino,
	xattrs []tarXattr,
) error {
	for _, xa := range xattrs {
		if err := layers.SetXattr(ctx, layerID, ino, xa.Name, xa.Value); err != nil {
			return err
		}
	}
	return nil
}

func applyTarDir(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	parentIno layer.Ino,
	parts []string,
	name string,
	mode uint32,
	uid uint32,
	gid uint32,
	atime *time.Time,
	mtime *time.Time,
	touchedInDir map[layer.Ino]map[string]struct{},
	usage *Usage,
) (layer.Ino, error) {
	existing, err := layers.Lookup(ctx, layerID, parentIno, name)
	if err == nil {
		switch existing.Kind {
		case layer.KindDir:
			markTouched(touchedInDir, parentIno, name)
			return existing.Ino, nil
		case layer.KindSymlink:
			resolved, rErr := layers.ResolvePath(ctx, layerID, "/"+strings.Join(parts, "/"), true)
			if rErr == nil && resolved.Kind == layer.KindDir {
				markTouched(touchedInDir, parentIno, name)
				return resolved.Ino, nil
			}
			if rErr != nil && !errors.Is(rErr, layer.ErrNotFound) && !errors.Is(rErr, layer.ErrLoop) && !errors.Is(rErr, layer.ErrNotDir) {
				return 0, rErr
			}
			if err := unlinkEntryWithUsage(ctx, layers, layerID, parentIno, name, existing, usage); err != nil {
				return 0, err
			}
		default:
			if err := unlinkEntryWithUsage(ctx, layers, layerID, parentIno, name, existing, usage); err != nil {
				return 0, err
			}
		}
	} else if !errors.Is(err, layer.ErrNotFound) {
		return 0, err
	}

	created, err := layers.Mkdir(ctx, layerID, parentIno, name, layer.CreateMeta{
		Mode:  mode,
		UID:   uid,
		GID:   gid,
		Atime: atime,
		Mtime: mtime,
	})
	if err != nil {
		return 0, err
	}
	usage.Files++
	markTouched(touchedInDir, parentIno, name)
	return created.Ino, nil
}

func handleTarWhiteout(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	parentParts []string,
	name string,
	rawName string,
	touchedInDir map[layer.Ino]map[string]struct{},
	deferredDirs map[layer.Ino]deferredDirAttr,
	usage *Usage,
) error {
	if name != whiteoutOpaque && strings.HasPrefix(name, whiteoutMetaPrefix) {
		return nil
	}

	parentIno, exists, err := resolveExistingDir(ctx, layers, layerID, parentParts)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}

	if name == whiteoutOpaque {
		return pruneUntouchedEntries(ctx, layers, layerID, parentIno, touchedInDir, deferredDirs, usage)
	}

	target := strings.TrimPrefix(name, whiteoutPrefix)
	if err := layer.ValidateEntryName(target); err != nil {
		return fmt.Errorf("%w: invalid whiteout target %q in %q: %w", ErrInvalidImage, target, rawName, err)
	}
	if _, ok := touchedInDir[parentIno][target]; ok {
		attr, err := layers.Lookup(ctx, layerID, parentIno, target)
		if err != nil {
			if errors.Is(err, layer.ErrNotFound) {
				return nil
			}
			return err
		}
		if attr.Kind == layer.KindDir {
			return pruneUntouchedEntries(ctx, layers, layerID, attr.Ino, touchedInDir, deferredDirs, usage)
		}
		return nil
	}
	return removeEntryRecursive(ctx, layers, layerID, parentIno, target, deferredDirs, usage)
}

func pruneUntouchedEntries(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	dirIno layer.Ino,
	touchedInDir map[layer.Ino]map[string]struct{},
	deferredDirs map[layer.Ino]deferredDirAttr,
	usage *Usage,
) error {
	entries, err := layers.ReadDir(ctx, layerID, dirIno)
	if err != nil {
		return err
	}
	touched := touchedInDir[dirIno]
	for _, entry := range entries {
		if _, ok := touched[entry.Name]; ok {
			if entry.Kind == layer.KindDir {
				if err := pruneUntouchedEntries(ctx, layers, layerID, entry.Ino, touchedInDir, deferredDirs, usage); err != nil {
					return err
				}
			}
			continue
		}
		if err := removeEntryRecursive(ctx, layers, layerID, dirIno, entry.Name, deferredDirs, usage); err != nil {
			return err
		}
	}
	return nil
}

func resolveExistingDir(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	dirParts []string,
) (layer.Ino, bool, error) {
	curIno := layer.RootIno
	for i, comp := range dirParts {
		attr, err := layers.Lookup(ctx, layerID, curIno, comp)
		if err != nil {
			if errors.Is(err, layer.ErrNotFound) {
				return 0, false, nil
			}
			return 0, false, err
		}
		switch attr.Kind {
		case layer.KindDir:
			curIno = attr.Ino
		case layer.KindSymlink:
			resolved, rErr := layers.ResolvePath(ctx, layerID, "/"+strings.Join(dirParts[:i+1], "/"), true)
			if rErr != nil {
				if errors.Is(rErr, layer.ErrNotFound) {
					return 0, false, nil
				}
				if errors.Is(rErr, layer.ErrLoop) || errors.Is(rErr, layer.ErrNotDir) {
					return 0, false, fmt.Errorf("%w: resolve parent symlink %q: %w", ErrInvalidImage, strings.Join(dirParts[:i+1], "/"), rErr)
				}
				return 0, false, rErr
			}
			if resolved.Kind != layer.KindDir {
				return 0, false, fmt.Errorf("%w: parent %q is not a directory", ErrInvalidImage, strings.Join(dirParts[:i+1], "/"))
			}
			curIno = resolved.Ino
		default:
			return 0, false, fmt.Errorf("%w: parent %q is not a directory", ErrInvalidImage, strings.Join(dirParts[:i+1], "/"))
		}
	}
	return curIno, true, nil
}

func ensureParentDirs(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	dirParts []string,
	touchedInDir map[layer.Ino]map[string]struct{},
	usage *Usage,
) (layer.Ino, error) {
	curIno := layer.RootIno
	for i, comp := range dirParts {
		attr, err := layers.Lookup(ctx, layerID, curIno, comp)
		if err != nil {
			if !errors.Is(err, layer.ErrNotFound) {
				return 0, err
			}
			created, mkErr := layers.Mkdir(ctx, layerID, curIno, comp, layer.CreateMeta{
				Mode: 0o755,
			})
			if mkErr != nil {
				return 0, mkErr
			}
			usage.Files++
			markTouched(touchedInDir, curIno, comp)
			curIno = created.Ino
			continue
		}
		switch attr.Kind {
		case layer.KindDir:
			markTouched(touchedInDir, curIno, comp)
			curIno = attr.Ino
		case layer.KindSymlink:
			resolved, rErr := layers.ResolvePath(ctx, layerID, "/"+strings.Join(dirParts[:i+1], "/"), true)
			if rErr != nil {
				if errors.Is(rErr, layer.ErrNotFound) || errors.Is(rErr, layer.ErrLoop) || errors.Is(rErr, layer.ErrNotDir) {
					return 0, fmt.Errorf("%w: resolve parent symlink %q: %w", ErrInvalidImage, strings.Join(dirParts[:i+1], "/"), rErr)
				}
				return 0, rErr
			}
			if resolved.Kind != layer.KindDir {
				return 0, fmt.Errorf("%w: parent %q is not a directory", ErrInvalidImage, strings.Join(dirParts[:i+1], "/"))
			}
			markTouched(touchedInDir, curIno, comp)
			curIno = resolved.Ino
		default:
			return 0, fmt.Errorf("%w: parent %q is not a directory", ErrInvalidImage, strings.Join(dirParts[:i+1], "/"))
		}
	}
	return curIno, nil
}

func removeEntryRecursive(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	parentIno layer.Ino,
	name string,
	deferredDirs map[layer.Ino]deferredDirAttr,
	usage *Usage,
) error {
	attr, err := layers.Lookup(ctx, layerID, parentIno, name)
	if err != nil {
		if errors.Is(err, layer.ErrNotFound) {
			return nil
		}
		return err
	}

	if attr.Kind == layer.KindDir {
		entries, err := layers.ReadDir(ctx, layerID, attr.Ino)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := removeEntryRecursive(ctx, layers, layerID, attr.Ino, entry.Name, deferredDirs, usage); err != nil {
				return err
			}
		}
		if err := layers.Rmdir(ctx, layerID, parentIno, name); err != nil {
			return err
		}
		delete(deferredDirs, attr.Ino)
		usage.Files--
		*usage = clampUsage(*usage)
		return nil
	}

	return unlinkEntryWithUsage(ctx, layers, layerID, parentIno, name, attr, usage)
}

func unlinkEntryWithUsage(
	ctx context.Context,
	layers layer.Store,
	layerID layer.LayerID,
	parentIno layer.Ino,
	name string,
	attr layer.Attr,
	usage *Usage,
) error {
	if err := layers.Unlink(ctx, layerID, parentIno, name); err != nil {
		return err
	}
	if attr.Nlink <= 1 {
		usage.Files--
		if attr.Kind == layer.KindRegular {
			usage.Bytes -= attr.Size
		}
		*usage = clampUsage(*usage)
	}
	return nil
}

func markTouched(touchedInDir map[layer.Ino]map[string]struct{}, dirIno layer.Ino, name string) {
	m, ok := touchedInDir[dirIno]
	if !ok {
		m = make(map[string]struct{})
		touchedInDir[dirIno] = m
	}
	m[name] = struct{}{}
}

func clampUsage(u Usage) Usage {
	if u.Bytes < 0 {
		u.Bytes = 0
	}
	if u.Files < 0 {
		u.Files = 0
	}
	return u
}

func nonNegativeUint32(v int) uint32 {
	if v <= 0 {
		return 0
	}
	return uint32(v)
}

func nonZeroTimePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}
