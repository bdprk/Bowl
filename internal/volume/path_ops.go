package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/starsrc/bowl/internal/layer"
)

const (
	defaultFileMode uint32 = 0o644
	defaultDirMode  uint32 = 0o755
)

func (s *pgStore) StatPath(ctx context.Context, volID VolumeID, ref, p string) (layer.Attr, error) {
	if ctx == nil {
		return layer.Attr{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return layer.Attr{}, err
	}
	if err := validateRefInput(ref); err != nil {
		return layer.Attr{}, err
	}
	cleanPath, err := NormalizePath(p)
	if err != nil {
		return layer.Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return layer.Attr{}, err
	}

	commit, err := s.ResolveRef(ctx, volID, ref)
	if err != nil {
		return layer.Attr{}, err
	}
	attr, err := s.layers.ResolvePath(ctx, commit.LayerID, cleanPath, false)
	if err != nil {
		return layer.Attr{}, mapLayerErr(err)
	}
	return attr, nil
}

func (s *pgStore) ReadDir(ctx context.Context, volID VolumeID, ref, p string) ([]layer.DirEntry, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(ref); err != nil {
		return nil, err
	}
	cleanPath, err := NormalizePath(p)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	commit, err := s.ResolveRef(ctx, volID, ref)
	if err != nil {
		return nil, err
	}
	attr, err := s.layers.ResolvePath(ctx, commit.LayerID, cleanPath, true)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	if attr.Kind != layer.KindDir {
		return nil, fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrNotDir)
	}
	entries, err := s.layers.ReadDir(ctx, commit.LayerID, attr.Ino)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	return entries, nil
}

func (s *pgStore) ReadFile(ctx context.Context, volID VolumeID, ref, p string) ([]byte, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(ref); err != nil {
		return nil, err
	}
	cleanPath, err := NormalizePath(p)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	commit, err := s.ResolveRef(ctx, volID, ref)
	if err != nil {
		return nil, err
	}
	attr, err := s.layers.ResolvePath(ctx, commit.LayerID, cleanPath, true)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	if attr.Kind == layer.KindDir {
		return nil, fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrIsDir)
	}
	if attr.Kind != layer.KindRegular {
		return nil, fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrNotRegular)
	}
	if attr.Size == 0 {
		return []byte{}, nil
	}

	buf := make([]byte, attr.Size)
	var off int64
	for off < attr.Size {
		n, err := s.layers.ReadAt(ctx, commit.LayerID, attr.Ino, buf[off:], off)
		off += int64(n)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, mapLayerErr(err)
		}
		if n == 0 {
			break
		}
	}
	return buf[:off], nil
}

func (s *pgStore) WriteFile(ctx context.Context, volID VolumeID, branch, p string, data []byte, opts WritePathOptions) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Commit{}, err
	}
	cleanPath, err := NormalizePath(p)
	if err != nil {
		return Commit{}, err
	}
	if cleanPath == "/" {
		return Commit{}, fmt.Errorf("%w: cannot write file at root path \"/\"", ErrInvalidInput)
	}
	mode := opts.Mode
	if mode == 0 {
		mode = defaultFileMode
	}
	if mode > 0o7777 {
		return Commit{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, mode)
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	upper, err := s.openUpperOnBranch(ctx, volID, branch)
	if err != nil {
		return Commit{}, err
	}
	defer func() {
		_ = upper.Close(context.Background())
	}()

	parentIno, fileName, err := ensureParentDirs(ctx, upper, cleanPath)
	if err != nil {
		return Commit{}, err
	}

	attr, err := upper.Lookup(ctx, parentIno, fileName)
	if errors.Is(err, layer.ErrNotFound) {
		attr, err = upper.CreateFile(ctx, parentIno, fileName, layer.CreateMeta{Mode: mode})
		if err != nil {
			return Commit{}, mapLayerErr(err)
		}
	} else if err != nil {
		return Commit{}, mapLayerErr(err)
	} else {
		if attr.Kind == layer.KindDir {
			return Commit{}, fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrIsDir)
		}
		if attr.Kind != layer.KindRegular {
			return Commit{}, fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrNotRegular)
		}
		if opts.Mode != 0 && attr.Mode != mode {
			m := mode
			if _, err := upper.SetAttr(ctx, attr.Ino, layer.SetAttrInput{Mode: &m}); err != nil {
				return Commit{}, mapLayerErr(err)
			}
		}
	}

	if _, err := upper.WriteFile(ctx, attr.Ino, bytes.NewReader(data)); err != nil {
		return Commit{}, mapLayerErr(err)
	}

	return s.Commit(ctx, volID, branch, upper, CommitOptions{
		Message: opts.Message,
		Author:  opts.Author,
	})
}

func (s *pgStore) DeletePath(ctx context.Context, volID VolumeID, branch, p string, opts WritePathOptions) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Commit{}, err
	}
	cleanPath, err := NormalizePath(p)
	if err != nil {
		return Commit{}, err
	}
	if cleanPath == "/" {
		return Commit{}, fmt.Errorf("%w: cannot delete root path \"/\"", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	upper, err := s.openUpperOnBranch(ctx, volID, branch)
	if err != nil {
		return Commit{}, err
	}
	defer func() {
		_ = upper.Close(context.Background())
	}()

	parts := strings.Split(cleanPath[1:], "/")
	parentIno := layer.RootIno
	for _, dirName := range parts[:len(parts)-1] {
		attr, err := upper.Lookup(ctx, parentIno, dirName)
		if err != nil {
			return Commit{}, mapLayerErr(err)
		}
		if attr.Kind != layer.KindDir {
			return Commit{}, fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrNotDir)
		}
		parentIno = attr.Ino
	}

	targetName := parts[len(parts)-1]
	targetAttr, err := upper.Lookup(ctx, parentIno, targetName)
	if err != nil {
		return Commit{}, mapLayerErr(err)
	}

	if err := removeEntryRecursive(ctx, upper, parentIno, targetName, targetAttr); err != nil {
		return Commit{}, err
	}

	return s.Commit(ctx, volID, branch, upper, CommitOptions{
		Message: opts.Message,
		Author:  opts.Author,
	})
}

func ensureParentDirs(ctx context.Context, upper *Upper, cleanPath string) (layer.Ino, string, error) {
	parts := strings.Split(cleanPath[1:], "/")
	curIno := layer.RootIno
	for _, dirName := range parts[:len(parts)-1] {
		attr, err := upper.Lookup(ctx, curIno, dirName)
		if err == nil {
			if attr.Kind != layer.KindDir {
				return 0, "", fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrNotDir)
			}
			curIno = attr.Ino
			continue
		}
		if !errors.Is(err, layer.ErrNotFound) {
			return 0, "", mapLayerErr(err)
		}
		attr, err = upper.Mkdir(ctx, curIno, dirName, layer.CreateMeta{Mode: defaultDirMode})
		if err != nil {
			return 0, "", mapLayerErr(err)
		}
		curIno = attr.Ino
	}
	return curIno, parts[len(parts)-1], nil
}

func removeEntryRecursive(ctx context.Context, upper *Upper, parentIno layer.Ino, name string, attr layer.Attr) error {
	if attr.Kind != layer.KindDir {
		return mapLayerErr(upper.Unlink(ctx, parentIno, name))
	}
	entries, err := upper.ReadDir(ctx, attr.Ino)
	if err != nil {
		return mapLayerErr(err)
	}
	for _, entry := range entries {
		childAttr := layer.Attr{Ino: entry.Ino, Kind: entry.Kind}
		if err := removeEntryRecursive(ctx, upper, attr.Ino, entry.Name, childAttr); err != nil {
			return err
		}
	}
	return mapLayerErr(upper.Rmdir(ctx, parentIno, name))
}
