package layercache

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/layercache/ext4meta"
	"github.com/starsrc/bowl/internal/layercache/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

func (s *pgStore) Build(ctx context.Context, req BuildRequest) (Entry, BuildStats, error) {
	if ctx == nil {
		return Entry{}, BuildStats{}, ErrNilContext
	}
	if err := layer.ValidateLayerID(req.LayerID); err != nil {
		return Entry{}, BuildStats{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if req.ParentLayerID != "" {
		if err := layer.ValidateLayerID(req.ParentLayerID); err != nil {
			return Entry{}, BuildStats{}, fmt.Errorf("%w: parent layer id: %w", ErrInvalidInput, err)
		}
	}
	if req.DiskSizeBytes < 0 {
		return Entry{}, BuildStats{}, fmt.Errorf("%w: negative disk size %d", ErrInvalidInput, req.DiskSizeBytes)
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, BuildStats{}, err
	}

	requestedDiskSize := req.DiskSizeBytes
	if requestedDiskSize == 0 {
		requestedDiskSize = s.defaultExt4DiskSize
	}
	alignedDiskSize := ext4meta.AlignDiskSize(requestedDiskSize)

	unlock := s.acquireBuildLock(req.LayerID)
	defer unlock()

	if err := ctx.Err(); err != nil {
		return Entry{}, BuildStats{}, err
	}

	if existingRow, err := s.queries.GetEntry(ctx, string(req.LayerID)); err == nil {
		entry, convErr := entryFromRow(existingRow)
		if convErr != nil {
			return Entry{}, BuildStats{}, convErr
		}
		return entry, statsFromEntry(entry, BuildModeHit), nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Entry{}, BuildStats{}, err
	}

	if req.ParentLayerID != "" && req.ParentLayerID != req.LayerID {
		parentRow, err := s.queries.GetEntry(ctx, string(req.ParentLayerID))
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return Entry{}, BuildStats{}, err
		}
		if err == nil {
			parentEntry, convErr := entryFromRow(parentRow)
			if convErr != nil {
				return Entry{}, BuildStats{}, convErr
			}

			delta, deltaErr := s.layers.ExportTreeDelta(ctx, req.ParentLayerID, req.LayerID)
			if deltaErr != nil {
				if !errors.Is(deltaErr, layer.ErrNotFound) && !errors.Is(deltaErr, layer.ErrNotSealed) {
					return Entry{}, BuildStats{}, deltaErr
				}
			} else if delta.SameTree {
				if parentEntry.Ext4DiskSizeBytes == alignedDiskSize {
					entry, stats, ok, err := s.tryBuildFullShare(ctx, req, alignedDiskSize)
					if err != nil {
						return Entry{}, BuildStats{}, err
					}
					if ok {
						return entry, stats, nil
					}
				} else {
					entry, stats, ok, err := s.tryBuildSharedRaw(ctx, req, parentEntry, alignedDiskSize)
					if err != nil {
						return Entry{}, BuildStats{}, err
					}
					if ok {
						return entry, stats, nil
					}
				}
			} else {
				parentInodes, readErr := s.readRawTreeFromExtents(ctx, parentEntry.RawMetaExtents)
				if readErr != nil {
					if !errors.Is(readErr, objectstore.ErrNotFound) {
						return Entry{}, BuildStats{}, readErr
					}
				} else {
					merged, mergeErr := applyTreeDelta(parentInodes, delta)
					if mergeErr != nil {
						return Entry{}, BuildStats{}, mergeErr
					}
					return s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, merged, BuildModeIncremental)
				}
			}
		}
	}

	inodes, err := s.layers.ExportTree(ctx, req.LayerID)
	if err != nil {
		return Entry{}, BuildStats{}, err
	}
	return s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, inodes, BuildModeFull)
}

func (s *pgStore) tryBuildFullShare(ctx context.Context, req BuildRequest, alignedDiskSize int64) (Entry, BuildStats, bool, error) {
	nowNS := s.nowNS()
	var (
		result         Entry
		mode           BuildMode
		parentVanished bool
	)

	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		parentRow, err := q.GetEntryForShare(ctx, string(req.ParentLayerID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				parentVanished = true
				return nil
			}
			return err
		}
		if parentRow.Ext4DiskSizeBytes != alignedDiskSize {
			parentVanished = true
			return nil
		}

		parentEntry, err := entryFromRow(parentRow)
		if err != nil {
			return err
		}

		inserted, err := q.InsertEntry(ctx, sqlcgen.InsertEntryParams{
			LayerID:                 string(req.LayerID),
			ParentLayerID:           string(req.ParentLayerID),
			FormatVersion:           parentRow.FormatVersion,
			Ext4DiskSizeBytes:       parentRow.Ext4DiskSizeBytes,
			RawMetaExtents:          parentRow.RawMetaExtents,
			RawMetaBytes:            parentRow.RawMetaBytes,
			RawMetaCompressedBytes:  parentRow.RawMetaCompressedBytes,
			Ext4MetaExtents:         parentRow.Ext4MetaExtents,
			Ext4MetaBytes:           parentRow.Ext4MetaBytes,
			Ext4MetaCompressedBytes: parentRow.Ext4MetaCompressedBytes,
			InodeCount:              parentRow.InodeCount,
			CreatedAtNs:             nowNS,
		})
		if err != nil {
			return err
		}
		if inserted == 0 {
			existing, err := q.GetEntry(ctx, string(req.LayerID))
			if err != nil {
				return err
			}
			result, err = entryFromRow(existing)
			if err != nil {
				return err
			}
			mode = BuildModeHit
			return nil
		}

		keys := entryObjectKeys(parentEntry.RawMetaExtents, parentEntry.Ext4MetaExtents)
		if err := incObjectRefsForKeys(ctx, q, keys); err != nil {
			return err
		}

		result = Entry{
			LayerID:                 req.LayerID,
			ParentLayerID:           req.ParentLayerID,
			FormatVersion:           parentRow.FormatVersion,
			Ext4DiskSizeBytes:       parentRow.Ext4DiskSizeBytes,
			RawMetaExtents:          parentEntry.RawMetaExtents,
			RawMetaBytes:            parentRow.RawMetaBytes,
			RawMetaCompressedBytes:  parentRow.RawMetaCompressedBytes,
			Ext4MetaExtents:         parentEntry.Ext4MetaExtents,
			Ext4MetaBytes:           parentRow.Ext4MetaBytes,
			Ext4MetaCompressedBytes: parentRow.Ext4MetaCompressedBytes,
			InodeCount:              parentRow.InodeCount,
			CreatedAt:               nsToTime(nowNS),
		}
		mode = BuildModeShared
		return nil
	})
	if err != nil {
		return Entry{}, BuildStats{}, false, err
	}
	if parentVanished {
		return Entry{}, BuildStats{}, false, nil
	}
	return result, statsFromEntry(result, mode), true, nil
}

func (s *pgStore) tryBuildSharedRaw(ctx context.Context, req BuildRequest, parentEntry Entry, alignedDiskSize int64) (Entry, BuildStats, bool, error) {
	parentInodes, err := s.readRawTreeFromExtents(ctx, parentEntry.RawMetaExtents)
	if err != nil {
		if errors.Is(err, objectstore.ErrNotFound) {
			return Entry{}, BuildStats{}, false, nil
		}
		return Entry{}, BuildStats{}, false, err
	}

	bundle, err := ext4meta.SynthesizeBundle(parentInodes, alignedDiskSize)
	if err != nil {
		return Entry{}, BuildStats{}, false, err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeExt4Bundle(bundle)
	if err != nil {
		return Entry{}, BuildStats{}, false, err
	}
	ext4Extents, err := s.objects.Put(ctx, bytes.NewReader(ext4Compressed))
	if err != nil {
		return Entry{}, BuildStats{}, false, err
	}
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		cleanupPutObjects(s.objects, ext4Extents)
		return Entry{}, BuildStats{}, false, err
	}

	nowNS := s.nowNS()
	var (
		result         Entry
		mode           BuildMode
		parentVanished bool
		raced          bool
	)

	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		parentRow, err := q.GetEntryForShare(ctx, string(req.ParentLayerID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				parentVanished = true
				return nil
			}
			return err
		}
		sharedRawExtents, err := unmarshalObjectExtents(parentRow.RawMetaExtents)
		if err != nil {
			return err
		}

		inserted, err := q.InsertEntry(ctx, sqlcgen.InsertEntryParams{
			LayerID:                 string(req.LayerID),
			ParentLayerID:           string(req.ParentLayerID),
			FormatVersion:           FormatVersion,
			Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
			RawMetaExtents:          parentRow.RawMetaExtents,
			RawMetaBytes:            parentRow.RawMetaBytes,
			RawMetaCompressedBytes:  parentRow.RawMetaCompressedBytes,
			Ext4MetaExtents:         ext4ExtentsJSON,
			Ext4MetaBytes:           ext4Bytes,
			Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
			InodeCount:              parentRow.InodeCount,
			CreatedAtNs:             nowNS,
		})
		if err != nil {
			return err
		}
		if inserted == 0 {
			existing, err := q.GetEntry(ctx, string(req.LayerID))
			if err != nil {
				return err
			}
			result, err = entryFromRow(existing)
			if err != nil {
				return err
			}
			mode = BuildModeHit
			raced = true
			return nil
		}

		keys := entryObjectKeys(sharedRawExtents, ext4Extents)
		if err := incObjectRefsForKeys(ctx, q, keys); err != nil {
			return err
		}

		result = Entry{
			LayerID:                 req.LayerID,
			ParentLayerID:           req.ParentLayerID,
			FormatVersion:           FormatVersion,
			Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
			RawMetaExtents:          sharedRawExtents,
			RawMetaBytes:            parentRow.RawMetaBytes,
			RawMetaCompressedBytes:  parentRow.RawMetaCompressedBytes,
			Ext4MetaExtents:         ext4Extents,
			Ext4MetaBytes:           ext4Bytes,
			Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
			InodeCount:              parentRow.InodeCount,
			CreatedAt:               nsToTime(nowNS),
		}
		mode = BuildModeSharedRaw
		return nil
	})
	if err != nil {
		cleanupPutObjects(s.objects, ext4Extents)
		return Entry{}, BuildStats{}, false, err
	}
	if parentVanished {
		cleanupPutObjects(s.objects, ext4Extents)
		return Entry{}, BuildStats{}, false, nil
	}
	if raced {
		cleanupPutObjects(s.objects, ext4Extents)
	}
	return result, statsFromEntry(result, mode), true, nil
}

func (s *pgStore) buildAndPersistFromInodes(
	ctx context.Context,
	req BuildRequest,
	alignedDiskSize int64,
	inodes []layer.ExportedInode,
	buildMode BuildMode,
) (Entry, BuildStats, error) {
	rawCompressed, rawBytes, err := ext4meta.EncodeRawTree(inodes)
	if err != nil {
		return Entry{}, BuildStats{}, err
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, alignedDiskSize)
	if err != nil {
		return Entry{}, BuildStats{}, err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeExt4Bundle(bundle)
	if err != nil {
		return Entry{}, BuildStats{}, err
	}

	rawExtents, err := s.objects.Put(ctx, bytes.NewReader(rawCompressed))
	if err != nil {
		return Entry{}, BuildStats{}, err
	}
	ext4Extents, err := s.objects.Put(ctx, bytes.NewReader(ext4Compressed))
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents)
		return Entry{}, BuildStats{}, err
	}

	rawExtentsJSON, err := marshalObjectExtents(rawExtents)
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
		return Entry{}, BuildStats{}, err
	}
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
		return Entry{}, BuildStats{}, err
	}

	nowNS := s.nowNS()
	var (
		result Entry
		mode   = buildMode
		raced  bool
	)

	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		inserted, err := q.InsertEntry(ctx, sqlcgen.InsertEntryParams{
			LayerID:                 string(req.LayerID),
			ParentLayerID:           string(req.ParentLayerID),
			FormatVersion:           FormatVersion,
			Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
			RawMetaExtents:          rawExtentsJSON,
			RawMetaBytes:            rawBytes,
			RawMetaCompressedBytes:  int64(len(rawCompressed)),
			Ext4MetaExtents:         ext4ExtentsJSON,
			Ext4MetaBytes:           ext4Bytes,
			Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
			InodeCount:              int64(len(inodes)),
			CreatedAtNs:             nowNS,
		})
		if err != nil {
			return err
		}
		if inserted == 0 {
			existing, err := q.GetEntry(ctx, string(req.LayerID))
			if err != nil {
				return err
			}
			result, err = entryFromRow(existing)
			if err != nil {
				return err
			}
			mode = BuildModeHit
			raced = true
			return nil
		}

		keys := entryObjectKeys(rawExtents, ext4Extents)
		if err := incObjectRefsForKeys(ctx, q, keys); err != nil {
			return err
		}

		result = Entry{
			LayerID:                 req.LayerID,
			ParentLayerID:           req.ParentLayerID,
			FormatVersion:           FormatVersion,
			Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
			RawMetaExtents:          rawExtents,
			RawMetaBytes:            rawBytes,
			RawMetaCompressedBytes:  int64(len(rawCompressed)),
			Ext4MetaExtents:         ext4Extents,
			Ext4MetaBytes:           ext4Bytes,
			Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
			InodeCount:              int64(len(inodes)),
			CreatedAt:               nsToTime(nowNS),
		}
		return nil
	})
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
		return Entry{}, BuildStats{}, err
	}
	if raced {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
	}
	return result, statsFromEntry(result, mode), nil
}

func applyTreeDelta(parentInodes []layer.ExportedInode, delta layer.TreeDelta) ([]layer.ExportedInode, error) {
	byIno := make(map[layer.Ino]layer.ExportedInode, len(parentInodes)+len(delta.Upserted))
	for _, ino := range parentInodes {
		byIno[ino.Attr.Ino] = ino
	}
	for _, delIno := range delta.DeletedInos {
		delete(byIno, delIno)
	}
	for _, up := range delta.Upserted {
		byIno[up.Attr.Ino] = up
	}

	for _, up := range delta.Upserted {
		if up.Attr.Kind != layer.KindDir || len(up.Entries) == 0 {
			continue
		}
		resolved := slices.Clone(up.Entries)
		for i := range resolved {
			child, ok := byIno[resolved[i].Ino]
			if !ok {
				return nil, fmt.Errorf("%w: dir ino %d references missing child ino %d", ErrIntegrityMismatch, up.Attr.Ino, resolved[i].Ino)
			}
			resolved[i].Kind = child.Attr.Kind
		}
		up.Entries = resolved
		byIno[up.Attr.Ino] = up
	}

	out := make([]layer.ExportedInode, 0, len(byIno))
	for _, ino := range byIno {
		out = append(out, ino)
	}
	slices.SortFunc(out, func(a, b layer.ExportedInode) int {
		return cmp.Compare(a.Attr.Ino, b.Attr.Ino)
	})
	return out, nil
}
