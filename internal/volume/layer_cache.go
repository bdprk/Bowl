package volume

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	layerCacheFormatVersion int32 = 1
	pendingSweepBatchSize         = 256
	objectCleanupTimeout          = 10 * time.Second
)

type LayerCacheBuildMode string

const (
	LayerCacheBuildModeHit         LayerCacheBuildMode = "hit"
	LayerCacheBuildModeShared      LayerCacheBuildMode = "shared"
	LayerCacheBuildModeSharedRaw   LayerCacheBuildMode = "shared_raw"
	LayerCacheBuildModeIncremental LayerCacheBuildMode = "incremental"
	LayerCacheBuildModeFull        LayerCacheBuildMode = "full"
)

type layerCacheEntry struct {
	LayerID                 layer.LayerID
	ParentLayerID           layer.LayerID
	FormatVersion           int32
	Ext4DiskSizeBytes       int64
	RawMetaExtents          []objectstore.Extent
	RawMetaBytes            int64
	RawMetaCompressedBytes  int64
	Ext4MetaExtents         []objectstore.Extent
	Ext4MetaBytes           int64
	Ext4MetaCompressedBytes int64
	InodeCount              int64
	CreatedAt               time.Time
}

type LayerCacheBuildRequest struct {
	LayerID       layer.LayerID
	ParentLayerID layer.LayerID
	DiskSizeBytes int64
}

type LayerCacheBuildStats struct {
	LayerID                 layer.LayerID
	Mode                    LayerCacheBuildMode
	InodeCount              int64
	RawMetaBytes            int64
	RawMetaCompressedBytes  int64
	Ext4MetaBytes           int64
	Ext4MetaCompressedBytes int64
	Ext4DiskSizeBytes       int64
}

type buildLockEntry struct {
	mu   sync.Mutex
	refs int
}

type errCaptureReader struct {
	r   io.Reader
	err error
}

func (e *errCaptureReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && e.err == nil {
		e.err = err
	}
	return n, err
}

func (s *pgStore) acquireBuildLock(id layer.LayerID) func() {
	s.buildMu.Lock()
	entry, ok := s.buildLocks[id]
	if !ok {
		entry = &buildLockEntry{}
		s.buildLocks[id] = entry
	}
	entry.refs++
	s.buildMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.buildMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(s.buildLocks, id)
		}
		s.buildMu.Unlock()
	}
}

func (s *pgStore) getLayerCache(ctx context.Context, layerID layer.LayerID) (layerCacheEntry, error) {
	if ctx == nil {
		return layerCacheEntry{}, ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return layerCacheEntry{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return layerCacheEntry{}, err
	}
	row, err := s.queries.GetLayerCacheEntry(ctx, string(layerID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return layerCacheEntry{}, ErrNotFound
		}
		return layerCacheEntry{}, err
	}
	return layerCacheEntryFromRow(row)
}

func (s *pgStore) LoadRawTree(ctx context.Context, layerID layer.LayerID) ([]layer.ExportedInode, error) {
	entry, err := s.getLayerCache(ctx, layerID)
	if err != nil {
		return nil, err
	}
	return s.readRawTreeFromExtents(ctx, entry.RawMetaExtents)
}

func (s *pgStore) loadExt4Meta(ctx context.Context, layerID layer.LayerID) (*ext4meta.Bundle, error) {
	entry, err := s.getLayerCache(ctx, layerID)
	if err != nil {
		return nil, err
	}
	return s.readExt4BundleFromExtents(ctx, entry.Ext4MetaExtents)
}

func (s *pgStore) readRawTreeFromExtents(ctx context.Context, extents []objectstore.Extent) ([]layer.ExportedInode, error) {
	er, err := objectstore.NewExtentReader(ctx, s.objects, extents)
	if err != nil {
		return nil, err
	}
	cr := &errCaptureReader{r: io.NewSectionReader(er, 0, er.Size())}
	inodes, err := ext4meta.DecodeRawTree(cr)
	if err != nil {
		if errors.Is(cr.err, objectstore.ErrNotFound) || errors.Is(err, objectstore.ErrNotFound) {
			return nil, objectstore.ErrNotFound
		}
		if errors.Is(err, ext4meta.ErrInvalidFormat) {
			return nil, fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
		}
		return nil, err
	}
	return inodes, nil
}

func (s *pgStore) readExt4BundleFromExtents(ctx context.Context, extents []objectstore.Extent) (*ext4meta.Bundle, error) {
	er, err := objectstore.NewExtentReader(ctx, s.objects, extents)
	if err != nil {
		return nil, err
	}
	cr := &errCaptureReader{r: io.NewSectionReader(er, 0, er.Size())}
	bundle, err := ext4meta.DecodeExt4Bundle(cr)
	if err != nil {
		if errors.Is(cr.err, objectstore.ErrNotFound) || errors.Is(err, objectstore.ErrNotFound) {
			return nil, objectstore.ErrNotFound
		}
		if errors.Is(err, ext4meta.ErrInvalidFormat) {
			return nil, fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
		}
		return nil, err
	}
	return bundle, nil
}

func (s *pgStore) BuildLayerCache(ctx context.Context, req LayerCacheBuildRequest) (LayerCacheBuildStats, error) {
	_, stats, err := s.buildLayerCache(ctx, req)
	return stats, err
}

func (s *pgStore) buildLayerCache(ctx context.Context, req LayerCacheBuildRequest) (layerCacheEntry, LayerCacheBuildStats, error) {
	if ctx == nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, ErrNilContext
	}
	if err := layer.ValidateLayerID(req.LayerID); err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if req.ParentLayerID != "" {
		if err := layer.ValidateLayerID(req.ParentLayerID); err != nil {
			return layerCacheEntry{}, LayerCacheBuildStats{}, fmt.Errorf("%w: parent layer id: %w", ErrInvalidInput, err)
		}
	}
	if req.DiskSizeBytes < 0 {
		return layerCacheEntry{}, LayerCacheBuildStats{}, fmt.Errorf("%w: negative disk size %d", ErrInvalidInput, req.DiskSizeBytes)
	}
	if err := ctx.Err(); err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}

	requestedDiskSize := req.DiskSizeBytes
	if requestedDiskSize == 0 {
		requestedDiskSize = s.defaultVolumeMaxBytes
	}
	alignedDiskSize := ext4meta.AlignDiskSize(requestedDiskSize)

	unlock := s.acquireBuildLock(req.LayerID)
	defer unlock()

	if err := ctx.Err(); err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}

	if existingRow, err := s.queries.GetLayerCacheEntry(ctx, string(req.LayerID)); err == nil {
		entry, convErr := layerCacheEntryFromRow(existingRow)
		if convErr != nil {
			return layerCacheEntry{}, LayerCacheBuildStats{}, convErr
		}
		return entry, layerCacheStatsFromEntry(entry, LayerCacheBuildModeHit), nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}

	if req.ParentLayerID != "" && req.ParentLayerID != req.LayerID {
		parentRow, err := s.queries.GetLayerCacheEntry(ctx, string(req.ParentLayerID))
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return layerCacheEntry{}, LayerCacheBuildStats{}, err
		}
		if err == nil {
			parentEntry, convErr := layerCacheEntryFromRow(parentRow)
			if convErr != nil {
				return layerCacheEntry{}, LayerCacheBuildStats{}, convErr
			}

			delta, deltaErr := s.layers.ExportTreeDelta(ctx, req.ParentLayerID, req.LayerID)
			if deltaErr != nil {
				if !errors.Is(deltaErr, layer.ErrNotFound) && !errors.Is(deltaErr, layer.ErrNotSealed) {
					return layerCacheEntry{}, LayerCacheBuildStats{}, deltaErr
				}
			} else if delta.SameTree {
				if parentEntry.Ext4DiskSizeBytes == alignedDiskSize {
					entry, stats, ok, err := s.tryBuildFullShare(ctx, req, alignedDiskSize)
					if err != nil {
						return layerCacheEntry{}, LayerCacheBuildStats{}, err
					}
					if ok {
						return entry, stats, nil
					}
				} else {
					entry, stats, ok, err := s.tryBuildSharedRaw(ctx, req, parentEntry, alignedDiskSize)
					if err != nil {
						return layerCacheEntry{}, LayerCacheBuildStats{}, err
					}
					if ok {
						return entry, stats, nil
					}
				}
			} else {
				parentInodes, readErr := s.readRawTreeFromExtents(ctx, parentEntry.RawMetaExtents)
				if readErr != nil {
					if !errors.Is(readErr, objectstore.ErrNotFound) {
						return layerCacheEntry{}, LayerCacheBuildStats{}, readErr
					}
				} else {
					merged, mergeErr := applyTreeDelta(parentInodes, delta)
					if mergeErr != nil {
						return layerCacheEntry{}, LayerCacheBuildStats{}, mergeErr
					}
					return s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, merged, LayerCacheBuildModeIncremental)
				}
			}
		}
	}

	inodes, err := s.layers.ExportTree(ctx, req.LayerID)
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}
	return s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, inodes, LayerCacheBuildModeFull)
}

func (s *pgStore) tryBuildFullShare(ctx context.Context, req LayerCacheBuildRequest, alignedDiskSize int64) (layerCacheEntry, LayerCacheBuildStats, bool, error) {
	nowNS := s.nowNS()
	var (
		result         layerCacheEntry
		mode           LayerCacheBuildMode
		parentVanished bool
	)

	err := s.withWriteTx(ctx, func(_ pgx.Tx, q *sqlcgen.Queries) error {
		parentRow, err := q.GetLayerCacheEntryForShare(ctx, string(req.ParentLayerID))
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

		parentEntry, err := layerCacheEntryFromRow(parentRow)
		if err != nil {
			return err
		}

		inserted, err := q.InsertLayerCacheEntry(ctx, sqlcgen.InsertLayerCacheEntryParams{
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
			existing, err := q.GetLayerCacheEntry(ctx, string(req.LayerID))
			if err != nil {
				return err
			}
			result, err = layerCacheEntryFromRow(existing)
			if err != nil {
				return err
			}
			mode = LayerCacheBuildModeHit
			return nil
		}

		keys := entryObjectKeys(parentEntry.RawMetaExtents, parentEntry.Ext4MetaExtents)
		if err := incObjectRefsForKeys(ctx, q, keys); err != nil {
			return err
		}

		result = layerCacheEntry{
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
			CreatedAt:               time.Unix(0, nowNS).UTC(),
		}
		mode = LayerCacheBuildModeShared
		return nil
	})
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, err
	}
	if parentVanished {
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, nil
	}
	return result, layerCacheStatsFromEntry(result, mode), true, nil
}

func (s *pgStore) tryBuildSharedRaw(ctx context.Context, req LayerCacheBuildRequest, parentEntry layerCacheEntry, alignedDiskSize int64) (layerCacheEntry, LayerCacheBuildStats, bool, error) {
	parentInodes, err := s.readRawTreeFromExtents(ctx, parentEntry.RawMetaExtents)
	if err != nil {
		if errors.Is(err, objectstore.ErrNotFound) {
			return layerCacheEntry{}, LayerCacheBuildStats{}, false, nil
		}
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, err
	}

	bundle, err := ext4meta.SynthesizeBundle(parentInodes, alignedDiskSize)
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeExt4Bundle(bundle)
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, err
	}
	ext4Extents, err := s.objects.Put(ctx, bytes.NewReader(ext4Compressed))
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, err
	}
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		cleanupPutObjects(s.objects, ext4Extents)
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, err
	}

	nowNS := s.nowNS()
	var (
		result         layerCacheEntry
		mode           LayerCacheBuildMode
		parentVanished bool
		raced          bool
	)

	err = s.withWriteTx(ctx, func(_ pgx.Tx, q *sqlcgen.Queries) error {
		parentRow, err := q.GetLayerCacheEntryForShare(ctx, string(req.ParentLayerID))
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

		inserted, err := q.InsertLayerCacheEntry(ctx, sqlcgen.InsertLayerCacheEntryParams{
			LayerID:                 string(req.LayerID),
			ParentLayerID:           string(req.ParentLayerID),
			FormatVersion:           layerCacheFormatVersion,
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
			existing, err := q.GetLayerCacheEntry(ctx, string(req.LayerID))
			if err != nil {
				return err
			}
			result, err = layerCacheEntryFromRow(existing)
			if err != nil {
				return err
			}
			mode = LayerCacheBuildModeHit
			raced = true
			return nil
		}

		keys := entryObjectKeys(sharedRawExtents, ext4Extents)
		if err := incObjectRefsForKeys(ctx, q, keys); err != nil {
			return err
		}

		result = layerCacheEntry{
			LayerID:                 req.LayerID,
			ParentLayerID:           req.ParentLayerID,
			FormatVersion:           layerCacheFormatVersion,
			Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
			RawMetaExtents:          sharedRawExtents,
			RawMetaBytes:            parentRow.RawMetaBytes,
			RawMetaCompressedBytes:  parentRow.RawMetaCompressedBytes,
			Ext4MetaExtents:         ext4Extents,
			Ext4MetaBytes:           ext4Bytes,
			Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
			InodeCount:              parentRow.InodeCount,
			CreatedAt:               time.Unix(0, nowNS).UTC(),
		}
		mode = LayerCacheBuildModeSharedRaw
		return nil
	})
	if err != nil {
		cleanupPutObjects(s.objects, ext4Extents)
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, err
	}
	if parentVanished {
		cleanupPutObjects(s.objects, ext4Extents)
		return layerCacheEntry{}, LayerCacheBuildStats{}, false, nil
	}
	if raced {
		cleanupPutObjects(s.objects, ext4Extents)
	}
	return result, layerCacheStatsFromEntry(result, mode), true, nil
}

func (s *pgStore) buildAndPersistFromInodes(
	ctx context.Context,
	req LayerCacheBuildRequest,
	alignedDiskSize int64,
	inodes []layer.ExportedInode,
	buildMode LayerCacheBuildMode,
) (layerCacheEntry, LayerCacheBuildStats, error) {
	rawCompressed, rawBytes, err := ext4meta.EncodeRawTree(inodes)
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, alignedDiskSize)
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeExt4Bundle(bundle)
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}

	rawExtents, err := s.objects.Put(ctx, bytes.NewReader(rawCompressed))
	if err != nil {
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}
	ext4Extents, err := s.objects.Put(ctx, bytes.NewReader(ext4Compressed))
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents)
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}

	rawExtentsJSON, err := marshalObjectExtents(rawExtents)
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}

	nowNS := s.nowNS()
	var (
		result layerCacheEntry
		mode   = buildMode
		raced  bool
	)

	err = s.withWriteTx(ctx, func(_ pgx.Tx, q *sqlcgen.Queries) error {
		inserted, err := q.InsertLayerCacheEntry(ctx, sqlcgen.InsertLayerCacheEntryParams{
			LayerID:                 string(req.LayerID),
			ParentLayerID:           string(req.ParentLayerID),
			FormatVersion:           layerCacheFormatVersion,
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
			existing, err := q.GetLayerCacheEntry(ctx, string(req.LayerID))
			if err != nil {
				return err
			}
			result, err = layerCacheEntryFromRow(existing)
			if err != nil {
				return err
			}
			mode = LayerCacheBuildModeHit
			raced = true
			return nil
		}

		keys := entryObjectKeys(rawExtents, ext4Extents)
		if err := incObjectRefsForKeys(ctx, q, keys); err != nil {
			return err
		}

		result = layerCacheEntry{
			LayerID:                 req.LayerID,
			ParentLayerID:           req.ParentLayerID,
			FormatVersion:           layerCacheFormatVersion,
			Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
			RawMetaExtents:          rawExtents,
			RawMetaBytes:            rawBytes,
			RawMetaCompressedBytes:  int64(len(rawCompressed)),
			Ext4MetaExtents:         ext4Extents,
			Ext4MetaBytes:           ext4Bytes,
			Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
			InodeCount:              int64(len(inodes)),
			CreatedAt:               time.Unix(0, nowNS).UTC(),
		}
		return nil
	})
	if err != nil {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
		return layerCacheEntry{}, LayerCacheBuildStats{}, err
	}
	if raced {
		cleanupPutObjects(s.objects, rawExtents, ext4Extents)
	}
	return result, layerCacheStatsFromEntry(result, mode), nil
}

func (s *pgStore) deleteLayerCache(ctx context.Context, layerID layer.LayerID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	var deleted bool

	if err := s.withWriteTx(ctx, func(_ pgx.Tx, q *sqlcgen.Queries) error {
		row, err := q.GetLayerCacheEntryForUpdate(ctx, string(layerID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		}
		entry, err := layerCacheEntryFromRow(row)
		if err != nil {
			return err
		}

		if _, err := q.DeleteLayerCacheEntry(ctx, string(layerID)); err != nil {
			return err
		}
		deleted = true

		keys := entryObjectKeys(entry.RawMetaExtents, entry.Ext4MetaExtents)
		if len(keys) == 0 {
			return nil
		}
		deltas := make([]int64, len(keys))
		for i := range deltas {
			deltas[i] = 1
		}
		zeroed, err := q.DecLayerCacheObjectRefs(ctx, sqlcgen.DecLayerCacheObjectRefsParams{
			ObjectKeys: keys,
			Deltas:     deltas,
		})
		if err != nil {
			return err
		}
		if len(zeroed) > 0 {
			if err := q.InsertLayerCachePendingObjectDeletes(ctx, sqlcgen.InsertLayerCachePendingObjectDeletesParams{
				CreatedAtNs: nowNS,
				ObjectKeys:  zeroed,
			}); err != nil {
				return err
			}
			zeroedKeys = zeroed
		}
		return nil
	}); err != nil {
		return err
	}

	if deleted {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, true)
	}
	return nil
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

func marshalObjectExtents(extents []objectstore.Extent) ([]byte, error) {
	if len(extents) == 0 {
		return []byte("[]"), nil
	}
	raw, err := json.Marshal(extents)
	if err != nil {
		return nil, fmt.Errorf("volume: marshal object extents: %w", err)
	}
	return raw, nil
}

func unmarshalObjectExtents(raw []byte) ([]objectstore.Extent, error) {
	if len(raw) == 0 {
		return []objectstore.Extent{}, nil
	}
	var out []objectstore.Extent
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("%w: unmarshal object extents: %w", ErrIntegrityMismatch, err)
	}
	if out == nil {
		return []objectstore.Extent{}, nil
	}
	return out, nil
}

func layerCacheEntryFromRow(row sqlcgen.VolumeLayerCacheEntry) (layerCacheEntry, error) {
	rawExtents, err := unmarshalObjectExtents(row.RawMetaExtents)
	if err != nil {
		return layerCacheEntry{}, err
	}
	ext4Extents, err := unmarshalObjectExtents(row.Ext4MetaExtents)
	if err != nil {
		return layerCacheEntry{}, err
	}
	return layerCacheEntry{
		LayerID:                 layer.LayerID(row.LayerID),
		ParentLayerID:           layer.LayerID(row.ParentLayerID),
		FormatVersion:           row.FormatVersion,
		Ext4DiskSizeBytes:       row.Ext4DiskSizeBytes,
		RawMetaExtents:          rawExtents,
		RawMetaBytes:            row.RawMetaBytes,
		RawMetaCompressedBytes:  row.RawMetaCompressedBytes,
		Ext4MetaExtents:         ext4Extents,
		Ext4MetaBytes:           row.Ext4MetaBytes,
		Ext4MetaCompressedBytes: row.Ext4MetaCompressedBytes,
		InodeCount:              row.InodeCount,
		CreatedAt:               time.Unix(0, row.CreatedAtNs).UTC(),
	}, nil
}

func layerCacheStatsFromEntry(e layerCacheEntry, mode LayerCacheBuildMode) LayerCacheBuildStats {
	return LayerCacheBuildStats{
		LayerID:                 e.LayerID,
		Mode:                    mode,
		InodeCount:              e.InodeCount,
		RawMetaBytes:            e.RawMetaBytes,
		RawMetaCompressedBytes:  e.RawMetaCompressedBytes,
		Ext4MetaBytes:           e.Ext4MetaBytes,
		Ext4MetaCompressedBytes: e.Ext4MetaCompressedBytes,
		Ext4DiskSizeBytes:       e.Ext4DiskSizeBytes,
	}
}

func entryObjectKeys(extentGroups ...[]objectstore.Extent) []string {
	var keys []string
	for _, group := range extentGroups {
		for _, ext := range group {
			if ext.Key != "" {
				keys = append(keys, string(ext.Key))
			}
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func incObjectRefsForKeys(ctx context.Context, q *sqlcgen.Queries, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	deltas := make([]int64, len(keys))
	for i := range deltas {
		deltas[i] = 1
	}
	return q.IncLayerCacheObjectRefs(ctx, sqlcgen.IncLayerCacheObjectRefsParams{
		ObjectKeys: keys,
		Deltas:     deltas,
	})
}

func sweepPendingObjects(ctx context.Context, db *pgxpool.Pool, objects objectstore.Store, keys []string, includeAllPending bool) {
	if db == nil || objects == nil {
		return
	}
	if ctx == nil || ctx.Err() != nil {
		return
	}
	q := sqlcgen.New(db)
	attempted := make(map[string]struct{}, len(keys))

	sweepBatch := func(batch []string) {
		var done []string
		for _, k := range batch {
			if ctx.Err() != nil {
				break
			}
			if k == "" {
				continue
			}
			if _, seen := attempted[k]; seen {
				continue
			}
			attempted[k] = struct{}{}
			err := objects.Delete(ctx, objectstore.ObjectKey(k))
			if err != nil && !errors.Is(err, objectstore.ErrNotFound) {
				continue
			}
			done = append(done, k)
		}
		if len(done) > 0 {
			_ = q.DeleteLayerCachePendingObjectDeletes(ctx, done)
		}
	}

	if len(keys) > 0 {
		sweepBatch(keys)
	}
	if !includeAllPending {
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}
		rows, err := q.ListLayerCachePendingObjectDeletes(ctx, pendingSweepBatchSize)
		if err != nil || len(rows) == 0 {
			return
		}
		var next []string
		for _, row := range rows {
			if _, seen := attempted[row.ObjectKey]; seen {
				continue
			}
			next = append(next, row.ObjectKey)
		}
		if len(next) == 0 {
			return
		}
		sweepBatch(next)
		if len(rows) < pendingSweepBatchSize {
			return
		}
	}
}

func cleanupPutObjects(objects objectstore.Store, extentGroups ...[]objectstore.Extent) {
	if objects == nil {
		return
	}
	keys := entryObjectKeys(extentGroups...)
	if len(keys) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), objectCleanupTimeout)
	defer cancel()
	for _, k := range keys {
		_ = objects.Delete(cleanupCtx, objectstore.ObjectKey(k))
	}
}
