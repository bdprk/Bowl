package layercache

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/layercache/ext4meta"
	"github.com/starsrc/bowl/internal/layercache/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

const (
	TaskModule    = "layercache"
	TaskKindBuild = "build_layer_cache"

	FormatVersion       int32 = 1
	DefaultExt4DiskSize int64 = ext4meta.DefaultDiskSizeBytes
)

type BuildTaskPayload struct {
	VolumeID      string        `json:"volume_id,omitempty"`
	CommitID      string        `json:"commit_id,omitempty"`
	LayerID       layer.LayerID `json:"layer_id"`
	ParentLayerID layer.LayerID `json:"parent_layer_id,omitempty"`
	DiskSizeBytes int64         `json:"disk_size_bytes"`
}

type BuildMode string

const (
	BuildModeHit         BuildMode = "hit"
	BuildModeShared      BuildMode = "shared"
	BuildModeSharedRaw   BuildMode = "shared_raw"
	BuildModeIncremental BuildMode = "incremental"
	BuildModeFull        BuildMode = "full"
)

type BuildTaskResult struct {
	Skipped                 bool          `json:"skipped,omitempty"`
	Reason                  string        `json:"reason,omitempty"`
	LayerID                 layer.LayerID `json:"layer_id,omitempty"`
	Mode                    BuildMode     `json:"mode,omitempty"`
	InodeCount              int64         `json:"inode_count,omitempty"`
	Ext4DiskSizeBytes       int64         `json:"ext4_disk_size_bytes,omitempty"`
	RawMetaBytes            int64         `json:"raw_meta_bytes,omitempty"`
	RawMetaCompressedBytes  int64         `json:"raw_meta_compressed_bytes,omitempty"`
	Ext4MetaBytes           int64         `json:"ext4_meta_bytes,omitempty"`
	Ext4MetaCompressedBytes int64         `json:"ext4_meta_compressed_bytes,omitempty"`
}

type Entry struct {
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

type BuildRequest struct {
	LayerID       layer.LayerID
	ParentLayerID layer.LayerID
	DiskSizeBytes int64
}

type BuildStats struct {
	Mode                    BuildMode
	InodeCount              int64
	RawMetaBytes            int64
	RawMetaCompressedBytes  int64
	Ext4MetaBytes           int64
	Ext4MetaCompressedBytes int64
	Ext4DiskSizeBytes       int64
}

type Options struct {
	DB                  *pgxpool.Pool
	Layers              layer.Store
	Objects             objectstore.Store
	DefaultExt4DiskSize int64
	SkipMigrate         bool
}

func (o Options) Normalize() (Options, error) {
	if o.DefaultExt4DiskSize < 0 {
		return Options{}, fmt.Errorf("%w: DefaultExt4DiskSize must not be negative", ErrInvalidInput)
	}
	if o.DefaultExt4DiskSize == 0 {
		o.DefaultExt4DiskSize = DefaultExt4DiskSize
	} else {
		o.DefaultExt4DiskSize = ext4meta.AlignDiskSize(o.DefaultExt4DiskSize)
	}
	return o, nil
}

func marshalObjectExtents(extents []objectstore.Extent) ([]byte, error) {
	if len(extents) == 0 {
		return []byte("[]"), nil
	}
	raw, err := json.Marshal(extents)
	if err != nil {
		return nil, fmt.Errorf("layercache: marshal object extents: %w", err)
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

func entryFromRow(row sqlcgen.LayercacheEntry) (Entry, error) {
	rawExtents, err := unmarshalObjectExtents(row.RawMetaExtents)
	if err != nil {
		return Entry{}, err
	}
	ext4Extents, err := unmarshalObjectExtents(row.Ext4MetaExtents)
	if err != nil {
		return Entry{}, err
	}
	return Entry{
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

func statsFromEntry(e Entry, mode BuildMode) BuildStats {
	return BuildStats{
		Mode:                    mode,
		InodeCount:              e.InodeCount,
		RawMetaBytes:            e.RawMetaBytes,
		RawMetaCompressedBytes:  e.RawMetaCompressedBytes,
		Ext4MetaBytes:           e.Ext4MetaBytes,
		Ext4MetaCompressedBytes: e.Ext4MetaCompressedBytes,
		Ext4DiskSizeBytes:       e.Ext4DiskSizeBytes,
	}
}
