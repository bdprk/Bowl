package layer

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

func unmarshalXattrs(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return map[string]string{}, nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%w: unmarshal xattrs: %w", ErrIntegrityMismatch, err)
	}
	if m == nil {
		return map[string]string{}, nil
	}
	return m, nil
}

func marshalXattrs(m map[string]string) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("layer: marshal xattrs: %w", err)
	}
	return raw, nil
}

func (s *pgStore) GetXattr(ctx context.Context, id LayerID, ino Ino, name string) ([]byte, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := validateIno(ino); err != nil {
		return nil, err
	}
	if err := ValidateXattrName(name); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var value []byte
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrs, err := unmarshalXattrs(inodeRow.Xattrs)
		if err != nil {
			return err
		}
		encoded, ok := xattrs[name]
		if !ok {
			return ErrXattrNotFound
		}
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return fmt.Errorf("%w: decode xattr %q: %w", ErrIntegrityMismatch, name, err)
		}
		if decoded == nil {
			decoded = []byte{}
		}
		value = decoded
		return nil
	}); err != nil {
		return nil, err
	}
	return value, nil
}

func (s *pgStore) SetXattr(ctx context.Context, id LayerID, ino Ino, name string, value []byte) error {
	return s.SetXattrWithFlags(ctx, id, ino, name, value, 0)
}

func (s *pgStore) SetXattrWithFlags(ctx context.Context, id LayerID, ino Ino, name string, value []byte, flags int) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := validateIno(ino); err != nil {
		return err
	}
	if err := ValidateXattrName(name); err != nil {
		return err
	}
	if flags != 0 && flags != XattrCreate && flags != XattrReplace {
		return fmt.Errorf("%w: invalid xattr flags %d", ErrInvalidInput, flags)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	encoded := base64.StdEncoding.EncodeToString(value)

	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if flags != 0 {
			xattrsCheck, err := unmarshalXattrs(readInode.Xattrs)
			if err != nil {
				return err
			}
			_, exists := xattrsCheck[name]
			if flags == XattrCreate && exists {
				return ErrAlreadyExists
			}
			if flags == XattrReplace && !exists {
				return ErrXattrNotFound
			}
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.inodeID(ino)
		lockedInodes, err := lockInodesOrdered(ctx, q, prepared.pendingInodeIncs, []int64{targetID})
		if err != nil {
			return err
		}
		row, cloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[targetID])
		if err != nil {
			return err
		}

		xattrs, err := unmarshalXattrs(row.Xattrs)
		if err != nil {
			return err
		}
		_, exists := xattrs[name]
		if flags == XattrCreate && exists {
			return ErrAlreadyExists
		}
		if flags == XattrReplace && !exists {
			return ErrXattrNotFound
		}
		xattrs[name] = encoded
		raw, err := marshalXattrs(xattrs)
		if err != nil {
			return err
		}
		row.Xattrs = raw
		row.CtimeNs = nowNS

		if cloned && row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
				Ids:    []int64{row.DirRootID.Int64},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		if err := updateInodeRow(ctx, q, row); err != nil {
			return err
		}

		if cloned && len(row.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(row.ObjectKeys))
			for _, k := range normalizeKeySet(row.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := applyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
				return err
			}
		}

		if prepared.rootChanged {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *pgStore) RemoveXattr(ctx context.Context, id LayerID, ino Ino, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := validateIno(ino); err != nil {
		return err
	}
	if err := ValidateXattrName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrsCheck, err := unmarshalXattrs(readInode.Xattrs)
		if err != nil {
			return err
		}
		if _, ok := xattrsCheck[name]; !ok {
			return ErrXattrNotFound
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.inodeID(ino)
		lockedInodes, err := lockInodesOrdered(ctx, q, prepared.pendingInodeIncs, []int64{targetID})
		if err != nil {
			return err
		}
		row, cloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[targetID])
		if err != nil {
			return err
		}

		xattrs, err := unmarshalXattrs(row.Xattrs)
		if err != nil {
			return err
		}
		if _, ok := xattrs[name]; !ok {
			return ErrXattrNotFound
		}
		delete(xattrs, name)
		raw, err := marshalXattrs(xattrs)
		if err != nil {
			return err
		}
		row.Xattrs = raw
		row.CtimeNs = nowNS

		if cloned && row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
				Ids:    []int64{row.DirRootID.Int64},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		if err := updateInodeRow(ctx, q, row); err != nil {
			return err
		}

		if cloned && len(row.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(row.ObjectKeys))
			for _, k := range normalizeKeySet(row.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := applyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
				return err
			}
		}

		if prepared.rootChanged {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *pgStore) ListXattr(ctx context.Context, id LayerID, ino Ino) ([]string, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := validateIno(ino); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var names []string
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrs, err := unmarshalXattrs(inodeRow.Xattrs)
		if err != nil {
			return err
		}
		names = make([]string, 0, len(xattrs))
		for k := range xattrs {
			names = append(names, k)
		}
		slices.Sort(names)
		return nil
	}); err != nil {
		return nil, err
	}
	return names, nil
}
