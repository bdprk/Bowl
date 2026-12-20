package layer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"

	"github.com/starsrc/bowl/internal/objectstore"
)

type FileExtent struct {
	FileOffset   int64                 `json:"o"`
	Length       int64                 `json:"l"`
	Key          objectstore.ObjectKey `json:"k"`
	ObjectOffset int64                 `json:"oo"`
}

type packSegment struct {
	Ino          Ino
	FileOffset   int64
	Length       int64
	Key          objectstore.ObjectKey
	ObjectOffset int64
}

func validateFileExtentItem(ext FileExtent, idx int) error {
	if err := objectstore.ValidateKey(ext.Key); err != nil {
		return fmt.Errorf("%w: extent %d invalid key: %w", ErrInvalidInput, idx, err)
	}
	if ext.FileOffset < 0 {
		return fmt.Errorf("%w: extent %d has negative file offset %d", ErrInvalidInput, idx, ext.FileOffset)
	}
	if ext.Length <= 0 {
		return fmt.Errorf("%w: extent %d has non-positive length %d", ErrInvalidInput, idx, ext.Length)
	}
	if ext.ObjectOffset < 0 {
		return fmt.Errorf("%w: extent %d has negative object offset %d", ErrInvalidInput, idx, ext.ObjectOffset)
	}
	if ext.FileOffset > math.MaxInt64-ext.Length {
		return fmt.Errorf("%w: extent %d file range overflows int64", ErrInvalidInput, idx)
	}
	if ext.ObjectOffset > math.MaxInt64-ext.Length {
		return fmt.Errorf("%w: extent %d object range overflows int64", ErrInvalidInput, idx)
	}
	return nil
}

func validateExtentList(extents []FileExtent) error {
	var prevEnd int64
	for i, ext := range extents {
		if err := validateFileExtentItem(ext, i); err != nil {
			return err
		}
		if i > 0 && ext.FileOffset < prevEnd {
			return fmt.Errorf(
				"%w: extent %d at offset %d overlaps or precedes previous end %d",
				ErrInvalidInput,
				i,
				ext.FileOffset,
				prevEnd,
			)
		}
		prevEnd = ext.FileOffset + ext.Length
	}
	return nil
}

func validateFileExtents(extents []FileExtent, fileSize int64) error {
	if fileSize < 0 {
		return fmt.Errorf("%w: negative file size %d", ErrInvalidInput, fileSize)
	}
	if err := validateExtentList(extents); err != nil {
		return err
	}
	if len(extents) > 0 {
		last := extents[len(extents)-1]
		if end := last.FileOffset + last.Length; end > fileSize {
			return fmt.Errorf(
				"%w: extent %d end %d exceeds file size %d",
				ErrInvalidInput,
				len(extents)-1,
				end,
				fileSize,
			)
		}
	}
	return nil
}

func mergeAdjacentExtents(extents []FileExtent) []FileExtent {
	if len(extents) == 0 {
		return []FileExtent{}
	}
	merged := make([]FileExtent, 0, len(extents))
	for _, ext := range extents {
		if len(merged) > 0 {
			prev := &merged[len(merged)-1]
			if prev.FileOffset+prev.Length == ext.FileOffset &&
				prev.Key == ext.Key &&
				prev.ObjectOffset+prev.Length == ext.ObjectOffset {
				prev.Length += ext.Length
				continue
			}
		}
		merged = append(merged, ext)
	}
	return merged
}

func applyWriteExtents(existing []FileExtent, writeOff int64, newExtents []objectstore.Extent) ([]FileExtent, int64, error) {
	if writeOff < 0 {
		return nil, 0, fmt.Errorf("%w: negative write offset %d", ErrOutOfRange, writeOff)
	}
	if err := validateExtentList(existing); err != nil {
		return nil, 0, err
	}

	var writeLen int64
	for i, ext := range newExtents {
		if err := objectstore.ValidateKey(ext.Key); err != nil {
			return nil, 0, fmt.Errorf("%w: new extent %d invalid key: %w", ErrInvalidInput, i, err)
		}
		if ext.Offset < 0 {
			return nil, 0, fmt.Errorf("%w: new extent %d has negative offset %d", ErrInvalidInput, i, ext.Offset)
		}
		if ext.Length < 0 {
			return nil, 0, fmt.Errorf("%w: new extent %d has negative length %d", ErrInvalidInput, i, ext.Length)
		}
		if ext.Offset > math.MaxInt64-ext.Length {
			return nil, 0, fmt.Errorf("%w: new extent %d range overflows int64", ErrInvalidInput, i)
		}
		if writeLen > math.MaxInt64-ext.Length {
			return nil, 0, fmt.Errorf("%w: total write length overflows int64", ErrInvalidInput)
		}
		writeLen += ext.Length
	}
	if writeOff > math.MaxInt64-writeLen {
		return nil, 0, fmt.Errorf("%w: write end overflows int64", ErrInvalidInput)
	}
	writeEnd := writeOff + writeLen

	if writeLen == 0 {
		return mergeAdjacentExtents(existing), writeEnd, nil
	}

	inserted := make([]FileExtent, 0, len(newExtents))
	cursor := writeOff
	for _, ext := range newExtents {
		if ext.Length == 0 {
			continue
		}
		inserted = append(inserted, FileExtent{
			FileOffset:   cursor,
			Length:       ext.Length,
			Key:          ext.Key,
			ObjectOffset: ext.Offset,
		})
		cursor += ext.Length
	}

	before := make([]FileExtent, 0, len(existing)+1)
	after := make([]FileExtent, 0, len(existing)+1)
	for _, ext := range existing {
		extStart := ext.FileOffset
		extEnd := ext.FileOffset + ext.Length
		if extEnd <= writeOff {
			before = append(before, ext)
			continue
		}
		if extStart >= writeEnd {
			after = append(after, ext)
			continue
		}
		if extStart < writeOff {
			before = append(before, FileExtent{
				FileOffset:   extStart,
				Length:       writeOff - extStart,
				Key:          ext.Key,
				ObjectOffset: ext.ObjectOffset,
			})
		}
		if extEnd > writeEnd {
			shift := writeEnd - extStart
			after = append(after, FileExtent{
				FileOffset:   writeEnd,
				Length:       extEnd - writeEnd,
				Key:          ext.Key,
				ObjectOffset: ext.ObjectOffset + shift,
			})
		}
	}

	combined := make([]FileExtent, 0, len(before)+len(inserted)+len(after))
	combined = append(combined, before...)
	combined = append(combined, inserted...)
	combined = append(combined, after...)
	return mergeAdjacentExtents(combined), writeEnd, nil
}

func applyPunchHoleExtents(existing []FileExtent, holeOff, holeLen int64) ([]FileExtent, error) {
	if holeOff < 0 {
		return nil, fmt.Errorf("%w: negative hole offset %d", ErrOutOfRange, holeOff)
	}
	if holeLen < 0 {
		return nil, fmt.Errorf("%w: negative hole length %d", ErrInvalidInput, holeLen)
	}
	if holeOff > math.MaxInt64-holeLen {
		return nil, fmt.Errorf("%w: hole end overflows int64", ErrOutOfRange)
	}
	if err := validateExtentList(existing); err != nil {
		return nil, err
	}
	if holeLen == 0 {
		return mergeAdjacentExtents(existing), nil
	}

	holeEnd := holeOff + holeLen
	before := make([]FileExtent, 0, len(existing)+1)
	after := make([]FileExtent, 0, len(existing)+1)
	for _, ext := range existing {
		extStart := ext.FileOffset
		extEnd := ext.FileOffset + ext.Length
		if extEnd <= holeOff {
			before = append(before, ext)
			continue
		}
		if extStart >= holeEnd {
			after = append(after, ext)
			continue
		}
		if extStart < holeOff {
			before = append(before, FileExtent{
				FileOffset:   extStart,
				Length:       holeOff - extStart,
				Key:          ext.Key,
				ObjectOffset: ext.ObjectOffset,
			})
		}
		if extEnd > holeEnd {
			shift := holeEnd - extStart
			after = append(after, FileExtent{
				FileOffset:   holeEnd,
				Length:       extEnd - holeEnd,
				Key:          ext.Key,
				ObjectOffset: ext.ObjectOffset + shift,
			})
		}
	}

	combined := make([]FileExtent, 0, len(before)+len(after))
	combined = append(combined, before...)
	combined = append(combined, after...)
	return mergeAdjacentExtents(combined), nil
}

func applyTruncateExtents(existing []FileExtent, newSize int64) ([]FileExtent, error) {
	if newSize < 0 {
		return nil, fmt.Errorf("%w: negative size %d", ErrInvalidInput, newSize)
	}
	if err := validateExtentList(existing); err != nil {
		return nil, err
	}
	if newSize == 0 || len(existing) == 0 {
		return []FileExtent{}, nil
	}

	out := make([]FileExtent, 0, len(existing))
	for _, ext := range existing {
		if ext.FileOffset >= newSize {
			break
		}
		extEnd := ext.FileOffset + ext.Length
		if extEnd <= newSize {
			out = append(out, ext)
			continue
		}
		out = append(out, FileExtent{
			FileOffset:   ext.FileOffset,
			Length:       newSize - ext.FileOffset,
			Key:          ext.Key,
			ObjectOffset: ext.ObjectOffset,
		})
		break
	}
	return out, nil
}

func readFileExtents(ctx context.Context, s objectstore.Store, extents []FileExtent, fileSize int64, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if s == nil {
		return 0, fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if err := validateFileExtents(extents, fileSize); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= fileSize {
		return 0, io.EOF
	}

	avail := fileSize - off
	want := int64(len(dst))
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}

	idx := sort.Search(len(extents), func(i int) bool {
		return extents[i].FileOffset+extents[i].Length > off
	})

	type readPiece struct {
		dstOffset int
		length    int
		isHole    bool
		reqIdx    int
	}

	var pieces []readPiece
	var objReqs []objectstore.ReadRequest
	planned := int64(0)
	for planned < want {
		curOff := off + planned
		remaining := want - planned

		if idx >= len(extents) {
			clear(dst[planned : planned+remaining])
			pieces = append(pieces, readPiece{dstOffset: int(planned), length: int(remaining), isHole: true})
			planned += remaining
			break
		}

		ext := extents[idx]
		if curOff < ext.FileOffset {
			holeLen := min(ext.FileOffset-curOff, remaining)
			clear(dst[planned : planned+holeLen])
			pieces = append(pieces, readPiece{dstOffset: int(planned), length: int(holeLen), isHole: true})
			planned += holeLen
			continue
		}

		inExtOff := curOff - ext.FileOffset
		toRead := min(ext.Length-inExtOff, remaining)
		reqIdx := len(objReqs)
		objReqs = append(objReqs, objectstore.ReadRequest{
			Key:    ext.Key,
			Offset: ext.ObjectOffset + inExtOff,
			Dst:    dst[planned : planned+toRead],
		})
		pieces = append(pieces, readPiece{dstOffset: int(planned), length: int(toRead), reqIdx: reqIdx})
		planned += toRead
		if curOff+toRead >= ext.FileOffset+ext.Length {
			idx++
		}
	}

	readTotal := 0
	if len(objReqs) == 0 {
		readTotal = int(planned)
	} else if len(objReqs) == 1 {
		for _, p := range pieces {
			if p.isHole {
				readTotal += p.length
				continue
			}
			o := objReqs[p.reqIdx]
			n, err := readObjectExact(ctx, s, o.Key, o.Dst, o.Offset)
			readTotal += n
			if err != nil {
				return readTotal, err
			}
		}
	} else {
		objRes, err := s.ReadBatch(ctx, objReqs)
		if err != nil {
			return 0, err
		}
		if len(objRes) != len(objReqs) {
			return 0, fmt.Errorf(
				"%w: ReadBatch returned %d results for %d requests",
				ErrIntegrityMismatch,
				len(objRes),
				len(objReqs),
			)
		}
		for _, p := range pieces {
			if p.isHole {
				readTotal += p.length
				continue
			}
			o := objReqs[p.reqIdx]
			res := objRes[p.reqIdx]
			if res.N == len(o.Dst) && (res.Err == nil || errors.Is(res.Err, io.EOF)) {
				readTotal += res.N
				continue
			}
			if res.Err != nil {
				readTotal += res.N
				if errors.Is(res.Err, io.EOF) {
					return readTotal, fmt.Errorf(
						"%w: object %s truncated at offset %d (expected %d bytes, read %d)",
						ErrIntegrityMismatch,
						o.Key,
						o.Offset,
						len(o.Dst),
						res.N,
					)
				}
				return readTotal, res.Err
			}
			if res.N == 0 {
				return readTotal, fmt.Errorf(
					"%w: object %s returned zero bytes at offset %d",
					ErrIntegrityMismatch,
					o.Key,
					o.Offset,
				)
			}
			readTotal += res.N
			remN, remErr := readObjectExact(ctx, s, o.Key, o.Dst[res.N:], o.Offset+int64(res.N))
			readTotal += remN
			if remErr != nil {
				return readTotal, remErr
			}
		}
	}

	if hitEOF {
		return readTotal, io.EOF
	}
	return readTotal, nil
}

func readObjectExact(ctx context.Context, s objectstore.Store, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	read := 0
	for read < len(dst) {
		if err := ctx.Err(); err != nil {
			return read, err
		}
		n, err := s.ReadAt(ctx, key, dst[read:], off+int64(read))
		read += n
		if read == len(dst) && (err == nil || errors.Is(err, io.EOF)) {
			return read, nil
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return read, fmt.Errorf(
					"%w: object %s truncated at offset %d (expected %d bytes, read %d)",
					ErrIntegrityMismatch,
					key,
					off,
					len(dst),
					read,
				)
			}
			return read, err
		}
		if n == 0 {
			return read, fmt.Errorf(
				"%w: object %s returned zero bytes at offset %d",
				ErrIntegrityMismatch,
				key,
				off+int64(read),
			)
		}
	}
	return read, nil
}

func collectObjectKeys(extents []FileExtent) []string {
	if len(extents) == 0 {
		return []string{}
	}
	keys := make([]string, 0, len(extents))
	for _, ext := range extents {
		if ext.Key == "" {
			continue
		}
		keys = append(keys, string(ext.Key))
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func normalizeKeySet(keys []string) []string {
	if len(keys) == 0 {
		return nil
	}
	cp := make([]string, len(keys))
	copy(cp, keys)
	slices.Sort(cp)
	return slices.Compact(cp)
}

func diffObjectKeys(oldKeys, newKeys []string) (added []string, removed []string) {
	oldNorm := normalizeKeySet(oldKeys)
	newNorm := normalizeKeySet(newKeys)

	added = []string{}
	removed = []string{}

	i, j := 0, 0
	for i < len(oldNorm) && j < len(newNorm) {
		switch cmp.Compare(oldNorm[i], newNorm[j]) {
		case -1:
			removed = append(removed, oldNorm[i])
			i++
		case 1:
			added = append(added, newNorm[j])
			j++
		default:
			i++
			j++
		}
	}
	removed = append(removed, oldNorm[i:]...)
	added = append(added, newNorm[j:]...)
	return added, removed
}

func mapPackedSegments(segments []packSegment, packed []objectstore.Extent) (map[Ino][]FileExtent, error) {
	var segTotal int64
	for i, seg := range segments {
		if seg.Ino == 0 {
			return nil, fmt.Errorf("%w: pack segment %d has zero ino", ErrInvalidInput, i)
		}
		if seg.FileOffset < 0 {
			return nil, fmt.Errorf("%w: pack segment %d has negative file offset %d", ErrInvalidInput, i, seg.FileOffset)
		}
		if seg.Length <= 0 {
			return nil, fmt.Errorf("%w: pack segment %d has non-positive length %d", ErrInvalidInput, i, seg.Length)
		}
		if seg.ObjectOffset < 0 {
			return nil, fmt.Errorf("%w: pack segment %d has negative object offset %d", ErrInvalidInput, i, seg.ObjectOffset)
		}
		if seg.FileOffset > math.MaxInt64-seg.Length {
			return nil, fmt.Errorf("%w: pack segment %d file range overflows int64", ErrInvalidInput, i)
		}
		if seg.ObjectOffset > math.MaxInt64-seg.Length {
			return nil, fmt.Errorf("%w: pack segment %d object range overflows int64", ErrInvalidInput, i)
		}
		if segTotal > math.MaxInt64-seg.Length {
			return nil, fmt.Errorf("%w: total pack segments length overflows int64", ErrInvalidInput)
		}
		segTotal += seg.Length
	}

	var packedTotal int64
	for i, ext := range packed {
		if err := objectstore.ValidateKey(ext.Key); err != nil {
			return nil, fmt.Errorf("%w: packed extent %d invalid key: %w", ErrInvalidInput, i, err)
		}
		if ext.Offset < 0 {
			return nil, fmt.Errorf("%w: packed extent %d has negative offset %d", ErrInvalidInput, i, ext.Offset)
		}
		if ext.Length < 0 {
			return nil, fmt.Errorf("%w: packed extent %d has negative length %d", ErrInvalidInput, i, ext.Length)
		}
		if ext.Offset > math.MaxInt64-ext.Length {
			return nil, fmt.Errorf("%w: packed extent %d range overflows int64", ErrInvalidInput, i)
		}
		if packedTotal > math.MaxInt64-ext.Length {
			return nil, fmt.Errorf("%w: total packed extents length overflows int64", ErrInvalidInput)
		}
		packedTotal += ext.Length
	}

	if segTotal != packedTotal {
		return nil, fmt.Errorf(
			"%w: packed total length %d does not match segments total length %d",
			ErrIntegrityMismatch,
			packedTotal,
			segTotal,
		)
	}

	result := make(map[Ino][]FileExtent)
	if len(segments) == 0 {
		return result, nil
	}

	pIdx := 0
	var pConsumed int64
	for _, seg := range segments {
		segRemaining := seg.Length
		curFileOff := seg.FileOffset
		for segRemaining > 0 {
			for pIdx < len(packed) && packed[pIdx].Length-pConsumed == 0 {
				pIdx++
				pConsumed = 0
			}
			if pIdx >= len(packed) {
				return nil, fmt.Errorf("%w: packed extents exhausted prematurely", ErrIntegrityMismatch)
			}
			p := packed[pIdx]
			take := min(segRemaining, p.Length-pConsumed)
			result[seg.Ino] = append(result[seg.Ino], FileExtent{
				FileOffset:   curFileOff,
				Length:       take,
				Key:          p.Key,
				ObjectOffset: p.Offset + pConsumed,
			})
			curFileOff += take
			segRemaining -= take
			pConsumed += take
			if pConsumed == p.Length {
				pIdx++
				pConsumed = 0
			}
		}
	}

	for ino, exts := range result {
		slices.SortFunc(exts, compareFileExtents)
		if err := validateExtentList(exts); err != nil {
			return nil, fmt.Errorf("ino %d: %w", ino, err)
		}
		result[ino] = mergeAdjacentExtents(exts)
	}
	return result, nil
}

func replacePackedExtents(existing []FileExtent, packedKeys map[objectstore.ObjectKey]struct{}, replacements []FileExtent) ([]FileExtent, error) {
	if err := validateExtentList(existing); err != nil {
		return nil, err
	}
	for i, ext := range replacements {
		if err := validateFileExtentItem(ext, i); err != nil {
			return nil, err
		}
	}

	combined := make([]FileExtent, 0, len(existing)+len(replacements))
	for _, ext := range existing {
		if _, replaced := packedKeys[ext.Key]; replaced {
			continue
		}
		combined = append(combined, ext)
	}
	combined = append(combined, replacements...)

	slices.SortFunc(combined, compareFileExtents)
	if err := validateExtentList(combined); err != nil {
		return nil, err
	}
	return mergeAdjacentExtents(combined), nil
}

func compareFileExtents(a, b FileExtent) int {
	if c := cmp.Compare(a.FileOffset, b.FileOffset); c != 0 {
		return c
	}
	return cmp.Compare(a.Length, b.Length)
}
