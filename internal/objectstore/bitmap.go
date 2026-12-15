package objectstore

import (
	"fmt"
	"math"
	"math/bits"
)

type chunkBitmap struct {
	size        int64
	chunkSize   int64
	numChunks   int
	bits        []byte
	cachedBytes int64
}

func computeNumChunks(size, chunkSize int64) (int, error) {
	if size < 0 {
		return 0, fmt.Errorf("%w: negative object size %d", ErrInvalidInput, size)
	}
	if chunkSize <= 0 {
		return 0, fmt.Errorf("%w: non-positive chunk size %d", ErrInvalidInput, chunkSize)
	}
	if size == 0 {
		return 0, nil
	}
	n := (size-1)/chunkSize + 1
	if n > math.MaxInt {
		return 0, fmt.Errorf("%w: chunk count %d overflows int", ErrInvalidInput, n)
	}
	return int(n), nil
}

func newEmptyChunkBitmap(size, chunkSize int64) (*chunkBitmap, error) {
	numChunks, err := computeNumChunks(size, chunkSize)
	if err != nil {
		return nil, err
	}
	byteLen := (numChunks + 7) / 8
	return &chunkBitmap{
		size:        size,
		chunkSize:   chunkSize,
		numChunks:   numChunks,
		bits:        make([]byte, byteLen),
		cachedBytes: 0,
	}, nil
}

func newFullChunkBitmap(size, chunkSize int64) (*chunkBitmap, error) {
	bm, err := newEmptyChunkBitmap(size, chunkSize)
	if err != nil {
		return nil, err
	}
	fullBytes := bm.numChunks / 8
	for i := range fullBytes {
		bm.bits[i] = 0xff
	}
	if rem := bm.numChunks % 8; rem > 0 {
		bm.bits[fullBytes] = byte((1 << uint(rem)) - 1)
	}
	bm.cachedBytes = size
	return bm, nil
}

func chunkBitmapFromBytes(size, chunkSize int64, raw []byte) (*chunkBitmap, error) {
	bm, err := newEmptyChunkBitmap(size, chunkSize)
	if err != nil {
		return nil, err
	}
	if len(raw) != len(bm.bits) {
		return nil, fmt.Errorf(
			"%w: bitmap length %d does not match expected %d for size=%d chunkSize=%d",
			ErrIntegrityMismatch,
			len(raw),
			len(bm.bits),
			size,
			chunkSize,
		)
	}
	copy(bm.bits, raw)
	if rem := bm.numChunks % 8; rem > 0 && len(bm.bits) > 0 {
		bm.bits[len(bm.bits)-1] &= byte((1 << uint(rem)) - 1)
	}
	bm.cachedBytes = bm.recomputeCachedBytes()
	return bm, nil
}

func (b *chunkBitmap) Size() int64 {
	return b.size
}

func (b *chunkBitmap) ChunkSize() int64 {
	return b.chunkSize
}

func (b *chunkBitmap) NumChunks() int {
	return b.numChunks
}

func (b *chunkBitmap) ChunkOffset(idx int) int64 {
	return int64(idx) * b.chunkSize
}

func (b *chunkBitmap) ChunkLen(idx int) int64 {
	if idx < 0 || idx >= b.numChunks {
		return 0
	}
	if idx == b.numChunks-1 {
		return b.size - int64(idx)*b.chunkSize
	}
	return b.chunkSize
}

func (b *chunkBitmap) Has(idx int) bool {
	if idx < 0 || idx >= b.numChunks {
		return false
	}
	return (b.bits[idx/8] & (1 << uint(idx%8))) != 0
}

func (b *chunkBitmap) Set(idx int) bool {
	if idx < 0 || idx >= b.numChunks {
		return false
	}
	mask := byte(1 << uint(idx%8))
	if (b.bits[idx/8] & mask) != 0 {
		return false
	}
	b.bits[idx/8] |= mask
	b.cachedBytes += b.ChunkLen(idx)
	return true
}

func (b *chunkBitmap) MissingInRange(first, last int) []int {
	if b.numChunks == 0 || first > last || last < 0 || first >= b.numChunks {
		return nil
	}
	if first < 0 {
		first = 0
	}
	if last >= b.numChunks {
		last = b.numChunks - 1
	}
	var missing []int
	for i := first; i <= last; i++ {
		if !b.Has(i) {
			missing = append(missing, i)
		}
	}
	return missing
}

func (b *chunkBitmap) Merge(other *chunkBitmap) error {
	if other == nil {
		return nil
	}
	if b.size != other.size || b.chunkSize != other.chunkSize || len(b.bits) != len(other.bits) {
		return fmt.Errorf(
			"%w: cannot merge incompatible bitmaps (%d/%d vs %d/%d)",
			ErrInvalidInput,
			b.size,
			b.chunkSize,
			other.size,
			other.chunkSize,
		)
	}
	for i := range b.bits {
		b.bits[i] |= other.bits[i]
	}
	b.cachedBytes = b.recomputeCachedBytes()
	return nil
}

func (b *chunkBitmap) CachedBytes() int64 {
	return b.cachedBytes
}

func (b *chunkBitmap) IsFull() bool {
	return b.numChunks == 0 || b.cachedBytes == b.size
}

func (b *chunkBitmap) CacheState() CacheState {
	if b.IsFull() {
		return CacheFull
	}
	if b.cachedBytes == 0 {
		return CacheNone
	}
	return CachePartial
}

func (b *chunkBitmap) Bytes() []byte {
	out := make([]byte, len(b.bits))
	copy(out, b.bits)
	return out
}

func (b *chunkBitmap) Clone() *chunkBitmap {
	if b == nil {
		return nil
	}
	return &chunkBitmap{
		size:        b.size,
		chunkSize:   b.chunkSize,
		numChunks:   b.numChunks,
		bits:        b.Bytes(),
		cachedBytes: b.cachedBytes,
	}
}

func (b *chunkBitmap) recomputeCachedBytes() int64 {
	if b.numChunks == 0 {
		return 0
	}
	var setCount int64
	for _, v := range b.bits {
		setCount += int64(bits.OnesCount8(v))
	}
	if setCount == 0 {
		return 0
	}
	if b.Has(b.numChunks - 1) {
		return (setCount-1)*b.chunkSize + b.ChunkLen(b.numChunks-1)
	}
	return setCount * b.chunkSize
}
