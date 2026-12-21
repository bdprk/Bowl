package ext4blk

import (
	"cmp"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const DefaultMaxIdleImages = 16

var (
	ErrNilContext    = errors.New("ext4blk: nil context")
	ErrInvalidInput  = errors.New("ext4blk: invalid input")
	ErrClosed        = errors.New("ext4blk: closed")
	ErrReadOnly      = errors.New("ext4blk: device is read-only")
	ErrOutOfRange    = errors.New("ext4blk: offset out of range")
	ErrInvalidFormat = errors.New("ext4blk: invalid ext4 format")
	ErrQuotaExceeded = errors.New("ext4blk: quota exceeded")
)

type ExtentReader interface {
	ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error)
}

type BatchExtentReader interface {
	ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error)
}

type metaIndexEntry struct {
	lba     uint64
	fileOff int64
}

type cachedImage struct {
	layerID      layer.LayerID
	diskSize     int64
	blockSize    uint32
	metaPath     string
	metaFile     *os.File
	metaIndex    []metaIndexEntry
	dataRuns     []ext4meta.DataRun
	baseManifest *ext4meta.BaseManifest

	refs    int
	lruElem *list.Element
}

func (ci *cachedImage) destroy() error {
	var firstErr error
	if ci.metaFile != nil {
		if err := ci.metaFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		ci.metaFile = nil
	}
	if ci.metaPath != "" {
		if err := os.Remove(ci.metaPath); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
		ci.metaPath = ""
	}
	return firstErr
}

type inflightLoad struct {
	done chan struct{}
	err  error
}

type ImageCache struct {
	cacheDir string
	maxIdle  int
	seq      atomic.Uint64
	ioStats  IOStats

	mu       sync.Mutex
	closed   bool
	entries  map[layer.LayerID]*cachedImage
	inflight map[layer.LayerID]*inflightLoad
	lru      *list.List
}

func NewImageCache(cacheDir string, maxIdle int) (*ImageCache, error) {
	if strings.TrimSpace(cacheDir) == "" {
		return nil, fmt.Errorf("%w: cacheDir must not be empty", ErrInvalidInput)
	}
	if maxIdle < 0 {
		return nil, fmt.Errorf("%w: maxIdle must not be negative", ErrInvalidInput)
	}
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, err
	}
	return &ImageCache{
		cacheDir: cacheDir,
		maxIdle:  maxIdle,
		entries:  make(map[layer.LayerID]*cachedImage),
		inflight: make(map[layer.LayerID]*inflightLoad),
		lru:      list.New(),
	}, nil
}

func (c *ImageCache) Acquire(
	ctx context.Context,
	layerID layer.LayerID,
	loader func(ctx context.Context) (*ext4meta.Bundle, error),
	reader ExtentReader,
) (*SharedImage, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if loader == nil {
		return nil, fmt.Errorf("%w: loader must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClosed
		}
		if entry, ok := c.entries[layerID]; ok {
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			entry.refs++
			c.mu.Unlock()
			return &SharedImage{
				cache:  c,
				entry:  entry,
				reader: reader,
			}, nil
		}
		if call, ok := c.inflight[layerID]; ok {
			c.mu.Unlock()
			select {
			case <-call.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if call.err != nil {
				if errors.Is(call.err, context.Canceled) && ctx.Err() == nil {
					continue
				}
				return nil, call.err
			}
			continue
		}

		call := &inflightLoad{done: make(chan struct{})}
		c.inflight[layerID] = call
		c.mu.Unlock()

		entry, loadErr := c.loadEntry(ctx, layerID, loader)

		c.mu.Lock()
		delete(c.inflight, layerID)
		if loadErr != nil {
			call.err = loadErr
			close(call.done)
			c.mu.Unlock()
			return nil, loadErr
		}
		if c.closed {
			call.err = ErrClosed
			close(call.done)
			c.mu.Unlock()
			_ = entry.destroy()
			return nil, ErrClosed
		}
		entry.refs = 1
		c.entries[layerID] = entry
		close(call.done)
		c.mu.Unlock()

		return &SharedImage{
			cache:  c,
			entry:  entry,
			reader: reader,
		}, nil
	}
}

func (c *ImageCache) loadEntry(
	ctx context.Context,
	layerID layer.LayerID,
	loader func(ctx context.Context) (*ext4meta.Bundle, error),
) (*cachedImage, error) {
	bundle, err := loader(ctx)
	if err != nil {
		return nil, err
	}
	if bundle == nil {
		return nil, fmt.Errorf("%w: loader returned nil bundle", ErrInvalidFormat)
	}
	if bundle.DiskSizeBytes <= 0 {
		return nil, fmt.Errorf("%w: invalid disk size %d", ErrInvalidFormat, bundle.DiskSizeBytes)
	}
	blockSize := bundle.BlockSize
	if blockSize == 0 {
		blockSize = ext4meta.BlockSize
	}
	if blockSize != ext4meta.BlockSize {
		return nil, fmt.Errorf("%w: unsupported block size %d", ErrInvalidFormat, blockSize)
	}

	metaBlocks := bundle.MetaBlocks
	if !slices.IsSortedFunc(metaBlocks, func(a, b ext4meta.MetaBlock) int {
		return cmp.Compare(a.LBA, b.LBA)
	}) {
		metaBlocks = slices.Clone(metaBlocks)
		slices.SortFunc(metaBlocks, func(a, b ext4meta.MetaBlock) int {
			return cmp.Compare(a.LBA, b.LBA)
		})
	}

	tmpFile, err := os.CreateTemp(c.cacheDir, "meta-*.tmp")
	if err != nil {
		return nil, err
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	metaIndex := make([]metaIndexEntry, 0, len(metaBlocks))
	var curOff int64
	for _, mb := range metaBlocks {
		if len(mb.Data) != int(blockSize) {
			return nil, fmt.Errorf("%w: meta block %d length %d != %d", ErrInvalidFormat, mb.LBA, len(mb.Data), blockSize)
		}
		n, writeErr := tmpFile.Write(mb.Data)
		if writeErr != nil {
			return nil, writeErr
		}
		if n != len(mb.Data) {
			return nil, io.ErrShortWrite
		}
		metaIndex = append(metaIndex, metaIndexEntry{
			lba:     mb.LBA,
			fileOff: curOff,
		})
		curOff += int64(blockSize)
	}
	if err := tmpFile.Close(); err != nil {
		return nil, err
	}

	finalName := fmt.Sprintf("%s-%d.meta", sanitizeFilename(string(layerID)), c.seq.Add(1))
	finalPath := filepath.Join(c.cacheDir, finalName)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return nil, err
	}
	cleanupTmp = false

	metaFile, err := os.Open(finalPath)
	if err != nil {
		_ = os.Remove(finalPath)
		return nil, err
	}

	dataRuns := slices.Clone(bundle.DataRuns)
	slices.SortFunc(dataRuns, func(a, b ext4meta.DataRun) int {
		if d := cmp.Compare(a.StartLBA, b.StartLBA); d != 0 {
			return d
		}
		return cmp.Compare(a.BlockOffset, b.BlockOffset)
	})

	manifest := bundle.BaseManifest
	return &cachedImage{
		layerID:      layerID,
		diskSize:     bundle.DiskSizeBytes,
		blockSize:    blockSize,
		metaPath:     finalPath,
		metaFile:     metaFile,
		metaIndex:    metaIndex,
		dataRuns:     dataRuns,
		baseManifest: &manifest,
	}, nil
}

func (c *ImageCache) releaseEntry(entry *cachedImage) error {
	var toDestroy []*cachedImage

	c.mu.Lock()
	entry.refs--
	if entry.refs == 0 {
		if c.closed || c.maxIdle == 0 {
			delete(c.entries, entry.layerID)
			toDestroy = append(toDestroy, entry)
		} else {
			entry.lruElem = c.lru.PushFront(entry)
			for c.lru.Len() > c.maxIdle {
				back := c.lru.Back()
				if back == nil {
					break
				}
				c.lru.Remove(back)
				victim := back.Value.(*cachedImage)
				victim.lruElem = nil
				delete(c.entries, victim.layerID)
				toDestroy = append(toDestroy, victim)
			}
		}
	}
	c.mu.Unlock()

	var firstErr error
	for _, item := range toDestroy {
		if err := item.destroy(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *ImageCache) Close() error {
	var toDestroy []*cachedImage

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	for id, entry := range c.entries {
		if entry.refs == 0 {
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, id)
			toDestroy = append(toDestroy, entry)
		}
	}
	c.mu.Unlock()

	var firstErr error
	for _, item := range toDestroy {
		if err := item.destroy(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *ImageCache) Stats() (total int, idle int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.lru.Len()
}

func (c *ImageCache) IOStats() IOStatsSnapshot {
	if c == nil {
		return IOStatsSnapshot{}
	}
	return c.ioStats.Snapshot()
}

func (c *ImageCache) IOStatsPtr() *IOStats {
	if c == nil {
		return nil
	}
	return &c.ioStats
}

type SharedImage struct {
	cache    *ImageCache
	entry    *cachedImage
	reader   ExtentReader
	released atomic.Bool
}

func (s *SharedImage) LayerID() layer.LayerID {
	return s.entry.layerID
}

func (s *SharedImage) BaseManifest() *ext4meta.BaseManifest {
	return s.entry.baseManifest
}

func (s *SharedImage) Size() int64 {
	return s.entry.diskSize
}

func (s *SharedImage) BlockSize() uint32 {
	return s.entry.blockSize
}

func (s *SharedImage) Release() error {
	if s == nil || s.cache == nil || s.entry == nil {
		return nil
	}
	if !s.released.CompareAndSwap(false, true) {
		return nil
	}
	return s.cache.releaseEntry(s.entry)
}

func (s *SharedImage) ReadAt(p []byte, off int64) (int, error) {
	return s.ReadAtContext(context.Background(), p, off)
}

func (s *SharedImage) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if s.released.Load() {
		return 0, ErrClosed
	}
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= s.entry.diskSize {
		return 0, io.EOF
	}

	var eofErr error
	req := p
	if int64(len(req)) > s.entry.diskSize-off {
		req = p[:s.entry.diskSize-off]
		eofErr = io.EOF
	}

	bs := int64(s.entry.blockSize)
	var batch []layer.ExtentReadRequest
	done := 0
	for done < len(req) {
		curOff := off + int64(done)
		lba := uint64(curOff / bs)
		inBlkOff := curOff % bs
		take := min(int64(len(req)-done), bs-inBlkOff)

		if fileOff, ok := findMetaBlock(s.entry.metaIndex, lba); ok {
			dst := req[done : done+int(take)]
			n, err := s.entry.metaFile.ReadAt(dst, fileOff+inBlkOff)
			if err != nil {
				return done + n, err
			}
			if s.cache != nil {
				s.cache.ioStats.readMetaCacheHitOps.Add(1)
			}
			done += int(take)
			continue
		}

		segStart := done
		segEnd := done + int(take)
		for segEnd < len(req) {
			nextOff := off + int64(segEnd)
			nextLBA := uint64(nextOff / bs)
			if _, ok := findMetaBlock(s.entry.metaIndex, nextLBA); ok {
				break
			}
			nextTake := min(int64(len(req)-segEnd), bs-(nextOff%bs))
			segEnd += int(nextTake)
		}

		s.collectDataRunRequests(uint64(curOff), uint64(off+int64(segEnd)), req[segStart:segEnd], &batch)
		done = segEnd
	}

	if err := s.executeExtentBatch(ctx, batch); err != nil {
		return 0, err
	}
	if len(batch) > 0 && s.cache != nil {
		s.cache.ioStats.readObjectStoreMissOps.Add(int64(len(batch)))
	}
	return len(req), eofErr
}

func (s *SharedImage) collectDataRunRequests(segStart, segEnd uint64, segDst []byte, batch *[]layer.ExtentReadRequest) {
	if segStart >= segEnd {
		return
	}
	runs := s.entry.dataRuns
	if len(runs) == 0 {
		clear(segDst)
		return
	}
	bs := uint64(s.entry.blockSize)
	startLBA := segStart / bs
	endLBA := (segEnd - 1) / bs
	idx := findFirstDataRun(runs, startLBA)

	var covered uint64
	for i := idx; i < len(runs); i++ {
		r := runs[i]
		if r.StartLBA > endLBA {
			break
		}
		if r.ValidBytes == 0 {
			continue
		}

		diskValidStart := r.StartLBA*bs + uint64(r.BlockOffset)
		diskValidEnd := diskValidStart + r.ValidBytes
		ovStart := max(segStart, diskValidStart)
		ovEnd := min(segEnd, diskValidEnd)
		if ovStart >= ovEnd {
			continue
		}

		dstStart := ovStart - segStart
		dstEnd := ovEnd - segStart
		if dstStart > covered {
			clear(segDst[covered:dstStart])
		}
		if dstEnd > covered {
			covered = dstEnd
		}
		relOff := int64(ovStart - diskValidStart)

		*batch = append(*batch, layer.ExtentReadRequest{
			Extent: r.Extent,
			RelOff: relOff,
			Dst:    segDst[dstStart:dstEnd],
		})
	}
	if covered < uint64(len(segDst)) {
		clear(segDst[covered:])
	}
}

func (s *SharedImage) executeExtentBatch(ctx context.Context, batch []layer.ExtentReadRequest) error {
	if len(batch) == 0 {
		return nil
	}
	if s.reader == nil {
		return fmt.Errorf("%w: extent reader is nil", ErrInvalidInput)
	}
	if len(batch) == 1 {
		req := batch[0]
		n, err := s.reader.ReadExtent(ctx, req.Extent, req.Dst, req.RelOff)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n < len(req.Dst) {
			return io.ErrUnexpectedEOF
		}
		return nil
	}

	if br, ok := s.reader.(BatchExtentReader); ok {
		results, err := br.ReadExtentBatch(ctx, batch)
		if err != nil {
			return err
		}
		if len(results) != len(batch) {
			return io.ErrUnexpectedEOF
		}
		for i, res := range results {
			if res.Err != nil && !errors.Is(res.Err, io.EOF) {
				return res.Err
			}
			if res.N < len(batch[i].Dst) {
				return io.ErrUnexpectedEOF
			}
		}
		return nil
	}

	for _, req := range batch {
		n, err := s.reader.ReadExtent(ctx, req.Extent, req.Dst, req.RelOff)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n < len(req.Dst) {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

func findMetaBlock(index []metaIndexEntry, lba uint64) (int64, bool) {
	lo, hi := 0, len(index)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if index[mid].lba < lba {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(index) && index[lo].lba == lba {
		return index[lo].fileOff, true
	}
	return 0, false
}

func findFirstDataRun(runs []ext4meta.DataRun, lba uint64) int {
	lo, hi := 0, len(runs)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if runs[mid].StartLBA+runs[mid].BlockCount <= lba {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func sanitizeFilename(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "img"
	}
	return b.String()
}
