package ext4blk

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	committedDeltaFile = "committed.delta"
	committedIdxFile   = "committed.idx"
	activeDeltaFile    = "active.delta"
	activeIdxFile      = "active.idx"

	idxMagic      = "BIDX"
	idxVersion    = 1
	idxHeaderSize = 24
	idxEntrySize  = 16
)

type deltaStore struct {
	workDir   string
	prefix    string
	fixedName string
	readOnly  bool
	blockSize int64

	path     string
	file     *os.File
	slots    map[uint64]int64
	nextSlot int64
}

func newTempDeltaStore(workDir, prefix string, blockSize int64) *deltaStore {
	return &deltaStore{
		workDir:   workDir,
		prefix:    prefix,
		blockSize: blockSize,
		slots:     make(map[uint64]int64),
	}
}

func newFixedDeltaStore(workDir, fixedName string, blockSize int64) *deltaStore {
	return &deltaStore{
		workDir:   workDir,
		fixedName: fixedName,
		blockSize: blockSize,
		slots:     make(map[uint64]int64),
	}
}

func (d *deltaStore) ensureFile() error {
	if d.file != nil {
		return nil
	}
	if d.readOnly {
		return ErrReadOnly
	}
	if d.fixedName != "" {
		p := filepath.Join(d.workDir, d.fixedName)
		f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		d.file = f
		d.path = p
		return nil
	}
	f, err := os.CreateTemp(d.workDir, d.prefix+"-*.delta")
	if err != nil {
		return err
	}
	d.file = f
	d.path = f.Name()
	return nil
}

func (d *deltaStore) writeBlock(lba uint64, data []byte) error {
	if err := d.ensureFile(); err != nil {
		return err
	}
	slot, ok := d.slots[lba]
	if !ok || slot < 0 {
		slot = d.nextSlot
		d.nextSlot++
		d.slots[lba] = slot
	}
	n, err := d.file.WriteAt(data, slot*d.blockSize)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func (d *deltaStore) discardBlock(lba uint64) {
	d.slots[lba] = -1
}

func (d *deltaStore) readBlock(lba uint64, dst []byte) (found bool, err error) {
	slot, ok := d.slots[lba]
	if !ok {
		return false, nil
	}
	if slot < 0 {
		clear(dst)
		return true, nil
	}
	if d.file == nil {
		return false, fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
	}
	n, err := d.file.ReadAt(dst, slot*d.blockSize)
	if err != nil {
		return false, err
	}
	if n != len(dst) {
		return false, io.ErrUnexpectedEOF
	}
	return true, nil
}

func (d *deltaStore) hasBlock(lba uint64) bool {
	_, ok := d.slots[lba]
	return ok
}

func (d *deltaStore) sync() error {
	if d.file == nil || d.readOnly {
		return nil
	}
	return d.file.Sync()
}

func (d *deltaStore) closeHandleOnly() error {
	var firstErr error
	if d.file != nil {
		if err := d.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		d.file = nil
	}
	d.slots = nil
	return firstErr
}

func (d *deltaStore) closeAndDelete() error {
	var firstErr error
	if d.file != nil {
		if err := d.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		d.file = nil
	}
	if d.path != "" {
		if err := os.Remove(d.path); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
		d.path = ""
	}
	d.slots = nil
	return firstErr
}

func decodeDeltaIndex(raw []byte, blockSize int64) (map[uint64]int64, int64, error) {
	if len(raw) < idxHeaderSize {
		return nil, -1, fmt.Errorf("index too short: %d", len(raw))
	}
	if string(raw[0:4]) != idxMagic {
		return nil, -1, fmt.Errorf("bad index magic %q", string(raw[0:4]))
	}
	if ver := binary.LittleEndian.Uint32(raw[4:8]); ver != idxVersion {
		return nil, -1, fmt.Errorf("unsupported index version %d", ver)
	}
	if bs := binary.LittleEndian.Uint32(raw[8:12]); int64(bs) != blockSize {
		return nil, -1, fmt.Errorf("index block size %d != %d", bs, blockSize)
	}
	count := binary.LittleEndian.Uint64(raw[16:24])
	bodyLen := uint64(len(raw) - idxHeaderSize)
	if bodyLen%idxEntrySize != 0 || bodyLen/idxEntrySize != count {
		return nil, -1, fmt.Errorf("index length mismatch: count=%d body=%d", count, bodyLen)
	}

	slots := make(map[uint64]int64, count)
	var maxSlot int64 = -1
	maxValidSlot := (math.MaxInt64 / blockSize) - 1
	for i := uint64(0); i < count; i++ {
		off := idxHeaderSize + int(i)*idxEntrySize
		lba := binary.LittleEndian.Uint64(raw[off : off+8])
		slot := int64(binary.LittleEndian.Uint64(raw[off+8 : off+16]))
		if slot < -1 || slot > maxValidSlot {
			return nil, -1, fmt.Errorf("invalid slot %d for lba %d", slot, lba)
		}
		if slot > maxSlot {
			maxSlot = slot
		}
		slots[lba] = slot
	}
	return slots, maxSlot, nil
}

func writeIndexAtomic(idxPath string, blockSize int64, slots map[uint64]int64) error {
	type pair struct {
		lba  uint64
		slot int64
	}
	entries := make([]pair, 0, len(slots))
	for lba, slot := range slots {
		entries = append(entries, pair{lba: lba, slot: slot})
	}
	slices.SortFunc(entries, func(a, b pair) int {
		return cmp.Compare(a.lba, b.lba)
	})

	buf := make([]byte, idxHeaderSize+len(entries)*idxEntrySize)
	copy(buf[0:4], idxMagic)
	binary.LittleEndian.PutUint32(buf[4:8], idxVersion)
	binary.LittleEndian.PutUint32(buf[8:12], uint32(blockSize))
	binary.LittleEndian.PutUint32(buf[12:16], 0)
	binary.LittleEndian.PutUint64(buf[16:24], uint64(len(entries)))
	for i, e := range entries {
		off := idxHeaderSize + i*idxEntrySize
		binary.LittleEndian.PutUint64(buf[off:off+8], e.lba)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], uint64(e.slot))
	}

	tmp, err := os.CreateTemp(filepath.Dir(idxPath), ".idx-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(buf); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, idxPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func loadDeltaStore(workDir, deltaName, idxName string, blockSize int64, readOnly bool) (*deltaStore, error) {
	idxPath := filepath.Join(workDir, idxName)
	raw, err := os.ReadFile(idxPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	slots, maxSlot, err := decodeDeltaIndex(raw, blockSize)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalidFormat, idxName, err)
	}

	ds := &deltaStore{
		workDir:   workDir,
		fixedName: deltaName,
		readOnly:  readOnly,
		blockSize: blockSize,
		slots:     slots,
		nextSlot:  maxSlot + 1,
	}
	if maxSlot >= 0 {
		deltaPath := filepath.Join(workDir, deltaName)
		flag := os.O_RDWR
		if readOnly {
			flag = os.O_RDONLY
		}
		f, err := os.OpenFile(deltaPath, flag, 0)
		if err != nil {
			return nil, fmt.Errorf("%w: open %s: %v", ErrInvalidFormat, deltaName, err)
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		needSize := (maxSlot + 1) * blockSize
		if info.Size() < needSize {
			_ = f.Close()
			return nil, fmt.Errorf("%w: %s size %d < required %d", ErrInvalidFormat, deltaName, info.Size(), needSize)
		}
		ds.file = f
		ds.path = deltaPath
	}
	return ds, nil
}

func persistDeltaStore(workDir, deltaName, idxName string, blockSize int64, ds *deltaStore) error {
	deltaPath := filepath.Join(workDir, deltaName)
	idxPath := filepath.Join(workDir, idxName)

	if ds == nil || len(ds.slots) == 0 {
		var firstErr error
		if ds != nil {
			if err := ds.closeAndDelete(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if err := removeIfExists(idxPath); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := removeIfExists(deltaPath); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}

	hasDataSlot := false
	for _, slot := range ds.slots {
		if slot >= 0 {
			hasDataSlot = true
			break
		}
	}

	if ds.file != nil {
		if err := ds.file.Sync(); err != nil {
			_ = ds.file.Close()
			ds.file = nil
			return err
		}
		if err := ds.file.Close(); err != nil {
			ds.file = nil
			return err
		}
		ds.file = nil
	}

	if hasDataSlot {
		if ds.path == "" {
			return fmt.Errorf("%w: delta store missing backing file", ErrInvalidFormat)
		}
		if ds.path != deltaPath {
			if err := os.Rename(ds.path, deltaPath); err != nil {
				return err
			}
			ds.path = deltaPath
		}
	} else {
		if ds.path != "" && ds.path != deltaPath {
			_ = removeIfExists(ds.path)
		}
		if err := removeIfExists(deltaPath); err != nil {
			return err
		}
		ds.path = ""
	}

	if err := writeIndexAtomic(idxPath, blockSize, ds.slots); err != nil {
		return err
	}
	ds.slots = nil
	return nil
}

func mergeDeltaFallback(receiver, src *deltaStore, buf []byte) error {
	for lba, slot := range src.slots {
		if receiver.hasBlock(lba) {
			continue
		}
		if slot < 0 {
			receiver.discardBlock(lba)
			continue
		}
		found, err := src.readBlock(lba, buf)
		if err != nil {
			return err
		}
		if found {
			if err := receiver.writeBlock(lba, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func removeIfExists(p string) error {
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

type CoWDevice struct {
	id        string
	workDir   string
	readOnly  bool
	blockSize int64
	diskSize  int64
	base      *SharedImage
	seq       atomic.Uint64

	mu        sync.RWMutex
	committed *deltaStore
	frozen    []*deltaStore
	active    *deltaStore
	closed    bool
}

func NewCoWDevice(base *SharedImage, workDir, id string, readOnly bool) (*CoWDevice, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: base image must not be nil", ErrInvalidInput)
	}
	if !readOnly && strings.TrimSpace(workDir) == "" {
		return nil, fmt.Errorf("%w: workDir must not be empty", ErrInvalidInput)
	}
	if !readOnly {
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, err
		}
	}
	if id == "" {
		id = "bowl-rootfs"
	}
	dev := &CoWDevice{
		id:        id,
		workDir:   workDir,
		readOnly:  readOnly,
		blockSize: int64(base.BlockSize()),
		diskSize:  base.Size(),
		base:      base,
	}
	if !readOnly {
		dev.active = dev.newFixedDelta(activeDeltaFile)
	}
	return dev, nil
}

func OpenCoWDevice(base *SharedImage, workDir, id string, readOnly bool) (*CoWDevice, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: base image must not be nil", ErrInvalidInput)
	}
	if !readOnly && strings.TrimSpace(workDir) == "" {
		return nil, fmt.Errorf("%w: workDir must not be empty", ErrInvalidInput)
	}
	if !readOnly {
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, err
		}
	}
	if id == "" {
		id = "bowl-rootfs"
	}

	blockSize := int64(base.BlockSize())
	var committed, active *deltaStore
	if strings.TrimSpace(workDir) != "" {
		var err error
		committed, err = loadDeltaStore(workDir, committedDeltaFile, committedIdxFile, blockSize, readOnly)
		if err != nil {
			return nil, err
		}
		active, err = loadDeltaStore(workDir, activeDeltaFile, activeIdxFile, blockSize, readOnly)
		if err != nil {
			if committed != nil {
				_ = committed.closeHandleOnly()
			}
			return nil, err
		}
	}

	dev := &CoWDevice{
		id:        id,
		workDir:   workDir,
		readOnly:  readOnly,
		blockSize: blockSize,
		diskSize:  base.Size(),
		base:      base,
		committed: committed,
		active:    active,
	}
	if !readOnly && dev.active == nil {
		dev.active = dev.newFixedDelta(activeDeltaFile)
	}
	return dev, nil
}

func (d *CoWDevice) newTempDelta(kind string) *deltaStore {
	prefix := fmt.Sprintf("cow-%s-%d", kind, d.seq.Add(1))
	return newTempDeltaStore(d.workDir, prefix, d.blockSize)
}

func (d *CoWDevice) newFixedDelta(fixedName string) *deltaStore {
	return newFixedDeltaStore(d.workDir, fixedName, d.blockSize)
}

func (d *CoWDevice) Size() int64 {
	return d.diskSize
}

func (d *CoWDevice) BlockSize() uint32 {
	return uint32(d.blockSize)
}

func (d *CoWDevice) ReadOnly() bool {
	return d.readOnly
}

func (d *CoWDevice) ID() string {
	return d.id
}

func (d *CoWDevice) HasUncommittedDelta() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return false
	}
	if d.active != nil && len(d.active.slots) > 0 {
		return true
	}
	for _, f := range d.frozen {
		if f != nil && len(f.slots) > 0 {
			return true
		}
	}
	return false
}

func (d *CoWDevice) findDeltaLocked(lba uint64, includeActive bool, maxFrozenIdx int) *deltaStore {
	if includeActive && d.active != nil && d.active.hasBlock(lba) {
		return d.active
	}
	for i := maxFrozenIdx; i >= 0; i-- {
		if d.frozen[i].hasBlock(lba) {
			return d.frozen[i]
		}
	}
	if d.committed != nil && d.committed.hasBlock(lba) {
		return d.committed
	}
	return nil
}

func (d *CoWDevice) readBlockAtLayerLocked(lba uint64, dst []byte, includeActive bool, maxFrozenIdx int) error {
	if ds := d.findDeltaLocked(lba, includeActive, maxFrozenIdx); ds != nil {
		found, err := ds.readBlock(lba, dst)
		if err != nil {
			return err
		}
		if found {
			return nil
		}
	}
	n, err := d.base.ReadAt(dst, int64(lba)*d.blockSize)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if n < len(dst) {
		clear(dst[n:])
	}
	return nil
}

func (d *CoWDevice) readRangeLocked(p []byte, off int64, includeActive bool, maxFrozenIdx int) (int, error) {
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= d.diskSize {
		return 0, io.EOF
	}

	var eofErr error
	req := p
	if int64(len(req)) > d.diskSize-off {
		req = p[:d.diskSize-off]
		eofErr = io.EOF
	}

	var buf []byte
	done := 0
	for done < len(req) {
		curOff := off + int64(done)
		lba := uint64(curOff / d.blockSize)
		inBlkOff := curOff % d.blockSize
		take := min(int64(len(req)-done), d.blockSize-inBlkOff)

		if ds := d.findDeltaLocked(lba, includeActive, maxFrozenIdx); ds != nil {
			if inBlkOff == 0 && take == d.blockSize {
				if _, err := ds.readBlock(lba, req[done:done+int(take)]); err != nil {
					return done, err
				}
			} else {
				if buf == nil {
					buf = make([]byte, d.blockSize)
				}
				if _, err := ds.readBlock(lba, buf); err != nil {
					return done, err
				}
				copy(req[done:done+int(take)], buf[inBlkOff:inBlkOff+take])
			}
			done += int(take)
			continue
		}

		runStart := done
		runEnd := done + int(take)
		for runEnd < len(req) {
			nextOff := off + int64(runEnd)
			nextLBA := uint64(nextOff / d.blockSize)
			if d.findDeltaLocked(nextLBA, includeActive, maxFrozenIdx) != nil {
				break
			}
			nextTake := min(int64(len(req)-runEnd), d.blockSize-(nextOff%d.blockSize))
			runEnd += int(nextTake)
		}

		dst := req[runStart:runEnd]
		n, err := d.base.ReadAt(dst, curOff)
		if err != nil && !errors.Is(err, io.EOF) {
			return done + n, err
		}
		if n < len(dst) {
			clear(dst[n:])
		}
		done = runEnd
	}
	return done, eofErr
}

func (d *CoWDevice) ReadAt(p []byte, off int64) (int, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return 0, ErrClosed
	}
	return d.readRangeLocked(p, off, true, len(d.frozen)-1)
}

func (d *CoWDevice) WriteAt(p []byte, off int64) (int, error) {
	if d.readOnly {
		return 0, ErrReadOnly
	}
	if off < 0 || off+int64(len(p)) > d.diskSize {
		return 0, ErrOutOfRange
	}
	if len(p) == 0 {
		return 0, nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return 0, ErrClosed
	}
	if d.active == nil {
		d.active = d.newTempDelta("active")
	}

	buf := make([]byte, d.blockSize)
	done := 0
	for done < len(p) {
		curOff := off + int64(done)
		lba := uint64(curOff / d.blockSize)
		inBlkOff := curOff % d.blockSize
		take := min(int64(len(p)-done), d.blockSize-inBlkOff)

		if inBlkOff == 0 && take == d.blockSize {
			if err := d.active.writeBlock(lba, p[done:done+int(take)]); err != nil {
				return done, err
			}
		} else {
			if err := d.readBlockAtLayerLocked(lba, buf, true, len(d.frozen)-1); err != nil {
				return done, err
			}
			copy(buf[inBlkOff:inBlkOff+take], p[done:done+int(take)])
			if err := d.active.writeBlock(lba, buf); err != nil {
				return done, err
			}
		}
		done += int(take)
	}
	return done, nil
}

func (d *CoWDevice) Discard(off, length int64) error {
	if d.readOnly {
		return ErrReadOnly
	}
	if off < 0 || length < 0 || off+length > d.diskSize {
		return ErrOutOfRange
	}
	if length == 0 {
		return nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	if d.active == nil {
		d.active = d.newTempDelta("active")
	}

	buf := make([]byte, d.blockSize)
	var done int64
	for done < length {
		curOff := off + done
		lba := uint64(curOff / d.blockSize)
		inBlkOff := curOff % d.blockSize
		take := min(length-done, d.blockSize-inBlkOff)

		if inBlkOff == 0 && take == d.blockSize {
			d.active.discardBlock(lba)
		} else {
			if err := d.readBlockAtLayerLocked(lba, buf, true, len(d.frozen)-1); err != nil {
				return err
			}
			clear(buf[inBlkOff : inBlkOff+take])
			if err := d.active.writeBlock(lba, buf); err != nil {
				return err
			}
		}
		done += take
	}
	return nil
}

func (d *CoWDevice) Flush() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return ErrClosed
	}
	if !d.readOnly && d.active != nil {
		return d.active.sync()
	}
	return nil
}

type FrozenSnapshot struct {
	dev    *CoWDevice
	target *deltaStore
}

func (d *CoWDevice) Snapshot() (*FrozenSnapshot, error) {
	if d.readOnly {
		return nil, ErrReadOnly
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	if d.active == nil {
		d.active = d.newTempDelta("active")
	}
	snapTarget := d.active
	d.frozen = append(d.frozen, snapTarget)
	d.active = d.newTempDelta("active")
	return &FrozenSnapshot{
		dev:    d,
		target: snapTarget,
	}, nil
}

func (d *CoWDevice) findFrozenIdxLocked(target *deltaStore) int {
	for i, f := range d.frozen {
		if f == target {
			return i
		}
	}
	return -1
}

func (d *CoWDevice) CommitSnapshot(snap *FrozenSnapshot) error {
	if snap == nil || snap.dev != d || snap.target == nil {
		return fmt.Errorf("%w: invalid snapshot", ErrInvalidInput)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	idx := d.findFrozenIdxLocked(snap.target)
	if idx < 0 {
		return fmt.Errorf("%w: snapshot not active", ErrInvalidInput)
	}

	buf := make([]byte, d.blockSize)
	for i := 0; i <= idx; i++ {
		layerDelta := d.frozen[i]
		if len(layerDelta.slots) > 0 {
			if d.committed == nil {
				d.committed = d.newFixedDelta(committedDeltaFile)
			}
			for lba, slot := range layerDelta.slots {
				if slot < 0 {
					d.committed.discardBlock(lba)
					continue
				}
				found, err := layerDelta.readBlock(lba, buf)
				if err != nil {
					return err
				}
				if found {
					if err := d.committed.writeBlock(lba, buf); err != nil {
						return err
					}
				}
			}
		}
	}

	for i := 0; i <= idx; i++ {
		_ = d.frozen[i].closeAndDelete()
	}
	d.frozen = d.frozen[idx+1:]
	return nil
}

func (d *CoWDevice) AbortSnapshot(snap *FrozenSnapshot) error {
	if snap == nil || snap.dev != d || snap.target == nil {
		return fmt.Errorf("%w: invalid snapshot", ErrInvalidInput)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	idx := d.findFrozenIdxLocked(snap.target)
	if idx < 0 {
		return fmt.Errorf("%w: snapshot not active", ErrInvalidInput)
	}

	var receiver *deltaStore
	if idx+1 < len(d.frozen) {
		receiver = d.frozen[idx+1]
	} else {
		if d.active == nil {
			d.active = d.newTempDelta("active")
		}
		receiver = d.active
	}

	buf := make([]byte, d.blockSize)
	if err := mergeDeltaFallback(receiver, snap.target, buf); err != nil {
		return err
	}

	_ = snap.target.closeAndDelete()
	d.frozen = append(d.frozen[:idx], d.frozen[idx+1:]...)
	return nil
}

func (d *CoWDevice) Detach() error {
	if d.readOnly {
		return ErrReadOnly
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	d.closed = true
	active := d.active
	committed := d.committed
	frozen := d.frozen
	d.active = nil
	d.committed = nil
	d.frozen = nil
	d.mu.Unlock()

	var firstErr error
	if len(frozen) > 0 {
		if active == nil {
			active = d.newTempDelta("active")
		}
		buf := make([]byte, d.blockSize)
		for i := len(frozen) - 1; i >= 0; i-- {
			if err := mergeDeltaFallback(active, frozen[i], buf); err != nil && firstErr == nil {
				firstErr = err
			}
			if err := frozen[i].closeAndDelete(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}

	if err := persistDeltaStore(d.workDir, committedDeltaFile, committedIdxFile, d.blockSize, committed); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := persistDeltaStore(d.workDir, activeDeltaFile, activeIdxFile, d.blockSize, active); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (d *CoWDevice) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	active := d.active
	committed := d.committed
	frozen := d.frozen
	d.active = nil
	d.committed = nil
	d.frozen = nil
	d.mu.Unlock()

	var firstErr error
	closeStore := func(ds *deltaStore) {
		if ds == nil {
			return
		}
		var err error
		if d.readOnly {
			err = ds.closeHandleOnly()
		} else {
			err = ds.closeAndDelete()
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	closeStore(active)
	for _, f := range frozen {
		closeStore(f)
	}
	closeStore(committed)

	if !d.readOnly && strings.TrimSpace(d.workDir) != "" {
		for _, name := range []string{committedIdxFile, committedDeltaFile, activeIdxFile, activeDeltaFile} {
			if err := removeIfExists(filepath.Join(d.workDir, name)); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (s *FrozenSnapshot) Size() int64 {
	return s.dev.diskSize
}

func (s *FrozenSnapshot) BlockSize() uint32 {
	return uint32(s.dev.blockSize)
}

func (s *FrozenSnapshot) ReadAt(p []byte, off int64) (int, error) {
	if s == nil || s.dev == nil || s.target == nil {
		return 0, ErrInvalidInput
	}
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()
	if s.dev.closed {
		return 0, ErrClosed
	}
	idx := s.dev.findFrozenIdxLocked(s.target)
	if idx < 0 {
		return 0, ErrClosed
	}
	return s.dev.readRangeLocked(p, off, false, idx)
}

func (s *FrozenSnapshot) IsBlockDirty(lba uint64) bool {
	if s == nil || s.dev == nil || s.target == nil {
		return false
	}
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()
	if s.dev.closed {
		return false
	}
	return s.target.hasBlock(lba)
}

func (s *FrozenSnapshot) IsRangeDirty(startLBA uint64, count uint64) bool {
	if s == nil || s.dev == nil || s.target == nil || count == 0 {
		return false
	}
	s.dev.mu.RLock()
	defer s.dev.mu.RUnlock()
	if s.dev.closed || len(s.target.slots) == 0 {
		return false
	}
	endLBA := startLBA + count
	if count <= uint64(len(s.target.slots)) {
		for lba := startLBA; lba < endLBA; lba++ {
			if s.target.hasBlock(lba) {
				return true
			}
		}
		return false
	}
	for lba := range s.target.slots {
		if lba >= startLBA && lba < endLBA {
			return true
		}
	}
	return false
}

func (d *CoWDevice) WorkDir() string {
	return filepath.Clean(d.workDir)
}
