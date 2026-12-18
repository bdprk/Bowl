package ext4blk

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
)

var _ vhostblk.BlockBackend = (*CoWDevice)(nil)

type deltaStore struct {
	workDir   string
	prefix    string
	blockSize int64

	path     string
	file     *os.File
	slots    map[uint64]int64
	nextSlot int64
}

func newDeltaStore(workDir, prefix string, blockSize int64) *deltaStore {
	return &deltaStore{
		workDir:   workDir,
		prefix:    prefix,
		blockSize: blockSize,
		slots:     make(map[uint64]int64),
	}
}

func (d *deltaStore) ensureFile() error {
	if d.file != nil {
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
	if d.file == nil {
		return nil
	}
	return d.file.Sync()
}

func (d *deltaStore) close() error {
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
	if workDir != "" {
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
		dev.active = dev.newDelta("active")
	}
	return dev, nil
}

func (d *CoWDevice) newDelta(kind string) *deltaStore {
	prefix := fmt.Sprintf("cow-%s-%d", kind, d.seq.Add(1))
	return newDeltaStore(d.workDir, prefix, d.blockSize)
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
		return 0, vhostblk.ErrReadOnly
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
		d.active = d.newDelta("active")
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
		return vhostblk.ErrReadOnly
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
		d.active = d.newDelta("active")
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
	if d.active != nil {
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
		return nil, vhostblk.ErrReadOnly
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	if d.active == nil {
		d.active = d.newDelta("active")
	}
	snapTarget := d.active
	d.frozen = append(d.frozen, snapTarget)
	d.active = d.newDelta("active")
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
				d.committed = d.newDelta("committed")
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
		_ = d.frozen[i].close()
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
			d.active = d.newDelta("active")
		}
		receiver = d.active
	}

	buf := make([]byte, d.blockSize)
	for lba, slot := range snap.target.slots {
		if receiver.hasBlock(lba) {
			continue
		}
		if slot < 0 {
			receiver.discardBlock(lba)
			continue
		}
		found, err := snap.target.readBlock(lba, buf)
		if err != nil {
			return err
		}
		if found {
			if err := receiver.writeBlock(lba, buf); err != nil {
				return err
			}
		}
	}

	_ = snap.target.close()
	d.frozen = append(d.frozen[:idx], d.frozen[idx+1:]...)
	return nil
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
	if active != nil {
		if err := active.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, f := range frozen {
		if err := f.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if committed != nil {
		if err := committed.close(); err != nil && firstErr == nil {
			firstErr = err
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
