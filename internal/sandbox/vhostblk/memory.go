package vhostblk

import (
	"fmt"
	"sync"
)

type memoryRegion struct {
	guestPhysAddr uint64
	memorySize    uint64
	userspaceAddr uint64
	mmapOffset    uint64
	raw           []byte
	data          []byte
}

type MemoryTable struct {
	mu      sync.RWMutex
	regions []memoryRegion
}

func NewMemoryTable() *MemoryTable {
	return &MemoryTable{}
}

func (m *MemoryTable) RLock() {
	m.mu.RLock()
}

func (m *MemoryTable) RUnlock() {
	m.mu.RUnlock()
}

func (m *MemoryTable) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.regions)
}

func validateRegionSpec(spec VhostUserMemoryRegion) error {
	if spec.MemorySize == 0 {
		return fmt.Errorf("%w: region size is zero", ErrInvalidMemory)
	}
	if spec.GuestPhysAddr+spec.MemorySize < spec.GuestPhysAddr {
		return fmt.Errorf("%w: guest physical address overflow", ErrInvalidMemory)
	}
	if spec.UserspaceAddr+spec.MemorySize < spec.UserspaceAddr {
		return fmt.Errorf("%w: userspace address overflow", ErrInvalidMemory)
	}
	if spec.MmapOffset+spec.MemorySize < spec.MmapOffset {
		return fmt.Errorf("%w: mmap offset overflow", ErrInvalidMemory)
	}
	return nil
}

func regionsOverlapGPA(aStart, aSize, bStart, bSize uint64) bool {
	aEnd := aStart + aSize
	bEnd := bStart + bSize
	return aStart < bEnd && bStart < aEnd
}

func (m *MemoryTable) SetRegions(specs []VhostUserMemoryRegion, fds []int) error {
	defer closeFDs(fds)
	if len(specs) != len(fds) {
		return fmt.Errorf("%w: region count %d does not match fd count %d", ErrProtocol, len(specs), len(fds))
	}
	if uint64(len(specs)) > MaxMemSlots {
		return fmt.Errorf("%w: too many memory regions %d", ErrInvalidMemory, len(specs))
	}
	for i, spec := range specs {
		if err := validateRegionSpec(spec); err != nil {
			return err
		}
		for j := 0; j < i; j++ {
			if regionsOverlapGPA(spec.GuestPhysAddr, spec.MemorySize, specs[j].GuestPhysAddr, specs[j].MemorySize) {
				return fmt.Errorf("%w: overlapping guest physical memory regions", ErrInvalidMemory)
			}
		}
	}
	mapped := make([]memoryRegion, 0, len(specs))
	for i, spec := range specs {
		raw, data, err := mmapRegion(fds[i], spec.MmapOffset, spec.MemorySize)
		if err != nil {
			unmapAll(mapped)
			return err
		}
		mapped = append(mapped, memoryRegion{
			guestPhysAddr: spec.GuestPhysAddr,
			memorySize:    spec.MemorySize,
			userspaceAddr: spec.UserspaceAddr,
			mmapOffset:    spec.MmapOffset,
			raw:           raw,
			data:          data,
		})
	}
	m.mu.Lock()
	old := m.regions
	m.regions = mapped
	m.mu.Unlock()
	unmapAll(old)
	return nil
}

func (m *MemoryTable) AddRegion(spec VhostUserMemoryRegion, fd int) error {
	defer closeFD(fd)
	if err := validateRegionSpec(spec); err != nil {
		return err
	}
	raw, data, err := mmapRegion(fd, spec.MmapOffset, spec.MemorySize)
	if err != nil {
		return err
	}
	m.mu.Lock()
	if uint64(len(m.regions)) >= MaxMemSlots {
		m.mu.Unlock()
		_ = munmapRegion(raw)
		return fmt.Errorf("%w: max memory slots reached", ErrInvalidMemory)
	}
	for _, existing := range m.regions {
		if regionsOverlapGPA(spec.GuestPhysAddr, spec.MemorySize, existing.guestPhysAddr, existing.memorySize) {
			m.mu.Unlock()
			_ = munmapRegion(raw)
			return fmt.Errorf("%w: overlapping guest physical memory region", ErrInvalidMemory)
		}
	}
	m.regions = append(m.regions, memoryRegion{
		guestPhysAddr: spec.GuestPhysAddr,
		memorySize:    spec.MemorySize,
		userspaceAddr: spec.UserspaceAddr,
		mmapOffset:    spec.MmapOffset,
		raw:           raw,
		data:          data,
	})
	m.mu.Unlock()
	return nil
}

func (m *MemoryTable) RemoveRegion(spec VhostUserMemoryRegion) error {
	m.mu.Lock()
	idx := -1
	for i, r := range m.regions {
		if r.guestPhysAddr == spec.GuestPhysAddr && r.memorySize == spec.MemorySize &&
			(spec.UserspaceAddr == 0 || r.userspaceAddr == spec.UserspaceAddr) {
			idx = i
			break
		}
	}
	if idx < 0 {
		m.mu.Unlock()
		return fmt.Errorf("%w: region not found", ErrInvalidMemory)
	}
	removed := m.regions[idx]
	m.regions = append(m.regions[:idx], m.regions[idx+1:]...)
	m.mu.Unlock()
	return munmapRegion(removed.raw)
}

func (m *MemoryTable) Clear() {
	m.mu.Lock()
	old := m.regions
	m.regions = nil
	m.mu.Unlock()
	unmapAll(old)
}

func (m *MemoryTable) SliceHVA(hva, size uint64) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	end := hva + size
	if end < hva {
		return nil, fmt.Errorf("%w: HVA overflow", ErrInvalidMemory)
	}
	for i := range m.regions {
		r := &m.regions[i]
		rEnd := r.userspaceAddr + r.memorySize
		if hva >= r.userspaceAddr && end <= rEnd {
			off := hva - r.userspaceAddr
			return r.data[off : off+size], nil
		}
	}
	return nil, fmt.Errorf("%w: HVA 0x%x len %d unmapped", ErrInvalidMemory, hva, size)
}

func (m *MemoryTable) SliceGPA(gpa, size uint64) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	end := gpa + size
	if end < gpa {
		return nil, fmt.Errorf("%w: GPA overflow", ErrInvalidMemory)
	}
	for i := range m.regions {
		r := &m.regions[i]
		rEnd := r.guestPhysAddr + r.memorySize
		if gpa >= r.guestPhysAddr && end <= rEnd {
			off := gpa - r.guestPhysAddr
			return r.data[off : off+size], nil
		}
	}
	return nil, fmt.Errorf("%w: GPA 0x%x len %d unmapped", ErrInvalidMemory, gpa, size)
}

func (m *MemoryTable) MapGPA(gpa, size uint64) ([][]byte, error) {
	if size == 0 {
		return nil, nil
	}
	if gpa+size < gpa {
		return nil, fmt.Errorf("%w: GPA overflow", ErrInvalidMemory)
	}
	if single, err := m.SliceGPA(gpa, size); err == nil {
		return [][]byte{single}, nil
	}
	var chunks [][]byte
	cur := gpa
	rem := size
	for rem > 0 {
		found := false
		for i := range m.regions {
			r := &m.regions[i]
			rEnd := r.guestPhysAddr + r.memorySize
			if cur >= r.guestPhysAddr && cur < rEnd {
				avail := rEnd - cur
				take := rem
				if avail < take {
					take = avail
				}
				off := cur - r.guestPhysAddr
				chunks = append(chunks, r.data[off:off+take])
				cur += take
				rem -= take
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("%w: GPA 0x%x len %d unmapped", ErrInvalidMemory, gpa, size)
		}
	}
	return chunks, nil
}

func (m *MemoryTable) ReadGPA(gpa uint64, dst []byte) error {
	chunks, err := m.MapGPA(gpa, uint64(len(dst)))
	if err != nil {
		return err
	}
	off := 0
	for _, c := range chunks {
		off += copy(dst[off:], c)
	}
	return nil
}

func (m *MemoryTable) WriteGPA(gpa uint64, src []byte) error {
	chunks, err := m.MapGPA(gpa, uint64(len(src)))
	if err != nil {
		return err
	}
	off := 0
	for _, c := range chunks {
		off += copy(c, src[off:])
	}
	return nil
}

func unmapAll(regions []memoryRegion) {
	for i := range regions {
		_ = munmapRegion(regions[i].raw)
	}
}
