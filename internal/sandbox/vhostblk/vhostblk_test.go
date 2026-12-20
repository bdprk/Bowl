package vhostblk

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

type discardRecord struct {
	off    int64
	length int64
}

type memBlockBackend struct {
	mu        sync.RWMutex
	data      []byte
	blockSize uint32
	readOnly  bool
	id        string
	reads     atomic.Int64
	writes    atomic.Int64
	flushes   atomic.Int64
	discards  []discardRecord
}

func newMemBlockBackend(size int, blockSize uint32, readOnly bool, id string) *memBlockBackend {
	return &memBlockBackend{
		data:      make([]byte, size),
		blockSize: blockSize,
		readOnly:  readOnly,
		id:        id,
	}
}

func (b *memBlockBackend) ReadAt(p []byte, off int64) (int, error) {
	b.reads.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if off < 0 || off+int64(len(p)) > int64(len(b.data)) {
		return 0, ErrOutOfRange
	}
	copy(p, b.data[off:off+int64(len(p))])
	return len(p), nil
}

func (b *memBlockBackend) WriteAt(p []byte, off int64) (int, error) {
	b.writes.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readOnly {
		return 0, ErrReadOnly
	}
	if off < 0 || off+int64(len(p)) > int64(len(b.data)) {
		return 0, ErrOutOfRange
	}
	copy(b.data[off:off+int64(len(p))], p)
	return len(p), nil
}

func (b *memBlockBackend) Flush() error {
	b.flushes.Add(1)
	return nil
}

func (b *memBlockBackend) Discard(off, length int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readOnly {
		return ErrReadOnly
	}
	if off < 0 || length < 0 || off+length > int64(len(b.data)) {
		return ErrOutOfRange
	}
	clear(b.data[off : off+length])
	b.discards = append(b.discards, discardRecord{off: off, length: length})
	return nil
}

func (b *memBlockBackend) Size() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return int64(len(b.data))
}

func (b *memBlockBackend) BlockSize() uint32 {
	return b.blockSize
}

func (b *memBlockBackend) ReadOnly() bool {
	return b.readOnly
}

func (b *memBlockBackend) ID() string {
	return b.id
}

type testMemRegion struct {
	fd   int
	raw  []byte
	gpa  uint64
	hva  uint64
	size uint64
}

type testQueue struct {
	index    uint32
	size     uint16
	region   *testMemRegion
	descOff  uint64
	availOff uint64
	usedOff  uint64
	kickFD   int
	callFD   int
	availIdx uint16
	usedIdx  uint16
	eventIdx bool
	nextDesc uint16
	mu       sync.Mutex
}

func (q *testQueue) descBytes() []byte {
	return q.region.raw[q.descOff : q.descOff+uint64(q.size)*VirtqDescSize]
}

func (q *testQueue) availBytes() []byte {
	return q.region.raw[q.availOff : q.availOff+6+2*uint64(q.size)]
}

func (q *testQueue) usedBytes() []byte {
	return q.region.raw[q.usedOff : q.usedOff+6+8*uint64(q.size)]
}

func (q *testQueue) putDesc(idx uint16, addr uint64, length uint32, flags uint16, next uint16) {
	b := q.descBytes()
	off := int(idx) * VirtqDescSize
	binary.LittleEndian.PutUint64(b[off:off+8], addr)
	binary.LittleEndian.PutUint32(b[off+8:off+12], length)
	binary.LittleEndian.PutUint16(b[off+12:off+14], flags)
	binary.LittleEndian.PutUint16(b[off+14:off+16], next)
}

func (q *testQueue) allocDesc() uint16 {
	idx := q.nextDesc
	q.nextDesc = (q.nextDesc + 1) % q.size
	return idx
}

func (q *testQueue) pushAvail(head uint16) {
	ab := q.availBytes()
	slot := int(q.availIdx % q.size)
	binary.LittleEndian.PutUint16(ab[4+slot*2:6+slot*2], head)
	q.availIdx++
	writeRingIdx(ab, q.availIdx)
}

func (q *testQueue) setUsedEvent(idx uint16) {
	ab := q.availBytes()
	off := 4 + 2*int(q.size)
	writeEventIdx(ab, off, idx)
}

func (q *testQueue) kick() error {
	return signalEventFD(q.kickFD)
}

func (q *testQueue) waitUsed(count int) ([]completedReq, error) {
	ub := q.usedBytes()
	out := make([]completedReq, 0, count)
	for len(out) < count {
		if q.eventIdx {
			q.setUsedEvent(q.usedIdx)
		}
		cur := readRingIdx(ub)
		for q.usedIdx != cur && len(out) < count {
			slot := int(q.usedIdx % q.size)
			off := 4 + slot*8
			id := loadUint32Aligned(ub[off : off+4])
			length := loadUint32Aligned(ub[off+4 : off+8])
			out = append(out, completedReq{head: uint16(id), usedLen: length})
			q.usedIdx++
		}
		if len(out) < count {
			if _, err := waitEventFD(q.callFD, 3000); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

type testFrontend struct {
	t       *testing.T
	conn    *net.UnixConn
	regions []*testMemRegion
	queues  []*testQueue
}

func newTestFrontend(t *testing.T, socketPath string) *testFrontend {
	t.Helper()
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatalf("dial unix: %v", err)
	}
	return &testFrontend{t: t, conn: conn}
}

func (f *testFrontend) close() {
	if f.conn != nil {
		_ = f.conn.Close()
		f.conn = nil
	}
	for _, q := range f.queues {
		closeFD(q.kickFD)
		closeFD(q.callFD)
	}
	f.queues = nil
	for _, r := range f.regions {
		_ = munmapRegion(r.raw)
		closeFD(r.fd)
	}
	f.regions = nil
}

func (f *testFrontend) send(req uint32, flags uint32, payload []byte, fds []int) {
	f.t.Helper()
	hdr := VhostUserHeader{
		Request: req,
		Flags:   VhostUserVersion | flags,
		Size:    uint32(len(payload)),
	}
	msg := make([]byte, VhostUserHeaderSize+len(payload))
	copy(msg[0:VhostUserHeaderSize], hdr.MarshalBinary())
	copy(msg[VhostUserHeaderSize:], payload)
	if err := sendUnixMsg(f.conn, msg, fds); err != nil {
		f.t.Fatalf("send req %d: %v", req, err)
	}
}

func (f *testFrontend) recvReply(expectedReq uint32) []byte {
	f.t.Helper()
	hdr, payload, fds, err := readVhostMessage(f.conn)
	closeFDs(fds)
	if err != nil {
		f.t.Fatalf("recv reply for %d: %v", expectedReq, err)
	}
	if hdr.Request != expectedReq {
		f.t.Fatalf("reply req mismatch: got %d want %d", hdr.Request, expectedReq)
	}
	if hdr.Flags&VhostUserReplyFlag == 0 {
		f.t.Fatalf("reply missing reply flag: 0x%x", hdr.Flags)
	}
	return payload
}

func (f *testFrontend) callU64(req uint32) uint64 {
	f.t.Helper()
	f.send(req, 0, nil, nil)
	payload := f.recvReply(req)
	if len(payload) != 8 {
		f.t.Fatalf("expected 8-byte u64 reply for req %d, got %d", req, len(payload))
	}
	return binary.LittleEndian.Uint64(payload)
}

func (f *testFrontend) sendU64(req uint32, val uint64, needReply bool) uint64 {
	f.t.Helper()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], val)
	var flags uint32
	if needReply {
		flags = VhostUserNeedReply
	}
	f.send(req, flags, buf[:], nil)
	if needReply {
		payload := f.recvReply(req)
		if len(payload) != 8 {
			f.t.Fatalf("expected 8-byte reply ack, got %d", len(payload))
		}
		return binary.LittleEndian.Uint64(payload)
	}
	return 0
}

func (f *testFrontend) sendVringState(req uint32, idx, num uint32, needReply bool) uint64 {
	f.t.Helper()
	st := VhostUserVringState{Index: idx, Num: num}
	var flags uint32
	if needReply {
		flags = VhostUserNeedReply
	}
	f.send(req, flags, st.MarshalBinary(), nil)
	if needReply {
		return binary.LittleEndian.Uint64(f.recvReply(req))
	}
	return 0
}

func (f *testFrontend) getVringBase(idx uint32) uint32 {
	f.t.Helper()
	st := VhostUserVringState{Index: idx}
	f.send(VhostUserGetVringBase, 0, st.MarshalBinary(), nil)
	payload := f.recvReply(VhostUserGetVringBase)
	out, err := decodeVringState(payload)
	if err != nil {
		f.t.Fatalf("decode vring base: %v", err)
	}
	if out.Index != idx {
		f.t.Fatalf("vring base index mismatch: got %d want %d", out.Index, idx)
	}
	return out.Num
}

func (f *testFrontend) getConfig(offset, size uint32) ([]byte, uint32) {
	f.t.Helper()
	reqPayload := make([]byte, VhostUserConfigHeaderSize+size)
	binary.LittleEndian.PutUint32(reqPayload[0:4], offset)
	binary.LittleEndian.PutUint32(reqPayload[4:8], size)
	f.send(VhostUserGetConfig, 0, reqPayload, nil)
	reply := f.recvReply(VhostUserGetConfig)
	if len(reply) < VhostUserConfigHeaderSize {
		f.t.Fatalf("short get_config reply: %d", len(reply))
	}
	respSize := binary.LittleEndian.Uint32(reply[4:8])
	return reply[VhostUserConfigHeaderSize:], respSize
}

func (f *testFrontend) allocRegion(gpa, hva, size uint64) *testMemRegion {
	f.t.Helper()
	fd, raw, err := newSharedMemFD(int(size))
	if err != nil {
		f.t.Fatalf("newSharedMemFD: %v", err)
	}
	reg := &testMemRegion{
		fd:   fd,
		raw:  raw,
		gpa:  gpa,
		hva:  hva,
		size: size,
	}
	f.regions = append(f.regions, reg)
	return reg
}

func (f *testFrontend) setMemTable(regs []*testMemRegion, needReply bool) uint64 {
	f.t.Helper()
	payload := make([]byte, 8+len(regs)*VhostUserMemoryRegionSize)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(len(regs)))
	fds := make([]int, len(regs))
	for i, r := range regs {
		spec := VhostUserMemoryRegion{
			GuestPhysAddr: r.gpa,
			MemorySize:    r.size,
			UserspaceAddr: r.hva,
			MmapOffset:    0,
		}
		copy(payload[8+i*VhostUserMemoryRegionSize:], spec.MarshalBinary())
		fds[i] = r.fd
	}
	var flags uint32
	if needReply {
		flags = VhostUserNeedReply
	}
	f.send(VhostUserSetMemTable, flags, payload, fds)
	if needReply {
		return binary.LittleEndian.Uint64(f.recvReply(VhostUserSetMemTable))
	}
	return 0
}

func (f *testFrontend) addMemRegion(r *testMemRegion, needReply bool) uint64 {
	f.t.Helper()
	payload := make([]byte, VhostUserSingleMemRegSize)
	spec := VhostUserMemoryRegion{
		GuestPhysAddr: r.gpa,
		MemorySize:    r.size,
		UserspaceAddr: r.hva,
		MmapOffset:    0,
	}
	copy(payload[8:], spec.MarshalBinary())
	var flags uint32
	if needReply {
		flags = VhostUserNeedReply
	}
	f.send(VhostUserAddMemRegion, flags, payload, []int{r.fd})
	if needReply {
		return binary.LittleEndian.Uint64(f.recvReply(VhostUserAddMemRegion))
	}
	return 0
}

func (f *testFrontend) remMemRegion(r *testMemRegion, needReply bool) uint64 {
	f.t.Helper()
	payload := make([]byte, VhostUserSingleMemRegSize)
	spec := VhostUserMemoryRegion{
		GuestPhysAddr: r.gpa,
		MemorySize:    r.size,
		UserspaceAddr: r.hva,
		MmapOffset:    0,
	}
	copy(payload[8:], spec.MarshalBinary())
	var flags uint32
	if needReply {
		flags = VhostUserNeedReply
	}
	f.send(VhostUserRemMemRegion, flags, payload, nil)
	if needReply {
		return binary.LittleEndian.Uint64(f.recvReply(VhostUserRemMemRegion))
	}
	return 0
}

func (f *testFrontend) setupQueue(index uint32, qSize uint16, reg *testMemRegion, baseOff uint64, eventIdx bool, needReply bool) *testQueue {
	f.t.Helper()
	kickFD, err := newEventFD()
	if err != nil {
		f.t.Fatalf("kick eventfd: %v", err)
	}
	callFD, err := newEventFD()
	if err != nil {
		closeFD(kickFD)
		f.t.Fatalf("call eventfd: %v", err)
	}
	descOff := baseOff
	availOff := descOff + uint64(qSize)*VirtqDescSize
	usedOff := (availOff + 6 + 2*uint64(qSize) + 4095) &^ 4095

	if ack := f.sendVringState(VhostUserSetVringNum, index, uint32(qSize), needReply); ack != 0 {
		f.t.Fatalf("set_vring_num ack=%d", ack)
	}
	if ack := f.sendVringState(VhostUserSetVringBase, index, 0, needReply); ack != 0 {
		f.t.Fatalf("set_vring_base ack=%d", ack)
	}
	addr := VhostUserVringAddr{
		Index:         index,
		DescUserAddr:  reg.hva + descOff,
		AvailUserAddr: reg.hva + availOff,
		UsedUserAddr:  reg.hva + usedOff,
	}
	var flags uint32
	if needReply {
		flags = VhostUserNeedReply
	}
	f.send(VhostUserSetVringAddr, flags, addr.MarshalBinary(), nil)
	if needReply {
		if ack := binary.LittleEndian.Uint64(f.recvReply(VhostUserSetVringAddr)); ack != 0 {
			f.t.Fatalf("set_vring_addr ack=%d", ack)
		}
	}

	var fdPayload [8]byte
	binary.LittleEndian.PutUint64(fdPayload[:], uint64(index))
	f.send(VhostUserSetVringCall, flags, fdPayload[:], []int{callFD})
	if needReply {
		if ack := binary.LittleEndian.Uint64(f.recvReply(VhostUserSetVringCall)); ack != 0 {
			f.t.Fatalf("set_vring_call ack=%d", ack)
		}
	}
	f.send(VhostUserSetVringKick, flags, fdPayload[:], []int{kickFD})
	if needReply {
		if ack := binary.LittleEndian.Uint64(f.recvReply(VhostUserSetVringKick)); ack != 0 {
			f.t.Fatalf("set_vring_kick ack=%d", ack)
		}
	}
	if ack := f.sendVringState(VhostUserSetVringEnable, index, 1, needReply); ack != 0 {
		f.t.Fatalf("set_vring_enable ack=%d", ack)
	}

	q := &testQueue{
		index:    index,
		size:     qSize,
		region:   reg,
		descOff:  descOff,
		availOff: availOff,
		usedOff:  usedOff,
		kickFD:   kickFD,
		callFD:   callFD,
		eventIdx: eventIdx,
	}
	f.queues = append(f.queues, q)
	return q
}

func putBlkHeader(dst []byte, reqType uint32, sector uint64) {
	binary.LittleEndian.PutUint32(dst[0:4], reqType)
	binary.LittleEndian.PutUint32(dst[4:8], 0)
	binary.LittleEndian.PutUint64(dst[8:16], sector)
}

func TestProtocolConfigAndNegotiation(t *testing.T) {
	if !platformSupported {
		t.Skip("vhost-user UDS test requires linux")
	}
	sockPath := filepath.Join(t.TempDir(), "vhost.sock")
	backend := newMemBlockBackend(64*1024, 4096, false, "bowl-disk-01")
	srv, err := NewDriver(WithNumQueues(2), WithMaxQueueSize(128)).Serve(context.Background(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	defer func() { _ = srv.Close() }()

	fe := newTestFrontend(t, srv.SocketPath())
	defer fe.close()

	feats := fe.callU64(VhostUserGetFeatures)
	wantFeats := VirtioBlkFSizeMax | VirtioBlkFSegMax | VirtioBlkFBlkSize | VirtioBlkFFlush |
		VirtioBlkFMQ | VirtioBlkFDiscard | VirtioFRingIndirect | VirtioFRingEventIdx |
		VhostUserFProtoFeats | VirtioFVersion1
	if feats != wantFeats {
		t.Fatalf("features mismatch: got 0x%x want 0x%x", feats, wantFeats)
	}

	pfeats := fe.callU64(VhostUserGetProtocolFeatures)
	wantPFeats := supportedProtocolFeatures()
	if pfeats != wantPFeats {
		t.Fatalf("protocol features mismatch: got 0x%x want 0x%x", pfeats, wantPFeats)
	}
	fe.sendU64(VhostUserSetProtocolFeatures, pfeats, false)

	if qnum := fe.callU64(VhostUserGetQueueNum); qnum != 2 {
		t.Fatalf("queue num: got %d want 2", qnum)
	}
	if maxSlots := fe.callU64(VhostUserGetMaxMemSlots); maxSlots != MaxMemSlots {
		t.Fatalf("max mem slots: got %d want %d", maxSlots, MaxMemSlots)
	}

	fe.send(VhostUserSetOwner, VhostUserNeedReply, nil, nil)
	if ack := binary.LittleEndian.Uint64(fe.recvReply(VhostUserSetOwner)); ack != 0 {
		t.Fatalf("set_owner ack=%d", ack)
	}

	if ack := fe.sendU64(VhostUserSetFeatures, feats, true); ack != 0 {
		t.Fatalf("set_features ack=%d", ack)
	}
	if ack := fe.sendU64(VhostUserSetStatus, 0x7, true); ack != 0 {
		t.Fatalf("set_status ack=%d", ack)
	}
	if st := fe.callU64(VhostUserGetStatus); st != 0x7 {
		t.Fatalf("get_status got 0x%x want 0x7", st)
	}

	cfgBytes, cfgSize := fe.getConfig(0, VirtioBlkConfigSize)
	if cfgSize != VirtioBlkConfigSize {
		t.Fatalf("config size got %d want %d", cfgSize, VirtioBlkConfigSize)
	}
	cfg, err := DecodeVirtioBlkConfig(cfgBytes)
	if err != nil {
		t.Fatalf("DecodeVirtioBlkConfig: %v", err)
	}
	if cfg.Capacity != 64*1024/512 {
		t.Fatalf("capacity got %d want %d", cfg.Capacity, 64*1024/512)
	}
	if cfg.BlkSize != 4096 {
		t.Fatalf("blk_size got %d want 4096", cfg.BlkSize)
	}
	if cfg.NumQueues != 2 {
		t.Fatalf("num_queues got %d want 2", cfg.NumQueues)
	}
	if cfg.DiscardSectorAlignment != 8 {
		t.Fatalf("discard alignment got %d want 8", cfg.DiscardSectorAlignment)
	}

	partial, pSize := fe.getConfig(20, 4)
	if pSize != 4 || binary.LittleEndian.Uint32(partial) != 4096 {
		t.Fatalf("partial get_config failed: size=%d val=%v", pSize, partial)
	}

	_, oobSize := fe.getConfig(VirtioBlkConfigSize, 4)
	if oobSize != 0 {
		t.Fatalf("expected 0 size for out-of-bounds config read, got %d", oobSize)
	}
}

func TestFullStackReadWriteFlushDiscardGetID(t *testing.T) {
	if !platformSupported {
		t.Skip("vhost-user UDS test requires linux")
	}
	sockPath := filepath.Join(t.TempDir(), "vhost-rw.sock")
	backend := newMemBlockBackend(128*1024, 4096, false, "bowl-rootfs-12345")
	srv, err := NewDriver().Serve(context.Background(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	defer func() { _ = srv.Close() }()

	fe := newTestFrontend(t, srv.SocketPath())
	defer fe.close()

	feats := fe.callU64(VhostUserGetFeatures)
	pfeats := fe.callU64(VhostUserGetProtocolFeatures)
	fe.sendU64(VhostUserSetProtocolFeatures, pfeats, false)
	fe.send(VhostUserSetOwner, VhostUserNeedReply, nil, nil)
	_ = fe.recvReply(VhostUserSetOwner)
	fe.sendU64(VhostUserSetFeatures, feats&^VirtioFRingEventIdx, true)

	reg := fe.allocRegion(0x100000, 0x7f0000100000, 256*1024)
	if ack := fe.setMemTable([]*testMemRegion{reg}, true); ack != 0 {
		t.Fatalf("set_mem_table ack=%d", ack)
	}
	q := fe.setupQueue(0, 64, reg, 0, false, true)

	bufBase := uint64(0x10000)

	hdrOff := bufBase
	idOff := bufBase + 64
	statusOff := bufBase + 128
	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTGetID, 0)
	reg.raw[statusOff] = 0xff
	d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+idOff, MaxBlockIDBytes, VringDescFWrite|VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick GET_ID: %v", err)
	}
	done, err := q.waitUsed(1)
	if err != nil {
		t.Fatalf("wait GET_ID: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSOK {
		t.Fatalf("GET_ID status=%d", reg.raw[statusOff])
	}
	if done[0].usedLen != MaxBlockIDBytes+1 {
		t.Fatalf("GET_ID usedLen=%d want %d", done[0].usedLen, MaxBlockIDBytes+1)
	}
	gotID := string(bytes.TrimRight(reg.raw[idOff:idOff+MaxBlockIDBytes], "\x00"))
	if gotID != "bowl-rootfs-12345" {
		t.Fatalf("GET_ID got %q want %q", gotID, "bowl-rootfs-12345")
	}

	writePattern := bytes.Repeat([]byte("BOWL-EXT4-BLOCK!"), 256)
	part1Off := bufBase + 0x1000
	part2Off := bufBase + 0x2000
	copy(reg.raw[part1Off:part1Off+1536], writePattern[:1536])
	copy(reg.raw[part2Off:part2Off+2560], writePattern[1536:])
	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTOut, 8)
	reg.raw[statusOff] = 0xff
	d0, d1, d2 = q.allocDesc(), q.allocDesc(), q.allocDesc()
	d3 := q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+part1Off, 1536, VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+part2Off, 2560, VringDescFNext, d3)
	q.putDesc(d3, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick OUT: %v", err)
	}
	done, err = q.waitUsed(1)
	if err != nil {
		t.Fatalf("wait OUT: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSOK || done[0].usedLen != 1 {
		t.Fatalf("OUT status=%d usedLen=%d", reg.raw[statusOff], done[0].usedLen)
	}

	readPart1Off := bufBase + 0x4000
	readPart2Off := bufBase + 0x5000
	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTIn, 8)
	reg.raw[statusOff] = 0xff
	d0, d1, d2, d3 = q.allocDesc(), q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+readPart1Off, 2048, VringDescFWrite|VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+readPart2Off, 2048, VringDescFWrite|VringDescFNext, d3)
	q.putDesc(d3, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick IN: %v", err)
	}
	done, err = q.waitUsed(1)
	if err != nil {
		t.Fatalf("wait IN: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSOK || done[0].usedLen != 4096+1 {
		t.Fatalf("IN status=%d usedLen=%d", reg.raw[statusOff], done[0].usedLen)
	}
	gotRead := append(append([]byte{}, reg.raw[readPart1Off:readPart1Off+2048]...), reg.raw[readPart2Off:readPart2Off+2048]...)
	if !bytes.Equal(gotRead, writePattern) {
		t.Fatalf("IN data mismatch")
	}

	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTFlush, 0)
	reg.raw[statusOff] = 0xff
	d0, d1 = q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick FLUSH: %v", err)
	}
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait FLUSH: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSOK || backend.flushes.Load() != 1 {
		t.Fatalf("FLUSH status=%d flushes=%d", reg.raw[statusOff], backend.flushes.Load())
	}

	discOff := bufBase + 0x6000
	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTDiscard, 0)
	binary.LittleEndian.PutUint64(reg.raw[discOff:discOff+8], 8)
	binary.LittleEndian.PutUint32(reg.raw[discOff+8:discOff+12], 8)
	binary.LittleEndian.PutUint32(reg.raw[discOff+12:discOff+16], 0)
	reg.raw[statusOff] = 0xff
	d0, d1, d2 = q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+discOff, VirtioBlkDiscardSegSize, VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick DISCARD: %v", err)
	}
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait DISCARD: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSOK {
		t.Fatalf("DISCARD status=%d", reg.raw[statusOff])
	}
	backend.mu.RLock()
	discarded := append([]discardRecord(nil), backend.discards...)
	zeros := make([]byte, 4096)
	isZeroed := bytes.Equal(backend.data[4096:8192], zeros)
	backend.mu.RUnlock()
	if len(discarded) != 1 || discarded[0].off != 4096 || discarded[0].length != 4096 || !isZeroed {
		t.Fatalf("DISCARD verification failed: %+v zeroed=%v", discarded, isZeroed)
	}

	indirectOff := bufBase + 0x7000
	indDataOff := bufBase + 0x8000
	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTOut, 16)
	copy(reg.raw[indDataOff:indDataOff+512], bytes.Repeat([]byte{0x5a}, 512))
	reg.raw[statusOff] = 0xff
	ind := reg.raw[indirectOff : indirectOff+3*VirtqDescSize]
	binary.LittleEndian.PutUint64(ind[0:8], reg.gpa+hdrOff)
	binary.LittleEndian.PutUint32(ind[8:12], VirtioBlkReqHeaderSize)
	binary.LittleEndian.PutUint16(ind[12:14], VringDescFNext)
	binary.LittleEndian.PutUint16(ind[14:16], 1)
	binary.LittleEndian.PutUint64(ind[16:24], reg.gpa+indDataOff)
	binary.LittleEndian.PutUint32(ind[24:28], 512)
	binary.LittleEndian.PutUint16(ind[28:30], VringDescFNext)
	binary.LittleEndian.PutUint16(ind[30:32], 2)
	binary.LittleEndian.PutUint64(ind[32:40], reg.gpa+statusOff)
	binary.LittleEndian.PutUint32(ind[40:44], 1)
	binary.LittleEndian.PutUint16(ind[44:46], VringDescFWrite)
	binary.LittleEndian.PutUint16(ind[46:48], 0)
	d0 = q.allocDesc()
	q.putDesc(d0, reg.gpa+indirectOff, 3*VirtqDescSize, VringDescFIndirect, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick indirect: %v", err)
	}
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait indirect: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSOK {
		t.Fatalf("indirect OUT status=%d", reg.raw[statusOff])
	}
	checkBuf := make([]byte, 512)
	if _, err := backend.ReadAt(checkBuf, 16*512); err != nil || !bytes.Equal(checkBuf, bytes.Repeat([]byte{0x5a}, 512)) {
		t.Fatalf("indirect OUT verify failed")
	}

	putBlkHeader(reg.raw[hdrOff:], 99, 0)
	reg.raw[statusOff] = 0xff
	d0, d1 = q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick UNSUPP: %v", err)
	}
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait UNSUPP: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSUnsupp {
		t.Fatalf("expected UNSUPP (%d), got %d", VirtioBlkSUnsupp, reg.raw[statusOff])
	}

	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTIn, uint64(backend.Size()/512)+10)
	reg.raw[statusOff] = 0xff
	d0, d1, d2 = q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+readPart1Off, 512, VringDescFWrite|VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	if err := q.kick(); err != nil {
		t.Fatalf("kick OOB: %v", err)
	}
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait OOB: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSIOErr {
		t.Fatalf("expected IOERR (%d), got %d", VirtioBlkSIOErr, reg.raw[statusOff])
	}

	base := fe.getVringBase(0)
	if base != uint32(q.availIdx) {
		t.Fatalf("get_vring_base got %d want %d", base, q.availIdx)
	}
}

func TestReadOnlyBackend(t *testing.T) {
	if !platformSupported {
		t.Skip("vhost-user UDS test requires linux")
	}
	sockPath := filepath.Join(t.TempDir(), "vhost-ro.sock")
	backend := newMemBlockBackend(16*1024, 512, true, "ro-vol")
	copy(backend.data[0:512], bytes.Repeat([]byte{0xab}, 512))

	srv, err := NewDriver().Serve(context.Background(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	defer func() { _ = srv.Close() }()

	fe := newTestFrontend(t, srv.SocketPath())
	defer fe.close()

	feats := fe.callU64(VhostUserGetFeatures)
	if feats&VirtioBlkFRO == 0 {
		t.Fatalf("expected VIRTIO_BLK_F_RO to be offered")
	}
	if feats&VirtioBlkFDiscard != 0 {
		t.Fatalf("expected VIRTIO_BLK_F_DISCARD not to be offered on read-only backend")
	}
	pfeats := fe.callU64(VhostUserGetProtocolFeatures)
	fe.sendU64(VhostUserSetProtocolFeatures, pfeats, false)
	fe.sendU64(VhostUserSetFeatures, feats, true)

	reg := fe.allocRegion(0x200000, 0x7f0000200000, 128*1024)
	fe.setMemTable([]*testMemRegion{reg}, true)
	q := fe.setupQueue(0, 32, reg, 0, true, true)

	hdrOff := uint64(0x10000)
	dataOff := uint64(0x11000)
	statusOff := uint64(0x12000)

	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTOut, 0)
	copy(reg.raw[dataOff:dataOff+512], bytes.Repeat([]byte{0xcd}, 512))
	reg.raw[statusOff] = 0xff
	d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+dataOff, 512, VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.setUsedEvent(q.usedIdx)
	q.pushAvail(d0)
	_ = q.kick()
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait RO OUT: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSIOErr {
		t.Fatalf("expected IOERR on RO write, got %d", reg.raw[statusOff])
	}
	if !bytes.Equal(backend.data[0:512], bytes.Repeat([]byte{0xab}, 512)) {
		t.Fatalf("read-only backend data was modified")
	}

	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTDiscard, 0)
	binary.LittleEndian.PutUint64(reg.raw[dataOff:dataOff+8], 0)
	binary.LittleEndian.PutUint32(reg.raw[dataOff+8:dataOff+12], 1)
	binary.LittleEndian.PutUint32(reg.raw[dataOff+12:dataOff+16], 0)
	reg.raw[statusOff] = 0xff
	d0, d1, d2 = q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+dataOff, VirtioBlkDiscardSegSize, VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.setUsedEvent(q.usedIdx)
	q.pushAvail(d0)
	_ = q.kick()
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait RO DISCARD: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSIOErr {
		t.Fatalf("expected IOERR on RO discard, got %d", reg.raw[statusOff])
	}

	putBlkHeader(reg.raw[hdrOff:], VirtioBlkTIn, 0)
	reg.raw[statusOff] = 0xff
	d0, d1, d2 = q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg.gpa+dataOff, 512, VringDescFWrite|VringDescFNext, d2)
	q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
	q.setUsedEvent(q.usedIdx)
	q.pushAvail(d0)
	_ = q.kick()
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait RO IN: %v", err)
	}
	if reg.raw[statusOff] != VirtioBlkSOK {
		t.Fatalf("expected OK on RO read, got %d", reg.raw[statusOff])
	}
	if !bytes.Equal(reg.raw[dataOff:dataOff+512], bytes.Repeat([]byte{0xab}, 512)) {
		t.Fatalf("RO read data mismatch")
	}
}

func TestAddRemoveMemRegionsAndCrossRegionIO(t *testing.T) {
	if !platformSupported {
		t.Skip("vhost-user UDS test requires linux")
	}
	sockPath := filepath.Join(t.TempDir(), "vhost-mem.sock")
	backend := newMemBlockBackend(64*1024, 512, false, "cross-region")
	srv, err := NewDriver().Serve(context.Background(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	defer func() { _ = srv.Close() }()

	fe := newTestFrontend(t, srv.SocketPath())
	defer fe.close()

	feats := fe.callU64(VhostUserGetFeatures)
	pfeats := fe.callU64(VhostUserGetProtocolFeatures)
	fe.sendU64(VhostUserSetProtocolFeatures, pfeats, false)
	fe.sendU64(VhostUserSetFeatures, feats&^VirtioFRingEventIdx, true)

	reg0 := fe.allocRegion(0x100000, 0x7f1000000000, 64*1024)
	reg1 := fe.allocRegion(0x110000, 0x7f2000000000, 64*1024)
	if ack := fe.addMemRegion(reg0, true); ack != 0 {
		t.Fatalf("addMemRegion reg0 ack=%d", ack)
	}
	if ack := fe.addMemRegion(reg1, true); ack != 0 {
		t.Fatalf("addMemRegion reg1 ack=%d", ack)
	}

	q := fe.setupQueue(0, 32, reg0, 0, false, true)

	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte((i*7 + 3) & 0xff)
	}
	crossStart := reg0.size - 1024
	copy(reg0.raw[crossStart:], payload[:1024])
	copy(reg1.raw[0:3072], payload[1024:])

	hdrOff := uint64(0x8000)
	statusOff := uint64(0x8100)
	putBlkHeader(reg0.raw[hdrOff:], VirtioBlkTOut, 4)
	reg0.raw[statusOff] = 0xff

	d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg0.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg0.gpa+crossStart, 4096, VringDescFNext, d2)
	q.putDesc(d2, reg0.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	_ = q.kick()
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait cross-region OUT: %v", err)
	}
	if reg0.raw[statusOff] != VirtioBlkSOK {
		t.Fatalf("cross-region OUT status=%d", reg0.raw[statusOff])
	}

	clear(reg0.raw[crossStart:])
	clear(reg1.raw[0:3072])
	putBlkHeader(reg0.raw[hdrOff:], VirtioBlkTIn, 4)
	reg0.raw[statusOff] = 0xff
	d0, d1, d2 = q.allocDesc(), q.allocDesc(), q.allocDesc()
	q.putDesc(d0, reg0.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
	q.putDesc(d1, reg0.gpa+crossStart, 4096, VringDescFWrite|VringDescFNext, d2)
	q.putDesc(d2, reg0.gpa+statusOff, 1, VringDescFWrite, 0)
	q.pushAvail(d0)
	_ = q.kick()
	if _, err := q.waitUsed(1); err != nil {
		t.Fatalf("wait cross-region IN: %v", err)
	}
	if reg0.raw[statusOff] != VirtioBlkSOK {
		t.Fatalf("cross-region IN status=%d", reg0.raw[statusOff])
	}
	got := append(append([]byte{}, reg0.raw[crossStart:]...), reg1.raw[0:3072]...)
	if !bytes.Equal(got, payload) {
		t.Fatalf("cross-region IN mismatch")
	}

	if ack := fe.remMemRegion(reg1, true); ack != 0 {
		t.Fatalf("remMemRegion ack=%d", ack)
	}
	fe.send(VhostUserResetDevice, VhostUserNeedReply, nil, nil)
	if ack := binary.LittleEndian.Uint64(fe.recvReply(VhostUserResetDevice)); ack != 0 {
		t.Fatalf("reset_device ack=%d", ack)
	}
	fe.send(VhostUserResetOwner, VhostUserNeedReply, nil, nil)
	if ack := binary.LittleEndian.Uint64(fe.recvReply(VhostUserResetOwner)); ack != 0 {
		t.Fatalf("reset_owner ack=%d", ack)
	}
}

func TestConcurrentRequestsAndMultiQueue(t *testing.T) {
	if !platformSupported {
		t.Skip("vhost-user UDS test requires linux")
	}
	sockPath := filepath.Join(t.TempDir(), "vhost-mq.sock")
	backend := newMemBlockBackend(512*1024, 4096, false, "bowl-mq")
	srv, err := NewDriver(WithNumQueues(2), WithMaxQueueSize(256)).Serve(context.Background(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	defer func() { _ = srv.Close() }()

	fe := newTestFrontend(t, srv.SocketPath())
	defer fe.close()

	feats := fe.callU64(VhostUserGetFeatures)
	pfeats := fe.callU64(VhostUserGetProtocolFeatures)
	fe.sendU64(VhostUserSetProtocolFeatures, pfeats, false)
	fe.sendU64(VhostUserSetFeatures, feats, true)

	reg := fe.allocRegion(0x400000, 0x7f4000000000, 1024*1024)
	fe.setMemTable([]*testMemRegion{reg}, true)

	q0 := fe.setupQueue(0, 128, reg, 0x0, true, true)
	q1 := fe.setupQueue(1, 128, reg, 0x8000, true, true)

	const numReqsPerQueue = 24
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	runQueueBatch := func(q *testQueue, queueNum int, memBase uint64, sectorBase uint64) {
		defer wg.Done()
		q.mu.Lock()
		defer q.mu.Unlock()

		statusOffs := make([]uint64, numReqsPerQueue+1)
		for i := 0; i < numReqsPerQueue; i++ {
			slotBase := memBase + uint64(i)*4096
			hdrOff := slotBase
			dataOff := slotBase + 64
			statusOff := slotBase + 64 + 512
			statusOffs[i] = statusOff
			sector := sectorBase + uint64(i)*2
			putBlkHeader(reg.raw[hdrOff:], VirtioBlkTOut, sector)
			for j := 0; j < 512; j++ {
				reg.raw[dataOff+uint64(j)] = byte((queueNum*97 + i*13 + j) & 0xff)
			}
			reg.raw[statusOff] = 0xff
			d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
			q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
			q.putDesc(d1, reg.gpa+dataOff, 512, VringDescFNext, d2)
			q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
			q.pushAvail(d0)
		}

		flushBase := memBase + uint64(numReqsPerQueue)*4096
		statusOffs[numReqsPerQueue] = flushBase + 64
		putBlkHeader(reg.raw[flushBase:], VirtioBlkTFlush, 0)
		reg.raw[flushBase+64] = 0xff
		fd0, fd1 := q.allocDesc(), q.allocDesc()
		q.putDesc(fd0, reg.gpa+flushBase, VirtioBlkReqHeaderSize, VringDescFNext, fd1)
		q.putDesc(fd1, reg.gpa+flushBase+64, 1, VringDescFWrite, 0)
		q.pushAvail(fd0)

		q.setUsedEvent(q.usedIdx)
		if err := q.kick(); err != nil {
			errCh <- fmt.Errorf("q%d kick out: %w", queueNum, err)
			return
		}
		if _, err := q.waitUsed(numReqsPerQueue + 1); err != nil {
			errCh <- fmt.Errorf("q%d wait out: %w", queueNum, err)
			return
		}
		for i, sOff := range statusOffs {
			if reg.raw[sOff] != VirtioBlkSOK {
				errCh <- fmt.Errorf("q%d out[%d] status=%d", queueNum, i, reg.raw[sOff])
				return
			}
		}

		for i := 0; i < numReqsPerQueue; i++ {
			slotBase := memBase + uint64(i)*4096
			hdrOff := slotBase
			dataOff := slotBase + 1024
			statusOff := slotBase + 1024 + 512
			sector := sectorBase + uint64(i)*2
			putBlkHeader(reg.raw[hdrOff:], VirtioBlkTIn, sector)
			clear(reg.raw[dataOff : dataOff+512])
			reg.raw[statusOff] = 0xff
			d0, d1, d2 := q.allocDesc(), q.allocDesc(), q.allocDesc()
			q.putDesc(d0, reg.gpa+hdrOff, VirtioBlkReqHeaderSize, VringDescFNext, d1)
			q.putDesc(d1, reg.gpa+dataOff, 512, VringDescFWrite|VringDescFNext, d2)
			q.putDesc(d2, reg.gpa+statusOff, 1, VringDescFWrite, 0)
			q.pushAvail(d0)
		}
		q.setUsedEvent(q.usedIdx)
		if err := q.kick(); err != nil {
			errCh <- fmt.Errorf("q%d kick in: %w", queueNum, err)
			return
		}
		if _, err := q.waitUsed(numReqsPerQueue); err != nil {
			errCh <- fmt.Errorf("q%d wait in: %w", queueNum, err)
			return
		}
		for i := 0; i < numReqsPerQueue; i++ {
			slotBase := memBase + uint64(i)*4096
			dataOff := slotBase + 1024
			statusOff := slotBase + 1024 + 512
			if reg.raw[statusOff] != VirtioBlkSOK {
				errCh <- fmt.Errorf("q%d in[%d] status=%d", queueNum, i, reg.raw[statusOff])
				return
			}
			for j := 0; j < 512; j++ {
				want := byte((queueNum*97 + i*13 + j) & 0xff)
				if reg.raw[dataOff+uint64(j)] != want {
					errCh <- fmt.Errorf("q%d in[%d] byte %d: got 0x%x want 0x%x", queueNum, i, j, reg.raw[dataOff+uint64(j)], want)
					return
				}
			}
		}
	}

	wg.Add(2)
	go runQueueBatch(q0, 0, 0x20000, 0)
	go runQueueBatch(q1, 1, 0x60000, 200)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if backend.flushes.Load() != 2 {
		t.Fatalf("expected 2 flushes, got %d", backend.flushes.Load())
	}
}

func TestReconnectAndClose(t *testing.T) {
	if !platformSupported {
		t.Skip("vhost-user UDS test requires linux")
	}
	sockPath := filepath.Join(t.TempDir(), "vhost-reconn.sock")
	backend := newMemBlockBackend(32*1024, 512, false, "reconn-disk")
	srv, err := NewDriver().Serve(context.Background(), sockPath, backend)
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}

	fe1 := newTestFrontend(t, srv.SocketPath())
	if feats := fe1.callU64(VhostUserGetFeatures); feats == 0 {
		t.Fatalf("fe1 got zero features")
	}
	fe1.close()

	fe2 := newTestFrontend(t, srv.SocketPath())
	if feats := fe2.callU64(VhostUserGetFeatures); feats == 0 {
		t.Fatalf("fe2 got zero features")
	}
	fe2.close()

	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := os.Stat(sockPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected socket file to be removed, stat err=%v", err)
	}
}

func TestMockDriverAndValidation(t *testing.T) {
	backend := newMemBlockBackend(4096, 512, false, "mock-disk")
	drv := NewMockDriver()
	if _, err := drv.Serve(context.Background(), "", backend); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty socket, got %v", err)
	}
	if _, err := drv.Serve(context.Background(), "/tmp/mock.sock", nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for nil backend, got %v", err)
	}
	srv, err := drv.Serve(context.Background(), "/tmp/mock.sock", backend)
	if err != nil {
		t.Fatalf("mock Serve: %v", err)
	}
	if srv.SocketPath() != "/tmp/mock.sock" {
		t.Fatalf("SocketPath got %q", srv.SocketPath())
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("mock Close: %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("mock second Close: %v", err)
	}
}

func TestScatterGatherReadCoalescing(t *testing.T) {
	backend := newMemBlockBackend(64*1024, 512, false, "sg-disk")
	for i := range backend.data {
		backend.data[i] = byte((i*13 + 7) & 0xff)
	}
	q := newVirtQueue(0, backend, NewMemoryTable(), 64)

	c0 := make([]byte, 4096)
	c1 := make([]byte, 4096)
	c2 := make([]byte, 4096)
	c3 := make([]byte, 4096)
	status := []byte{0xff}

	comp := q.handleRead(&parsedBlkReq{
		head:        1,
		header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: 8},
		writeChunks: [][]byte{c0, nil, c1, c2, c3},
		statusByte:  status,
	})
	if status[0] != VirtioBlkSOK || comp.usedLen != 16384+1 {
		t.Fatalf("handleRead = (status=%d, usedLen=%d), want (OK, 16385)", status[0], comp.usedLen)
	}
	if got := backend.reads.Load(); got != 1 {
		t.Fatalf("backend ReadAt count = %d, want 1 coalesced read", got)
	}

	baseOff := 8 * VirtioBlkSectorSize
	if !bytes.Equal(c0, backend.data[baseOff:baseOff+4096]) ||
		!bytes.Equal(c1, backend.data[baseOff+4096:baseOff+8192]) ||
		!bytes.Equal(c2, backend.data[baseOff+8192:baseOff+12288]) ||
		!bytes.Equal(c3, backend.data[baseOff+12288:baseOff+16384]) {
		t.Fatalf("scatter-gather coalesced read data mismatch")
	}
}

func TestHandleDiscardRejectsOversizedSingleAndMultiChunk(t *testing.T) {
	backend := newMemBlockBackend(256*1024, 512, false, "discard-guard")
	q := newVirtQueue(0, backend, NewMemoryTable(), 64)

	t.Run("oversized_single_chunk", func(t *testing.T) {
		oversized := make([]byte, maxDiscardPayloadBytes+VirtioBlkDiscardSegSize)
		status := []byte{0xff}
		comp := q.handleDiscard(&parsedBlkReq{
			head:       1,
			header:     virtioBlkReqHeader{reqType: VirtioBlkTDiscard},
			readChunks: [][]byte{oversized},
			statusByte: status,
		})
		if status[0] != VirtioBlkSIOErr || comp.usedLen != 1 {
			t.Fatalf("oversized single-chunk discard: status=%d usedLen=%d, want (IOErr, 1)", status[0], comp.usedLen)
		}
	})

	t.Run("oversized_multi_chunk_aliased", func(t *testing.T) {
		chunk := make([]byte, 1024)
		chunks := make([][]byte, 64)
		for i := range chunks {
			chunks[i] = chunk
		}
		status := []byte{0xff}
		comp := q.handleDiscard(&parsedBlkReq{
			head:       2,
			header:     virtioBlkReqHeader{reqType: VirtioBlkTDiscard},
			readChunks: chunks,
			statusByte: status,
		})
		if status[0] != VirtioBlkSIOErr || comp.usedLen != 1 {
			t.Fatalf("oversized multi-chunk discard: status=%d usedLen=%d, want (IOErr, 1)", status[0], comp.usedLen)
		}
	})

	t.Run("empty_and_unaligned", func(t *testing.T) {
		for _, chunks := range [][][]byte{nil, {{}}, {make([]byte, VirtioBlkDiscardSegSize-1)}} {
			status := []byte{0xff}
			comp := q.handleDiscard(&parsedBlkReq{
				head:       3,
				header:     virtioBlkReqHeader{reqType: VirtioBlkTDiscard},
				readChunks: chunks,
				statusByte: status,
			})
			if status[0] != VirtioBlkSIOErr || comp.usedLen != 1 {
				t.Fatalf("invalid discard (%d chunks): status=%d usedLen=%d, want (IOErr, 1)", len(chunks), status[0], comp.usedLen)
			}
		}
	})

	backend.mu.RLock()
	if len(backend.discards) != 0 {
		t.Fatalf("expected 0 backend discards after invalid requests, got %d", len(backend.discards))
	}
	backend.mu.RUnlock()

	t.Run("valid_max_segments_multi_chunk_zero_heap_alloc", func(t *testing.T) {
		var raw [maxDiscardPayloadBytes]byte
		for i := 0; i < 128; i++ {
			off := i * VirtioBlkDiscardSegSize
			binary.LittleEndian.PutUint64(raw[off:off+8], uint64(i))
			binary.LittleEndian.PutUint32(raw[off+8:off+12], 1)
			binary.LittleEndian.PutUint32(raw[off+12:off+16], 0)
		}
		chunks := [][]byte{raw[0:512], raw[512:1024], raw[1024:1536], raw[1536:2048]}
		status := []byte{0xff}
		comp := q.handleDiscard(&parsedBlkReq{
			head:       4,
			header:     virtioBlkReqHeader{reqType: VirtioBlkTDiscard},
			readChunks: chunks,
			statusByte: status,
		})
		if status[0] != VirtioBlkSOK || comp.usedLen != 1 {
			t.Fatalf("valid max discard: status=%d usedLen=%d, want (OK, 1)", status[0], comp.usedLen)
		}
		backend.mu.RLock()
		nDiscards := len(backend.discards)
		backend.mu.RUnlock()
		if nDiscards != 128 {
			t.Fatalf("expected 128 backend discards, got %d", nDiscards)
		}
	})
}

func TestRateLimiterAndDriverOptions(t *testing.T) {
	drv := NewDriver(
		WithRateLimit(50, 4096),
		WithSocketMode(0o660),
		WithSocketGID(1000),
	).(*udsDriver)
	if drv.cfg.iopsPerSec != 50 || drv.cfg.bytesPerSec != 4096 {
		t.Fatalf("unexpected rate limit cfg: %+v", drv.cfg)
	}
	if drv.cfg.socketMode != 0o660 || drv.cfg.socketGID != 1000 {
		t.Fatalf("unexpected socket cfg: %+v", drv.cfg)
	}

	defaultDrv := NewDriver().(*udsDriver)
	if defaultDrv.cfg.socketMode != 0o600 || defaultDrv.cfg.socketGID != -1 {
		t.Fatalf("unexpected default socket cfg: %+v", defaultDrv.cfg)
	}

	lim := newIORateLimiter(20, 0)
	stopCh := make(chan struct{})
	for i := 0; i < 20; i++ {
		if !lim.wait(1, 0, stopCh) {
			t.Fatalf("unexpected stop on op %d", i)
		}
	}
	start := time.Now()
	if !lim.wait(2, 0, stopCh) {
		t.Fatalf("unexpected stop on throttled op")
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("expected rate limiter delay >= 40ms, got %v", elapsed)
	}

	limSlow := newIORateLimiter(1, 0)
	_ = limSlow.wait(1, 0, stopCh)
	cancelCh := make(chan struct{})
	go func() {
		time.Sleep(10 * time.Millisecond)
		close(cancelCh)
	}()
	startCancel := time.Now()
	if limSlow.wait(5, 0, cancelCh) {
		t.Fatalf("expected wait to return false when stopCh closed")
	}
	if time.Since(startCancel) > 500*time.Millisecond {
		t.Fatalf("rate limiter did not abort promptly on stopCh")
	}
}

type inspectBackend struct {
	*memBlockBackend
	onRead  func(p []byte, off int64)
	onWrite func(p []byte, off int64)
	onFlush func()
}

func (b *inspectBackend) ReadAt(p []byte, off int64) (int, error) {
	if b.onRead != nil {
		b.onRead(p, off)
	}
	return b.memBlockBackend.ReadAt(p, off)
}

func (b *inspectBackend) WriteAt(p []byte, off int64) (int, error) {
	if b.onWrite != nil {
		b.onWrite(p, off)
	}
	return b.memBlockBackend.WriteAt(p, off)
}

func (b *inspectBackend) Flush() error {
	if b.onFlush != nil {
		b.onFlush()
	}
	return b.memBlockBackend.Flush()
}

func TestScatterGatherCoalescingReadWriteAligned(t *testing.T) {
	const diskSize = 4 << 20

	t.Run("write_and_read_1MiB_256x4K_single_aligned_call", func(t *testing.T) {
		var unaligned atomic.Int64
		base := newMemBlockBackend(diskSize, 512, false, "sg-1m")
		backend := &inspectBackend{
			memBlockBackend: base,
			onRead: func(p []byte, _ int64) {
				if len(p) > 0 && uintptr(unsafe.Pointer(&p[0]))%coalesceBufAlign != 0 {
					unaligned.Add(1)
				}
			},
			onWrite: func(p []byte, _ int64) {
				if len(p) > 0 && uintptr(unsafe.Pointer(&p[0]))%coalesceBufAlign != 0 {
					unaligned.Add(1)
				}
			},
		}
		q := newVirtQueue(0, backend, NewMemoryTable(), 64)

		srcChunks := make([][]byte, 256)
		expected := make([]byte, 0, 1<<20)
		for i := range srcChunks {
			c := make([]byte, 4096)
			for j := range c {
				c[j] = byte((i*31 + j*7 + 3) & 0xff)
			}
			srcChunks[i] = c
			expected = append(expected, c...)
		}

		status := []byte{0xff}
		comp := q.handleWrite(&parsedBlkReq{
			head:       1,
			header:     virtioBlkReqHeader{reqType: VirtioBlkTOut, sector: 16},
			readChunks: srcChunks,
			statusByte: status,
		})
		if status[0] != VirtioBlkSOK || comp.usedLen != 1 {
			t.Fatalf("handleWrite = (status=%d, usedLen=%d), want (OK, 1)", status[0], comp.usedLen)
		}
		if got := backend.writes.Load(); got != 1 {
			t.Fatalf("backend WriteAt count = %d, want 1 coalesced write", got)
		}

		dstChunks := make([][]byte, 256)
		for i := range dstChunks {
			dstChunks[i] = make([]byte, 4096)
		}
		status[0] = 0xff
		comp = q.handleRead(&parsedBlkReq{
			head:        2,
			header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: 16},
			writeChunks: dstChunks,
			statusByte:  status,
		})
		if status[0] != VirtioBlkSOK || comp.usedLen != (1<<20)+1 {
			t.Fatalf("handleRead = (status=%d, usedLen=%d), want (OK, %d)", status[0], comp.usedLen, (1<<20)+1)
		}
		if got := backend.reads.Load(); got != 1 {
			t.Fatalf("backend ReadAt count = %d, want 1 coalesced read", got)
		}
		if got := unaligned.Load(); got != 0 {
			t.Fatalf("saw %d unaligned coalesced backend calls, want 0", got)
		}
		gotData := make([]byte, 0, 1<<20)
		for _, c := range dstChunks {
			gotData = append(gotData, c...)
		}
		if !bytes.Equal(gotData, expected) {
			t.Fatalf("coalesced 1 MiB read/write data mismatch")
		}
	})

	t.Run("over_1MiB_straddling_and_multi_window", func(t *testing.T) {
		var unaligned atomic.Int64
		base := newMemBlockBackend(diskSize, 512, false, "sg-straddle")
		backend := &inspectBackend{
			memBlockBackend: base,
			onRead: func(p []byte, _ int64) {
				if len(p) > 0 && uintptr(unsafe.Pointer(&p[0]))%coalesceBufAlign != 0 {
					unaligned.Add(1)
				}
			},
			onWrite: func(p []byte, _ int64) {
				if len(p) > 0 && uintptr(unsafe.Pointer(&p[0]))%coalesceBufAlign != 0 {
					unaligned.Add(1)
				}
			},
		}
		q := newVirtQueue(0, backend, NewMemoryTable(), 64)

		const chunkSz = 600 * 1024
		const totalSz = 3 * chunkSz
		src := [][]byte{nil, make([]byte, chunkSz), {}, make([]byte, chunkSz), make([]byte, chunkSz)}
		expected := make([]byte, 0, totalSz)
		for _, c := range src {
			for j := range c {
				c[j] = byte((len(expected) + j*11 + 5) & 0xff)
			}
			expected = append(expected, c...)
		}

		status := []byte{0xff}
		comp := q.handleWrite(&parsedBlkReq{
			head:       3,
			header:     virtioBlkReqHeader{reqType: VirtioBlkTOut, sector: 8},
			readChunks: src,
			statusByte: status,
		})
		if status[0] != VirtioBlkSOK || comp.usedLen != 1 {
			t.Fatalf("straddle write = (status=%d, usedLen=%d), want (OK, 1)", status[0], comp.usedLen)
		}
		if got := backend.writes.Load(); got != 2 {
			t.Fatalf("straddle WriteAt count = %d, want 2 (1 MiB + 776 KiB)", got)
		}

		dst := make([][]byte, totalSz/4096)
		for i := range dst {
			dst[i] = make([]byte, 4096)
		}
		status[0] = 0xff
		comp = q.handleRead(&parsedBlkReq{
			head:        4,
			header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: 8},
			writeChunks: dst,
			statusByte:  status,
		})
		if status[0] != VirtioBlkSOK || comp.usedLen != uint32(totalSz)+1 {
			t.Fatalf("straddle read = (status=%d, usedLen=%d), want (OK, %d)", status[0], comp.usedLen, totalSz+1)
		}
		if got := backend.reads.Load(); got != 2 {
			t.Fatalf("straddle ReadAt count = %d, want 2", got)
		}
		if got := unaligned.Load(); got != 0 {
			t.Fatalf("saw %d unaligned straddle backend calls, want 0", got)
		}
		gotData := make([]byte, 0, totalSz)
		for _, c := range dst {
			gotData = append(gotData, c...)
		}
		if !bytes.Equal(gotData, expected) {
			t.Fatalf("straddle multi-window data mismatch")
		}
	})

	t.Run("single_chunk_write_zero_copy_fast_path", func(t *testing.T) {
		var seenPtr uintptr
		base := newMemBlockBackend(64*1024, 512, false, "single-w")
		backend := &inspectBackend{
			memBlockBackend: base,
			onWrite: func(p []byte, _ int64) {
				if len(p) > 0 {
					seenPtr = uintptr(unsafe.Pointer(&p[0]))
				}
			},
		}
		q := newVirtQueue(0, backend, NewMemoryTable(), 64)
		buf := bytes.Repeat([]byte{0xab}, 4096)
		status := []byte{0xff}
		comp := q.handleWrite(&parsedBlkReq{
			head:       5,
			header:     virtioBlkReqHeader{reqType: VirtioBlkTOut, sector: 0},
			readChunks: [][]byte{nil, buf, {}},
			statusByte: status,
		})
		if status[0] != VirtioBlkSOK || comp.usedLen != 1 {
			t.Fatalf("single-chunk write = (status=%d, usedLen=%d), want (OK, 1)", status[0], comp.usedLen)
		}
		if seenPtr != uintptr(unsafe.Pointer(&buf[0])) {
			t.Fatalf("single-chunk write did not use zero-copy fast path")
		}
	})
}

func TestExecuteBatchConcurrencyGlobalCapAndFlushBarrier(t *testing.T) {
	t.Run("expands_concurrency_above_8_up_to_64", func(t *testing.T) {
		const numReqs = 64
		const targetConcurrent = 24

		var inFlight atomic.Int64
		var peak atomic.Int64
		reached := make(chan struct{})
		var once sync.Once

		base := newMemBlockBackend(numReqs*4096, 512, false, "conc-64")
		backend := &inspectBackend{
			memBlockBackend: base,
			onRead: func(_ []byte, _ int64) {
				cur := inFlight.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur >= targetConcurrent {
					once.Do(func() { close(reached) })
				}
				select {
				case <-reached:
				case <-time.After(2 * time.Second):
				}
				inFlight.Add(-1)
			},
		}
		q := newVirtQueue(0, backend, NewMemoryTable(), 128)
		q.ioSem = make(chan struct{}, maxGlobalIOWorkers)

		reqs := make([]parsedBlkReq, numReqs)
		results := make([]completedReq, numReqs)
		for i := 0; i < numReqs; i++ {
			reqs[i] = parsedBlkReq{
				head:        uint16(i),
				header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: uint64(i * 8)},
				writeChunks: [][]byte{make([]byte, 4096)},
				statusByte:  []byte{0xff},
			}
		}
		q.executeBatch(reqs, results)
		for i := range reqs {
			if reqs[i].statusByte[0] != VirtioBlkSOK {
				t.Fatalf("req %d failed: status=%d", i, reqs[i].statusByte[0])
			}
		}
		if got := peak.Load(); got < targetConcurrent {
			t.Fatalf("peak concurrency = %d, want >= %d (maxBatchConcurrency=%d)", got, targetConcurrent, maxBatchConcurrency)
		}
		if len(q.ioSem) != 0 {
			t.Fatalf("ioSem leaked %d tokens", len(q.ioSem))
		}
	})

	t.Run("global_sem_cap_and_zero_deadlock_when_exhausted", func(t *testing.T) {
		const semCap = 3
		var inFlight atomic.Int64
		var peak atomic.Int64
		base := newMemBlockBackend(64*4096, 512, false, "conc-cap")
		backend := &inspectBackend{
			memBlockBackend: base,
			onRead: func(_ []byte, _ int64) {
				cur := inFlight.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				inFlight.Add(-1)
			},
		}
		q := newVirtQueue(0, backend, NewMemoryTable(), 64)
		q.ioSem = make(chan struct{}, semCap)

		reqs := make([]parsedBlkReq, 16)
		results := make([]completedReq, 16)
		for i := range reqs {
			reqs[i] = parsedBlkReq{
				head:        uint16(i),
				header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: uint64(i * 8)},
				writeChunks: [][]byte{make([]byte, 4096)},
				statusByte:  []byte{0xff},
			}
		}
		q.executeBatch(reqs, results)
		if got := peak.Load(); got > semCap+1 {
			t.Fatalf("peak concurrency = %d, exceeded main+semCap (%d)", got, semCap+1)
		}
		if len(q.ioSem) != 0 {
			t.Fatalf("ioSem leaked %d tokens", len(q.ioSem))
		}

		for i := 0; i < semCap; i++ {
			q.ioSem <- struct{}{}
		}
		peak.Store(0)
		q.executeBatch(reqs, results)
		if got := peak.Load(); got != 1 {
			t.Fatalf("with exhausted ioSem peak concurrency = %d, want 1", got)
		}
		if len(q.ioSem) != semCap {
			t.Fatalf("exhausted ioSem count mutated: got %d, want %d", len(q.ioSem), semCap)
		}
	})

	t.Run("flush_barrier_strict_ordering", func(t *testing.T) {
		var preWritesDone atomic.Int64
		var flushSeenPreWrites atomic.Int64
		var flushDone atomic.Bool
		var postReadBeforeFlush atomic.Int64

		base := newMemBlockBackend(32*4096, 512, false, "flush-order")
		backend := &inspectBackend{
			memBlockBackend: base,
			onWrite: func(_ []byte, _ int64) {
				time.Sleep(time.Millisecond)
				preWritesDone.Add(1)
			},
			onFlush: func() {
				flushSeenPreWrites.Store(preWritesDone.Load())
				flushDone.Store(true)
			},
			onRead: func(_ []byte, _ int64) {
				if !flushDone.Load() {
					postReadBeforeFlush.Add(1)
				}
			},
		}
		q := newVirtQueue(0, backend, NewMemoryTable(), 64)
		q.ioSem = make(chan struct{}, maxGlobalIOWorkers)

		const preCount = 8
		const postCount = 8
		reqs := make([]parsedBlkReq, 0, preCount+1+postCount)
		for i := 0; i < preCount; i++ {
			reqs = append(reqs, parsedBlkReq{
				head:       uint16(i),
				header:     virtioBlkReqHeader{reqType: VirtioBlkTOut, sector: uint64(i * 8)},
				readChunks: [][]byte{make([]byte, 4096)},
				statusByte: []byte{0xff},
			})
		}
		reqs = append(reqs, parsedBlkReq{
			head:       uint16(preCount),
			header:     virtioBlkReqHeader{reqType: VirtioBlkTFlush},
			statusByte: []byte{0xff},
		})
		for i := 0; i < postCount; i++ {
			reqs = append(reqs, parsedBlkReq{
				head:        uint16(preCount + 1 + i),
				header:      virtioBlkReqHeader{reqType: VirtioBlkTIn, sector: uint64(i * 8)},
				writeChunks: [][]byte{make([]byte, 4096)},
				statusByte:  []byte{0xff},
			})
		}
		results := make([]completedReq, len(reqs))
		q.executeBatch(reqs, results)

		if got := flushSeenPreWrites.Load(); got != preCount {
			t.Fatalf("flush observed %d completed pre-writes, want %d", got, preCount)
		}
		if got := postReadBeforeFlush.Load(); got != 0 {
			t.Fatalf("%d post-flush reads executed before flush completed", got)
		}
	})
}

func TestKickWaiterWakeStopAndFDReuse(t *testing.T) {
	if !platformSupported {
		t.Skip("kickWaiter requires Linux eventfd")
	}
	efd, err := newEventFD()
	if err != nil {
		t.Fatalf("newEventFD: %v", err)
	}
	defer closeFD(efd)

	for round := 0; round < 2; round++ {
		w, err := newKickWaiter(efd)
		if err != nil {
			t.Fatalf("round %d newKickWaiter: %v", round, err)
		}
		if err := signalEventFD(efd); err != nil {
			w.close()
			t.Fatalf("round %d signalEventFD: %v", round, err)
		}
		kicked, stopped, err := w.wait()
		if err != nil || stopped || !kicked {
			w.close()
			t.Fatalf("round %d wait after kick = (kicked=%v, stopped=%v, err=%v), want (true, false, nil)", round, kicked, stopped, err)
		}

		done := make(chan struct{})
		var stopKicked, stopStopped bool
		var stopErr error
		go func() {
			defer close(done)
			stopKicked, stopStopped, stopErr = w.wait()
		}()
		time.Sleep(15 * time.Millisecond)
		w.stop()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("round %d wait did not return promptly after stop()", round)
		}
		w.close()
		if stopErr != nil || stopKicked || !stopStopped {
			t.Fatalf("round %d wait after stop = (kicked=%v, stopped=%v, err=%v), want (false, true, nil)", round, stopKicked, stopStopped, stopErr)
		}
	}
}
