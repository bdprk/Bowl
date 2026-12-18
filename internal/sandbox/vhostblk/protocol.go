package vhostblk

import (
	"encoding/binary"
	"fmt"
	"math"
)

const (
	VhostUserVersion     uint32 = 0x1
	VhostUserVersionMask uint32 = 0x3
	VhostUserReplyFlag   uint32 = 0x4
	VhostUserNeedReply   uint32 = 0x8

	VhostUserHeaderSize        = 12
	VhostUserMemoryRegionSize  = 32
	VhostUserVringStateSize    = 8
	VhostUserVringAddrSize     = 40
	VhostUserConfigHeaderSize  = 12
	VhostUserConfigMaxSize     = 256
	VhostUserSingleMemRegSize  = 40
	VhostUserVringIdxMask      = 0xff
	VhostUserVringNoFDMask     = 1 << 8
	VhostUserMaxPayloadSize    = 64 * 1024
	VirtioBlkSectorSize        = 512
	VirtioBlkConfigSize        = 60
	VirtioBlkReqHeaderSize     = 16
	VirtioBlkDiscardSegSize    = 16
	VirtqDescSize              = 16
	VirtioBlkMaxSegmentSize    = 1 << 20
	VirtioBlkMaxDiscardSectors = 0x400000
)

const (
	VhostUserGetFeatures         uint32 = 1
	VhostUserSetFeatures         uint32 = 2
	VhostUserSetOwner            uint32 = 3
	VhostUserResetOwner          uint32 = 4
	VhostUserSetMemTable         uint32 = 5
	VhostUserSetLogBase          uint32 = 6
	VhostUserSetLogFD            uint32 = 7
	VhostUserSetVringNum         uint32 = 8
	VhostUserSetVringAddr        uint32 = 9
	VhostUserSetVringBase        uint32 = 10
	VhostUserGetVringBase        uint32 = 11
	VhostUserSetVringKick        uint32 = 12
	VhostUserSetVringCall        uint32 = 13
	VhostUserSetVringErr         uint32 = 14
	VhostUserGetProtocolFeatures uint32 = 15
	VhostUserSetProtocolFeatures uint32 = 16
	VhostUserGetQueueNum         uint32 = 17
	VhostUserSetVringEnable      uint32 = 18
	VhostUserGetConfig           uint32 = 24
	VhostUserSetConfig           uint32 = 25
	VhostUserResetDevice         uint32 = 34
	VhostUserGetMaxMemSlots      uint32 = 36
	VhostUserAddMemRegion        uint32 = 37
	VhostUserRemMemRegion        uint32 = 38
	VhostUserSetStatus           uint32 = 39
	VhostUserGetStatus           uint32 = 40
)

const (
	VirtioBlkFSizeMax    uint64 = 1 << 1
	VirtioBlkFSegMax     uint64 = 1 << 2
	VirtioBlkFRO         uint64 = 1 << 5
	VirtioBlkFBlkSize    uint64 = 1 << 6
	VirtioBlkFFlush      uint64 = 1 << 9
	VirtioBlkFMQ         uint64 = 1 << 12
	VirtioBlkFDiscard    uint64 = 1 << 13
	VirtioFRingIndirect  uint64 = 1 << 28
	VirtioFRingEventIdx  uint64 = 1 << 29
	VhostUserFProtoFeats uint64 = 1 << 30
	VirtioFVersion1      uint64 = 1 << 32
)

const (
	VhostUserProtocolFMQ                uint64 = 1 << 0
	VhostUserProtocolFReplyAck          uint64 = 1 << 3
	VhostUserProtocolFConfig            uint64 = 1 << 9
	VhostUserProtocolFResetDevice       uint64 = 1 << 13
	VhostUserProtocolFConfigureMemSlots uint64 = 1 << 15
	VhostUserProtocolFStatus            uint64 = 1 << 16
)

const (
	VirtioBlkTIn      uint32 = 0
	VirtioBlkTOut     uint32 = 1
	VirtioBlkTFlush   uint32 = 4
	VirtioBlkTGetID   uint32 = 8
	VirtioBlkTDiscard uint32 = 11
)

const (
	VirtioBlkSOK     uint8 = 0
	VirtioBlkSIOErr  uint8 = 1
	VirtioBlkSUnsupp uint8 = 2
)

const (
	VringDescFNext     uint16 = 1
	VringDescFWrite    uint16 = 2
	VringDescFIndirect uint16 = 4

	VringAvailFNoInterrupt uint16 = 1
	VringUsedFNoNotify     uint16 = 1
)

type VhostUserHeader struct {
	Request uint32
	Flags   uint32
	Size    uint32
}

func (h VhostUserHeader) MarshalBinary() []byte {
	buf := make([]byte, VhostUserHeaderSize)
	binary.LittleEndian.PutUint32(buf[0:4], h.Request)
	binary.LittleEndian.PutUint32(buf[4:8], h.Flags)
	binary.LittleEndian.PutUint32(buf[8:12], h.Size)
	return buf
}

func decodeVhostUserHeader(b []byte) (VhostUserHeader, error) {
	if len(b) < VhostUserHeaderSize {
		return VhostUserHeader{}, fmt.Errorf("%w: short header", ErrProtocol)
	}
	return VhostUserHeader{
		Request: binary.LittleEndian.Uint32(b[0:4]),
		Flags:   binary.LittleEndian.Uint32(b[4:8]),
		Size:    binary.LittleEndian.Uint32(b[8:12]),
	}, nil
}

type VhostUserMemoryRegion struct {
	GuestPhysAddr uint64
	MemorySize    uint64
	UserspaceAddr uint64
	MmapOffset    uint64
}

func (r VhostUserMemoryRegion) MarshalBinary() []byte {
	buf := make([]byte, VhostUserMemoryRegionSize)
	binary.LittleEndian.PutUint64(buf[0:8], r.GuestPhysAddr)
	binary.LittleEndian.PutUint64(buf[8:16], r.MemorySize)
	binary.LittleEndian.PutUint64(buf[16:24], r.UserspaceAddr)
	binary.LittleEndian.PutUint64(buf[24:32], r.MmapOffset)
	return buf
}

func decodeMemoryRegion(b []byte) (VhostUserMemoryRegion, error) {
	if len(b) < VhostUserMemoryRegionSize {
		return VhostUserMemoryRegion{}, fmt.Errorf("%w: short memory region", ErrProtocol)
	}
	return VhostUserMemoryRegion{
		GuestPhysAddr: binary.LittleEndian.Uint64(b[0:8]),
		MemorySize:    binary.LittleEndian.Uint64(b[8:16]),
		UserspaceAddr: binary.LittleEndian.Uint64(b[16:24]),
		MmapOffset:    binary.LittleEndian.Uint64(b[24:32]),
	}, nil
}

type VhostUserVringState struct {
	Index uint32
	Num   uint32
}

func (s VhostUserVringState) MarshalBinary() []byte {
	buf := make([]byte, VhostUserVringStateSize)
	binary.LittleEndian.PutUint32(buf[0:4], s.Index)
	binary.LittleEndian.PutUint32(buf[4:8], s.Num)
	return buf
}

func decodeVringState(b []byte) (VhostUserVringState, error) {
	if len(b) != VhostUserVringStateSize {
		return VhostUserVringState{}, fmt.Errorf("%w: invalid vring state size %d", ErrProtocol, len(b))
	}
	return VhostUserVringState{
		Index: binary.LittleEndian.Uint32(b[0:4]),
		Num:   binary.LittleEndian.Uint32(b[4:8]),
	}, nil
}

type VhostUserVringAddr struct {
	Index         uint32
	Flags         uint32
	DescUserAddr  uint64
	UsedUserAddr  uint64
	AvailUserAddr uint64
	LogGuestAddr  uint64
}

func (a VhostUserVringAddr) MarshalBinary() []byte {
	buf := make([]byte, VhostUserVringAddrSize)
	binary.LittleEndian.PutUint32(buf[0:4], a.Index)
	binary.LittleEndian.PutUint32(buf[4:8], a.Flags)
	binary.LittleEndian.PutUint64(buf[8:16], a.DescUserAddr)
	binary.LittleEndian.PutUint64(buf[16:24], a.UsedUserAddr)
	binary.LittleEndian.PutUint64(buf[24:32], a.AvailUserAddr)
	binary.LittleEndian.PutUint64(buf[32:40], a.LogGuestAddr)
	return buf
}

func decodeVringAddr(b []byte) (VhostUserVringAddr, error) {
	if len(b) != VhostUserVringAddrSize {
		return VhostUserVringAddr{}, fmt.Errorf("%w: invalid vring addr size %d", ErrProtocol, len(b))
	}
	return VhostUserVringAddr{
		Index:         binary.LittleEndian.Uint32(b[0:4]),
		Flags:         binary.LittleEndian.Uint32(b[4:8]),
		DescUserAddr:  binary.LittleEndian.Uint64(b[8:16]),
		UsedUserAddr:  binary.LittleEndian.Uint64(b[16:24]),
		AvailUserAddr: binary.LittleEndian.Uint64(b[24:32]),
		LogGuestAddr:  binary.LittleEndian.Uint64(b[32:40]),
	}, nil
}

type VirtioBlkConfig struct {
	Capacity               uint64
	SizeMax                uint32
	SegMax                 uint32
	Cylinders              uint16
	Heads                  uint8
	Sectors                uint8
	BlkSize                uint32
	PhysicalBlockExp       uint8
	AlignmentOffset        uint8
	MinIOSize              uint16
	OptIOSize              uint32
	Writeback              uint8
	Unused0                uint8
	NumQueues              uint16
	MaxDiscardSectors      uint32
	MaxDiscardSeg          uint32
	DiscardSectorAlignment uint32
	MaxWriteZeroesSectors  uint32
	MaxWriteZeroesSeg      uint32
	WriteZeroesMayUnmap    uint8
}

func BuildBlkConfig(backend BlockBackend, numQueues uint16, maxQueueSize uint16) VirtioBlkConfig {
	size := backend.Size()
	if size < 0 {
		size = 0
	}
	capacity := uint64(size) / VirtioBlkSectorSize
	blkSize := backend.BlockSize()
	if blkSize == 0 {
		blkSize = DefaultBlockSize
	}
	if numQueues == 0 {
		numQueues = 1
	}
	segMax := uint32(maxQueueSize)
	if segMax > 2 {
		segMax -= 2
	} else {
		segMax = 1
	}
	discardAlign := blkSize / VirtioBlkSectorSize
	if discardAlign == 0 {
		discardAlign = 1
	}
	maxDiscard := uint32(VirtioBlkMaxDiscardSectors)
	if capacity < uint64(maxDiscard) {
		if capacity > math.MaxUint32 {
			maxDiscard = math.MaxUint32
		} else {
			maxDiscard = uint32(capacity)
		}
	}
	maxDiscardSeg := uint32(128)
	if backend.ReadOnly() {
		maxDiscard = 0
		maxDiscardSeg = 0
		discardAlign = 0
	}
	return VirtioBlkConfig{
		Capacity:               capacity,
		SizeMax:                VirtioBlkMaxSegmentSize,
		SegMax:                 segMax,
		BlkSize:                blkSize,
		Writeback:              1,
		NumQueues:              numQueues,
		MaxDiscardSectors:      maxDiscard,
		MaxDiscardSeg:          maxDiscardSeg,
		DiscardSectorAlignment: discardAlign,
	}
}

func (c VirtioBlkConfig) MarshalBinary() []byte {
	buf := make([]byte, VirtioBlkConfigSize)
	binary.LittleEndian.PutUint64(buf[0:8], c.Capacity)
	binary.LittleEndian.PutUint32(buf[8:12], c.SizeMax)
	binary.LittleEndian.PutUint32(buf[12:16], c.SegMax)
	binary.LittleEndian.PutUint16(buf[16:18], c.Cylinders)
	buf[18] = c.Heads
	buf[19] = c.Sectors
	binary.LittleEndian.PutUint32(buf[20:24], c.BlkSize)
	buf[24] = c.PhysicalBlockExp
	buf[25] = c.AlignmentOffset
	binary.LittleEndian.PutUint16(buf[26:28], c.MinIOSize)
	binary.LittleEndian.PutUint32(buf[28:32], c.OptIOSize)
	buf[32] = c.Writeback
	buf[33] = c.Unused0
	binary.LittleEndian.PutUint16(buf[34:36], c.NumQueues)
	binary.LittleEndian.PutUint32(buf[36:40], c.MaxDiscardSectors)
	binary.LittleEndian.PutUint32(buf[40:44], c.MaxDiscardSeg)
	binary.LittleEndian.PutUint32(buf[44:48], c.DiscardSectorAlignment)
	binary.LittleEndian.PutUint32(buf[48:52], c.MaxWriteZeroesSectors)
	binary.LittleEndian.PutUint32(buf[52:56], c.MaxWriteZeroesSeg)
	buf[56] = c.WriteZeroesMayUnmap
	return buf
}

func DecodeVirtioBlkConfig(b []byte) (VirtioBlkConfig, error) {
	if len(b) < VirtioBlkConfigSize {
		return VirtioBlkConfig{}, fmt.Errorf("%w: short virtio_blk_config", ErrProtocol)
	}
	return VirtioBlkConfig{
		Capacity:               binary.LittleEndian.Uint64(b[0:8]),
		SizeMax:                binary.LittleEndian.Uint32(b[8:12]),
		SegMax:                 binary.LittleEndian.Uint32(b[12:16]),
		Cylinders:              binary.LittleEndian.Uint16(b[16:18]),
		Heads:                  b[18],
		Sectors:                b[19],
		BlkSize:                binary.LittleEndian.Uint32(b[20:24]),
		PhysicalBlockExp:       b[24],
		AlignmentOffset:        b[25],
		MinIOSize:              binary.LittleEndian.Uint16(b[26:28]),
		OptIOSize:              binary.LittleEndian.Uint32(b[28:32]),
		Writeback:              b[32],
		Unused0:                b[33],
		NumQueues:              binary.LittleEndian.Uint16(b[34:36]),
		MaxDiscardSectors:      binary.LittleEndian.Uint32(b[36:40]),
		MaxDiscardSeg:          binary.LittleEndian.Uint32(b[40:44]),
		DiscardSectorAlignment: binary.LittleEndian.Uint32(b[44:48]),
		MaxWriteZeroesSectors:  binary.LittleEndian.Uint32(b[48:52]),
		MaxWriteZeroesSeg:      binary.LittleEndian.Uint32(b[52:56]),
		WriteZeroesMayUnmap:    b[56],
	}, nil
}

type virtqDesc struct {
	addr  uint64
	len   uint32
	flags uint16
	next  uint16
}

func decodeVirtqDesc(b []byte) virtqDesc {
	return virtqDesc{
		addr:  binary.LittleEndian.Uint64(b[0:8]),
		len:   binary.LittleEndian.Uint32(b[8:12]),
		flags: binary.LittleEndian.Uint16(b[12:14]),
		next:  binary.LittleEndian.Uint16(b[14:16]),
	}
}

type virtioBlkReqHeader struct {
	reqType  uint32
	reserved uint32
	sector   uint64
}

func decodeVirtioBlkReqHeader(b []byte) virtioBlkReqHeader {
	return virtioBlkReqHeader{
		reqType:  binary.LittleEndian.Uint32(b[0:4]),
		reserved: binary.LittleEndian.Uint32(b[4:8]),
		sector:   binary.LittleEndian.Uint64(b[8:16]),
	}
}

func supportedDeviceFeatures(backend BlockBackend, numQueues uint32) uint64 {
	feats := VirtioBlkFSizeMax |
		VirtioBlkFSegMax |
		VirtioBlkFBlkSize |
		VirtioBlkFFlush |
		VirtioFRingIndirect |
		VirtioFRingEventIdx |
		VhostUserFProtoFeats |
		VirtioFVersion1
	if numQueues > 1 {
		feats |= VirtioBlkFMQ
	}
	if backend.ReadOnly() {
		feats |= VirtioBlkFRO
	} else {
		feats |= VirtioBlkFDiscard
	}
	return feats
}

func supportedProtocolFeatures() uint64 {
	return VhostUserProtocolFMQ |
		VhostUserProtocolFReplyAck |
		VhostUserProtocolFConfig |
		VhostUserProtocolFResetDevice |
		VhostUserProtocolFConfigureMemSlots |
		VhostUserProtocolFStatus
}
