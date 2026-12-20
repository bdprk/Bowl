package ext4meta

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/layer"
)

const (
	BlockSize             = 4096
	LogBlockSize          = 2
	InodeSize             = 256
	GoodOldInodeSize      = 128
	ExtraISize            = 32
	GroupDescSize         = 32
	BlocksPerGroup        = 32768
	DefaultInodesPerGroup = 8192
	DiskSizeAlignment     = int64(BlocksPerGroup) * BlockSize
	DefaultDiskSizeBytes  = int64(16) << 30

	SuperblockOffset = 1024
	SuperblockSize   = 1024
	SuperMagic       = 0xEF53
	ValidFS          = 1
	ErrorsContinue   = 1
	OSLinux          = 0
	DynamicRev       = 1

	RootIno           uint32 = 2
	FirstIno          uint32 = 11
	FastSymlinkMaxLen        = 60

	ExtentMagic           uint16 = 0xF30A
	ExtentHeaderSize             = 12
	ExtentEntrySize              = 12
	ExtentMaxEntriesInode uint16 = 4
	ExtentMaxEntriesBlock uint16 = (BlockSize - ExtentHeaderSize) / ExtentEntrySize
	ExtentMaxInitLen      uint32 = 32768
	ExtentMaxDepth        uint16 = 5

	XattrMagic              uint32 = 0xEA020000
	XattrHeaderSize                = 32
	XattrEntryBaseSize             = 16
	XattrIdxUser            uint8  = 1
	XattrIdxPosixACLAccess  uint8  = 2
	XattrIdxPosixACLDefault uint8  = 3
	XattrIdxTrusted         uint8  = 4
	XattrIdxSecurity        uint8  = 6
	XattrIdxSystem          uint8  = 7
	XattrIdxRichACL         uint8  = 8

	InodeFlagIndex   uint32 = 0x00001000
	InodeFlagExtents uint32 = 0x00080000

	FeatureCompatExtAttr       uint32 = 0x0008
	FeatureCompatDirIndex      uint32 = 0x0020
	FeatureIncompatFiletype    uint32 = 0x0002
	FeatureIncompatExtents     uint32 = 0x0040
	FeatureROCompatSparseSuper uint32 = 0x0001
	FeatureROCompatLargeFile   uint32 = 0x0002
	FeatureROCompatExtraISize  uint32 = 0x0040

	ModeTypeMask uint16 = 0xF000
	ModePermMask uint16 = 0x0FFF
	S_IFIFO      uint16 = 0x1000
	S_IFCHR      uint16 = 0x2000
	S_IFDIR      uint16 = 0x4000
	S_IFBLK      uint16 = 0x6000
	S_IFREG      uint16 = 0x8000
	S_IFLNK      uint16 = 0xA000
	S_IFSOCK     uint16 = 0xC000

	FTUnknown uint8 = 0
	FTRegFile uint8 = 1
	FTDir     uint8 = 2
	FTChrdev  uint8 = 3
	FTBlkdev  uint8 = 4
	FTFifo    uint8 = 5
	FTSock    uint8 = 6
	FTSymlink uint8 = 7
)

var ErrInvalidFormat = errors.New("ext4meta: invalid format")

type Superblock struct {
	InodesCount     uint32
	BlocksCount     uint32
	FreeBlocksCount uint32
	FreeInodesCount uint32
	FirstDataBlock  uint32
	LogBlockSize    uint32
	BlocksPerGroup  uint32
	InodesPerGroup  uint32
	MountTime       uint32
	WriteTime       uint32
	Magic           uint16
	State           uint16
	Errors          uint16
	LastCheck       uint32
	CreatorOS       uint32
	RevLevel        uint32
	FirstIno        uint32
	InodeSize       uint16
	BlockGroupNr    uint16
	FeatureCompat   uint32
	FeatureIncompat uint32
	FeatureROCompat uint32
	UUID            [16]byte
	VolumeName      [16]byte
	HashSeed        [4]uint32
	DefHashVersion  uint8
	DescSize        uint16
	MkfsTime        uint32
	MinExtraISize   uint16
	WantExtraISize  uint16
	Flags           uint32
}

type GroupDesc struct {
	BlockBitmapLo   uint32
	InodeBitmapLo   uint32
	InodeTableLo    uint32
	FreeBlocksCount uint16
	FreeInodesCount uint16
	UsedDirsCount   uint16
	Flags           uint16
}

type RawInode struct {
	Mode       uint16
	UID        uint32
	GID        uint32
	Size       uint64
	Atime      time.Time
	Ctime      time.Time
	Mtime      time.Time
	Dtime      uint32
	LinksCount uint16
	Blocks512  uint64
	Flags      uint32
	Block      [60]byte
	Generation uint32
	FileACLLo  uint32
	ExtraISize uint16
	InlineBody []byte
}

type ExtentHeader struct {
	Magic      uint16
	Entries    uint16
	Max        uint16
	Depth      uint16
	Generation uint32
}

type ExtentLeaf struct {
	LogicalBlock  uint32
	Length        uint16
	Unwritten     bool
	PhysicalBlock uint64
}

type ExtentIndex struct {
	LogicalBlock uint32
	LeafBlock    uint64
}

type RawDirEntry struct {
	Inode    uint32
	FileType uint8
	Name     string
}

func AlignDiskSize(requested int64) int64 {
	if requested <= 0 {
		return DefaultDiskSizeBytes
	}
	rem := requested % DiskSizeAlignment
	if rem == 0 {
		return requested
	}
	return requested + (DiskSizeAlignment - rem)
}

func HasSuper(group uint32) bool {
	if group == 0 || group == 1 {
		return true
	}
	return isPowerOf(group, 3) || isPowerOf(group, 5) || isPowerOf(group, 7)
}

func isPowerOf(v, base uint32) bool {
	if v < base {
		return false
	}
	for v%base == 0 {
		v /= base
	}
	return v == 1
}

func LayerKindToModeType(k layer.Kind) uint16 {
	switch k {
	case layer.KindDir:
		return S_IFDIR
	case layer.KindRegular:
		return S_IFREG
	case layer.KindSymlink:
		return S_IFLNK
	case layer.KindFIFO:
		return S_IFIFO
	case layer.KindChar:
		return S_IFCHR
	case layer.KindBlock:
		return S_IFBLK
	case layer.KindSocket:
		return S_IFSOCK
	default:
		return S_IFREG
	}
}

func ModeToLayerKind(mode uint16) layer.Kind {
	switch mode & ModeTypeMask {
	case S_IFDIR:
		return layer.KindDir
	case S_IFREG:
		return layer.KindRegular
	case S_IFLNK:
		return layer.KindSymlink
	case S_IFIFO:
		return layer.KindFIFO
	case S_IFCHR:
		return layer.KindChar
	case S_IFBLK:
		return layer.KindBlock
	case S_IFSOCK:
		return layer.KindSocket
	default:
		return 0
	}
}

func LayerKindToFileType(k layer.Kind) uint8 {
	switch k {
	case layer.KindDir:
		return FTDir
	case layer.KindRegular:
		return FTRegFile
	case layer.KindSymlink:
		return FTSymlink
	case layer.KindFIFO:
		return FTFifo
	case layer.KindChar:
		return FTChrdev
	case layer.KindBlock:
		return FTBlkdev
	case layer.KindSocket:
		return FTSock
	default:
		return FTUnknown
	}
}

func EncodeDev(major, minor uint32) uint64 {
	return (uint64(minor & 0xff)) |
		(uint64(major&0xfff) << 8) |
		(uint64(minor&^uint32(0xff)) << 12) |
		(uint64(major&^uint32(0xfff)) << 32)
}

func DecodeDev(rdev uint64) (major, minor uint32) {
	major = uint32(((rdev >> 8) & 0xfff) | ((rdev >> 32) & ^uint64(0xfff)))
	minor = uint32((rdev & 0xff) | ((rdev >> 12) & ^uint64(0xff)))
	return major, minor
}

func EncodeExt4Rdev(block *[60]byte, rdev uint64) {
	major, minor := DecodeDev(rdev)
	if major < 256 && minor < 256 {
		binary.LittleEndian.PutUint32(block[0:4], (major<<8)|minor)
		binary.LittleEndian.PutUint32(block[4:8], 0)
		return
	}
	encoded := (minor & 0xff) | (major << 8) | ((minor & ^uint32(0xff)) << 12)
	binary.LittleEndian.PutUint32(block[0:4], 0)
	binary.LittleEndian.PutUint32(block[4:8], encoded)
}

func DecodeExt4Rdev(block [60]byte) uint64 {
	old := binary.LittleEndian.Uint32(block[0:4])
	if old != 0 {
		major := (old >> 8) & 0xff
		minor := old & 0xff
		return EncodeDev(major, minor)
	}
	v := binary.LittleEndian.Uint32(block[4:8])
	major := (v >> 8) & 0xfff
	minor := (v & 0xff) | ((v >> 12) & ^uint32(0xff))
	return EncodeDev(major, minor)
}

func EncodeExt4Timestamp(t time.Time) (lo uint32, extra uint32) {
	if t.IsZero() {
		return 0, 0
	}
	sec := t.Unix()
	nsec := uint32(t.Nanosecond())
	lo = uint32(sec)
	epoch := uint32((sec-int64(int32(sec)))>>32) & 0x3
	extra = (nsec << 2) | epoch
	return lo, extra
}

func DecodeExt4Timestamp(lo, extra uint32) time.Time {
	sec := int64(int32(lo)) + (int64(extra&0x3) << 32)
	nsec := int64(extra >> 2)
	return time.Unix(sec, nsec).UTC()
}

func EncodeSuperblock(dst []byte, sb Superblock) error {
	if len(dst) < SuperblockSize {
		return fmt.Errorf("%w: superblock buffer too small (%d)", ErrInvalidFormat, len(dst))
	}
	clear(dst[:SuperblockSize])
	binary.LittleEndian.PutUint32(dst[0x00:0x04], sb.InodesCount)
	binary.LittleEndian.PutUint32(dst[0x04:0x08], sb.BlocksCount)
	binary.LittleEndian.PutUint32(dst[0x0C:0x10], sb.FreeBlocksCount)
	binary.LittleEndian.PutUint32(dst[0x10:0x14], sb.FreeInodesCount)
	binary.LittleEndian.PutUint32(dst[0x14:0x18], sb.FirstDataBlock)
	binary.LittleEndian.PutUint32(dst[0x18:0x1C], sb.LogBlockSize)
	binary.LittleEndian.PutUint32(dst[0x1C:0x20], sb.LogBlockSize)
	binary.LittleEndian.PutUint32(dst[0x20:0x24], sb.BlocksPerGroup)
	binary.LittleEndian.PutUint32(dst[0x24:0x28], sb.BlocksPerGroup)
	binary.LittleEndian.PutUint32(dst[0x28:0x2C], sb.InodesPerGroup)
	binary.LittleEndian.PutUint32(dst[0x2C:0x30], sb.MountTime)
	binary.LittleEndian.PutUint32(dst[0x30:0x34], sb.WriteTime)
	binary.LittleEndian.PutUint16(dst[0x36:0x38], 0xFFFF)
	binary.LittleEndian.PutUint16(dst[0x38:0x3A], sb.Magic)
	binary.LittleEndian.PutUint16(dst[0x3A:0x3C], sb.State)
	binary.LittleEndian.PutUint16(dst[0x3C:0x3E], sb.Errors)
	binary.LittleEndian.PutUint32(dst[0x40:0x44], sb.LastCheck)
	binary.LittleEndian.PutUint32(dst[0x48:0x4C], sb.CreatorOS)
	binary.LittleEndian.PutUint32(dst[0x4C:0x50], sb.RevLevel)
	binary.LittleEndian.PutUint32(dst[0x54:0x58], sb.FirstIno)
	binary.LittleEndian.PutUint16(dst[0x58:0x5A], sb.InodeSize)
	binary.LittleEndian.PutUint16(dst[0x5A:0x5C], sb.BlockGroupNr)
	binary.LittleEndian.PutUint32(dst[0x5C:0x60], sb.FeatureCompat)
	binary.LittleEndian.PutUint32(dst[0x60:0x64], sb.FeatureIncompat)
	binary.LittleEndian.PutUint32(dst[0x64:0x68], sb.FeatureROCompat)
	copy(dst[0x68:0x78], sb.UUID[:])
	copy(dst[0x78:0x88], sb.VolumeName[:])
	for i := range 4 {
		binary.LittleEndian.PutUint32(dst[0xEC+i*4:0xEC+(i+1)*4], sb.HashSeed[i])
	}
	dst[0xFC] = sb.DefHashVersion
	binary.LittleEndian.PutUint16(dst[0xFE:0x100], sb.DescSize)
	binary.LittleEndian.PutUint32(dst[0x108:0x10C], sb.MkfsTime)
	binary.LittleEndian.PutUint16(dst[0x15C:0x15E], sb.MinExtraISize)
	binary.LittleEndian.PutUint16(dst[0x15E:0x160], sb.WantExtraISize)
	binary.LittleEndian.PutUint32(dst[0x160:0x164], sb.Flags)
	return nil
}

func DecodeSuperblock(src []byte) (Superblock, error) {
	if len(src) < SuperblockSize {
		return Superblock{}, fmt.Errorf("%w: superblock buffer too small (%d)", ErrInvalidFormat, len(src))
	}
	magic := binary.LittleEndian.Uint16(src[0x38:0x3A])
	if magic != SuperMagic {
		return Superblock{}, fmt.Errorf("%w: bad ext4 superblock magic 0x%04x", ErrInvalidFormat, magic)
	}
	sb := Superblock{
		InodesCount:     binary.LittleEndian.Uint32(src[0x00:0x04]),
		BlocksCount:     binary.LittleEndian.Uint32(src[0x04:0x08]),
		FreeBlocksCount: binary.LittleEndian.Uint32(src[0x0C:0x10]),
		FreeInodesCount: binary.LittleEndian.Uint32(src[0x10:0x14]),
		FirstDataBlock:  binary.LittleEndian.Uint32(src[0x14:0x18]),
		LogBlockSize:    binary.LittleEndian.Uint32(src[0x18:0x1C]),
		BlocksPerGroup:  binary.LittleEndian.Uint32(src[0x20:0x24]),
		InodesPerGroup:  binary.LittleEndian.Uint32(src[0x28:0x2C]),
		MountTime:       binary.LittleEndian.Uint32(src[0x2C:0x30]),
		WriteTime:       binary.LittleEndian.Uint32(src[0x30:0x34]),
		Magic:           magic,
		State:           binary.LittleEndian.Uint16(src[0x3A:0x3C]),
		Errors:          binary.LittleEndian.Uint16(src[0x3C:0x3E]),
		LastCheck:       binary.LittleEndian.Uint32(src[0x40:0x44]),
		CreatorOS:       binary.LittleEndian.Uint32(src[0x48:0x4C]),
		RevLevel:        binary.LittleEndian.Uint32(src[0x4C:0x50]),
		FirstIno:        binary.LittleEndian.Uint32(src[0x54:0x58]),
		InodeSize:       binary.LittleEndian.Uint16(src[0x58:0x5A]),
		BlockGroupNr:    binary.LittleEndian.Uint16(src[0x5A:0x5C]),
		FeatureCompat:   binary.LittleEndian.Uint32(src[0x5C:0x60]),
		FeatureIncompat: binary.LittleEndian.Uint32(src[0x60:0x64]),
		FeatureROCompat: binary.LittleEndian.Uint32(src[0x64:0x68]),
		DefHashVersion:  src[0xFC],
		DescSize:        binary.LittleEndian.Uint16(src[0xFE:0x100]),
		MkfsTime:        binary.LittleEndian.Uint32(src[0x108:0x10C]),
		MinExtraISize:   binary.LittleEndian.Uint16(src[0x15C:0x15E]),
		WantExtraISize:  binary.LittleEndian.Uint16(src[0x15E:0x160]),
		Flags:           binary.LittleEndian.Uint32(src[0x160:0x164]),
	}
	copy(sb.UUID[:], src[0x68:0x78])
	copy(sb.VolumeName[:], src[0x78:0x88])
	for i := range 4 {
		sb.HashSeed[i] = binary.LittleEndian.Uint32(src[0xEC+i*4 : 0xEC+(i+1)*4])
	}
	return sb, nil
}

func EncodeGroupDesc(dst []byte, gd GroupDesc) error {
	if len(dst) < GroupDescSize {
		return fmt.Errorf("%w: group descriptor buffer too small (%d)", ErrInvalidFormat, len(dst))
	}
	clear(dst[:GroupDescSize])
	binary.LittleEndian.PutUint32(dst[0x00:0x04], gd.BlockBitmapLo)
	binary.LittleEndian.PutUint32(dst[0x04:0x08], gd.InodeBitmapLo)
	binary.LittleEndian.PutUint32(dst[0x08:0x0C], gd.InodeTableLo)
	binary.LittleEndian.PutUint16(dst[0x0C:0x0E], gd.FreeBlocksCount)
	binary.LittleEndian.PutUint16(dst[0x0E:0x10], gd.FreeInodesCount)
	binary.LittleEndian.PutUint16(dst[0x10:0x12], gd.UsedDirsCount)
	binary.LittleEndian.PutUint16(dst[0x12:0x14], gd.Flags)
	return nil
}

func DecodeGroupDesc(src []byte) (GroupDesc, error) {
	if len(src) < GroupDescSize {
		return GroupDesc{}, fmt.Errorf("%w: group descriptor buffer too small (%d)", ErrInvalidFormat, len(src))
	}
	return GroupDesc{
		BlockBitmapLo:   binary.LittleEndian.Uint32(src[0x00:0x04]),
		InodeBitmapLo:   binary.LittleEndian.Uint32(src[0x04:0x08]),
		InodeTableLo:    binary.LittleEndian.Uint32(src[0x08:0x0C]),
		FreeBlocksCount: binary.LittleEndian.Uint16(src[0x0C:0x0E]),
		FreeInodesCount: binary.LittleEndian.Uint16(src[0x0E:0x10]),
		UsedDirsCount:   binary.LittleEndian.Uint16(src[0x10:0x12]),
		Flags:           binary.LittleEndian.Uint16(src[0x12:0x14]),
	}, nil
}

func EncodeInode(dst []byte, in RawInode) error {
	if len(dst) < InodeSize {
		return fmt.Errorf("%w: inode buffer too small (%d)", ErrInvalidFormat, len(dst))
	}
	clear(dst[:InodeSize])
	atimeLo, atimeExtra := EncodeExt4Timestamp(in.Atime)
	ctimeLo, ctimeExtra := EncodeExt4Timestamp(in.Ctime)
	mtimeLo, mtimeExtra := EncodeExt4Timestamp(in.Mtime)

	binary.LittleEndian.PutUint16(dst[0x00:0x02], in.Mode)
	binary.LittleEndian.PutUint16(dst[0x02:0x04], uint16(in.UID&0xFFFF))
	binary.LittleEndian.PutUint32(dst[0x04:0x08], uint32(in.Size&0xFFFFFFFF))
	binary.LittleEndian.PutUint32(dst[0x08:0x0C], atimeLo)
	binary.LittleEndian.PutUint32(dst[0x0C:0x10], ctimeLo)
	binary.LittleEndian.PutUint32(dst[0x10:0x14], mtimeLo)
	binary.LittleEndian.PutUint32(dst[0x14:0x18], in.Dtime)
	binary.LittleEndian.PutUint16(dst[0x18:0x1A], uint16(in.GID&0xFFFF))
	binary.LittleEndian.PutUint16(dst[0x1A:0x1C], in.LinksCount)
	binary.LittleEndian.PutUint32(dst[0x1C:0x20], uint32(in.Blocks512&0xFFFFFFFF))
	binary.LittleEndian.PutUint32(dst[0x20:0x24], in.Flags)
	copy(dst[0x28:0x64], in.Block[:])
	binary.LittleEndian.PutUint32(dst[0x64:0x68], in.Generation)
	binary.LittleEndian.PutUint32(dst[0x68:0x6C], in.FileACLLo)
	if (in.Mode & ModeTypeMask) == S_IFREG {
		binary.LittleEndian.PutUint32(dst[0x6C:0x70], uint32(in.Size>>32))
	}
	binary.LittleEndian.PutUint16(dst[0x74:0x76], uint16((in.Blocks512>>32)&0xFFFF))
	binary.LittleEndian.PutUint16(dst[0x78:0x7A], uint16(in.UID>>16))
	binary.LittleEndian.PutUint16(dst[0x7A:0x7C], uint16(in.GID>>16))

	extraISize := in.ExtraISize
	if extraISize == 0 {
		extraISize = ExtraISize
	}
	binary.LittleEndian.PutUint16(dst[0x80:0x82], extraISize)
	binary.LittleEndian.PutUint32(dst[0x84:0x88], ctimeExtra)
	binary.LittleEndian.PutUint32(dst[0x88:0x8C], mtimeExtra)
	binary.LittleEndian.PutUint32(dst[0x8C:0x90], atimeExtra)
	binary.LittleEndian.PutUint32(dst[0x90:0x94], ctimeLo)
	binary.LittleEndian.PutUint32(dst[0x94:0x98], ctimeExtra)

	inlineStart := GoodOldInodeSize + int(extraISize)
	if len(in.InlineBody) > 0 {
		if inlineStart+len(in.InlineBody) > InodeSize {
			return fmt.Errorf("%w: inline xattr body overflows inode", ErrInvalidFormat)
		}
		copy(dst[inlineStart:], in.InlineBody)
	}
	return nil
}

func DecodeInode(src []byte) (RawInode, error) {
	if len(src) < GoodOldInodeSize {
		return RawInode{}, fmt.Errorf("%w: inode buffer too small (%d)", ErrInvalidFormat, len(src))
	}
	mode := binary.LittleEndian.Uint16(src[0x00:0x02])
	uidLo := uint32(binary.LittleEndian.Uint16(src[0x02:0x04]))
	sizeLo := uint64(binary.LittleEndian.Uint32(src[0x04:0x08]))
	atimeLo := binary.LittleEndian.Uint32(src[0x08:0x0C])
	ctimeLo := binary.LittleEndian.Uint32(src[0x0C:0x10])
	mtimeLo := binary.LittleEndian.Uint32(src[0x10:0x14])
	dtime := binary.LittleEndian.Uint32(src[0x14:0x18])
	gidLo := uint32(binary.LittleEndian.Uint16(src[0x18:0x1A]))
	links := binary.LittleEndian.Uint16(src[0x1A:0x1C])
	blocksLo := uint64(binary.LittleEndian.Uint32(src[0x1C:0x20]))
	flags := binary.LittleEndian.Uint32(src[0x20:0x24])
	gen := binary.LittleEndian.Uint32(src[0x64:0x68])
	fileACL := binary.LittleEndian.Uint32(src[0x68:0x6C])
	sizeHi := uint64(0)
	if (mode & ModeTypeMask) == S_IFREG {
		sizeHi = uint64(binary.LittleEndian.Uint32(src[0x6C:0x70]))
	}
	blocksHi := uint64(binary.LittleEndian.Uint16(src[0x74:0x76]))
	uidHi := uint32(binary.LittleEndian.Uint16(src[0x78:0x7A]))
	gidHi := uint32(binary.LittleEndian.Uint16(src[0x7A:0x7C]))

	var extraISize uint16
	var ctimeExtra, mtimeExtra, atimeExtra uint32
	var inlineBody []byte
	if len(src) >= InodeSize {
		extraISize = binary.LittleEndian.Uint16(src[0x80:0x82])
		if extraISize >= 16 && GoodOldInodeSize+int(extraISize) <= len(src) {
			ctimeExtra = binary.LittleEndian.Uint32(src[0x84:0x88])
			mtimeExtra = binary.LittleEndian.Uint32(src[0x88:0x8C])
			atimeExtra = binary.LittleEndian.Uint32(src[0x8C:0x90])
		}
		inlineStart := GoodOldInodeSize + int(extraISize)
		if inlineStart < len(src) {
			inlineBody = make([]byte, len(src)-inlineStart)
			copy(inlineBody, src[inlineStart:])
		}
	}

	var block [60]byte
	copy(block[:], src[0x28:0x64])

	return RawInode{
		Mode:       mode,
		UID:        uidLo | (uidHi << 16),
		GID:        gidLo | (gidHi << 16),
		Size:       sizeLo | (sizeHi << 32),
		Atime:      DecodeExt4Timestamp(atimeLo, atimeExtra),
		Ctime:      DecodeExt4Timestamp(ctimeLo, ctimeExtra),
		Mtime:      DecodeExt4Timestamp(mtimeLo, mtimeExtra),
		Dtime:      dtime,
		LinksCount: links,
		Blocks512:  blocksLo | (blocksHi << 32),
		Flags:      flags,
		Block:      block,
		Generation: gen,
		FileACLLo:  fileACL,
		ExtraISize: extraISize,
		InlineBody: inlineBody,
	}, nil
}

func EncodeExtentHeader(dst []byte, h ExtentHeader) {
	binary.LittleEndian.PutUint16(dst[0:2], h.Magic)
	binary.LittleEndian.PutUint16(dst[2:4], h.Entries)
	binary.LittleEndian.PutUint16(dst[4:6], h.Max)
	binary.LittleEndian.PutUint16(dst[6:8], h.Depth)
	binary.LittleEndian.PutUint32(dst[8:12], h.Generation)
}

func DecodeExtentHeader(src []byte) (ExtentHeader, error) {
	if len(src) < ExtentHeaderSize {
		return ExtentHeader{}, fmt.Errorf("%w: extent header too short", ErrInvalidFormat)
	}
	h := ExtentHeader{
		Magic:      binary.LittleEndian.Uint16(src[0:2]),
		Entries:    binary.LittleEndian.Uint16(src[2:4]),
		Max:        binary.LittleEndian.Uint16(src[4:6]),
		Depth:      binary.LittleEndian.Uint16(src[6:8]),
		Generation: binary.LittleEndian.Uint32(src[8:12]),
	}
	if h.Magic != ExtentMagic {
		return ExtentHeader{}, fmt.Errorf("%w: bad extent magic 0x%04x", ErrInvalidFormat, h.Magic)
	}
	return h, nil
}

func EncodeExtentLeaf(dst []byte, e ExtentLeaf) {
	rawLen := e.Length
	if e.Unwritten {
		rawLen |= 0x8000
	}
	binary.LittleEndian.PutUint32(dst[0:4], e.LogicalBlock)
	binary.LittleEndian.PutUint16(dst[4:6], rawLen)
	binary.LittleEndian.PutUint16(dst[6:8], uint16((e.PhysicalBlock>>32)&0xFFFF))
	binary.LittleEndian.PutUint32(dst[8:12], uint32(e.PhysicalBlock&0xFFFFFFFF))
}

func DecodeExtentLeaf(src []byte) (ExtentLeaf, error) {
	if len(src) < ExtentEntrySize {
		return ExtentLeaf{}, fmt.Errorf("%w: extent leaf too short", ErrInvalidFormat)
	}
	rawLen := binary.LittleEndian.Uint16(src[4:6])
	unwritten := rawLen > uint16(ExtentMaxInitLen)
	actualLen := rawLen
	if unwritten {
		actualLen = rawLen - uint16(ExtentMaxInitLen)
	}
	hi := uint64(binary.LittleEndian.Uint16(src[6:8]))
	lo := uint64(binary.LittleEndian.Uint32(src[8:12]))
	return ExtentLeaf{
		LogicalBlock:  binary.LittleEndian.Uint32(src[0:4]),
		Length:        actualLen,
		Unwritten:     unwritten,
		PhysicalBlock: lo | (hi << 32),
	}, nil
}

func EncodeExtentIndex(dst []byte, idx ExtentIndex) {
	binary.LittleEndian.PutUint32(dst[0:4], idx.LogicalBlock)
	binary.LittleEndian.PutUint32(dst[4:8], uint32(idx.LeafBlock&0xFFFFFFFF))
	binary.LittleEndian.PutUint16(dst[8:10], uint16((idx.LeafBlock>>32)&0xFFFF))
	binary.LittleEndian.PutUint16(dst[10:12], 0)
}

func DecodeExtentIndex(src []byte) (ExtentIndex, error) {
	if len(src) < ExtentEntrySize {
		return ExtentIndex{}, fmt.Errorf("%w: extent index too short", ErrInvalidFormat)
	}
	lo := uint64(binary.LittleEndian.Uint32(src[4:8]))
	hi := uint64(binary.LittleEndian.Uint16(src[8:10]))
	return ExtentIndex{
		LogicalBlock: binary.LittleEndian.Uint32(src[0:4]),
		LeafBlock:    lo | (hi << 32),
	}, nil
}

func ParseDirBlock(blk []byte) ([]RawDirEntry, error) {
	if len(blk) == 0 {
		return nil, nil
	}
	var out []RawDirEntry
	off := 0
	for off+8 <= len(blk) {
		ino := binary.LittleEndian.Uint32(blk[off : off+4])
		recLen := int(binary.LittleEndian.Uint16(blk[off+4 : off+6]))
		nameLen := int(blk[off+6])
		fileType := blk[off+7]
		if recLen < 8 || off+recLen > len(blk) {
			return nil, fmt.Errorf("%w: invalid dir rec_len %d at offset %d", ErrInvalidFormat, recLen, off)
		}
		if ino != 0 {
			if 8+nameLen > recLen {
				return nil, fmt.Errorf("%w: dir name_len %d exceeds rec_len %d", ErrInvalidFormat, nameLen, recLen)
			}
			out = append(out, RawDirEntry{
				Inode:    ino,
				FileType: fileType,
				Name:     string(blk[off+8 : off+8+nameLen]),
			})
		}
		off += recLen
	}
	return out, nil
}

func SplitXattrName(full string) (idx uint8, suffix string, ok bool) {
	switch {
	case full == "system.posix_acl_access":
		return XattrIdxPosixACLAccess, "", true
	case full == "system.posix_acl_default":
		return XattrIdxPosixACLDefault, "", true
	case full == "system.richacl":
		return XattrIdxRichACL, "", true
	case strings.HasPrefix(full, "user."):
		return XattrIdxUser, full[len("user."):], true
	case strings.HasPrefix(full, "trusted."):
		return XattrIdxTrusted, full[len("trusted."):], true
	case strings.HasPrefix(full, "security."):
		return XattrIdxSecurity, full[len("security."):], true
	case strings.HasPrefix(full, "system."):
		return XattrIdxSystem, full[len("system."):], true
	default:
		return 0, "", false
	}
}

func JoinXattrName(idx uint8, suffix string) (string, bool) {
	switch idx {
	case XattrIdxUser:
		return "user." + suffix, true
	case XattrIdxPosixACLAccess:
		return "system.posix_acl_access" + suffix, true
	case XattrIdxPosixACLDefault:
		return "system.posix_acl_default" + suffix, true
	case XattrIdxTrusted:
		return "trusted." + suffix, true
	case XattrIdxSecurity:
		return "security." + suffix, true
	case XattrIdxSystem:
		return "system." + suffix, true
	case XattrIdxRichACL:
		return "system.richacl" + suffix, true
	default:
		return "", false
	}
}

func ParseInlineXattrs(inlineBody []byte) (map[string][]byte, error) {
	if len(inlineBody) < 4 {
		return nil, nil
	}
	if binary.LittleEndian.Uint32(inlineBody[0:4]) != XattrMagic {
		return nil, nil
	}
	return parseXattrEntries(inlineBody[4:], inlineBody[4:])
}

func ParseExternalXattrBlock(blk []byte) (map[string][]byte, error) {
	if len(blk) < XattrHeaderSize {
		return nil, fmt.Errorf("%w: xattr block too short", ErrInvalidFormat)
	}
	if binary.LittleEndian.Uint32(blk[0:4]) != XattrMagic {
		return nil, fmt.Errorf("%w: bad xattr block magic", ErrInvalidFormat)
	}
	return parseXattrEntries(blk[XattrHeaderSize:], blk)
}

func parseXattrEntries(entriesBuf, valueBase []byte) (map[string][]byte, error) {
	var out map[string][]byte
	off := 0
	for off+4 <= len(entriesBuf) {
		if binary.LittleEndian.Uint32(entriesBuf[off:off+4]) == 0 {
			break
		}
		if off+XattrEntryBaseSize > len(entriesBuf) {
			return nil, fmt.Errorf("%w: truncated xattr entry", ErrInvalidFormat)
		}
		nameLen := int(entriesBuf[off])
		nameIdx := entriesBuf[off+1]
		valOffs := int(binary.LittleEndian.Uint16(entriesBuf[off+2 : off+4]))
		valInum := binary.LittleEndian.Uint32(entriesBuf[off+4 : off+8])
		valSize := int(binary.LittleEndian.Uint32(entriesBuf[off+8 : off+12]))
		entrySize := (XattrEntryBaseSize + nameLen + 3) &^ 3
		if off+entrySize > len(entriesBuf) {
			return nil, fmt.Errorf("%w: xattr entry name overflows buffer", ErrInvalidFormat)
		}
		suffix := string(entriesBuf[off+XattrEntryBaseSize : off+XattrEntryBaseSize+nameLen])
		fullName, ok := JoinXattrName(nameIdx, suffix)
		if ok && valInum == 0 {
			if valOffs < 0 || valSize < 0 || valOffs+valSize > len(valueBase) {
				return nil, fmt.Errorf("%w: xattr value out of bounds", ErrInvalidFormat)
			}
			if out == nil {
				out = make(map[string][]byte)
			}
			val := make([]byte, valSize)
			copy(val, valueBase[valOffs:valOffs+valSize])
			out[fullName] = val
		}
		off += entrySize
	}
	return out, nil
}

func XattrEntryHash(suffix string, val []byte) uint32 {
	var hash uint32
	for i := 0; i < len(suffix); i++ {
		hash = (hash << 5) ^ (hash >> 27) ^ uint32(suffix[i])
	}
	paddedLen := (len(val) + 3) &^ 3
	for off := 0; off < paddedLen; off += 4 {
		var word uint32
		for b := 0; b < 4 && off+b < len(val); b++ {
			word |= uint32(val[off+b]) << (8 * b)
		}
		hash = (hash << 16) ^ (hash >> 16) ^ word
	}
	return hash
}

func XattrBlockHash(entryHashes []uint32) uint32 {
	var hash uint32
	for _, eh := range entryHashes {
		if eh == 0 {
			return 0
		}
		hash = (hash << 16) ^ (hash >> 16) ^ eh
	}
	return hash
}
