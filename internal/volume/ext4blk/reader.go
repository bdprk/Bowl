package ext4blk

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const featureIncompat64Bit uint32 = 0x0080

type ParsedDirEntry struct {
	Name    string
	Ext4Ino uint32
	Kind    layer.Kind
}

type ParsedInode struct {
	Ext4Ino       uint32
	Kind          layer.Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Nlink         uint32
	Size          int64
	Rdev          uint64
	Atime         time.Time
	Mtime         time.Time
	Ctime         time.Time
	SymlinkTarget string
	Xattrs        map[string][]byte
	Leaves        []ext4meta.ExtentLeaf
	Entries       []ParsedDirEntry
	Paths         []string
	HasExtents    bool
	Blocks512     uint64
	RawBlock      [60]byte
}

type ParsedFS struct {
	reader    io.ReaderAt
	blockSize uint64
	sb        ext4meta.Superblock
	ByExt4Ino map[uint32]*ParsedInode
	ByPath    map[string]*ParsedInode
	Root      *ParsedInode
}

type ext4Reader struct {
	r           io.ReaderAt
	sb          ext4meta.Superblock
	blockSize   uint64
	inodeSize   int
	inodeTables []uint64
}

func ReadFS(r io.ReaderAt) (*ParsedFS, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	er, err := openExt4Reader(r)
	if err != nil {
		return nil, err
	}

	parsed := &ParsedFS{
		reader:    r,
		blockSize: er.blockSize,
		sb:        er.sb,
		ByExt4Ino: make(map[uint32]*ParsedInode),
		ByPath:    make(map[string]*ParsedInode),
	}

	rootIno, err := er.readInode(ext4meta.RootIno)
	if err != nil {
		return nil, err
	}
	if rootIno.Kind != layer.KindDir {
		return nil, fmt.Errorf("%w: root inode is not a directory", ErrInvalidFormat)
	}

	parsed.Root = rootIno
	parsed.ByExt4Ino[ext4meta.RootIno] = rootIno
	parsed.ByPath["/"] = rootIno
	rootIno.Paths = []string{"/"}

	visitedDirs := map[uint32]bool{ext4meta.RootIno: true}
	type dirItem struct {
		ino  *ParsedInode
		path string
	}
	queue := []dirItem{{ino: rootIno, path: "/"}}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		rawEntries, err := er.readDirEntries(cur.ino)
		if err != nil {
			return nil, err
		}

		entries := make([]ParsedDirEntry, 0, len(rawEntries))
		seenNames := make(map[string]struct{}, len(rawEntries))

		for _, re := range rawEntries {
			if re.Name == "." || re.Name == ".." {
				continue
			}
			if err := validateExt4Name(re.Name); err != nil {
				return nil, err
			}
			if _, dup := seenNames[re.Name]; dup {
				continue
			}
			seenNames[re.Name] = struct{}{}

			child, ok := parsed.ByExt4Ino[re.Inode]
			if !ok {
				child, err = er.readInode(re.Inode)
				if err != nil {
					return nil, err
				}
				parsed.ByExt4Ino[re.Inode] = child
			}

			childPath := "/" + re.Name
			if cur.path != "/" {
				childPath = cur.path + "/" + re.Name
			}
			child.Paths = append(child.Paths, childPath)
			parsed.ByPath[childPath] = child
			entries = append(entries, ParsedDirEntry{
				Name:    re.Name,
				Ext4Ino: child.Ext4Ino,
				Kind:    child.Kind,
			})

			if child.Kind == layer.KindDir && !visitedDirs[child.Ext4Ino] {
				visitedDirs[child.Ext4Ino] = true
				queue = append(queue, dirItem{ino: child, path: childPath})
			}
		}

		slices.SortFunc(entries, func(a, b ParsedDirEntry) int {
			return cmp.Compare(a.Name, b.Name)
		})
		cur.ino.Entries = entries
	}

	for _, ino := range parsed.ByExt4Ino {
		slices.Sort(ino.Paths)
	}
	return parsed, nil
}

func (fs *ParsedFS) OpenFile(ino *ParsedInode) io.Reader {
	var end int64
	if ino != nil && ino.Size > 0 {
		end = ino.Size
	}
	return &inodeReader{
		r:         fs.reader,
		blockSize: fs.blockSize,
		ino:       ino,
		off:       0,
		end:       end,
	}
}

func (fs *ParsedFS) OpenFileRange(ino *ParsedInode, off, size int64) io.Reader {
	if ino == nil || ino.Size <= 0 || size <= 0 {
		return &inodeReader{
			r:         fs.reader,
			blockSize: fs.blockSize,
			ino:       ino,
		}
	}
	if off < 0 {
		off = 0
	}
	if off >= ino.Size {
		return &inodeReader{
			r:         fs.reader,
			blockSize: fs.blockSize,
			ino:       ino,
			off:       ino.Size,
			end:       ino.Size,
		}
	}
	end := ino.Size
	if size < ino.Size-off {
		end = off + size
	}
	return &inodeReader{
		r:         fs.reader,
		blockSize: fs.blockSize,
		ino:       ino,
		off:       off,
		end:       end,
	}
}

func (fs *ParsedFS) ReadFile(ino *ParsedInode) ([]byte, error) {
	if ino == nil {
		return nil, fmt.Errorf("%w: inode must not be nil", ErrInvalidInput)
	}
	if ino.Size == 0 {
		return nil, nil
	}
	out := make([]byte, ino.Size)
	_, err := io.ReadFull(fs.OpenFile(ino), out)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func openExt4Reader(r io.ReaderAt) (*ext4Reader, error) {
	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if err := readExactAt(r, sbBuf, ext4meta.SuperblockOffset); err != nil {
		return nil, fmt.Errorf("%w: read superblock: %v", ErrInvalidFormat, err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if sb.LogBlockSize > 6 {
		return nil, fmt.Errorf("%w: unsupported log block size %d", ErrInvalidFormat, sb.LogBlockSize)
	}
	blockSize := uint64(1024) << sb.LogBlockSize
	if sb.BlocksPerGroup == 0 || sb.InodesPerGroup == 0 || sb.BlocksCount == 0 || sb.InodesCount == 0 {
		return nil, fmt.Errorf("%w: invalid superblock geometry", ErrInvalidFormat)
	}

	inodeSize := int(sb.InodeSize)
	if inodeSize == 0 {
		inodeSize = ext4meta.GoodOldInodeSize
	}
	if inodeSize < ext4meta.GoodOldInodeSize || uint64(inodeSize) > blockSize {
		return nil, fmt.Errorf("%w: invalid inode size %d", ErrInvalidFormat, inodeSize)
	}

	descSize := int(sb.DescSize)
	if descSize < ext4meta.GroupDescSize {
		descSize = ext4meta.GroupDescSize
	}

	numGroups := (uint64(sb.BlocksCount) + uint64(sb.BlocksPerGroup) - 1) / uint64(sb.BlocksPerGroup)
	gdtBlock := uint64(sb.FirstDataBlock) + 1
	gdtBuf := make([]byte, numGroups*uint64(descSize))
	if err := readExactAt(r, gdtBuf, int64(gdtBlock*blockSize)); err != nil {
		return nil, fmt.Errorf("%w: read gdt: %v", ErrInvalidFormat, err)
	}

	inodeTables := make([]uint64, numGroups)
	is64Bit := (sb.FeatureIncompat&featureIncompat64Bit) != 0 && descSize >= 64
	for g := range numGroups {
		off := int(g) * descSize
		gd, err := ext4meta.DecodeGroupDesc(gdtBuf[off : off+ext4meta.GroupDescSize])
		if err != nil {
			return nil, fmt.Errorf("%w: group %d: %v", ErrInvalidFormat, g, err)
		}
		itable := uint64(gd.InodeTableLo)
		if is64Bit {
			itableHi := uint64(binary.LittleEndian.Uint32(gdtBuf[off+0x28 : off+0x2C]))
			itable |= itableHi << 32
		}
		inodeTables[g] = itable
	}

	return &ext4Reader{
		r:           r,
		sb:          sb,
		blockSize:   blockSize,
		inodeSize:   inodeSize,
		inodeTables: inodeTables,
	}, nil
}

func (er *ext4Reader) readInode(ext4Ino uint32) (*ParsedInode, error) {
	if ext4Ino == 0 || ext4Ino > er.sb.InodesCount {
		return nil, fmt.Errorf("%w: inode %d out of range", ErrInvalidFormat, ext4Ino)
	}
	group := (ext4Ino - 1) / er.sb.InodesPerGroup
	local := (ext4Ino - 1) % er.sb.InodesPerGroup
	if int(group) >= len(er.inodeTables) {
		return nil, fmt.Errorf("%w: inode %d group %d out of range", ErrInvalidFormat, ext4Ino, group)
	}

	inodeOff := int64(er.inodeTables[group]*er.blockSize) + int64(local)*int64(er.inodeSize)
	buf := make([]byte, er.inodeSize)
	if err := readExactAt(er.r, buf, inodeOff); err != nil {
		return nil, fmt.Errorf("%w: read inode %d: %v", ErrInvalidFormat, ext4Ino, err)
	}
	raw, err := ext4meta.DecodeInode(buf)
	if err != nil {
		return nil, fmt.Errorf("%w: decode inode %d: %v", ErrInvalidFormat, ext4Ino, err)
	}

	kind := ext4meta.ModeToLayerKind(raw.Mode)
	if kind == 0 {
		return nil, fmt.Errorf("%w: inode %d has unsupported mode 0x%04x", ErrInvalidFormat, ext4Ino, raw.Mode)
	}

	xattrs, err := er.readXattrs(raw)
	if err != nil {
		return nil, err
	}

	ino := &ParsedInode{
		Ext4Ino:    ext4Ino,
		Kind:       kind,
		Mode:       uint32(raw.Mode & ext4meta.ModePermMask),
		UID:        raw.UID,
		GID:        raw.GID,
		Nlink:      uint32(raw.LinksCount),
		Size:       int64(raw.Size),
		Atime:      raw.Atime,
		Mtime:      raw.Mtime,
		Ctime:      raw.Ctime,
		Xattrs:     xattrs,
		HasExtents: (raw.Flags & ext4meta.InodeFlagExtents) != 0,
		Blocks512:  raw.Blocks512,
		RawBlock:   raw.Block,
	}

	switch kind {
	case layer.KindRegular, layer.KindDir:
		leaves, err := er.readDataMapping(raw)
		if err != nil {
			return nil, err
		}
		ino.Leaves = leaves
	case layer.KindSymlink:
		target, err := er.readSymlinkTarget(raw)
		if err != nil {
			return nil, err
		}
		if err := validateSymlinkTarget(target); err != nil {
			return nil, err
		}
		ino.SymlinkTarget = target
	case layer.KindChar, layer.KindBlock:
		ino.Rdev = ext4meta.DecodeExt4Rdev(raw.Block)
	}

	return ino, nil
}

func (er *ext4Reader) readXattrs(raw ext4meta.RawInode) (map[string][]byte, error) {
	inlineMap, err := ext4meta.ParseInlineXattrs(raw.InlineBody)
	if err != nil {
		return nil, fmt.Errorf("%w: inline xattr: %v", ErrInvalidFormat, err)
	}
	var extMap map[string][]byte
	if raw.FileACLLo != 0 {
		blk := make([]byte, er.blockSize)
		if err := readExactAt(er.r, blk, int64(uint64(raw.FileACLLo)*er.blockSize)); err != nil {
			return nil, fmt.Errorf("%w: read external xattr block %d: %v", ErrInvalidFormat, raw.FileACLLo, err)
		}
		extMap, err = ext4meta.ParseExternalXattrBlock(blk)
		if err != nil {
			return nil, fmt.Errorf("%w: external xattr: %v", ErrInvalidFormat, err)
		}
	}
	if len(inlineMap) == 0 && len(extMap) == 0 {
		return nil, nil
	}
	merged := make(map[string][]byte, len(inlineMap)+len(extMap))
	for k, v := range extMap {
		if err := layer.ValidateXattrName(k); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
		merged[k] = v
	}
	for k, v := range inlineMap {
		if err := layer.ValidateXattrName(k); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
		}
		merged[k] = v
	}
	return merged, nil
}

func (er *ext4Reader) readDataMapping(raw ext4meta.RawInode) ([]ext4meta.ExtentLeaf, error) {
	if (raw.Flags & ext4meta.InodeFlagExtents) != 0 {
		var leaves []ext4meta.ExtentLeaf
		if err := er.walkExtentNode(raw.Block[:], -1, &leaves); err != nil {
			return nil, err
		}
		slices.SortFunc(leaves, func(a, b ext4meta.ExtentLeaf) int {
			return cmp.Compare(a.LogicalBlock, b.LogicalBlock)
		})
		return leaves, nil
	}
	return er.readIndirectBlocks(raw)
}

func (er *ext4Reader) walkExtentNode(buf []byte, expectedDepth int, out *[]ext4meta.ExtentLeaf) error {
	hdr, err := ext4meta.DecodeExtentHeader(buf)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if hdr.Depth > ext4meta.ExtentMaxDepth {
		return fmt.Errorf("%w: extent depth %d exceeds max %d", ErrInvalidFormat, hdr.Depth, ext4meta.ExtentMaxDepth)
	}
	if expectedDepth >= 0 && int(hdr.Depth) != expectedDepth {
		return fmt.Errorf("%w: extent depth %d != expected %d", ErrInvalidFormat, hdr.Depth, expectedDepth)
	}
	if hdr.Entries > hdr.Max {
		return fmt.Errorf("%w: extent entries %d > max %d", ErrInvalidFormat, hdr.Entries, hdr.Max)
	}
	needed := ext4meta.ExtentHeaderSize + int(hdr.Entries)*ext4meta.ExtentEntrySize
	if needed > len(buf) {
		return fmt.Errorf("%w: extent entries overflow buffer", ErrInvalidFormat)
	}

	if hdr.Depth == 0 {
		for i := range int(hdr.Entries) {
			off := ext4meta.ExtentHeaderSize + i*ext4meta.ExtentEntrySize
			leaf, err := ext4meta.DecodeExtentLeaf(buf[off : off+ext4meta.ExtentEntrySize])
			if err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
			}
			if leaf.Length > 0 {
				*out = append(*out, leaf)
			}
		}
		return nil
	}

	childBuf := make([]byte, er.blockSize)
	for i := range int(hdr.Entries) {
		off := ext4meta.ExtentHeaderSize + i*ext4meta.ExtentEntrySize
		idx, err := ext4meta.DecodeExtentIndex(buf[off : off+ext4meta.ExtentEntrySize])
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
		}
		if err := readExactAt(er.r, childBuf, int64(idx.LeafBlock*er.blockSize)); err != nil {
			return fmt.Errorf("%w: read extent block %d: %v", ErrInvalidFormat, idx.LeafBlock, err)
		}
		if err := er.walkExtentNode(childBuf, int(hdr.Depth)-1, out); err != nil {
			return err
		}
	}
	return nil
}

func (er *ext4Reader) readIndirectBlocks(raw ext4meta.RawInode) ([]ext4meta.ExtentLeaf, error) {
	if raw.Size == 0 {
		return nil, nil
	}
	totalBlocks := (raw.Size + er.blockSize - 1) / er.blockSize
	ptrsPerBlock := er.blockSize / 4

	var leaves []ext4meta.ExtentLeaf
	appendBlock := func(lBlk uint32, pBlk uint64) {
		if pBlk == 0 {
			return
		}
		if n := len(leaves); n > 0 {
			prev := &leaves[n-1]
			if !prev.Unwritten &&
				uint64(prev.LogicalBlock)+uint64(prev.Length) == uint64(lBlk) &&
				prev.PhysicalBlock+uint64(prev.Length) == pBlk &&
				uint32(prev.Length) < ext4meta.ExtentMaxInitLen {
				prev.Length++
				return
			}
		}
		leaves = append(leaves, ext4meta.ExtentLeaf{
			LogicalBlock:  lBlk,
			Length:        1,
			PhysicalBlock: pBlk,
		})
	}

	var curLogical uint64
	for i := range 12 {
		if curLogical >= totalBlocks {
			return leaves, nil
		}
		pBlk := uint64(binary.LittleEndian.Uint32(raw.Block[i*4 : (i+1)*4]))
		appendBlock(uint32(curLogical), pBlk)
		curLogical++
	}

	readIndLevel := func(blockNum uint64, level int) error {
		var walk func(blk uint64, depth int) error
		walk = func(blk uint64, depth int) error {
			if curLogical >= totalBlocks {
				return nil
			}
			if blk == 0 {
				skip := uint64(1)
				for range depth {
					skip *= ptrsPerBlock
				}
				curLogical += skip
				return nil
			}
			buf := make([]byte, er.blockSize)
			if err := readExactAt(er.r, buf, int64(blk*er.blockSize)); err != nil {
				return fmt.Errorf("%w: read indirect block %d: %v", ErrInvalidFormat, blk, err)
			}
			for i := range ptrsPerBlock {
				if curLogical >= totalBlocks {
					return nil
				}
				entry := uint64(binary.LittleEndian.Uint32(buf[i*4 : (i+1)*4]))
				if depth == 1 {
					appendBlock(uint32(curLogical), entry)
					curLogical++
				} else {
					if err := walk(entry, depth-1); err != nil {
						return err
					}
				}
			}
			return nil
		}
		return walk(blockNum, level)
	}

	singleInd := uint64(binary.LittleEndian.Uint32(raw.Block[48:52]))
	if err := readIndLevel(singleInd, 1); err != nil {
		return nil, err
	}
	doubleInd := uint64(binary.LittleEndian.Uint32(raw.Block[52:56]))
	if err := readIndLevel(doubleInd, 2); err != nil {
		return nil, err
	}
	tripleInd := uint64(binary.LittleEndian.Uint32(raw.Block[56:60]))
	if err := readIndLevel(tripleInd, 3); err != nil {
		return nil, err
	}
	return leaves, nil
}

func (er *ext4Reader) readSymlinkTarget(raw ext4meta.RawInode) (string, error) {
	if raw.Size == 0 {
		return "", nil
	}
	if (raw.Flags&ext4meta.InodeFlagExtents) == 0 && raw.Blocks512 == 0 && raw.Size <= ext4meta.FastSymlinkMaxLen {
		return string(raw.Block[:raw.Size]), nil
	}
	leaves, err := er.readDataMapping(raw)
	if err != nil {
		return "", err
	}
	ino := &ParsedInode{
		Size:   int64(raw.Size),
		Leaves: leaves,
	}
	buf := make([]byte, raw.Size)
	ir := &inodeReader{
		r:         er.r,
		blockSize: er.blockSize,
		ino:       ino,
		end:       ino.Size,
	}
	if _, err := io.ReadFull(ir, buf); err != nil {
		return "", fmt.Errorf("%w: read symlink target: %v", ErrInvalidFormat, err)
	}
	return string(buf), nil
}

func (er *ext4Reader) readDirEntries(dir *ParsedInode) ([]ext4meta.RawDirEntry, error) {
	if dir.Size <= 0 {
		return nil, nil
	}
	numBlocks := uint64(dir.Size) / er.blockSize
	if uint64(dir.Size)%er.blockSize != 0 {
		numBlocks++
	}
	var all []ext4meta.RawDirEntry
	blkBuf := make([]byte, er.blockSize)
	for lBlk := range numBlocks {
		leaf, found := findExtentLeaf(dir.Leaves, uint32(lBlk))
		if !found || leaf.Unwritten {
			continue
		}
		physLBA := leaf.PhysicalBlock + uint64(uint32(lBlk)-leaf.LogicalBlock)
		if err := readExactAt(er.r, blkBuf, int64(physLBA*er.blockSize)); err != nil {
			return nil, fmt.Errorf("%w: read dir block %d: %v", ErrInvalidFormat, physLBA, err)
		}
		entries, err := ext4meta.ParseDirBlock(blkBuf)
		if err != nil {
			return nil, fmt.Errorf("%w: dir inode %d block %d: %v", ErrInvalidFormat, dir.Ext4Ino, lBlk, err)
		}
		all = append(all, entries...)
	}
	return all, nil
}

type inodeReader struct {
	r         io.ReaderAt
	blockSize uint64
	ino       *ParsedInode
	off       int64
	end       int64
}

func (ir *inodeReader) Read(p []byte) (int, error) {
	if ir.off >= ir.end {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	rem := ir.end - ir.off
	if int64(len(p)) > rem {
		p = p[:rem]
	}

	bs := int64(ir.blockSize)
	done := 0
	for done < len(p) {
		curOff := ir.off + int64(done)
		lBlk := uint32(curOff / bs)
		inBlkOff := curOff % bs
		take := min(int64(len(p)-done), bs-inBlkOff)
		dst := p[done : done+int(take)]

		leaf, found := findExtentLeaf(ir.ino.Leaves, lBlk)
		if !found || leaf.Unwritten {
			clear(dst)
			done += int(take)
			continue
		}
		physLBA := leaf.PhysicalBlock + uint64(lBlk-leaf.LogicalBlock)
		if err := readExactAt(ir.r, dst, int64(physLBA*ir.blockSize)+inBlkOff); err != nil {
			ir.off += int64(done)
			return done, err
		}
		done += int(take)
	}
	ir.off += int64(done)
	if ir.off >= ir.end {
		return done, io.EOF
	}
	return done, nil
}

func findExtentLeaf(leaves []ext4meta.ExtentLeaf, lBlk uint32) (ext4meta.ExtentLeaf, bool) {
	lo, hi := 0, len(leaves)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if leaves[mid].LogicalBlock+uint32(leaves[mid].Length) <= lBlk {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(leaves) && lBlk >= leaves[lo].LogicalBlock && lBlk < leaves[lo].LogicalBlock+uint32(leaves[lo].Length) {
		return leaves[lo], true
	}
	return ext4meta.ExtentLeaf{}, false
}

func readExactAt(r io.ReaderAt, dst []byte, off int64) error {
	n, err := r.ReadAt(dst, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if n < len(dst) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func validateExt4Name(name string) error {
	if err := layer.ValidateEntryName(name); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return nil
}

func validateSymlinkTarget(target string) error {
	if !utf8.ValidString(target) {
		return fmt.Errorf("%w: symlink target is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(target, 0) >= 0 {
		return fmt.Errorf("%w: symlink target contains NUL byte", ErrInvalidInput)
	}
	return nil
}
