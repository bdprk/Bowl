package ext4meta

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/starsrc/bowl/internal/layer"
)

type MetaBlock struct {
	LBA  uint64
	Data []byte
}

type DataRun struct {
	StartLBA    uint64
	BlockCount  uint64
	Extent      layer.FileExtent
	ValidBytes  uint64
	BlockOffset uint32
}

type ManifestEntry struct {
	Ext4Ino       uint32
	LayerIno      layer.Ino
	Attr          layer.Attr
	ParentIno     layer.Ino
	SymlinkTarget string
	Xattrs        map[string][]byte
	Extents       []layer.FileExtent
	Ext4Leaves    []ExtentLeaf `json:"Ext4Leaves,omitempty"`
	Entries       []layer.DirEntry
	Paths         []string
}

type BaseManifest struct {
	Entries []ManifestEntry
}

func (m *BaseManifest) ByPath() map[string]*ManifestEntry {
	if m == nil || len(m.Entries) == 0 {
		return map[string]*ManifestEntry{}
	}
	out := make(map[string]*ManifestEntry, len(m.Entries))
	for i := range m.Entries {
		for _, p := range m.Entries[i].Paths {
			out[p] = &m.Entries[i]
		}
	}
	return out
}

func (m *BaseManifest) ByExt4Ino() map[uint32]*ManifestEntry {
	if m == nil || len(m.Entries) == 0 {
		return map[uint32]*ManifestEntry{}
	}
	out := make(map[uint32]*ManifestEntry, len(m.Entries))
	for i := range m.Entries {
		out[m.Entries[i].Ext4Ino] = &m.Entries[i]
	}
	return out
}

func (m *BaseManifest) ByLayerIno() map[layer.Ino]*ManifestEntry {
	if m == nil || len(m.Entries) == 0 {
		return map[layer.Ino]*ManifestEntry{}
	}
	out := make(map[layer.Ino]*ManifestEntry, len(m.Entries))
	for i := range m.Entries {
		out[m.Entries[i].LayerIno] = &m.Entries[i]
	}
	return out
}

type Bundle struct {
	DiskSizeBytes int64
	BlockSize     uint32
	MetaBlocks    []MetaBlock
	DataRuns      []DataRun
	BaseManifest  BaseManifest
}

type groupState struct {
	idx             uint32
	startLBA        uint64
	blockBitmapLBA  uint64
	inodeBitmapLBA  uint64
	inodeTableLBA   uint64
	nextFreeOffset  uint32
	freeBlocksCount uint16
	freeInodesCount uint16
	usedDirsCount   uint16
	blockBitmap     []byte
	inodeBitmap     []byte
}

type logicalRun struct {
	startBlk uint32
	endBlk   uint32
}

type blockMapping struct {
	logicalStart  uint32
	physicalStart uint64
	count         uint32
}

type xattrItem struct {
	idx    uint8
	suffix string
	val    []byte
}

type synthContext struct {
	groups         []groupState
	allocGroup     int
	inodesPerGroup uint32
	gdtBlocks      uint32
	itableBlocks   uint32
	metaBlocks     map[uint64][]byte
	dataRuns       []DataRun
}

func (sc *synthContext) getMetaBlock(lba uint64) []byte {
	blk, ok := sc.metaBlocks[lba]
	if !ok {
		blk = make([]byte, BlockSize)
		sc.metaBlocks[lba] = blk
	}
	return blk
}

func (sc *synthContext) markBlockUsed(g *groupState, offset uint32) {
	g.blockBitmap[offset/8] |= 1 << (offset % 8)
}

func (sc *synthContext) markInodeUsed(ext4Ino uint32) error {
	if ext4Ino == 0 {
		return fmt.Errorf("%w: invalid ext4 inode 0", ErrInvalidFormat)
	}
	gIdx := (ext4Ino - 1) / sc.inodesPerGroup
	local := (ext4Ino - 1) % sc.inodesPerGroup
	if int(gIdx) >= len(sc.groups) {
		return fmt.Errorf("%w: inode %d exceeds total groups", ErrInvalidFormat, ext4Ino)
	}
	g := &sc.groups[gIdx]
	byteIdx := local / 8
	bit := byte(1 << (local % 8))
	if g.inodeBitmap[byteIdx]&bit == 0 {
		g.inodeBitmap[byteIdx] |= bit
		g.freeInodesCount--
	}
	return nil
}

func (sc *synthContext) allocBlocksContiguous(count uint32) ([]blockMapping, error) {
	if count == 0 {
		return nil, nil
	}
	var out []blockMapping
	remaining := count
	var logicalOff uint32
	for remaining > 0 {
		for sc.allocGroup < len(sc.groups) && sc.groups[sc.allocGroup].freeBlocksCount == 0 {
			sc.allocGroup++
		}
		if sc.allocGroup >= len(sc.groups) {
			return nil, fmt.Errorf("%w: out of ext4 blocks during synthesis", ErrInvalidFormat)
		}
		g := &sc.groups[sc.allocGroup]
		take := min(remaining, uint32(g.freeBlocksCount))
		startOff := g.nextFreeOffset
		startLBA := g.startLBA + uint64(startOff)
		for i := range take {
			sc.markBlockUsed(g, startOff+i)
		}
		g.nextFreeOffset += take
		g.freeBlocksCount -= uint16(take)
		out = append(out, blockMapping{
			logicalStart:  logicalOff,
			physicalStart: startLBA,
			count:         take,
		})
		logicalOff += take
		remaining -= take
	}
	return out, nil
}

func (sc *synthContext) allocSingleMetaBlock() (uint64, []byte, error) {
	runs, err := sc.allocBlocksContiguous(1)
	if err != nil {
		return 0, nil, err
	}
	lba := runs[0].physicalStart
	return lba, sc.getMetaBlock(lba), nil
}

func (sc *synthContext) buildExtentTree(leaves []ExtentLeaf) ([60]byte, uint64, error) {
	var root [60]byte
	split := make([]ExtentLeaf, 0, len(leaves))
	for _, lf := range leaves {
		rem := uint32(lf.Length)
		lBlk := lf.LogicalBlock
		pBlk := lf.PhysicalBlock
		for rem > 0 {
			chunk := min(rem, ExtentMaxInitLen)
			split = append(split, ExtentLeaf{
				LogicalBlock:  lBlk,
				Length:        uint16(chunk),
				Unwritten:     lf.Unwritten,
				PhysicalBlock: pBlk,
			})
			lBlk += chunk
			pBlk += uint64(chunk)
			rem -= chunk
		}
	}

	if len(split) <= int(ExtentMaxEntriesInode) {
		EncodeExtentHeader(root[0:ExtentHeaderSize], ExtentHeader{
			Magic:   ExtentMagic,
			Entries: uint16(len(split)),
			Max:     ExtentMaxEntriesInode,
			Depth:   0,
		})
		for i, lf := range split {
			off := ExtentHeaderSize + i*ExtentEntrySize
			EncodeExtentLeaf(root[off:off+ExtentEntrySize], lf)
		}
		return root, 0, nil
	}

	var extraBlocks uint64
	var indices []ExtentIndex
	for start := 0; start < len(split); start += int(ExtentMaxEntriesBlock) {
		end := min(start+int(ExtentMaxEntriesBlock), len(split))
		chunk := split[start:end]
		lba, blk, err := sc.allocSingleMetaBlock()
		if err != nil {
			return root, 0, err
		}
		extraBlocks++
		EncodeExtentHeader(blk[0:ExtentHeaderSize], ExtentHeader{
			Magic:   ExtentMagic,
			Entries: uint16(len(chunk)),
			Max:     ExtentMaxEntriesBlock,
			Depth:   0,
		})
		for i, lf := range chunk {
			off := ExtentHeaderSize + i*ExtentEntrySize
			EncodeExtentLeaf(blk[off:off+ExtentEntrySize], lf)
		}
		indices = append(indices, ExtentIndex{
			LogicalBlock: chunk[0].LogicalBlock,
			LeafBlock:    lba,
		})
	}

	depth := uint16(1)
	for len(indices) > int(ExtentMaxEntriesInode) {
		if depth >= ExtentMaxDepth {
			return root, 0, fmt.Errorf("%w: extent tree exceeds max depth %d", ErrInvalidFormat, ExtentMaxDepth)
		}
		var next []ExtentIndex
		for start := 0; start < len(indices); start += int(ExtentMaxEntriesBlock) {
			end := min(start+int(ExtentMaxEntriesBlock), len(indices))
			chunk := indices[start:end]
			lba, blk, err := sc.allocSingleMetaBlock()
			if err != nil {
				return root, 0, err
			}
			extraBlocks++
			EncodeExtentHeader(blk[0:ExtentHeaderSize], ExtentHeader{
				Magic:   ExtentMagic,
				Entries: uint16(len(chunk)),
				Max:     ExtentMaxEntriesBlock,
				Depth:   depth,
			})
			for i, idx := range chunk {
				off := ExtentHeaderSize + i*ExtentEntrySize
				EncodeExtentIndex(blk[off:off+ExtentEntrySize], idx)
			}
			next = append(next, ExtentIndex{
				LogicalBlock: chunk[0].LogicalBlock,
				LeafBlock:    lba,
			})
		}
		indices = next
		depth++
	}

	EncodeExtentHeader(root[0:ExtentHeaderSize], ExtentHeader{
		Magic:   ExtentMagic,
		Entries: uint16(len(indices)),
		Max:     ExtentMaxEntriesInode,
		Depth:   depth,
	})
	for i, idx := range indices {
		off := ExtentHeaderSize + i*ExtentEntrySize
		EncodeExtentIndex(root[off:off+ExtentEntrySize], idx)
	}
	return root, extraBlocks, nil
}

func SynthesizeBundle(inodes []layer.ExportedInode, requestedDiskSize int64) (*Bundle, error) {
	if len(inodes) == 0 {
		return nil, fmt.Errorf("%w: empty inode list", ErrInvalidFormat)
	}
	if requestedDiskSize < 0 {
		return nil, fmt.Errorf("%w: negative disk size %d", ErrInvalidFormat, requestedDiskSize)
	}

	sorted := slices.Clone(inodes)
	slices.SortFunc(sorted, func(a, b layer.ExportedInode) int {
		return cmp.Compare(a.Attr.Ino, b.Attr.Ino)
	})

	inodeIdxByLayer := make(map[layer.Ino]int, len(sorted))
	layerToExt4 := make(map[layer.Ino]uint32, len(sorted))
	nextExt4Ino := FirstIno
	hasRoot := false

	for i, ino := range sorted {
		if ino.Attr.Ino == 0 {
			return nil, fmt.Errorf("%w: inode with zero ino", ErrInvalidFormat)
		}
		if _, dup := inodeIdxByLayer[ino.Attr.Ino]; dup {
			return nil, fmt.Errorf("%w: duplicate layer inode %d", ErrInvalidFormat, ino.Attr.Ino)
		}
		inodeIdxByLayer[ino.Attr.Ino] = i
		if ino.Attr.Ino == layer.RootIno {
			if ino.Attr.Kind != layer.KindDir {
				return nil, fmt.Errorf("%w: root inode must be directory", ErrInvalidFormat)
			}
			layerToExt4[ino.Attr.Ino] = RootIno
			hasRoot = true
		} else {
			if nextExt4Ino == math.MaxUint32 {
				return nil, fmt.Errorf("%w: inode count exceeds uint32", ErrInvalidFormat)
			}
			layerToExt4[ino.Attr.Ino] = nextExt4Ino
			nextExt4Ino++
		}
	}
	if !hasRoot {
		return nil, fmt.Errorf("%w: missing root inode %d", ErrInvalidFormat, layer.RootIno)
	}

	cleanDirs := make(map[layer.Ino][]layer.DirEntry)
	linkCounts := make(map[layer.Ino]uint32, len(sorted))
	linkCounts[layer.RootIno] = 2

	for _, ino := range sorted {
		if ino.Attr.Kind != layer.KindDir {
			continue
		}
		entries := make([]layer.DirEntry, 0, len(ino.Entries))
		for _, e := range ino.Entries {
			if e.Name == "" || e.Name == "." || e.Name == ".." {
				continue
			}
			childIdx, ok := inodeIdxByLayer[e.Ino]
			if !ok {
				return nil, fmt.Errorf("%w: dir %d references missing child inode %d", ErrInvalidFormat, ino.Attr.Ino, e.Ino)
			}
			child := sorted[childIdx]
			if e.Kind == 0 {
				e.Kind = child.Attr.Kind
			}
			entries = append(entries, e)
			if child.Attr.Kind == layer.KindDir {
				linkCounts[ino.Attr.Ino]++
				linkCounts[child.Attr.Ino] += 2
			} else {
				linkCounts[child.Attr.Ino]++
			}
		}
		slices.SortFunc(entries, func(a, b layer.DirEntry) int {
			return cmp.Compare(a.Name, b.Name)
		})
		cleanDirs[ino.Attr.Ino] = entries
	}

	pathsByIno := collectPaths(sorted, inodeIdxByLayer, cleanDirs)

	var estimatedContentBlocks uint64
	for _, ino := range sorted {
		xitems := extractExt4Xattrs(ino.Xattrs)
		if len(xitems) > 0 && !xattrsFitInline(xitems) {
			estimatedContentBlocks++
		}
		switch ino.Attr.Kind {
		case layer.KindDir:
			dirBlks := estimateDirBlocks(cleanDirs[ino.Attr.Ino])
			estimatedContentBlocks += dirBlks + estimateExtentOverhead(dirBlks)
		case layer.KindRegular:
			runs := mergeLogicalBlockRuns(ino.Extents)
			var fileBlks uint64
			for _, r := range runs {
				fileBlks += uint64(r.endBlk - r.startBlk)
			}
			estimatedContentBlocks += fileBlks + estimateExtentOverhead(uint64(len(runs))+fileBlks/uint64(BlocksPerGroup)+1)
		case layer.KindSymlink:
			if len(ino.SymlinkTarget) > FastSymlinkMaxLen {
				symBlks := uint64((len(ino.SymlinkTarget) + BlockSize - 1) / BlockSize)
				estimatedContentBlocks += symBlks + estimateExtentOverhead(symBlks)
			}
		}
	}

	inodesPerGroup := uint32(DefaultInodesPerGroup)
	itableBlocks := (inodesPerGroup * InodeSize) / BlockSize

	highestExt4Ino := uint64(FirstIno - 1)
	if len(sorted) > 1 {
		highestExt4Ino = uint64(nextExt4Ino - 1)
	}
	inodeHeadroom := max(uint64(1024), uint64(len(sorted))/4)
	minInodes := highestExt4Ino + inodeHeadroom
	groupsForInodes := (minInodes + uint64(inodesPerGroup) - 1) / uint64(inodesPerGroup)

	blockHeadroom := max(uint64(4096), estimatedContentBlocks/5)
	minDataBlocks := estimatedContentBlocks + blockHeadroom

	alignedReq := AlignDiskSize(requestedDiskSize)
	numGroups := max(uint64(alignedReq/DiskSizeAlignment), groupsForInodes, 1)

	var gdtBlocks uint32
	for {
		gdtBlocks = uint32((numGroups*GroupDescSize + BlockSize - 1) / BlockSize)
		avail := computeAvailableDataBlocks(numGroups, gdtBlocks, itableBlocks)
		if avail >= minDataBlocks {
			break
		}
		deficit := minDataBlocks - avail
		usablePerNonSuperGroup := uint64(BlocksPerGroup - 2 - itableBlocks)
		addGroups := (deficit + usablePerNonSuperGroup - 1) / usablePerNonSuperGroup
		if addGroups == 0 {
			addGroups = 1
		}
		numGroups += addGroups
	}

	totalBlocks64 := numGroups * uint64(BlocksPerGroup)
	if totalBlocks64 > math.MaxUint32 {
		return nil, fmt.Errorf("%w: disk size exceeds 32-bit block limit", ErrInvalidFormat)
	}
	totalInodes64 := numGroups * uint64(inodesPerGroup)
	if totalInodes64 > math.MaxUint32 {
		return nil, fmt.Errorf("%w: inode count exceeds uint32", ErrInvalidFormat)
	}

	sc := &synthContext{
		groups:         make([]groupState, numGroups),
		inodesPerGroup: inodesPerGroup,
		gdtBlocks:      gdtBlocks,
		itableBlocks:   itableBlocks,
		metaBlocks:     make(map[uint64][]byte),
	}

	for g := range numGroups {
		startLBA := g * uint64(BlocksPerGroup)
		var metaOff uint32
		if HasSuper(uint32(g)) {
			metaOff = 1 + gdtBlocks
		}
		blkBitmapOff := metaOff
		inoBitmapOff := metaOff + 1
		itableOff := metaOff + 2
		firstDataOff := itableOff + itableBlocks

		gs := groupState{
			idx:             uint32(g),
			startLBA:        startLBA,
			blockBitmapLBA:  startLBA + uint64(blkBitmapOff),
			inodeBitmapLBA:  startLBA + uint64(inoBitmapOff),
			inodeTableLBA:   startLBA + uint64(itableOff),
			nextFreeOffset:  firstDataOff,
			freeBlocksCount: uint16(BlocksPerGroup - firstDataOff),
			freeInodesCount: uint16(inodesPerGroup),
			blockBitmap:     make([]byte, BlockSize),
			inodeBitmap:     make([]byte, BlockSize),
		}
		for off := range firstDataOff {
			sc.markBlockUsed(&gs, off)
		}
		for b := inodesPerGroup / 8; b < BlockSize; b++ {
			gs.inodeBitmap[b] = 0xFF
		}
		sc.groups[g] = gs
	}

	for r := uint32(1); r < FirstIno; r++ {
		if err := sc.markInodeUsed(r); err != nil {
			return nil, err
		}
	}

	hasAnyXattr := false
	manifestEntries := make([]ManifestEntry, 0, len(sorted))

	for _, ino := range sorted {
		ext4Ino := layerToExt4[ino.Attr.Ino]
		if err := sc.markInodeUsed(ext4Ino); err != nil {
			return nil, err
		}
		gIdx := (ext4Ino - 1) / inodesPerGroup
		if ino.Attr.Kind == layer.KindDir {
			sc.groups[gIdx].usedDirsCount++
		}

		links := linkCounts[ino.Attr.Ino]
		if links == 0 {
			if ino.Attr.Nlink > 0 {
				links = ino.Attr.Nlink
			} else {
				links = 1
			}
		}
		if links > math.MaxUint16 {
			links = math.MaxUint16
		}

		raw := RawInode{
			Mode:       LayerKindToModeType(ino.Attr.Kind) | uint16(ino.Attr.Mode&uint32(ModePermMask)),
			UID:        ino.Attr.UID,
			GID:        ino.Attr.GID,
			Atime:      ino.Attr.Atime,
			Ctime:      ino.Attr.Ctime,
			Mtime:      ino.Attr.Mtime,
			LinksCount: uint16(links),
			ExtraISize: ExtraISize,
		}

		var allocatedBlocks uint64
		var ext4Leaves []ExtentLeaf
		xitems := extractExt4Xattrs(ino.Xattrs)
		if len(xitems) > 0 {
			hasAnyXattr = true
			if inlineBuf, ok := encodeInlineXattrs(xitems); ok {
				raw.InlineBody = inlineBuf
			} else {
				extBuf, err := encodeExternalXattrBlock(xitems)
				if err != nil {
					return nil, err
				}
				xLBA, xBlk, err := sc.allocSingleMetaBlock()
				if err != nil {
					return nil, err
				}
				copy(xBlk, extBuf)
				raw.FileACLLo = uint32(xLBA)
				allocatedBlocks++
			}
		}

		switch ino.Attr.Kind {
		case layer.KindDir:
			parentExt4 := RootIno
			if ino.Attr.Ino != layer.RootIno {
				if p, ok := layerToExt4[ino.ParentIno]; ok {
					parentExt4 = p
				}
			}
			dirBlocks := buildDirBlocks(ext4Ino, parentExt4, cleanDirs[ino.Attr.Ino], layerToExt4)
			mappings, err := sc.allocBlocksContiguous(uint32(len(dirBlocks)))
			if err != nil {
				return nil, err
			}
			leaves := make([]ExtentLeaf, 0, len(mappings))
			dirIdx := 0
			for _, m := range mappings {
				for i := range m.count {
					copy(sc.getMetaBlock(m.physicalStart+uint64(i)), dirBlocks[dirIdx])
					dirIdx++
				}
				leaves = append(leaves, ExtentLeaf{
					LogicalBlock:  m.logicalStart,
					Length:        uint16(m.count),
					PhysicalBlock: m.physicalStart,
				})
				allocatedBlocks += uint64(m.count)
			}
			rootBlock, treeBlocks, err := sc.buildExtentTree(leaves)
			if err != nil {
				return nil, err
			}
			allocatedBlocks += treeBlocks
			raw.Flags = InodeFlagExtents
			raw.Block = rootBlock
			raw.Size = uint64(len(dirBlocks)) * BlockSize

		case layer.KindRegular:
			raw.Flags = InodeFlagExtents
			raw.Size = uint64(max(ino.Attr.Size, 0))
			logicalRuns := mergeLogicalBlockRuns(ino.Extents)
			var leaves []ExtentLeaf
			var allMappings []blockMapping
			for _, lr := range logicalRuns {
				runCount := lr.endBlk - lr.startBlk
				mappings, err := sc.allocBlocksContiguous(runCount)
				if err != nil {
					return nil, err
				}
				for _, m := range mappings {
					absMapping := blockMapping{
						logicalStart:  lr.startBlk + m.logicalStart,
						physicalStart: m.physicalStart,
						count:         m.count,
					}
					allMappings = append(allMappings, absMapping)
					leaves = append(leaves, ExtentLeaf{
						LogicalBlock:  absMapping.logicalStart,
						Length:        uint16(absMapping.count),
						PhysicalBlock: absMapping.physicalStart,
					})
					allocatedBlocks += uint64(absMapping.count)
				}
			}
			if len(ino.Extents) > 0 {
				fileRuns := mapExtentsToDataRuns(ino.Extents, allMappings)
				sc.dataRuns = append(sc.dataRuns, fileRuns...)
			}
			rootBlock, treeBlocks, err := sc.buildExtentTree(leaves)
			if err != nil {
				return nil, err
			}
			allocatedBlocks += treeBlocks
			raw.Block = rootBlock
			ext4Leaves = slices.Clone(leaves)

		case layer.KindSymlink:
			target := []byte(ino.SymlinkTarget)
			raw.Size = uint64(len(target))
			if len(target) <= FastSymlinkMaxLen {
				copy(raw.Block[:], target)
			} else {
				numBlks := uint32((len(target) + BlockSize - 1) / BlockSize)
				mappings, err := sc.allocBlocksContiguous(numBlks)
				if err != nil {
					return nil, err
				}
				leaves := make([]ExtentLeaf, 0, len(mappings))
				written := 0
				for _, m := range mappings {
					for i := range m.count {
						blk := sc.getMetaBlock(m.physicalStart + uint64(i))
						end := min(written+BlockSize, len(target))
						copy(blk, target[written:end])
						written = end
					}
					leaves = append(leaves, ExtentLeaf{
						LogicalBlock:  m.logicalStart,
						Length:        uint16(m.count),
						PhysicalBlock: m.physicalStart,
					})
					allocatedBlocks += uint64(m.count)
				}
				rootBlock, treeBlocks, err := sc.buildExtentTree(leaves)
				if err != nil {
					return nil, err
				}
				allocatedBlocks += treeBlocks
				raw.Flags = InodeFlagExtents
				raw.Block = rootBlock
			}

		case layer.KindChar, layer.KindBlock:
			EncodeExt4Rdev(&raw.Block, ino.Attr.Rdev)
		}

		raw.Blocks512 = allocatedBlocks * (BlockSize / 512)

		localIno := (ext4Ino - 1) % inodesPerGroup
		inodesPerBlock := uint32(BlockSize / InodeSize)
		itableBlkLBA := sc.groups[gIdx].inodeTableLBA + uint64(localIno/inodesPerBlock)
		inodeOff := int((localIno % inodesPerBlock) * InodeSize)
		blk := sc.getMetaBlock(itableBlkLBA)
		if err := EncodeInode(blk[inodeOff:inodeOff+InodeSize], raw); err != nil {
			return nil, err
		}

		var xattrsCopy map[string][]byte
		if len(ino.Xattrs) > 0 {
			xattrsCopy = make(map[string][]byte, len(ino.Xattrs))
			for k, v := range ino.Xattrs {
				vc := make([]byte, len(v))
				copy(vc, v)
				xattrsCopy[k] = vc
			}
		}
		var entriesCopy []layer.DirEntry
		if ino.Attr.Kind == layer.KindDir {
			entriesCopy = slices.Clone(cleanDirs[ino.Attr.Ino])
		}
		var extentsCopy []layer.FileExtent
		if ino.Attr.Kind == layer.KindRegular {
			extentsCopy = slices.Clone(ino.Extents)
		}

		manifestEntries = append(manifestEntries, ManifestEntry{
			Ext4Ino:       ext4Ino,
			LayerIno:      ino.Attr.Ino,
			Attr:          ino.Attr,
			ParentIno:     ino.ParentIno,
			SymlinkTarget: ino.SymlinkTarget,
			Xattrs:        xattrsCopy,
			Extents:       extentsCopy,
			Ext4Leaves:    ext4Leaves,
			Entries:       entriesCopy,
			Paths:         pathsByIno[ino.Attr.Ino],
		})
	}

	var totalFreeBlocks uint32
	var totalFreeInodes uint32
	gdtRaw := make([]byte, int(gdtBlocks)*BlockSize)
	for i := range sc.groups {
		g := &sc.groups[i]
		totalFreeBlocks += uint32(g.freeBlocksCount)
		totalFreeInodes += uint32(g.freeInodesCount)

		if err := EncodeGroupDesc(gdtRaw[i*GroupDescSize:(i+1)*GroupDescSize], GroupDesc{
			BlockBitmapLo:   uint32(g.blockBitmapLBA),
			InodeBitmapLo:   uint32(g.inodeBitmapLBA),
			InodeTableLo:    uint32(g.inodeTableLBA),
			FreeBlocksCount: g.freeBlocksCount,
			FreeInodesCount: g.freeInodesCount,
			UsedDirsCount:   g.usedDirsCount,
		}); err != nil {
			return nil, err
		}

		copy(sc.getMetaBlock(g.blockBitmapLBA), g.blockBitmap)
		copy(sc.getMetaBlock(g.inodeBitmapLBA), g.inodeBitmap)
	}

	featureCompat := FeatureCompatDirIndex
	if hasAnyXattr {
		featureCompat |= FeatureCompatExtAttr
	}

	rootInode := sorted[inodeIdxByLayer[layer.RootIno]]
	mkfsTime := uint32(max(rootInode.Attr.Ctime.Unix(), 0))
	if mkfsTime == 0 {
		mkfsTime = 1
	}

	var volName [16]byte
	copy(volName[:], "bowl")
	uuidBytes, hashSeed := deterministicFSID(sorted, totalBlocks64)

	sb := Superblock{
		InodesCount:     uint32(totalInodes64),
		BlocksCount:     uint32(totalBlocks64),
		FreeBlocksCount: totalFreeBlocks,
		FreeInodesCount: totalFreeInodes,
		FirstDataBlock:  0,
		LogBlockSize:    LogBlockSize,
		BlocksPerGroup:  BlocksPerGroup,
		InodesPerGroup:  inodesPerGroup,
		WriteTime:       mkfsTime,
		Magic:           SuperMagic,
		State:           ValidFS,
		Errors:          ErrorsContinue,
		LastCheck:       mkfsTime,
		CreatorOS:       OSLinux,
		RevLevel:        DynamicRev,
		FirstIno:        FirstIno,
		InodeSize:       InodeSize,
		FeatureCompat:   featureCompat,
		FeatureIncompat: FeatureIncompatFiletype | FeatureIncompatExtents,
		FeatureROCompat: FeatureROCompatSparseSuper | FeatureROCompatLargeFile | FeatureROCompatExtraISize,
		UUID:            uuidBytes,
		VolumeName:      volName,
		HashSeed:        hashSeed,
		DefHashVersion:  1,
		DescSize:        0,
		MkfsTime:        mkfsTime,
		MinExtraISize:   ExtraISize,
		WantExtraISize:  ExtraISize,
		Flags:           0x0001,
	}

	for i := range sc.groups {
		g := &sc.groups[i]
		if !HasSuper(g.idx) {
			continue
		}
		sbCopy := sb
		sbCopy.BlockGroupNr = uint16(g.idx)
		sbBlk := sc.getMetaBlock(g.startLBA)
		sbOff := 0
		if g.idx == 0 {
			sbOff = SuperblockOffset
		}
		if err := EncodeSuperblock(sbBlk[sbOff:sbOff+SuperblockSize], sbCopy); err != nil {
			return nil, err
		}
		for b := range gdtBlocks {
			dst := sc.getMetaBlock(g.startLBA + 1 + uint64(b))
			copy(dst, gdtRaw[int(b)*BlockSize:int(b+1)*BlockSize])
		}
	}

	metaBlocks := make([]MetaBlock, 0, len(sc.metaBlocks))
	for lba, data := range sc.metaBlocks {
		if isAllZero(data) {
			continue
		}
		metaBlocks = append(metaBlocks, MetaBlock{
			LBA:  lba,
			Data: data,
		})
	}
	slices.SortFunc(metaBlocks, func(a, b MetaBlock) int {
		return cmp.Compare(a.LBA, b.LBA)
	})

	slices.SortFunc(sc.dataRuns, func(a, b DataRun) int {
		if c := cmp.Compare(a.StartLBA, b.StartLBA); c != 0 {
			return c
		}
		return cmp.Compare(a.BlockOffset, b.BlockOffset)
	})

	slices.SortFunc(manifestEntries, func(a, b ManifestEntry) int {
		return cmp.Compare(a.Ext4Ino, b.Ext4Ino)
	})

	return &Bundle{
		DiskSizeBytes: int64(numGroups) * DiskSizeAlignment,
		BlockSize:     BlockSize,
		MetaBlocks:    metaBlocks,
		DataRuns:      sc.dataRuns,
		BaseManifest: BaseManifest{
			Entries: manifestEntries,
		},
	}, nil
}

func collectPaths(sorted []layer.ExportedInode, idxByLayer map[layer.Ino]int, cleanDirs map[layer.Ino][]layer.DirEntry) map[layer.Ino][]string {
	paths := make(map[layer.Ino][]string, len(sorted))
	paths[layer.RootIno] = []string{"/"}
	visitedDirs := map[layer.Ino]bool{layer.RootIno: true}

	type queueItem struct {
		ino  layer.Ino
		path string
	}
	queue := []queueItem{{ino: layer.RootIno, path: "/"}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, e := range cleanDirs[cur.ino] {
			childPath := "/" + e.Name
			if cur.path != "/" {
				childPath = cur.path + "/" + e.Name
			}
			paths[e.Ino] = append(paths[e.Ino], childPath)
			child := sorted[idxByLayer[e.Ino]]
			if child.Attr.Kind == layer.KindDir && !visitedDirs[e.Ino] {
				visitedDirs[e.Ino] = true
				queue = append(queue, queueItem{ino: e.Ino, path: childPath})
			}
		}
	}
	for ino, list := range paths {
		slices.Sort(list)
		paths[ino] = list
	}
	return paths
}

func estimateDirBlocks(entries []layer.DirEntry) uint64 {
	blocks := uint64(1)
	off := 12 + 12
	for _, e := range entries {
		recLen := (8 + len(e.Name) + 3) &^ 3
		if off+recLen > BlockSize {
			blocks++
			off = recLen
		} else {
			off += recLen
		}
	}
	return blocks
}

func estimateExtentOverhead(leafCount uint64) uint64 {
	if leafCount <= uint64(ExtentMaxEntriesInode) {
		return 0
	}
	var extra uint64
	nodes := (leafCount + uint64(ExtentMaxEntriesBlock) - 1) / uint64(ExtentMaxEntriesBlock)
	for {
		extra += nodes
		if nodes <= uint64(ExtentMaxEntriesInode) {
			break
		}
		nodes = (nodes + uint64(ExtentMaxEntriesBlock) - 1) / uint64(ExtentMaxEntriesBlock)
	}
	return extra
}

func computeAvailableDataBlocks(numGroups uint64, gdtBlocks, itableBlocks uint32) uint64 {
	var total uint64
	for g := range numGroups {
		used := uint64(2 + itableBlocks)
		if HasSuper(uint32(g)) {
			used += uint64(1 + gdtBlocks)
		}
		if uint64(BlocksPerGroup) > used {
			total += uint64(BlocksPerGroup) - used
		}
	}
	return total
}

func mergeLogicalBlockRuns(extents []layer.FileExtent) []logicalRun {
	if len(extents) == 0 {
		return nil
	}
	sorted := slices.Clone(extents)
	slices.SortFunc(sorted, func(a, b layer.FileExtent) int {
		return cmp.Compare(a.FileOffset, b.FileOffset)
	})
	var runs []logicalRun
	for _, ext := range sorted {
		if ext.Length <= 0 || ext.FileOffset < 0 {
			continue
		}
		sBlk := uint32(ext.FileOffset / BlockSize)
		eBlk := uint32((ext.FileOffset + ext.Length + BlockSize - 1) / BlockSize)
		if len(runs) > 0 && sBlk <= runs[len(runs)-1].endBlk {
			if eBlk > runs[len(runs)-1].endBlk {
				runs[len(runs)-1].endBlk = eBlk
			}
		} else {
			runs = append(runs, logicalRun{startBlk: sBlk, endBlk: eBlk})
		}
	}
	return runs
}

func mapExtentsToDataRuns(extents []layer.FileExtent, mappings []blockMapping) []DataRun {
	if len(extents) == 0 || len(mappings) == 0 {
		return nil
	}
	sorted := slices.Clone(extents)
	slices.SortFunc(sorted, func(a, b layer.FileExtent) int {
		return cmp.Compare(a.FileOffset, b.FileOffset)
	})

	blockTouchCount := make(map[uint32]int)
	for _, ext := range sorted {
		if ext.Length <= 0 {
			continue
		}
		firstBlk := uint32(ext.FileOffset / BlockSize)
		lastBlk := uint32((ext.FileOffset + ext.Length - 1) / BlockSize)
		blockTouchCount[firstBlk]++
		if lastBlk != firstBlk {
			blockTouchCount[lastBlk]++
		}
	}

	var out []DataRun
	for _, ext := range sorted {
		if ext.Length <= 0 {
			continue
		}
		curFileOff := ext.FileOffset
		endFileOff := ext.FileOffset + ext.Length
		curObjOff := ext.ObjectOffset

		for curFileOff < endFileOff {
			curBlk := uint32(curFileOff / BlockSize)
			inBlkOff := curFileOff % BlockSize
			m, ok := findBlockMapping(mappings, curBlk)
			if !ok {
				break
			}
			physLBA := m.physicalStart + uint64(curBlk-m.logicalStart)
			mEndBlk := m.logicalStart + m.count

			if inBlkOff != 0 || blockTouchCount[curBlk] > 1 {
				segEnd := min(endFileOff, int64(curBlk+1)*BlockSize)
				segLen := segEnd - curFileOff
				out = append(out, DataRun{
					StartLBA:   physLBA,
					BlockCount: 1,
					Extent: layer.FileExtent{
						FileOffset:   curFileOff,
						Length:       segLen,
						Key:          ext.Key,
						ObjectOffset: curObjOff,
					},
					ValidBytes:  uint64(segLen),
					BlockOffset: uint32(inBlkOff),
				})
				curFileOff += segLen
				curObjOff += segLen
				continue
			}

			maxContigEndBlk := mEndBlk
			extEndBlk := uint32((endFileOff + BlockSize - 1) / BlockSize)
			if extEndBlk < maxContigEndBlk {
				maxContigEndBlk = extEndBlk
			}

			runEndBlk := curBlk
			for runEndBlk < maxContigEndBlk {
				if runEndBlk > curBlk && blockTouchCount[runEndBlk] > 1 {
					break
				}
				runEndBlk++
			}
			if runEndBlk == curBlk {
				runEndBlk = curBlk + 1
			}

			segEnd := min(endFileOff, int64(runEndBlk)*BlockSize)
			segLen := segEnd - curFileOff
			blkCount := uint64((segLen + BlockSize - 1) / BlockSize)
			out = append(out, DataRun{
				StartLBA:   physLBA,
				BlockCount: blkCount,
				Extent: layer.FileExtent{
					FileOffset:   curFileOff,
					Length:       segLen,
					Key:          ext.Key,
					ObjectOffset: curObjOff,
				},
				ValidBytes:  uint64(segLen),
				BlockOffset: 0,
			})
			curFileOff += segLen
			curObjOff += segLen
		}
	}
	return out
}

func findBlockMapping(mappings []blockMapping, logicalBlk uint32) (blockMapping, bool) {
	lo, hi := 0, len(mappings)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if mappings[mid].logicalStart+mappings[mid].count <= logicalBlk {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(mappings) && logicalBlk >= mappings[lo].logicalStart && logicalBlk < mappings[lo].logicalStart+mappings[lo].count {
		return mappings[lo], true
	}
	return blockMapping{}, false
}

func buildDirBlocks(selfExt4, parentExt4 uint32, entries []layer.DirEntry, layerToExt4 map[layer.Ino]uint32) [][]byte {
	type diskEntry struct {
		ino      uint32
		fileType uint8
		name     string
	}
	items := make([]diskEntry, 0, len(entries)+2)
	items = append(items,
		diskEntry{ino: selfExt4, fileType: FTDir, name: "."},
		diskEntry{ino: parentExt4, fileType: FTDir, name: ".."},
	)
	for _, e := range entries {
		items = append(items, diskEntry{
			ino:      layerToExt4[e.Ino],
			fileType: LayerKindToFileType(e.Kind),
			name:     e.Name,
		})
	}

	var blocks [][]byte
	blk := make([]byte, BlockSize)
	off := 0
	lastOff := -1

	for _, item := range items {
		minRecLen := (8 + len(item.name) + 3) &^ 3
		if off+minRecLen > BlockSize {
			binary.LittleEndian.PutUint16(blk[lastOff+4:lastOff+6], uint16(BlockSize-lastOff))
			blocks = append(blocks, blk)
			blk = make([]byte, BlockSize)
			off = 0
			lastOff = -1
		}
		binary.LittleEndian.PutUint32(blk[off:off+4], item.ino)
		binary.LittleEndian.PutUint16(blk[off+4:off+6], uint16(minRecLen))
		blk[off+6] = uint8(len(item.name))
		blk[off+7] = item.fileType
		copy(blk[off+8:], item.name)
		lastOff = off
		off += minRecLen
	}
	if lastOff >= 0 {
		binary.LittleEndian.PutUint16(blk[lastOff+4:lastOff+6], uint16(BlockSize-lastOff))
		blocks = append(blocks, blk)
	}
	return blocks
}

func extractExt4Xattrs(xattrs map[string][]byte) []xattrItem {
	if len(xattrs) == 0 {
		return nil
	}
	items := make([]xattrItem, 0, len(xattrs))
	for name, val := range xattrs {
		idx, suffix, ok := SplitXattrName(name)
		if !ok || len(suffix) > 255 {
			continue
		}
		items = append(items, xattrItem{
			idx:    idx,
			suffix: suffix,
			val:    val,
		})
	}
	slices.SortFunc(items, func(a, b xattrItem) int {
		if c := cmp.Compare(a.idx, b.idx); c != 0 {
			return c
		}
		if c := cmp.Compare(len(a.suffix), len(b.suffix)); c != 0 {
			return c
		}
		return cmp.Compare(a.suffix, b.suffix)
	})
	return items
}

func xattrsFitInline(items []xattrItem) bool {
	avail := InodeSize - GoodOldInodeSize - ExtraISize - 4
	usedEntries := 4
	usedValues := 0
	for _, it := range items {
		usedEntries += (XattrEntryBaseSize + len(it.suffix) + 3) &^ 3
		usedValues += (len(it.val) + 3) &^ 3
	}
	return usedEntries+usedValues <= avail
}

func encodeInlineXattrs(items []xattrItem) ([]byte, bool) {
	totalSpace := InodeSize - GoodOldInodeSize - ExtraISize
	if !xattrsFitInline(items) {
		return nil, false
	}
	buf := make([]byte, totalSpace)
	binary.LittleEndian.PutUint32(buf[0:4], XattrMagic)
	area := buf[4:]
	entryOff := 0
	valPos := len(area)

	for _, it := range items {
		paddedVal := (len(it.val) + 3) &^ 3
		valOffs := 0
		if len(it.val) > 0 {
			valPos -= paddedVal
			copy(area[valPos:valPos+len(it.val)], it.val)
			valOffs = valPos
		}
		area[entryOff] = uint8(len(it.suffix))
		area[entryOff+1] = it.idx
		binary.LittleEndian.PutUint16(area[entryOff+2:entryOff+4], uint16(valOffs))
		binary.LittleEndian.PutUint32(area[entryOff+4:entryOff+8], 0)
		binary.LittleEndian.PutUint32(area[entryOff+8:entryOff+12], uint32(len(it.val)))
		binary.LittleEndian.PutUint32(area[entryOff+12:entryOff+16], 0)
		copy(area[entryOff+XattrEntryBaseSize:], it.suffix)
		entryOff += (XattrEntryBaseSize + len(it.suffix) + 3) &^ 3
	}
	return buf, true
}

func encodeExternalXattrBlock(items []xattrItem) ([]byte, error) {
	blk := make([]byte, BlockSize)
	binary.LittleEndian.PutUint32(blk[0:4], XattrMagic)
	binary.LittleEndian.PutUint32(blk[4:8], 1)
	binary.LittleEndian.PutUint32(blk[8:12], 1)

	entryOff := XattrHeaderSize
	valPos := BlockSize
	hashes := make([]uint32, 0, len(items))

	for _, it := range items {
		entrySize := (XattrEntryBaseSize + len(it.suffix) + 3) &^ 3
		paddedVal := (len(it.val) + 3) &^ 3
		if entryOff+entrySize+4 > valPos-paddedVal {
			return nil, fmt.Errorf("%w: xattrs exceed 4KiB external xattr block", ErrInvalidFormat)
		}
		valOffs := 0
		if len(it.val) > 0 {
			valPos -= paddedVal
			copy(blk[valPos:valPos+len(it.val)], it.val)
			valOffs = valPos
		}
		eh := XattrEntryHash(it.suffix, it.val)
		hashes = append(hashes, eh)
		blk[entryOff] = uint8(len(it.suffix))
		blk[entryOff+1] = it.idx
		binary.LittleEndian.PutUint16(blk[entryOff+2:entryOff+4], uint16(valOffs))
		binary.LittleEndian.PutUint32(blk[entryOff+4:entryOff+8], 0)
		binary.LittleEndian.PutUint32(blk[entryOff+8:entryOff+12], uint32(len(it.val)))
		binary.LittleEndian.PutUint32(blk[entryOff+12:entryOff+16], eh)
		copy(blk[entryOff+XattrEntryBaseSize:], it.suffix)
		entryOff += entrySize
	}

	binary.LittleEndian.PutUint32(blk[12:16], XattrBlockHash(hashes))
	return blk, nil
}

func deterministicFSID(inodes []layer.ExportedInode, totalBlocks uint64) ([16]byte, [4]uint32) {
	h := sha256.New()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], totalBlocks)
	_, _ = h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], uint64(len(inodes)))
	_, _ = h.Write(buf[:])
	for _, ino := range inodes {
		binary.LittleEndian.PutUint64(buf[:], uint64(ino.Attr.Ino))
		_, _ = h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(ino.Attr.Size))
		_, _ = h.Write(buf[:])
	}
	sum := h.Sum(nil)
	var id [16]byte
	copy(id[:], sum[:16])
	id[6] = (id[6] & 0x0F) | 0x40
	id[8] = (id[8] & 0x3F) | 0x80
	var seed [4]uint32
	for i := range 4 {
		seed[i] = binary.LittleEndian.Uint32(sum[16+i*4 : 16+(i+1)*4])
	}
	return id, seed
}

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
