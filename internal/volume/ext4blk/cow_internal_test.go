package ext4blk

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func collectStripes(sr stripeRange) []int {
	if sr.all {
		out := make([]int, cowStripeCount)
		for i := range cowStripeCount {
			out[i] = i
		}
		return out
	}
	var out []int
	for i := sr.a0; i <= sr.a1; i++ {
		out = append(out, i)
	}
	for i := sr.b0; i <= sr.b1; i++ {
		out = append(out, i)
	}
	return out
}

func TestStripesForRangeOrderAndWrap(t *testing.T) {
	const bs int64 = 4096
	const stripeBytes = int64(1<<cowStripeShift) * bs

	cases := []struct {
		name string
		off  int64
		len  int64
		want []int
	}{
		{
			name: "single-4k-in-stripe-0",
			off:  0,
			len:  4096,
			want: []int{0},
		},
		{
			name: "single-unaligned-in-stripe-3",
			off:  3*stripeBytes + 17,
			len:  100,
			want: []int{3},
		},
		{
			name: "multi-stripe-ascending",
			off:  10*stripeBytes + 4096,
			len:  3 * stripeBytes,
			want: []int{10, 11, 12, 13},
		},
		{
			name: "wrap-around-63-to-0",
			off:  62 * stripeBytes,
			len:  4 * stripeBytes,
			want: []int{0, 1, 62, 63},
		},
		{
			name: "full-span-64-stripes",
			off:  5 * stripeBytes,
			len:  64 * stripeBytes,
			want: collectStripes(stripeRange{all: true}),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := collectStripes(stripesForRange(tc.off, tc.len, bs))
			if !slices.Equal(got, tc.want) {
				t.Fatalf("stripesForRange(%d, %d) = %v, want %v", tc.off, tc.len, got, tc.want)
			}
			for i := 1; i < len(got); i++ {
				if got[i] <= got[i-1] {
					t.Fatalf("stripes not strictly ascending: %v", got)
				}
			}
		})
	}
}

func TestAligned4KAndDirectIOBounce(t *testing.T) {
	aligned := allocAligned4K(8192)
	if !isAligned4K(aligned) {
		t.Fatalf("allocAligned4K returned unaligned buffer")
	}
	unalignedBacking := make([]byte, directIOBounceSize+8192+17)
	unaligned := unalignedBacking[13 : 13+directIOBounceSize+8192]
	if isAligned4K(unaligned) {
		unaligned = unalignedBacking[14 : 14+directIOBounceSize+8192]
	}
	if isAligned4K(unaligned) {
		t.Fatalf("expected unaligned test slice")
	}
	for i := range unaligned {
		unaligned[i] = byte((i*37 + 11) & 0xFF)
	}

	tmpPath := filepath.Join(t.TempDir(), "bounce.delta")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	defer f.Close()

	if err := writeDeltaRange(f, unaligned[:4096], 0, true); err != nil {
		t.Fatalf("writeDeltaRange 4K unaligned: %v", err)
	}
	got4KBacking := make([]byte, 4096+7)
	got4K := got4KBacking[3 : 3+4096]
	if err := readDeltaRange(f, got4K, 0, true); err != nil {
		t.Fatalf("readDeltaRange 4K unaligned: %v", err)
	}
	if !bytes.Equal(got4K, unaligned[:4096]) {
		t.Fatalf("4K bounce round-trip mismatch")
	}

	if err := writeDeltaRange(f, unaligned, 4096, true); err != nil {
		t.Fatalf("writeDeltaRange >1MiB unaligned: %v", err)
	}
	gotBigBacking := make([]byte, len(unaligned)+19)
	gotBig := gotBigBacking[5 : 5+len(unaligned)]
	if err := readDeltaRange(f, gotBig, 4096, true); err != nil {
		t.Fatalf("readDeltaRange >1MiB unaligned: %v", err)
	}
	if !bytes.Equal(gotBig, unaligned) {
		t.Fatalf(">1MiB bounce round-trip mismatch")
	}
}

func makeInternalBaseImage(t *testing.T) (*ImageCache, *SharedImage) {
	t.Helper()
	ic, err := NewImageCache(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewImageCache: %v", err)
	}
	bundle, err := ext4meta.SynthesizeBundle([]layer.ExportedInode{
		{
			Attr: layer.Attr{
				Ino:   layer.RootIno,
				Kind:  layer.KindDir,
				Mode:  0o755,
				Nlink: 2,
				Ctime: time.Unix(1700000000, 0).UTC(),
				Mtime: time.Unix(1700000000, 0).UTC(),
				Atime: time.Unix(1700000000, 0).UTC(),
			},
			ParentIno: layer.RootIno,
		},
	}, 128<<20)
	if err != nil {
		_ = ic.Close()
		t.Fatalf("SynthesizeBundle: %v", err)
	}
	id, _ := layer.GenerateLayerID()
	img, err := ic.Acquire(context.Background(), id, func(context.Context) (*ext4meta.Bundle, error) {
		return bundle, nil
	}, nil)
	if err != nil {
		_ = ic.Close()
		t.Fatalf("Acquire: %v", err)
	}
	return ic, img
}

func TestCoWDeviceSlotCoalescingAndFlushFrozen(t *testing.T) {
	ic, img := makeInternalBaseImage(t)
	defer ic.Close()
	defer img.Release()

	dev, err := NewCoWDevice(img, t.TempDir(), "coalesce-dev", false)
	if err != nil {
		t.Fatalf("NewCoWDevice: %v", err)
	}
	defer dev.Close()

	const nBlocks = 16
	payload := allocAligned4K(nBlocks * 4096)
	for b := range nBlocks {
		for i := range 4096 {
			payload[b*4096+i] = byte(b + 1)
		}
	}
	if _, err := dev.WriteAt(payload, 100*4096); err != nil {
		t.Fatalf("WriteAt contiguous: %v", err)
	}
	for b := range nBlocks {
		gotSlot := dev.active.slots[uint64(100+b)]
		if gotSlot != int64(b) {
			t.Fatalf("expected contiguous slot %d for lba %d, got %d", b, 100+b, gotSlot)
		}
	}

	got := allocAligned4K(nBlocks * 4096)
	if _, err := dev.ReadAt(got, 100*4096); err != nil {
		t.Fatalf("ReadAt contiguous: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("contiguous read mismatch")
	}

	blk200 := bytes.Repeat([]byte{0xA0}, 4096)
	blk201 := bytes.Repeat([]byte{0xA1}, 4096)
	blk202 := bytes.Repeat([]byte{0xA2}, 4096)
	if _, err := dev.WriteAt(blk202, 202*4096); err != nil {
		t.Fatalf("WriteAt 202: %v", err)
	}
	if _, err := dev.WriteAt(blk200, 200*4096); err != nil {
		t.Fatalf("WriteAt 200: %v", err)
	}
	if _, err := dev.WriteAt(blk201, 201*4096); err != nil {
		t.Fatalf("WriteAt 201: %v", err)
	}
	if err := dev.Discard(203*4096, 4096); err != nil {
		t.Fatalf("Discard 203: %v", err)
	}

	blk200New := bytes.Repeat([]byte{0xB0}, 4096)
	blk201New := bytes.Repeat([]byte{0xB1}, 4096)
	blk202New := bytes.Repeat([]byte{0xB2}, 4096)
	combinedWrite := append(append(slices.Clone(blk200New), blk201New...), blk202New...)
	if _, err := dev.WriteAt(combinedWrite, 200*4096); err != nil {
		t.Fatalf("WriteAt non-contiguous overwrite: %v", err)
	}

	spanRead := make([]byte, 5*4096)
	for i := range spanRead {
		spanRead[i] = 0xEE
	}
	if _, err := dev.ReadAt(spanRead, 200*4096); err != nil {
		t.Fatalf("ReadAt mixed span: %v", err)
	}
	if !bytes.Equal(spanRead[0:4096], blk200New) ||
		!bytes.Equal(spanRead[4096:8192], blk201New) ||
		!bytes.Equal(spanRead[8192:12288], blk202New) ||
		!bytes.Equal(spanRead[12288:16384], make([]byte, 4096)) ||
		!bytes.Equal(spanRead[16384:20480], make([]byte, 4096)) {
		t.Fatalf("mixed span read mismatch")
	}

	snap, err := dev.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if _, err := dev.WriteAt(bytes.Repeat([]byte{0xC0}, 4096), 210*4096); err != nil {
		t.Fatalf("WriteAt active after snapshot: %v", err)
	}
	if len(dev.frozen) != 1 || dev.frozen[0].file == nil || dev.active.file == nil {
		t.Fatalf("expected non-nil frozen and active backing files")
	}
	if err := dev.Flush(); err != nil {
		t.Fatalf("Flush with active + frozen: %v", err)
	}
	if err := dev.CommitSnapshot(snap); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
}
