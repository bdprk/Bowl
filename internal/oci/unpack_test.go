package oci

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
)

type tarEntrySpec struct {
	hdr  tar.Header
	body []byte
}

func buildTar(t *testing.T, entries []tarEntrySpec) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, entry := range entries {
		hdr := entry.hdr
		if hdr.Typeflag == 0 {
			hdr.Typeflag = tar.TypeReg
		}
		if hdr.Typeflag == tar.TypeReg || hdr.Typeflag == tar.TypeRegA {
			hdr.Size = int64(len(entry.body))
		}
		if len(hdr.PAXRecords) > 0 && hdr.Format == tar.FormatUnknown {
			hdr.Format = tar.FormatPAX
		}
		if err := tw.WriteHeader(&hdr); err != nil {
			t.Fatalf("tar WriteHeader(%q) error = %v", hdr.Name, err)
		}
		if len(entry.body) > 0 {
			if _, err := tw.Write(entry.body); err != nil {
				t.Fatalf("tar Write(%q) error = %v", hdr.Name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close() error = %v", err)
	}
	return buf.Bytes()
}

func buildRawHeaderTar(t *testing.T, name string, typeflag byte, linkname string) []byte {
	t.Helper()
	var block [512]byte
	copy(block[0:100], name)
	copy(block[100:108], "0000644\x00")
	copy(block[108:116], "0000000\x00")
	copy(block[116:124], "0000000\x00")
	copy(block[124:136], "00000000000\x00")
	copy(block[136:148], "00000000000\x00")
	for i := 148; i < 156; i++ {
		block[i] = ' '
	}
	block[156] = typeflag
	copy(block[157:257], linkname)
	copy(block[257:263], "ustar\x00")
	copy(block[263:265], "00")

	var sum uint32
	for _, b := range block {
		sum += uint32(b)
	}
	chksum := []byte{
		byte('0' + (sum>>15)&7),
		byte('0' + (sum>>12)&7),
		byte('0' + (sum>>9)&7),
		byte('0' + (sum>>6)&7),
		byte('0' + (sum>>3)&7),
		byte('0' + sum&7),
		0,
		' ',
	}
	copy(block[148:156], chksum)

	var out bytes.Buffer
	out.Write(block[:])
	out.Write(make([]byte, 1024))
	return out.Bytes()
}

func newTestLayerStore(t *testing.T) layer.Store {
	t.Helper()
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objects, err := objectstore.New(ctx, objectstore.Options{
		DB:      pool,
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	layers, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objects,
	})
	if err != nil {
		t.Fatalf("layer.New() error = %v", err)
	}
	return layers
}

func readLayerFile(t *testing.T, layers layer.Store, layerID layer.LayerID, path string) ([]byte, layer.Attr) {
	t.Helper()
	ctx := context.Background()
	attr, err := layers.ResolvePath(ctx, layerID, path, true)
	if err != nil {
		t.Fatalf("ResolvePath(%q) error = %v", path, err)
	}
	if attr.Size == 0 {
		return []byte{}, attr
	}
	buf := make([]byte, attr.Size)
	n, err := layers.ReadAt(ctx, layerID, attr.Ino, buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(%q) error = %v", path, err)
	}
	return buf[:n], attr
}

func TestCleanTarPath(t *testing.T) {
	validCases := []struct {
		raw    string
		parts  []string
		isRoot bool
	}{
		{raw: "", parts: nil, isRoot: true},
		{raw: ".", parts: nil, isRoot: true},
		{raw: "./", parts: nil, isRoot: true},
		{raw: "/", parts: nil, isRoot: true},
		{raw: "///", parts: nil, isRoot: true},
		{raw: "/./", parts: nil, isRoot: true},
		{raw: "a/..", parts: nil, isRoot: true},
		{raw: "./etc/hosts", parts: []string{"etc", "hosts"}},
		{raw: "/etc/hosts", parts: []string{"etc", "hosts"}},
		{raw: "usr//bin/./sh/", parts: []string{"usr", "bin", "sh"}},
		{raw: "usr/local/../bin/tool", parts: []string{"usr", "bin", "tool"}},
	}

	for _, tc := range validCases {
		parts, isRoot, err := cleanTarPath(tc.raw)
		if err != nil {
			t.Fatalf("cleanTarPath(%q) unexpected error = %v", tc.raw, err)
		}
		if isRoot != tc.isRoot {
			t.Fatalf("cleanTarPath(%q) isRoot = %v, want %v", tc.raw, isRoot, tc.isRoot)
		}
		if len(parts) != len(tc.parts) {
			t.Fatalf("cleanTarPath(%q) parts = %v, want %v", tc.raw, parts, tc.parts)
		}
		for i := range parts {
			if parts[i] != tc.parts[i] {
				t.Fatalf("cleanTarPath(%q) parts[%d] = %q, want %q", tc.raw, i, parts[i], tc.parts[i])
			}
		}
	}

	invalidCases := []string{
		"..",
		"../etc/passwd",
		"./../../etc/passwd",
		"/../etc/passwd",
		"a/../../b",
		"a/\x00b",
		"a/\xffb",
		strings.Repeat("a", layer.MaxEntryNameLength+1),
	}

	for _, raw := range invalidCases {
		_, _, err := cleanTarPath(raw)
		if !errors.Is(err, ErrInvalidImage) {
			t.Fatalf("cleanTarPath(%q) error = %v, want ErrInvalidImage", raw, err)
		}
	}
}

func TestEncodeLinuxDev(t *testing.T) {
	cases := []struct {
		major int64
		minor int64
		want  uint64
	}{
		{major: 0, minor: 0, want: 0},
		{major: 1, minor: 3, want: 0x103},
		{major: 1, minor: 5, want: 0x105},
		{major: 8, minor: 16, want: 0x810},
		{major: 1, minor: 256, want: 0x100100},
		{major: 0x1234, minor: 0x5678, want: 0x100005623478},
	}

	for _, tc := range cases {
		got := encodeLinuxDev(tc.major, tc.minor)
		if got != tc.want {
			t.Fatalf("encodeLinuxDev(%d, %d) = 0x%x, want 0x%x", tc.major, tc.minor, got, tc.want)
		}
	}
}

func TestExtractTarXattrs(t *testing.T) {
	if got, err := extractTarXattrs(nil); err != nil || len(got) != 0 {
		t.Fatalf("extractTarXattrs(nil) = %v, %v; want empty, nil", got, err)
	}

	capBytes := []byte{0x01, 0x00, 0x00, 0x02, 0x00, 0x20, 0x00, 0x00, 0xff, 0xfe}
	hdr := &tar.Header{
		PAXRecords: map[string]string{
			"mtime":                           "1700000000",
			"SCHILY.xattr.user.z":             "last",
			"SCHILY.xattr.security.capability": string(capBytes),
		},
	}
	got, err := extractTarXattrs(hdr)
	if err != nil {
		t.Fatalf("extractTarXattrs() unexpected error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(extractTarXattrs()) = %d, want 2", len(got))
	}
	if got[0].Name != "security.capability" || !bytes.Equal(got[0].Value, capBytes) {
		t.Fatalf("got[0] = %+v, want security.capability with binary payload", got[0])
	}
	if got[1].Name != "user.z" || string(got[1].Value) != "last" {
		t.Fatalf("got[1] = %+v, want user.z=last", got[1])
	}

	invalidHeaders := []*tar.Header{
		{PAXRecords: map[string]string{"SCHILY.xattr.": "empty-key"}},
		{PAXRecords: map[string]string{"SCHILY.xattr.bad\xffkey": "v"}},
		{PAXRecords: map[string]string{"SCHILY.xattr.bad\x00key": "v"}},
	}
	for i, bad := range invalidHeaders {
		if _, err := extractTarXattrs(bad); !errors.Is(err, ErrInvalidImage) {
			t.Fatalf("invalidHeaders[%d] error = %v, want ErrInvalidImage", i, err)
		}
	}
}

func TestUnpackTarLayerInputValidation(t *testing.T) {
	if _, err := unpackTarLayer(nil, nil, "l1", bytes.NewReader(nil), Usage{}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("nil ctx error = %v, want ErrNilContext", err)
	}
	if _, err := unpackTarLayer(context.Background(), nil, "l1", bytes.NewReader(nil), Usage{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil layers error = %v, want ErrInvalidInput", err)
	}
}

func TestUnpackAllPOSIXTypesAndMetadata(t *testing.T) {
	layers := newTestLayerStore(t)
	ctx := context.Background()

	meta, err := layers.Create(ctx)
	if err != nil {
		t.Fatalf("layers.Create() error = %v", err)
	}

	rootTime := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	dirTime := time.Date(2024, 2, 3, 4, 5, 6, 0, time.UTC)
	fileTime := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
	fileATime := time.Date(2024, 3, 4, 6, 7, 8, 0, time.UTC)
	capVal := []byte{0x01, 0x00, 0x00, 0x02, 0x00, 0x20, 0x00, 0x00, 0xff}

	archive := buildTar(t, []tarEntrySpec{
		{
			hdr: tar.Header{
				Name:     "./",
				Typeflag: tar.TypeDir,
				Mode:     0o755,
				Uid:      0,
				Gid:      0,
				ModTime:  rootTime,
				PAXRecords: map[string]string{
					"SCHILY.xattr.user.root": "yes",
				},
			},
		},
		{
			hdr: tar.Header{
				Name:     "app/",
				Typeflag: tar.TypeDir,
				Mode:     0o3750,
				Uid:      100,
				Gid:      200,
				ModTime:  dirTime,
			},
		},
		{
			hdr: tar.Header{
				Name:       "app/bin",
				Typeflag:   tar.TypeReg,
				Mode:       0o104755,
				Uid:        1000,
				Gid:        2000,
				AccessTime: fileATime,
				ModTime:    fileTime,
				Format:     tar.FormatPAX,
				PAXRecords: map[string]string{
					"SCHILY.xattr.security.capability": string(capVal),
				},
			},
			body: []byte("elf-binary"),
		},
		{
			hdr: tar.Header{
				Name:     "app/empty",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				ModTime:  fileTime,
			},
		},
		{
			hdr: tar.Header{
				Name:     "app/bin-hardlink",
				Typeflag: tar.TypeLink,
				Linkname: "./app/bin",
			},
		},
		{
			hdr: tar.Header{
				Name:     "app/bin-symlink",
				Typeflag: tar.TypeSymlink,
				Linkname: "bin",
				Mode:     0o777,
				Uid:      10,
				Gid:      20,
			},
		},
		{
			hdr: tar.Header{
				Name:     "dev/null",
				Typeflag: tar.TypeChar,
				Mode:     0o666,
				Devmajor: 1,
				Devminor: 3,
			},
		},
		{
			hdr: tar.Header{
				Name:     "dev/sda1",
				Typeflag: tar.TypeBlock,
				Mode:     0o660,
				Devmajor: 8,
				Devminor: 1,
			},
		},
		{
			hdr: tar.Header{
				Name:     "run/pipe",
				Typeflag: tar.TypeFifo,
				Mode:     0o640,
			},
		},
	})

	usage, err := unpackTarLayer(ctx, layers, meta.ID, bytes.NewReader(archive), Usage{})
	if err != nil {
		t.Fatalf("unpackTarLayer() error = %v", err)
	}

	wantUsage := Usage{Bytes: int64(len("elf-binary")), Files: 9}
	if usage != wantUsage {
		t.Fatalf("usage = %+v, want %+v", usage, wantUsage)
	}

	rootAttr, err := layers.GetAttr(ctx, meta.ID, layer.RootIno)
	if err != nil {
		t.Fatalf("GetAttr(root) error = %v", err)
	}
	if !rootAttr.Mtime.Equal(rootTime) {
		t.Fatalf("root Mtime = %v, want %v", rootAttr.Mtime, rootTime)
	}
	rootXa, err := layers.GetXattr(ctx, meta.ID, layer.RootIno, "user.root")
	if err != nil || string(rootXa) != "yes" {
		t.Fatalf("root xattr = %q, %v; want yes, nil", rootXa, err)
	}

	appDir, err := layers.ResolvePath(ctx, meta.ID, "/app", true)
	if err != nil {
		t.Fatalf("ResolvePath(/app) error = %v", err)
	}
	if appDir.Kind != layer.KindDir || appDir.Mode != 0o3750 || appDir.UID != 100 || appDir.GID != 200 || !appDir.Mtime.Equal(dirTime) {
		t.Fatalf("app dir attr = %+v, want mode=03750 uid=100 gid=200 mtime=%v", appDir, dirTime)
	}

	data, binAttr := readLayerFile(t, layers, meta.ID, "/app/bin")
	if string(data) != "elf-binary" {
		t.Fatalf("/app/bin data = %q, want elf-binary", data)
	}
	if binAttr.Mode != 0o4755 || binAttr.UID != 1000 || binAttr.GID != 2000 || binAttr.Nlink != 2 {
		t.Fatalf("/app/bin attr = %+v", binAttr)
	}
	if !binAttr.Mtime.Equal(fileTime) || !binAttr.Atime.Equal(fileATime) {
		t.Fatalf("/app/bin times atime=%v mtime=%v, want %v %v", binAttr.Atime, binAttr.Mtime, fileATime, fileTime)
	}
	gotCap, err := layers.GetXattr(ctx, meta.ID, binAttr.Ino, "security.capability")
	if err != nil || !bytes.Equal(gotCap, capVal) {
		t.Fatalf("security.capability = %x, %v; want %x, nil", gotCap, err, capVal)
	}

	hlAttr, err := layers.ResolvePath(ctx, meta.ID, "/app/bin-hardlink", false)
	if err != nil {
		t.Fatalf("ResolvePath(/app/bin-hardlink) error = %v", err)
	}
	if hlAttr.Ino != binAttr.Ino || hlAttr.Nlink != 2 {
		t.Fatalf("hardlink attr = %+v, want ino=%d nlink=2", hlAttr, binAttr.Ino)
	}

	slAttr, err := layers.ResolvePath(ctx, meta.ID, "/app/bin-symlink", false)
	if err != nil {
		t.Fatalf("ResolvePath(/app/bin-symlink) error = %v", err)
	}
	if slAttr.Kind != layer.KindSymlink || slAttr.UID != 10 || slAttr.GID != 20 {
		t.Fatalf("symlink attr = %+v", slAttr)
	}
	slTarget, err := layers.ReadLink(ctx, meta.ID, slAttr.Ino)
	if err != nil || slTarget != "bin" {
		t.Fatalf("ReadLink = %q, %v; want bin, nil", slTarget, err)
	}

	charAttr, err := layers.ResolvePath(ctx, meta.ID, "/dev/null", false)
	if err != nil {
		t.Fatalf("ResolvePath(/dev/null) error = %v", err)
	}
	if charAttr.Kind != layer.KindChar || charAttr.Rdev != encodeLinuxDev(1, 3) || charAttr.Mode != 0o666 {
		t.Fatalf("/dev/null attr = %+v", charAttr)
	}

	blkAttr, err := layers.ResolvePath(ctx, meta.ID, "/dev/sda1", false)
	if err != nil {
		t.Fatalf("ResolvePath(/dev/sda1) error = %v", err)
	}
	if blkAttr.Kind != layer.KindBlock || blkAttr.Rdev != encodeLinuxDev(8, 1) || blkAttr.Mode != 0o660 {
		t.Fatalf("/dev/sda1 attr = %+v", blkAttr)
	}

	fifoAttr, err := layers.ResolvePath(ctx, meta.ID, "/run/pipe", false)
	if err != nil {
		t.Fatalf("ResolvePath(/run/pipe) error = %v", err)
	}
	if fifoAttr.Kind != layer.KindFIFO || fifoAttr.Mode != 0o640 {
		t.Fatalf("/run/pipe attr = %+v", fifoAttr)
	}
}

func TestUnpackUsrMergeCompatibility(t *testing.T) {
	layers := newTestLayerStore(t)
	ctx := context.Background()

	base, err := layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create base error = %v", err)
	}
	baseTar := buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "usr/", Typeflag: tar.TypeDir, Mode: 0o755}},
		{hdr: tar.Header{Name: "usr/bin/", Typeflag: tar.TypeDir, Mode: 0o755}},
		{hdr: tar.Header{Name: "usr/bin/base", Typeflag: tar.TypeReg, Mode: 0o755}, body: []byte("base")},
		{hdr: tar.Header{Name: "bin", Typeflag: tar.TypeSymlink, Linkname: "usr/bin", Mode: 0o777}},
		{hdr: tar.Header{Name: "dangling", Typeflag: tar.TypeSymlink, Linkname: "no/such/dir", Mode: 0o777}},
		{hdr: tar.Header{Name: "filelink", Typeflag: tar.TypeSymlink, Linkname: "usr/bin/base", Mode: 0o777}},
	})
	baseUsage, err := unpackTarLayer(ctx, layers, base.ID, bytes.NewReader(baseTar), Usage{})
	if err != nil {
		t.Fatalf("unpack base error = %v", err)
	}
	if _, err := layers.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal base error = %v", err)
	}

	upper, err := layers.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone base error = %v", err)
	}
	upperDirTime := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)
	upperTar := buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "bin/", Typeflag: tar.TypeDir, Mode: 0o755, ModTime: upperDirTime}},
		{hdr: tar.Header{Name: "bin/tool", Typeflag: tar.TypeReg, Mode: 0o755}, body: []byte("new-tool")},
		{hdr: tar.Header{Name: "dangling/", Typeflag: tar.TypeDir, Mode: 0o755}},
		{hdr: tar.Header{Name: "filelink/", Typeflag: tar.TypeDir, Mode: 0o755}},
	})
	upperUsage, err := unpackTarLayer(ctx, layers, upper.ID, bytes.NewReader(upperTar), baseUsage)
	if err != nil {
		t.Fatalf("unpack upper error = %v", err)
	}

	binLinkAttr, err := layers.Lookup(ctx, upper.ID, layer.RootIno, "bin")
	if err != nil {
		t.Fatalf("Lookup(bin) error = %v", err)
	}
	if binLinkAttr.Kind != layer.KindSymlink {
		t.Fatalf("bin kind = %v, want symlink", binLinkAttr.Kind)
	}
	target, err := layers.ReadLink(ctx, upper.ID, binLinkAttr.Ino)
	if err != nil || target != "usr/bin" {
		t.Fatalf("ReadLink(bin) = %q, %v; want usr/bin", target, err)
	}

	toolViaBin, toolBinAttr := readLayerFile(t, layers, upper.ID, "/bin/tool")
	toolViaUsr, toolUsrAttr := readLayerFile(t, layers, upper.ID, "/usr/bin/tool")
	if string(toolViaBin) != "new-tool" || string(toolViaUsr) != "new-tool" || toolBinAttr.Ino != toolUsrAttr.Ino {
		t.Fatalf("tool mismatch via /bin vs /usr/bin: %q (%d) vs %q (%d)", toolViaBin, toolBinAttr.Ino, toolViaUsr, toolUsrAttr.Ino)
	}

	usrBinAttr, err := layers.ResolvePath(ctx, upper.ID, "/usr/bin", true)
	if err != nil {
		t.Fatalf("ResolvePath(/usr/bin) error = %v", err)
	}
	if !usrBinAttr.Mtime.Equal(upperDirTime) {
		t.Fatalf("/usr/bin Mtime = %v, want %v", usrBinAttr.Mtime, upperDirTime)
	}

	for _, replaced := range []string{"/dangling", "/filelink"} {
		attr, err := layers.ResolvePath(ctx, upper.ID, replaced, false)
		if err != nil {
			t.Fatalf("ResolvePath(%q) error = %v", replaced, err)
		}
		if attr.Kind != layer.KindDir {
			t.Fatalf("%s kind = %v, want dir", replaced, attr.Kind)
		}
	}

	wantUsage := Usage{Bytes: int64(len("base") + len("new-tool")), Files: baseUsage.Files + 1}
	if upperUsage != wantUsage {
		t.Fatalf("upperUsage = %+v, want %+v", upperUsage, wantUsage)
	}
}

func TestUnpackHardlinkSafeOverwrite(t *testing.T) {
	layers := newTestLayerStore(t)
	ctx := context.Background()

	base, err := layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create base error = %v", err)
	}
	baseTar := buildTar(t, []tarEntrySpec{
		{
			hdr: tar.Header{
				Name:     "a",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Format:   tar.FormatPAX,
				PAXRecords: map[string]string{
					"SCHILY.xattr.user.old": "stale",
				},
			},
			body: []byte("original-data"),
		},
		{
			hdr: tar.Header{
				Name:     "b",
				Typeflag: tar.TypeLink,
				Linkname: "a",
			},
		},
		{
			hdr:  tar.Header{Name: "dir_to_file/nested.txt", Typeflag: tar.TypeReg, Mode: 0o644},
			body: []byte("nested"),
		},
	})
	baseUsage, err := unpackTarLayer(ctx, layers, base.ID, bytes.NewReader(baseTar), Usage{})
	if err != nil {
		t.Fatalf("unpack base error = %v", err)
	}
	if baseUsage != (Usage{Bytes: 13 + 6, Files: 3}) {
		t.Fatalf("baseUsage = %+v, want {Bytes:19 Files:3}", baseUsage)
	}
	if _, err := layers.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal base error = %v", err)
	}

	upper, err := layers.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone error = %v", err)
	}
	upperTar := buildTar(t, []tarEntrySpec{
		{
			hdr: tar.Header{
				Name:     "b",
				Typeflag: tar.TypeReg,
				Mode:     0o600,
				Format:   tar.FormatPAX,
				PAXRecords: map[string]string{
					"SCHILY.xattr.user.new": "fresh",
				},
			},
			body: []byte("updated"),
		},
		{
			hdr:  tar.Header{Name: "dir_to_file", Typeflag: tar.TypeReg, Mode: 0o644},
			body: []byte("now-file"),
		},
	})
	upperUsage, err := unpackTarLayer(ctx, layers, upper.ID, bytes.NewReader(upperTar), baseUsage)
	if err != nil {
		t.Fatalf("unpack upper error = %v", err)
	}

	aData, aAttr := readLayerFile(t, layers, upper.ID, "/a")
	bData, bAttr := readLayerFile(t, layers, upper.ID, "/b")
	if string(aData) != "original-data" || aAttr.Nlink != 1 {
		t.Fatalf("/a = %q nlink=%d, want original-data nlink=1", aData, aAttr.Nlink)
	}
	if string(bData) != "updated" || bAttr.Nlink != 1 || bAttr.Ino == aAttr.Ino {
		t.Fatalf("/b = %q nlink=%d ino=%d (a.ino=%d)", bData, bAttr.Nlink, bAttr.Ino, aAttr.Ino)
	}
	if v, err := layers.GetXattr(ctx, upper.ID, aAttr.Ino, "user.old"); err != nil || string(v) != "stale" {
		t.Fatalf("/a user.old = %q, %v; want stale", v, err)
	}
	if _, err := layers.GetXattr(ctx, upper.ID, bAttr.Ino, "user.old"); !errors.Is(err, layer.ErrXattrNotFound) {
		t.Fatalf("/b user.old error = %v, want ErrXattrNotFound", err)
	}
	if v, err := layers.GetXattr(ctx, upper.ID, bAttr.Ino, "user.new"); err != nil || string(v) != "fresh" {
		t.Fatalf("/b user.new = %q, %v; want fresh", v, err)
	}

	dtfData, dtfAttr := readLayerFile(t, layers, upper.ID, "/dir_to_file")
	if dtfAttr.Kind != layer.KindRegular || string(dtfData) != "now-file" {
		t.Fatalf("/dir_to_file = %q kind=%v", dtfData, dtfAttr.Kind)
	}

	wantUsage := Usage{Bytes: 13 + 7 + 8, Files: 3}
	if upperUsage != wantUsage {
		t.Fatalf("upperUsage = %+v, want %+v", upperUsage, wantUsage)
	}
}

func TestUnpackWhiteoutsAndOutOfOrderOpaque(t *testing.T) {
	layers := newTestLayerStore(t)
	ctx := context.Background()

	base, err := layers.Create(ctx)
	if err != nil {
		t.Fatalf("Create base error = %v", err)
	}
	baseTar := buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: "keep.txt", Mode: 0o644}, body: []byte("keep")},
		{hdr: tar.Header{Name: "del.txt", Mode: 0o644}, body: []byte("12345")},
		{hdr: tar.Header{Name: "deldir/sub/nested.txt", Mode: 0o644}, body: []byte("123456")},
		{hdr: tar.Header{Name: "opqdir/old1.txt", Mode: 0o644}, body: []byte("1234567")},
		{hdr: tar.Header{Name: "opqdir/oldsub/old2.txt", Mode: 0o644}, body: []byte("12345678")},
		{hdr: tar.Header{Name: "opqdir/sub/old.txt", Mode: 0o644}, body: []byte("old")},
		{hdr: tar.Header{Name: "opqdir/sub/deep/olddeep.txt", Mode: 0o644}, body: []byte("olddeep")},
		{hdr: tar.Header{Name: "opqdir/emptied/old.txt", Mode: 0o644}, body: []byte("bye")},
		{hdr: tar.Header{Name: "repldir/old.txt", Mode: 0o644}, body: []byte("old")},
		{hdr: tar.Header{Name: "repldir/oldsub/old2.txt", Mode: 0o644}, body: []byte("old2")},
		{hdr: tar.Header{Name: "outside/precious.txt", Mode: 0o644}, body: []byte("precious")},
		{hdr: tar.Header{Name: "opqdir/linkout", Typeflag: tar.TypeSymlink, Linkname: "/outside", Mode: 0o777}},
		{hdr: tar.Header{Name: "shared1.txt", Mode: 0o644}, body: []byte("0123456789")},
		{hdr: tar.Header{Name: "opqdir/shared2.txt", Typeflag: tar.TypeLink, Linkname: "shared1.txt"}},
	})
	baseUsage, err := unpackTarLayer(ctx, layers, base.ID, bytes.NewReader(baseTar), Usage{})
	if err != nil {
		t.Fatalf("unpack base error = %v", err)
	}
	if baseUsage != (Usage{Bytes: 68, Files: 23}) {
		t.Fatalf("baseUsage = %+v, want {Bytes:68 Files:23}", baseUsage)
	}
	if _, err := layers.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal base error = %v", err)
	}

	upper, err := layers.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone error = %v", err)
	}
	upperTar := buildTar(t, []tarEntrySpec{
		{hdr: tar.Header{Name: ".wh.del.txt", Mode: 0o644}},
		{hdr: tar.Header{Name: ".wh.does-not-exist", Mode: 0o644}},
		{hdr: tar.Header{Name: "missingdir/.wh.nothing", Mode: 0o644}},
		{hdr: tar.Header{Name: ".wh.deldir", Mode: 0o644}},
		{hdr: tar.Header{Name: ".wh..wh.aufs", Mode: 0o644}},
		{hdr: tar.Header{Name: "opqdir/survivor.txt", Mode: 0o644}, body: []byte("alive")},
		{hdr: tar.Header{Name: "opqdir/sub/new.txt", Mode: 0o644}, body: []byte("new")},
		{hdr: tar.Header{Name: "opqdir/emptied/", Typeflag: tar.TypeDir, Mode: 0o755}},
		{hdr: tar.Header{Name: "opqdir/linkout/added.txt", Mode: 0o644}, body: []byte("add")},
		{hdr: tar.Header{Name: "opqdir/.wh..wh..opq", Mode: 0o644}},
		{hdr: tar.Header{Name: "repldir/new.txt", Mode: 0o644}, body: []byte("rep")},
		{hdr: tar.Header{Name: ".wh.repldir", Mode: 0o644}},
	})
	upperUsage, err := unpackTarLayer(ctx, layers, upper.ID, bytes.NewReader(upperTar), baseUsage)
	if err != nil {
		t.Fatalf("unpack upper error = %v", err)
	}

	if data, _ := readLayerFile(t, layers, upper.ID, "/keep.txt"); string(data) != "keep" {
		t.Fatalf("/keep.txt = %q", data)
	}
	for _, absent := range []string{
		"/del.txt",
		"/deldir",
		"/opqdir/old1.txt",
		"/opqdir/oldsub",
		"/opqdir/sub/old.txt",
		"/opqdir/sub/deep",
		"/opqdir/emptied/old.txt",
		"/opqdir/shared2.txt",
		"/repldir/old.txt",
		"/repldir/oldsub",
		"/missingdir",
	} {
		if _, err := layers.ResolvePath(ctx, upper.ID, absent, false); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("ResolvePath(%q) error = %v, want ErrNotFound", absent, err)
		}
	}

	opqAttr, err := layers.ResolvePath(ctx, upper.ID, "/opqdir", false)
	if err != nil {
		t.Fatalf("ResolvePath(/opqdir) error = %v", err)
	}
	entries, err := layers.ReadDir(ctx, upper.ID, opqAttr.Ino)
	if err != nil {
		t.Fatalf("ReadDir(/opqdir) error = %v", err)
	}
	wantOpqNames := []string{"emptied", "linkout", "sub", "survivor.txt"}
	if len(entries) != len(wantOpqNames) {
		t.Fatalf("/opqdir entries = %+v, want %v", entries, wantOpqNames)
	}
	for i, wantName := range wantOpqNames {
		if entries[i].Name != wantName {
			t.Fatalf("/opqdir entries[%d] = %q, want %q", i, entries[i].Name, wantName)
		}
	}
	if data, _ := readLayerFile(t, layers, upper.ID, "/opqdir/survivor.txt"); string(data) != "alive" {
		t.Fatalf("/opqdir/survivor.txt = %q, want alive", data)
	}
	if data, _ := readLayerFile(t, layers, upper.ID, "/opqdir/sub/new.txt"); string(data) != "new" {
		t.Fatalf("/opqdir/sub/new.txt = %q, want new", data)
	}

	emptiedAttr, err := layers.ResolvePath(ctx, upper.ID, "/opqdir/emptied", false)
	if err != nil {
		t.Fatalf("ResolvePath(/opqdir/emptied) error = %v", err)
	}
	emptiedEntries, err := layers.ReadDir(ctx, upper.ID, emptiedAttr.Ino)
	if err != nil || len(emptiedEntries) != 0 {
		t.Fatalf("/opqdir/emptied entries = %+v, %v; want empty", emptiedEntries, err)
	}

	replAttr, err := layers.ResolvePath(ctx, upper.ID, "/repldir", false)
	if err != nil {
		t.Fatalf("ResolvePath(/repldir) error = %v", err)
	}
	replEntries, err := layers.ReadDir(ctx, upper.ID, replAttr.Ino)
	if err != nil || len(replEntries) != 1 || replEntries[0].Name != "new.txt" {
		t.Fatalf("/repldir entries = %+v, %v; want [new.txt]", replEntries, err)
	}
	if data, _ := readLayerFile(t, layers, upper.ID, "/repldir/new.txt"); string(data) != "rep" {
		t.Fatalf("/repldir/new.txt = %q, want rep", data)
	}

	if data, _ := readLayerFile(t, layers, upper.ID, "/outside/precious.txt"); string(data) != "precious" {
		t.Fatalf("/outside/precious.txt = %q, want precious", data)
	}
	if data, _ := readLayerFile(t, layers, upper.ID, "/outside/added.txt"); string(data) != "add" {
		t.Fatalf("/outside/added.txt = %q, want add", data)
	}

	sharedData, sharedAttr := readLayerFile(t, layers, upper.ID, "/shared1.txt")
	if string(sharedData) != "0123456789" || sharedAttr.Nlink != 1 {
		t.Fatalf("/shared1.txt = %q nlink=%d, want 0123456789 nlink=1", sharedData, sharedAttr.Nlink)
	}

	wantUsage := Usage{Bytes: 36, Files: 13}
	if upperUsage != wantUsage {
		t.Fatalf("upperUsage = %+v, want %+v", upperUsage, wantUsage)
	}
}

func TestUnpackRejectsMalformedEntries(t *testing.T) {
	layers := newTestLayerStore(t)
	ctx := context.Background()

	cases := []struct {
		name string
		data []byte
	}{
		{
			name: "zip-slip",
			data: buildRawHeaderTar(t, "../../etc/passwd", tar.TypeReg, ""),
		},
		{
			name: "non-utf8-name",
			data: buildRawHeaderTar(t, "bad-\xff-name", tar.TypeReg, ""),
		},
		{
			name: "non-utf8-symlink-target",
			data: buildRawHeaderTar(t, "bad-link", tar.TypeSymlink, "target-\xff"),
		},
		{
			name: "unsupported-typeflag",
			data: buildRawHeaderTar(t, "cont-file", tar.TypeCont, ""),
		},
		{
			name: "root-as-regular-file",
			data: buildRawHeaderTar(t, ".", tar.TypeReg, ""),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := layers.Create(ctx)
			if err != nil {
				t.Fatalf("Create() error = %v", err)
			}
			_, err = unpackTarLayer(ctx, layers, meta.ID, bytes.NewReader(tc.data), Usage{})
			if !errors.Is(err, ErrInvalidImage) {
				t.Fatalf("unpackTarLayer(%s) error = %v, want ErrInvalidImage", tc.name, err)
			}
		})
	}
}
