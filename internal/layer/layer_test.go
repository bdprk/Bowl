package layer_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
)

type testEnv struct {
	pool    *pgxpool.Pool
	dataDir string
	objects objectstore.Store
	store   layer.Store
}

func newTestEnv(t *testing.T, maxObjSize, packThreshold int64) *testEnv {
	t.Helper()

	pool := pgtest.OpenPool(t)
	dataDir := t.TempDir()
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir:       dataDir,
		MaxObjectSize: maxObjSize,
	})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}

	layerStore, err := layer.New(ctx, layer.Options{
		DB:            pool,
		Objects:       objStore,
		PackThreshold: packThreshold,
	})
	if err != nil {
		t.Fatalf("layer.New() error = %v", err)
	}

	return &testEnv{
		pool:    pool,
		dataDir: dataDir,
		objects: objStore,
		store:   layerStore,
	}
}

type tableCounts struct {
	layers               int64
	inodeTreeNodes       int64
	inodes               int64
	dirNodes             int64
	objectRefs           int64
	pendingObjectDeletes int64
	dirtyFiles           int64
	createdObjects       int64
	storeObjects         int64
}

func (e *testEnv) counts(t *testing.T) tableCounts {
	t.Helper()
	ctx := context.Background()
	var c tableCounts
	queries := []struct {
		sql string
		dst *int64
	}{
		{"SELECT COUNT(*) FROM layer.layers", &c.layers},
		{"SELECT COUNT(*) FROM layer.inode_tree_nodes", &c.inodeTreeNodes},
		{"SELECT COUNT(*) FROM layer.inodes", &c.inodes},
		{"SELECT COUNT(*) FROM layer.dir_nodes", &c.dirNodes},
		{"SELECT COUNT(*) FROM layer.object_refs", &c.objectRefs},
		{"SELECT COUNT(*) FROM layer.pending_object_deletes", &c.pendingObjectDeletes},
		{"SELECT COUNT(*) FROM layer.dirty_files", &c.dirtyFiles},
		{"SELECT COUNT(*) FROM layer.created_objects", &c.createdObjects},
	}
	for _, q := range queries {
		if err := e.pool.QueryRow(ctx, q.sql).Scan(q.dst); err != nil {
			t.Fatalf("query %q failed: %v", q.sql, err)
		}
	}
	c.storeObjects = int64(e.countDiskObjects(t))
	return c
}

func (e *testEnv) assertAllEmpty(t *testing.T) {
	t.Helper()
	c := e.counts(t)
	if c != (tableCounts{}) {
		t.Fatalf("expected all layer.* tables and objectstore files empty, got %+v", c)
	}
	diskFiles := e.countDiskObjects(t)
	if diskFiles != 0 {
		t.Fatalf("expected 0 object files on disk under %s/objects, found %d", e.dataDir, diskFiles)
	}
}

func (e *testEnv) countDiskObjects(t *testing.T) int {
	t.Helper()
	objDir := filepath.Join(e.dataDir, "objects")
	count := 0
	err := filepath.WalkDir(objDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", objDir, err)
	}
	return count
}

func (e *testEnv) listObjectStoreObjects(t *testing.T) map[objectstore.ObjectKey]int64 {
	t.Helper()
	objDir := filepath.Join(e.dataDir, "objects")
	res := make(map[objectstore.ObjectKey]int64)
	err := filepath.WalkDir(objDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".data") {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		key := strings.TrimSuffix(d.Name(), ".data")
		res[objectstore.ObjectKey(key)] = fi.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", objDir, err)
	}
	return res
}

func readAllFile(t *testing.T, s layer.Store, id layer.LayerID, ino layer.Ino) []byte {
	t.Helper()
	ctx := context.Background()
	attr, err := s.GetAttr(ctx, id, ino)
	if err != nil {
		t.Fatalf("GetAttr(%s, %d) error = %v", id, ino, err)
	}
	if attr.Size == 0 {
		n, err := s.ReadAt(ctx, id, ino, make([]byte, 1), 0)
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("ReadAt empty file = (%d, %v), want (0, io.EOF)", n, err)
		}
		return []byte{}
	}
	buf := bytes.Repeat([]byte{0xEE}, int(attr.Size))
	n, err := s.ReadAt(ctx, id, ino, buf, 0)
	if err != nil {
		t.Fatalf("ReadAt(%s, %d, len=%d) error = %v", id, ino, attr.Size, err)
	}
	if n != int(attr.Size) {
		t.Fatalf("ReadAt(%s, %d) n = %d, want %d", id, ino, n, attr.Size)
	}
	return buf
}

func deterministicBytes(seed string, n int) []byte {
	out := make([]byte, n)
	var block [32]byte
	counter := 0
	for off := 0; off < n; {
		h := sha256.New()
		_, _ = fmt.Fprintf(h, "%s:%d", seed, counter)
		sum := h.Sum(block[:0])
		copied := copy(out[off:], sum)
		off += copied
		counter++
	}
	return out
}

func TestNewValidation(t *testing.T) {
	if _, err := layer.New(nil, layer.Options{}); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("New(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := layer.New(context.Background(), layer.Options{}); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("New(nil DB) = %v, want ErrInvalidInput", err)
	}
	if err := layer.Migrate(nil, nil); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("Migrate(nil ctx) = %v, want ErrNilContext", err)
	}
	if err := layer.Migrate(context.Background(), nil); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("Migrate(nil pool) = %v, want ErrInvalidInput", err)
	}

	env := newTestEnv(t, 0, 0)
	if _, err := layer.New(context.Background(), layer.Options{DB: env.pool}); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("New(nil Objects) = %v, want ErrInvalidInput", err)
	}
	if _, err := layer.New(context.Background(), layer.Options{
		DB:            env.pool,
		Objects:       env.objects,
		PackThreshold: -1,
	}); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("New(negative PackThreshold) = %v, want ErrInvalidInput", err)
	}
}

func TestLifecycleAndO1Clone(t *testing.T) {
	env := newTestEnv(t, 0, 0)
	ctx := context.Background()
	s := env.store

	metaA, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if metaA.State != layer.StateWritable || metaA.SealedAt != nil {
		t.Fatalf("Create() meta = %+v, want writable & nil SealedAt", metaA)
	}

	statA, err := s.StatLayer(ctx, metaA.ID)
	if err != nil {
		t.Fatalf("StatLayer() error = %v", err)
	}
	if statA.ID != metaA.ID || statA.State != layer.StateWritable {
		t.Fatalf("StatLayer() = %+v, want %+v", statA, metaA)
	}

	if _, err := s.Clone(ctx, metaA.ID); !errors.Is(err, layer.ErrNotSealed) {
		t.Fatalf("Clone(writable) error = %v, want ErrNotSealed", err)
	}

	dirAttr, err := s.Mkdir(ctx, metaA.ID, layer.RootIno, "docs", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir() error = %v", err)
	}
	fileAttr, err := s.CreateFile(ctx, metaA.ID, dirAttr.Ino, "hello.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile() error = %v", err)
	}
	if _, err := s.WriteAt(ctx, metaA.ID, fileAttr.Ino, []byte("hello from A"), 0); err != nil {
		t.Fatalf("WriteAt() error = %v", err)
	}
	if err := s.SetXattr(ctx, metaA.ID, fileAttr.Ino, "user.origin", []byte("layerA")); err != nil {
		t.Fatalf("SetXattr() error = %v", err)
	}

	sealedA1, err := s.Seal(ctx, metaA.ID)
	if err != nil {
		t.Fatalf("Seal(A) error = %v", err)
	}
	if sealedA1.State != layer.StateSealed || sealedA1.SealedAt == nil {
		t.Fatalf("Seal(A) = %+v, want sealed with SealedAt", sealedA1)
	}
	sealedA2, err := s.Seal(ctx, metaA.ID)
	if err != nil {
		t.Fatalf("second Seal(A) error = %v", err)
	}
	if sealedA2.State != layer.StateSealed || sealedA2.SealedAt == nil || !sealedA2.SealedAt.Equal(*sealedA1.SealedAt) {
		t.Fatalf("second Seal(A) = %+v, want identical SealedAt %v", sealedA2, sealedA1.SealedAt)
	}

	mode := uint32(0o600)
	readOnlyOps := []struct {
		name string
		fn   func() error
	}{
		{"CreateFile", func() error {
			_, err := s.CreateFile(ctx, metaA.ID, layer.RootIno, "x", layer.CreateMeta{Mode: 0o644})
			return err
		}},
		{"Mkdir", func() error {
			_, err := s.Mkdir(ctx, metaA.ID, layer.RootIno, "d", layer.CreateMeta{Mode: 0o755})
			return err
		}},
		{"Symlink", func() error {
			_, err := s.Symlink(ctx, metaA.ID, layer.RootIno, "l", "/docs", layer.CreateMeta{Mode: 0o777})
			return err
		}},
		{"Mknod", func() error {
			_, err := s.Mknod(ctx, metaA.ID, layer.RootIno, "p", layer.KindFIFO, layer.CreateMeta{Mode: 0o644})
			return err
		}},
		{"Link", func() error { _, err := s.Link(ctx, metaA.ID, layer.RootIno, "h", fileAttr.Ino); return err }},
		{"SetAttr", func() error {
			_, err := s.SetAttr(ctx, metaA.ID, fileAttr.Ino, layer.SetAttrInput{Mode: &mode})
			return err
		}},
		{"SetXattr", func() error { return s.SetXattr(ctx, metaA.ID, fileAttr.Ino, "user.k", []byte("v")) }},
		{"RemoveXattr", func() error { return s.RemoveXattr(ctx, metaA.ID, fileAttr.Ino, "user.origin") }},
		{"WriteAt", func() error { _, err := s.WriteAt(ctx, metaA.ID, fileAttr.Ino, []byte("x"), 0); return err }},
		{"Truncate", func() error { return s.Truncate(ctx, metaA.ID, fileAttr.Ino, 0) }},
		{"WriteFile", func() error {
			_, err := s.WriteFile(ctx, metaA.ID, fileAttr.Ino, bytes.NewReader([]byte("x")))
			return err
		}},
		{"Unlink", func() error { return s.Unlink(ctx, metaA.ID, dirAttr.Ino, "hello.txt") }},
		{"Rmdir", func() error { return s.Rmdir(ctx, metaA.ID, layer.RootIno, "docs") }},
		{"Rename", func() error { return s.Rename(ctx, metaA.ID, dirAttr.Ino, "hello.txt", dirAttr.Ino, "other.txt") }},
	}
	for _, op := range readOnlyOps {
		if err := op.fn(); !errors.Is(err, layer.ErrReadOnly) {
			t.Fatalf("%s on sealed layer error = %v, want ErrReadOnly", op.name, err)
		}
	}

	beforeClone := env.counts(t)
	metaB, err := s.Clone(ctx, metaA.ID)
	if err != nil {
		t.Fatalf("Clone(A)->B error = %v", err)
	}
	metaC, err := s.Clone(ctx, metaA.ID)
	if err != nil {
		t.Fatalf("Clone(A)->C error = %v", err)
	}
	afterClone := env.counts(t)

	if afterClone.layers != beforeClone.layers+2 {
		t.Fatalf("layers count = %d, want %d", afterClone.layers, beforeClone.layers+2)
	}
	if afterClone.inodeTreeNodes != beforeClone.inodeTreeNodes {
		t.Fatalf("O(1) Clone violated: inode_tree_nodes grew %d -> %d", beforeClone.inodeTreeNodes, afterClone.inodeTreeNodes)
	}
	if afterClone.inodes != beforeClone.inodes {
		t.Fatalf("O(1) Clone violated: inodes grew %d -> %d", beforeClone.inodes, afterClone.inodes)
	}
	if afterClone.dirNodes != beforeClone.dirNodes {
		t.Fatalf("O(1) Clone violated: dir_nodes grew %d -> %d", beforeClone.dirNodes, afterClone.dirNodes)
	}
	if afterClone.objectRefs != beforeClone.objectRefs {
		t.Fatalf("O(1) Clone violated: object_refs grew %d -> %d", beforeClone.objectRefs, afterClone.objectRefs)
	}

	if _, err := s.WriteFile(ctx, metaB.ID, fileAttr.Ino, bytes.NewReader([]byte("mutated in B"))); err != nil {
		t.Fatalf("WriteFile(B) error = %v", err)
	}
	if err := s.SetXattr(ctx, metaB.ID, fileAttr.Ino, "user.origin", []byte("layerB")); err != nil {
		t.Fatalf("SetXattr(B) error = %v", err)
	}
	if _, err := s.CreateFile(ctx, metaB.ID, dirAttr.Ino, "only_b.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(B) error = %v", err)
	}

	if err := s.Unlink(ctx, metaC.ID, dirAttr.Ino, "hello.txt"); err != nil {
		t.Fatalf("Unlink(C) error = %v", err)
	}
	if _, err := s.CreateFile(ctx, metaC.ID, dirAttr.Ino, "only_c.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(C) error = %v", err)
	}

	if got := string(readAllFile(t, s, metaA.ID, fileAttr.Ino)); got != "hello from A" {
		t.Fatalf("A content = %q, want %q", got, "hello from A")
	}
	if x, err := s.GetXattr(ctx, metaA.ID, fileAttr.Ino, "user.origin"); err != nil || string(x) != "layerA" {
		t.Fatalf("A xattr = (%q, %v), want (layerA, nil)", x, err)
	}
	if _, err := s.Lookup(ctx, metaA.ID, dirAttr.Ino, "only_b.txt"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("A Lookup(only_b.txt) = %v, want ErrNotFound", err)
	}

	if got := string(readAllFile(t, s, metaB.ID, fileAttr.Ino)); got != "mutated in B" {
		t.Fatalf("B content = %q, want %q", got, "mutated in B")
	}
	if x, err := s.GetXattr(ctx, metaB.ID, fileAttr.Ino, "user.origin"); err != nil || string(x) != "layerB" {
		t.Fatalf("B xattr = (%q, %v), want (layerB, nil)", x, err)
	}
	if _, err := s.Lookup(ctx, metaB.ID, dirAttr.Ino, "only_c.txt"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("B Lookup(only_c.txt) = %v, want ErrNotFound", err)
	}

	if _, err := s.Lookup(ctx, metaC.ID, dirAttr.Ino, "hello.txt"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("C Lookup(hello.txt) = %v, want ErrNotFound", err)
	}
	if _, err := s.Lookup(ctx, metaC.ID, dirAttr.Ino, "only_c.txt"); err != nil {
		t.Fatalf("C Lookup(only_c.txt) error = %v", err)
	}

	for _, id := range []layer.LayerID{metaA.ID, metaB.ID, metaC.ID} {
		if err := s.Delete(ctx, id); err != nil {
			t.Fatalf("Delete(%s) error = %v", id, err)
		}
	}
	env.assertAllEmpty(t)
}

func TestInPlaceMutationNoRowGrowth(t *testing.T) {
	env := newTestEnv(t, 0, 0)
	ctx := context.Background()
	s := env.store

	meta, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	f, err := s.CreateFile(ctx, meta.ID, layer.RootIno, "mut.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile() error = %v", err)
	}
	if _, err := s.WriteAt(ctx, meta.ID, f.Ino, []byte("initial"), 0); err != nil {
		t.Fatalf("initial WriteAt() error = %v", err)
	}

	baseline := env.counts(t)
	for i := range 50 {
		payload := fmt.Appendf(nil, "payload-iteration-%03d", i)
		if _, err := s.WriteAt(ctx, meta.ID, f.Ino, payload, 0); err != nil {
			t.Fatalf("WriteAt iter %d error = %v", i, err)
		}
		mode := uint32(0o600 + (i % 0o77))
		if _, err := s.SetAttr(ctx, meta.ID, f.Ino, layer.SetAttrInput{Mode: &mode}); err != nil {
			t.Fatalf("SetAttr iter %d error = %v", i, err)
		}
		if err := s.SetXattr(ctx, meta.ID, f.Ino, "user.iter", fmt.Appendf(nil, "%d", i)); err != nil {
			t.Fatalf("SetXattr iter %d error = %v", i, err)
		}
	}

	after := env.counts(t)
	if after.inodeTreeNodes != baseline.inodeTreeNodes {
		t.Fatalf("in-place mutation grew inode_tree_nodes: %d -> %d", baseline.inodeTreeNodes, after.inodeTreeNodes)
	}
	if after.inodes != baseline.inodes {
		t.Fatalf("in-place mutation grew inodes: %d -> %d", baseline.inodes, after.inodes)
	}

	if _, err := s.Seal(ctx, meta.ID); err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	clone, err := s.Clone(ctx, meta.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	if _, err := s.WriteAt(ctx, clone.ID, f.Ino, []byte("first-cow"), 0); err != nil {
		t.Fatalf("first CoW WriteAt() error = %v", err)
	}
	cloneBaseline := env.counts(t)
	for i := range 50 {
		if _, err := s.WriteAt(ctx, clone.ID, f.Ino, fmt.Appendf(nil, "clone-iter-%03d", i), 0); err != nil {
			t.Fatalf("clone WriteAt iter %d error = %v", i, err)
		}
		uid := uint32(1000 + i)
		if _, err := s.SetAttr(ctx, clone.ID, f.Ino, layer.SetAttrInput{UID: &uid}); err != nil {
			t.Fatalf("clone SetAttr iter %d error = %v", i, err)
		}
	}
	cloneAfter := env.counts(t)
	if cloneAfter.inodeTreeNodes != cloneBaseline.inodeTreeNodes {
		t.Fatalf("clone in-place mutation grew inode_tree_nodes: %d -> %d", cloneBaseline.inodeTreeNodes, cloneAfter.inodeTreeNodes)
	}
	if cloneAfter.inodes != cloneBaseline.inodes {
		t.Fatalf("clone in-place mutation grew inodes: %d -> %d", cloneBaseline.inodes, cloneAfter.inodes)
	}

	if err := s.Delete(ctx, meta.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	if err := s.Delete(ctx, clone.ID); err != nil {
		t.Fatalf("Delete(clone) error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestSealObjectPacking(t *testing.T) {
	const chunkSize int64 = 64 << 10

	t.Run("pack_50_small_files_and_clone_incremental_pack", func(t *testing.T) {
		env := newTestEnv(t, chunkSize, chunkSize)
		ctx := context.Background()
		s := env.store

		metaA, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create(A) error = %v", err)
		}

		const numFilesA = 50
		const fileSizeA = 4 << 10
		inosA := make([]layer.Ino, numFilesA)
		dataA := make([][]byte, numFilesA)
		for i := range numFilesA {
			a, err := s.CreateFile(ctx, metaA.ID, layer.RootIno, fmt.Sprintf("f-%03d.bin", i), layer.CreateMeta{Mode: 0o644})
			if err != nil {
				t.Fatalf("CreateFile(%d) error = %v", i, err)
			}
			inosA[i] = a.Ino
			dataA[i] = deterministicBytes(fmt.Sprintf("A-%d", i), fileSizeA)
			if _, err := s.WriteAt(ctx, metaA.ID, a.Ino, dataA[i], 0); err != nil {
				t.Fatalf("WriteAt(%d) error = %v", i, err)
			}
		}

		oldObjsA := env.listObjectStoreObjects(t)
		if len(oldObjsA) != numFilesA {
			t.Fatalf("before Seal(A) object count = %d, want %d", len(oldObjsA), numFilesA)
		}

		if _, err := s.Seal(ctx, metaA.ID); err != nil {
			t.Fatalf("Seal(A) error = %v", err)
		}

		for oldKey := range oldObjsA {
			if _, err := env.objects.Stat(ctx, oldKey); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("old object %s still present after Seal(A): err = %v", oldKey, err)
			}
		}

		packedObjsA := env.listObjectStoreObjects(t)
		if len(packedObjsA) != 4 {
			t.Fatalf("after Seal(A) packed object count = %d, want 4 (%+v)", len(packedObjsA), packedObjsA)
		}
		var sizesA []int64
		for _, sz := range packedObjsA {
			sizesA = append(sizesA, sz)
		}
		slices.Sort(sizesA)
		wantSizesA := []int64{8 << 10, 64 << 10, 64 << 10, 64 << 10}
		if !slices.Equal(sizesA, wantSizesA) {
			t.Fatalf("packed object sizes = %v, want %v", sizesA, wantSizesA)
		}

		cA := env.counts(t)
		if cA.dirtyFiles != 0 || cA.createdObjects != 0 {
			t.Fatalf("after Seal(A) dirty_files=%d created_objects=%d, want 0, 0", cA.dirtyFiles, cA.createdObjects)
		}

		for i := range numFilesA {
			got := readAllFile(t, s, metaA.ID, inosA[i])
			if !bytes.Equal(got, dataA[i]) {
				t.Fatalf("file %d content mismatch after Seal(A)", i)
			}
		}

		metaB, err := s.Clone(ctx, metaA.ID)
		if err != nil {
			t.Fatalf("Clone(A)->B error = %v", err)
		}

		const numSmallB = 10
		const smallSizeB = 2 << 10
		inosB := make([]layer.Ino, numSmallB)
		dataB := make([][]byte, numSmallB)
		for i := range numSmallB {
			a, err := s.CreateFile(ctx, metaB.ID, layer.RootIno, fmt.Sprintf("b-small-%02d.bin", i), layer.CreateMeta{Mode: 0o644})
			if err != nil {
				t.Fatalf("CreateFile(B small %d) error = %v", i, err)
			}
			inosB[i] = a.Ino
			dataB[i] = deterministicBytes(fmt.Sprintf("B-small-%d", i), smallSizeB)
			if _, err := s.WriteAt(ctx, metaB.ID, a.Ino, dataB[i], 0); err != nil {
				t.Fatalf("WriteAt(B small %d) error = %v", i, err)
			}
		}

		fullAttrB, err := s.CreateFile(ctx, metaB.ID, layer.RootIno, "b-full-64k.bin", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(B full) error = %v", err)
		}
		fullDataB := deterministicBytes("B-full-64k", int(chunkSize))
		if _, err := s.WriteAt(ctx, metaB.ID, fullAttrB.Ino, fullDataB, 0); err != nil {
			t.Fatalf("WriteAt(B full) error = %v", err)
		}

		var fullObjKeyB string
		if err := env.pool.QueryRow(ctx,
			`SELECT object_keys[1] FROM layer.inodes WHERE ino = $1 ORDER BY id DESC LIMIT 1`,
			int64(fullAttrB.Ino),
		).Scan(&fullObjKeyB); err != nil {
			t.Fatalf("query full object key: %v", err)
		}
		if fullObjKeyB == "" {
			t.Fatalf("expected non-empty full object key before Seal(B)")
		}

		if _, err := s.Seal(ctx, metaB.ID); err != nil {
			t.Fatalf("Seal(B) error = %v", err)
		}

		objsAfterB := env.listObjectStoreObjects(t)
		for k, sz := range packedObjsA {
			if gotSz, ok := objsAfterB[k]; !ok || gotSz != sz {
				t.Fatalf("A packed object %s altered after Seal(B): got (%d, %v), want (%d, true)", k, gotSz, ok, sz)
			}
		}

		var fullObjKeyAfter string
		if err := env.pool.QueryRow(ctx,
			`SELECT object_keys[1] FROM layer.inodes WHERE ino = $1 ORDER BY id DESC LIMIT 1`,
			int64(fullAttrB.Ino),
		).Scan(&fullObjKeyAfter); err != nil {
			t.Fatalf("query full object key after Seal(B): %v", err)
		}
		if fullObjKeyAfter != fullObjKeyB {
			t.Fatalf("full 64KiB object was rewritten: before=%s after=%s", fullObjKeyB, fullObjKeyAfter)
		}

		if len(objsAfterB) != 6 {
			t.Fatalf("after Seal(B) total objects = %d, want 6 (%+v)", len(objsAfterB), objsAfterB)
		}

		cB := env.counts(t)
		if cB.dirtyFiles != 0 || cB.createdObjects != 0 {
			t.Fatalf("after Seal(B) dirty_files=%d created_objects=%d, want 0, 0", cB.dirtyFiles, cB.createdObjects)
		}

		for i := range numFilesA {
			if got := readAllFile(t, s, metaB.ID, inosA[i]); !bytes.Equal(got, dataA[i]) {
				t.Fatalf("B inherited file %d mismatch", i)
			}
		}
		for i := range numSmallB {
			if got := readAllFile(t, s, metaB.ID, inosB[i]); !bytes.Equal(got, dataB[i]) {
				t.Fatalf("B small file %d mismatch", i)
			}
		}
		if got := readAllFile(t, s, metaB.ID, fullAttrB.Ino); !bytes.Equal(got, fullDataB) {
			t.Fatalf("B full 64KiB file mismatch")
		}

		if err := s.Delete(ctx, metaA.ID); err != nil {
			t.Fatalf("Delete(A) error = %v", err)
		}
		if err := s.Delete(ctx, metaB.ID); err != nil {
			t.Fatalf("Delete(B) error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("pack_files_straddling_64KiB_boundaries", func(t *testing.T) {
		env := newTestEnv(t, chunkSize, chunkSize)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		const nFiles = 30
		const size = 5 << 10
		inos := make([]layer.Ino, nFiles)
		expected := make([][]byte, nFiles)
		for i := range nFiles {
			a, err := s.CreateFile(ctx, meta.ID, layer.RootIno, fmt.Sprintf("straddle-%02d.bin", i), layer.CreateMeta{Mode: 0o644})
			if err != nil {
				t.Fatalf("CreateFile(%d) error = %v", i, err)
			}
			inos[i] = a.Ino
			expected[i] = deterministicBytes(fmt.Sprintf("straddle-%d", i), size)
			if _, err := s.WriteAt(ctx, meta.ID, a.Ino, expected[i], 0); err != nil {
				t.Fatalf("WriteAt(%d) error = %v", i, err)
			}
		}

		if _, err := s.Seal(ctx, meta.ID); err != nil {
			t.Fatalf("Seal() error = %v", err)
		}

		objs := env.listObjectStoreObjects(t)
		if len(objs) != 3 {
			t.Fatalf("straddle packed objects = %d, want 3 (%+v)", len(objs), objs)
		}
		for i := range nFiles {
			got := readAllFile(t, s, meta.ID, inos[i])
			if !bytes.Equal(got, expected[i]) {
				t.Fatalf("straddle file %d content mismatch", i)
			}
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("fragmented_single_file_compacts_to_one_extent", func(t *testing.T) {
		env := newTestEnv(t, chunkSize, chunkSize)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		f, err := s.CreateFile(ctx, meta.ID, layer.RootIno, "frag.bin", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile() error = %v", err)
		}

		model := deterministicBytes("frag-base", 16<<10)
		if _, err := s.WriteAt(ctx, meta.ID, f.Ino, model, 0); err != nil {
			t.Fatalf("WriteAt base error = %v", err)
		}

		patches := []struct {
			off  int64
			seed string
			len  int
		}{
			{1024, "p1", 2048},
			{2048, "p2", 4096},
			{8192, "p3", 3000},
			{0, "p4", 512},
			{12000, "p5", 4384},
		}
		for _, p := range patches {
			buf := deterministicBytes(p.seed, p.len)
			if _, err := s.WriteAt(ctx, meta.ID, f.Ino, buf, p.off); err != nil {
				t.Fatalf("WriteAt patch %s error = %v", p.seed, err)
			}
			copy(model[p.off:], buf)
		}

		oldObjs := env.listObjectStoreObjects(t)
		if len(oldObjs) < 2 {
			t.Fatalf("expected fragmented objects before Seal, got %d", len(oldObjs))
		}

		if _, err := s.Seal(ctx, meta.ID); err != nil {
			t.Fatalf("Seal() error = %v", err)
		}

		for oldKey := range oldObjs {
			if _, err := env.objects.Stat(ctx, oldKey); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("old fragment %s not deleted after Seal: err = %v", oldKey, err)
			}
		}

		objs := env.listObjectStoreObjects(t)
		if len(objs) != 1 {
			t.Fatalf("after Seal fragmented file object count = %d, want 1", len(objs))
		}
		for _, sz := range objs {
			if sz != int64(len(model)) {
				t.Fatalf("compacted object size = %d, want %d (dead bytes not reclaimed)", sz, len(model))
			}
		}

		var extentCount int
		if err := env.pool.QueryRow(ctx,
			`SELECT jsonb_array_length(extents) FROM layer.inodes WHERE ino = $1`,
			int64(f.Ino),
		).Scan(&extentCount); err != nil {
			t.Fatalf("query extent count: %v", err)
		}
		if extentCount != 1 {
			t.Fatalf("after Seal extent count = %d, want 1 contiguous FileExtent", extentCount)
		}

		if got := readAllFile(t, s, meta.ID, f.Ino); !bytes.Equal(got, model) {
			t.Fatalf("compacted file content mismatch")
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("sealing_crash_recovery", func(t *testing.T) {
		env := newTestEnv(t, chunkSize, chunkSize)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		const nFiles = 6
		inos := make([]layer.Ino, nFiles)
		expected := make([][]byte, nFiles)
		for i := range nFiles {
			a, err := s.CreateFile(ctx, meta.ID, layer.RootIno, fmt.Sprintf("rec-%d.bin", i), layer.CreateMeta{Mode: 0o644})
			if err != nil {
				t.Fatalf("CreateFile(%d) error = %v", i, err)
			}
			inos[i] = a.Ino
			expected[i] = deterministicBytes(fmt.Sprintf("rec-%d", i), 2048)
			if _, err := s.WriteAt(ctx, meta.ID, a.Ino, expected[i], 0); err != nil {
				t.Fatalf("WriteAt(%d) error = %v", i, err)
			}
		}
		oldObjs := env.listObjectStoreObjects(t)

		if _, err := env.pool.Exec(ctx, `UPDATE layer.layers SET state = 'sealing' WHERE id = $1`, string(meta.ID)); err != nil {
			t.Fatalf("simulate sealing state: %v", err)
		}

		if _, err := s.WriteAt(ctx, meta.ID, inos[0], []byte("nope"), 0); !errors.Is(err, layer.ErrReadOnly) {
			t.Fatalf("WriteAt on sealing layer = %v, want ErrReadOnly", err)
		}

		sealed, err := s.Seal(ctx, meta.ID)
		if err != nil {
			t.Fatalf("recovery Seal() error = %v", err)
		}
		if sealed.State != layer.StateSealed || sealed.SealedAt == nil {
			t.Fatalf("recovery Seal() meta = %+v, want sealed", sealed)
		}
		for k := range oldObjs {
			if _, err := env.objects.Stat(ctx, k); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("old object %s not deleted after recovery Seal: err = %v", k, err)
			}
		}
		if objs := env.listObjectStoreObjects(t); len(objs) != 1 {
			t.Fatalf("expected 1 packed object after recovery Seal, got %d", len(objs))
		}
		c := env.counts(t)
		if c.dirtyFiles != 0 || c.createdObjects != 0 {
			t.Fatalf("tracking tables not cleared after recovery Seal: dirty=%d created=%d", c.dirtyFiles, c.createdObjects)
		}
		for i := range nFiles {
			if got := readAllFile(t, s, meta.ID, inos[i]); !bytes.Equal(got, expected[i]) {
				t.Fatalf("file %d mismatch after recovery Seal", i)
			}
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		env.assertAllEmpty(t)
	})
}

func TestScopedReclamationAndZeroLeak(t *testing.T) {
	const chunkSize int64 = 64 << 10
	env := newTestEnv(t, chunkSize, chunkSize)
	ctx := context.Background()
	s := env.store

	metaA, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create(A) error = %v", err)
	}
	fExclusive, err := s.CreateFile(ctx, metaA.ID, layer.RootIno, "a-only.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(a-only) error = %v", err)
	}
	fShared, err := s.CreateFile(ctx, metaA.ID, layer.RootIno, "shared.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(shared) error = %v", err)
	}
	dataAOnly := deterministicBytes("a-only", int(chunkSize))
	dataShared := deterministicBytes("shared", int(chunkSize))
	if _, err := s.WriteAt(ctx, metaA.ID, fExclusive.Ino, dataAOnly, 0); err != nil {
		t.Fatalf("WriteAt(a-only) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, metaA.ID, fShared.Ino, dataShared, 0); err != nil {
		t.Fatalf("WriteAt(shared) error = %v", err)
	}
	if _, err := s.Seal(ctx, metaA.ID); err != nil {
		t.Fatalf("Seal(A) error = %v", err)
	}

	var keyAOnly, keyShared string
	if err := env.pool.QueryRow(ctx, `SELECT object_keys[1] FROM layer.inodes WHERE ino = $1`, int64(fExclusive.Ino)).Scan(&keyAOnly); err != nil {
		t.Fatalf("query keyAOnly: %v", err)
	}
	if err := env.pool.QueryRow(ctx, `SELECT object_keys[1] FROM layer.inodes WHERE ino = $1`, int64(fShared.Ino)).Scan(&keyShared); err != nil {
		t.Fatalf("query keyShared: %v", err)
	}

	metaB, err := s.Clone(ctx, metaA.ID)
	if err != nil {
		t.Fatalf("Clone(A)->B error = %v", err)
	}
	if err := s.Unlink(ctx, metaB.ID, layer.RootIno, "a-only.bin"); err != nil {
		t.Fatalf("Unlink(B a-only) error = %v", err)
	}
	fBOnly, err := s.CreateFile(ctx, metaB.ID, layer.RootIno, "b-only.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(b-only) error = %v", err)
	}
	dataBOnly := deterministicBytes("b-only", 12<<10)
	if _, err := s.WriteAt(ctx, metaB.ID, fBOnly.Ino, dataBOnly, 0); err != nil {
		t.Fatalf("WriteAt(b-only) error = %v", err)
	}
	if _, err := s.Seal(ctx, metaB.ID); err != nil {
		t.Fatalf("Seal(B) error = %v", err)
	}

	strayExts, err := env.objects.Put(ctx, bytes.NewReader([]byte("crash-leftover-garbage")))
	if err != nil || len(strayExts) != 1 {
		t.Fatalf("Put stray object = (%+v, %v)", strayExts, err)
	}
	strayKey := strayExts[0].Key
	if _, err := env.pool.Exec(ctx,
		`INSERT INTO layer.pending_object_deletes (object_key, created_at_ns) VALUES ($1, $2)`,
		string(strayKey), time.Now().UnixNano(),
	); err != nil {
		t.Fatalf("insert pending_object_deletes: %v", err)
	}

	if err := s.Delete(ctx, metaA.ID); err != nil {
		t.Fatalf("Delete(A) error = %v", err)
	}
	if _, err := env.objects.Stat(ctx, objectstore.ObjectKey(keyAOnly)); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("A-exclusive object %s still exists after Delete(A): err = %v", keyAOnly, err)
	}
	if _, err := env.objects.Stat(ctx, strayKey); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("pending crash-leftover object %s was not swept on Delete(A): err = %v", strayKey, err)
	}
	if _, err := env.objects.Stat(ctx, objectstore.ObjectKey(keyShared)); err != nil {
		t.Fatalf("shared object %s damaged by Delete(A): err = %v", keyShared, err)
	}
	if got := readAllFile(t, s, metaB.ID, fShared.Ino); !bytes.Equal(got, dataShared) {
		t.Fatalf("B shared file unreadable after Delete(A)")
	}
	if got := readAllFile(t, s, metaB.ID, fBOnly.Ino); !bytes.Equal(got, dataBOnly) {
		t.Fatalf("B exclusive file unreadable after Delete(A)")
	}

	if err := s.Delete(ctx, metaB.ID); err != nil {
		t.Fatalf("Delete(B) error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestPOSIXSemantics(t *testing.T) {
	t.Run("hardlinks_and_unlink_reclamation", func(t *testing.T) {
		env := newTestEnv(t, 0, 0)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		dir, err := s.Mkdir(ctx, meta.ID, layer.RootIno, "d", layer.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("Mkdir() error = %v", err)
		}

		if _, err := s.Link(ctx, meta.ID, layer.RootIno, "d-link", dir.Ino); !errors.Is(err, layer.ErrIsDir) {
			t.Fatalf("Link(dir) = %v, want ErrIsDir", err)
		}

		if err := s.Unlink(ctx, meta.ID, layer.RootIno, "d"); !errors.Is(err, layer.ErrIsDir) {
			t.Fatalf("Unlink(dir) = %v, want ErrIsDir", err)
		}

		f, err := s.CreateFile(ctx, meta.ID, layer.RootIno, "a.txt", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile() error = %v", err)
		}
		if _, err := s.WriteAt(ctx, meta.ID, f.Ino, []byte("v1"), 0); err != nil {
			t.Fatalf("WriteAt() error = %v", err)
		}
		linked, err := s.Link(ctx, meta.ID, dir.Ino, "b.txt", f.Ino)
		if err != nil {
			t.Fatalf("Link() error = %v", err)
		}
		if linked.Ino != f.Ino || linked.Nlink != 2 {
			t.Fatalf("Link() attr = %+v, want ino=%d nlink=2", linked, f.Ino)
		}

		if _, err := s.WriteAt(ctx, meta.ID, linked.Ino, []byte("v2-updated"), 0); err != nil {
			t.Fatalf("WriteAt() error = %v", err)
		}
		la, err := s.Lookup(ctx, meta.ID, layer.RootIno, "a.txt")
		if err != nil || la.Ino != f.Ino || la.Nlink != 2 || la.Size != 10 {
			t.Fatalf("Lookup(a.txt) = (%+v, %v)", la, err)
		}
		if got := string(readAllFile(t, s, meta.ID, la.Ino)); got != "v2-updated" {
			t.Fatalf("read via a.txt = %q, want v2-updated", got)
		}

		if _, err := s.Seal(ctx, meta.ID); err != nil {
			t.Fatalf("Seal() error = %v", err)
		}
		clone, err := s.Clone(ctx, meta.ID)
		if err != nil {
			t.Fatalf("Clone() error = %v", err)
		}

		if err := s.Unlink(ctx, clone.ID, layer.RootIno, "a.txt"); err != nil {
			t.Fatalf("Unlink(clone a.txt) error = %v", err)
		}
		lb, err := s.Lookup(ctx, clone.ID, dir.Ino, "b.txt")
		if err != nil || lb.Nlink != 1 {
			t.Fatalf("clone Lookup(b.txt) = (%+v, %v), want nlink=1", lb, err)
		}
		if got := string(readAllFile(t, s, clone.ID, lb.Ino)); got != "v2-updated" {
			t.Fatalf("clone read b.txt = %q", got)
		}

		baseA, err := s.Lookup(ctx, meta.ID, layer.RootIno, "a.txt")
		if err != nil || baseA.Nlink != 2 {
			t.Fatalf("base Lookup(a.txt) = (%+v, %v), want nlink=2", baseA, err)
		}

		if err := s.Unlink(ctx, clone.ID, dir.Ino, "b.txt"); err != nil {
			t.Fatalf("Unlink(clone b.txt) error = %v", err)
		}
		if _, err := s.GetAttr(ctx, clone.ID, f.Ino); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("clone GetAttr after last unlink = %v, want ErrNotFound", err)
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete(base) error = %v", err)
		}
		if objs := env.listObjectStoreObjects(t); len(objs) != 0 {
			t.Fatalf("expected 0 objects after unlinking in clone and deleting base, got %d", len(objs))
		}
		if err := s.Delete(ctx, clone.ID); err != nil {
			t.Fatalf("Delete(clone) error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("mkdir_rmdir_and_rename_matrix", func(t *testing.T) {
		env := newTestEnv(t, 0, 0)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		rootAttr, err := s.GetAttr(ctx, meta.ID, layer.RootIno)
		if err != nil || rootAttr.Nlink != 2 {
			t.Fatalf("initial root attr = (%+v, %v), want nlink=2", rootAttr, err)
		}

		d1, err := s.Mkdir(ctx, meta.ID, layer.RootIno, "d1", layer.CreateMeta{Mode: 0o755})
		if err != nil || d1.Nlink != 2 {
			t.Fatalf("Mkdir(d1) = (%+v, %v), want nlink=2", d1, err)
		}
		d2, err := s.Mkdir(ctx, meta.ID, layer.RootIno, "d2", layer.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("Mkdir(d2) error = %v", err)
		}
		rootAttr, _ = s.GetAttr(ctx, meta.ID, layer.RootIno)
		if rootAttr.Nlink != 4 {
			t.Fatalf("root nlink after 2 Mkdir = %d, want 4", rootAttr.Nlink)
		}

		sub, err := s.Mkdir(ctx, meta.ID, d1.Ino, "sub", layer.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("Mkdir(d1/sub) error = %v", err)
		}
		f1, err := s.CreateFile(ctx, meta.ID, sub.Ino, "f1", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(d1/sub/f1) error = %v", err)
		}
		if _, err := s.WriteAt(ctx, meta.ID, f1.Ino, []byte("sub-file"), 0); err != nil {
			t.Fatalf("WriteAt(f1) error = %v", err)
		}

		if err := s.Rmdir(ctx, meta.ID, d1.Ino, "sub"); !errors.Is(err, layer.ErrNotEmpty) {
			t.Fatalf("Rmdir(non-empty) = %v, want ErrNotEmpty", err)
		}
		if err := s.Rmdir(ctx, meta.ID, sub.Ino, "f1"); !errors.Is(err, layer.ErrNotDir) {
			t.Fatalf("Rmdir(file) = %v, want ErrNotDir", err)
		}

		if err := s.Rename(ctx, meta.ID, sub.Ino, "f1", sub.Ino, "f1"); err != nil {
			t.Fatalf("same-path Rename error = %v", err)
		}

		if _, err := s.Link(ctx, meta.ID, sub.Ino, "f1-hl", f1.Ino); err != nil {
			t.Fatalf("Link(f1-hl) error = %v", err)
		}
		if err := s.Rename(ctx, meta.ID, sub.Ino, "f1", sub.Ino, "f1-hl"); err != nil {
			t.Fatalf("hardlink Rename error = %v", err)
		}
		if a1, err := s.Lookup(ctx, meta.ID, sub.Ino, "f1"); err != nil || a1.Nlink != 2 {
			t.Fatalf("after same-inode Rename, f1 = (%+v, %v), want still present with nlink=2", a1, err)
		}
		if a2, err := s.Lookup(ctx, meta.ID, sub.Ino, "f1-hl"); err != nil || a2.Ino != f1.Ino {
			t.Fatalf("after same-inode Rename, f1-hl = (%+v, %v), want present", a2, err)
		}

		if err := s.Rename(ctx, meta.ID, layer.RootIno, "d1", sub.Ino, "loop"); !errors.Is(err, layer.ErrInvalidInput) {
			t.Fatalf("Rename dir into descendant = %v, want ErrInvalidInput", err)
		}
		if err := s.Rename(ctx, meta.ID, layer.RootIno, "d1", d1.Ino, "self"); !errors.Is(err, layer.ErrInvalidInput) {
			t.Fatalf("Rename dir into self = %v, want ErrInvalidInput", err)
		}

		if err := s.Rename(ctx, meta.ID, sub.Ino, "f1", layer.RootIno, "d2"); !errors.Is(err, layer.ErrIsDir) {
			t.Fatalf("Rename file over dir = %v, want ErrIsDir", err)
		}
		if err := s.Rename(ctx, meta.ID, layer.RootIno, "d2", sub.Ino, "f1"); !errors.Is(err, layer.ErrNotDir) {
			t.Fatalf("Rename dir over file = %v, want ErrNotDir", err)
		}
		if err := s.Rename(ctx, meta.ID, layer.RootIno, "d2", layer.RootIno, "d1"); !errors.Is(err, layer.ErrNotEmpty) {
			t.Fatalf("Rename dir over non-empty dir = %v, want ErrNotEmpty", err)
		}

		if err := s.Rename(ctx, meta.ID, d1.Ino, "sub", d2.Ino, "moved-sub"); err != nil {
			t.Fatalf("cross-dir Rename dir error = %v", err)
		}
		d1Attr, _ := s.GetAttr(ctx, meta.ID, d1.Ino)
		d2Attr, _ := s.GetAttr(ctx, meta.ID, d2.Ino)
		if d1Attr.Nlink != 2 || d2Attr.Nlink != 3 {
			t.Fatalf("after cross-dir dir move: d1.nlink=%d (want 2), d2.nlink=%d (want 3)", d1Attr.Nlink, d2Attr.Nlink)
		}

		parentAttr, err := s.ResolvePath(ctx, meta.ID, "/d2/moved-sub/..", true)
		if err != nil || parentAttr.Ino != d2.Ino {
			t.Fatalf("ResolvePath(/d2/moved-sub/..) = (%+v, %v), want d2(%d)", parentAttr, err, d2.Ino)
		}

		if err := s.Rename(ctx, meta.ID, d2.Ino, "moved-sub", layer.RootIno, "d1"); err != nil {
			t.Fatalf("Rename dir over empty dir error = %v", err)
		}
		rootAttr, _ = s.GetAttr(ctx, meta.ID, layer.RootIno)
		d2Attr, _ = s.GetAttr(ctx, meta.ID, d2.Ino)
		if rootAttr.Nlink != 4 || d2Attr.Nlink != 2 {
			t.Fatalf("after overwrite empty dir: root.nlink=%d (want 4), d2.nlink=%d (want 2)", rootAttr.Nlink, d2Attr.Nlink)
		}
		if _, err := s.GetAttr(ctx, meta.ID, d1.Ino); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("overwritten empty dir d1 still exists: err = %v", err)
		}

		victim, err := s.CreateFile(ctx, meta.ID, d2.Ino, "victim.txt", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(victim) error = %v", err)
		}
		if _, err := s.WriteAt(ctx, meta.ID, victim.Ino, []byte("victim-payload"), 0); err != nil {
			t.Fatalf("WriteAt(victim) error = %v", err)
		}
		var victimKey string
		if err := env.pool.QueryRow(ctx, `SELECT object_keys[1] FROM layer.inodes WHERE ino = $1`, int64(victim.Ino)).Scan(&victimKey); err != nil {
			t.Fatalf("query victim key: %v", err)
		}
		if err := s.Rename(ctx, meta.ID, sub.Ino, "f1", d2.Ino, "victim.txt"); err != nil {
			t.Fatalf("Rename file over victim error = %v", err)
		}
		if _, err := env.objects.Stat(ctx, objectstore.ObjectKey(victimKey)); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("overwritten file's object %s was not deleted: err = %v", victimKey, err)
		}
		if _, err := s.GetAttr(ctx, meta.ID, victim.Ino); !errors.Is(err, layer.ErrNotFound) {
			t.Fatalf("overwritten victim inode still exists: err = %v", err)
		}

		e1, err := s.Mkdir(ctx, meta.ID, d2.Ino, "e1", layer.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("Mkdir(e1) error = %v", err)
		}
		_, err = s.Mkdir(ctx, meta.ID, d2.Ino, "e2", layer.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("Mkdir(e2) error = %v", err)
		}
		if err := s.Rename(ctx, meta.ID, d2.Ino, "e1", d2.Ino, "e2"); err != nil {
			t.Fatalf("same-dir Rename over empty dir error = %v", err)
		}
		d2Attr, _ = s.GetAttr(ctx, meta.ID, d2.Ino)
		if d2Attr.Nlink != 3 {
			t.Fatalf("d2.nlink after same-dir overwrite empty dir = %d, want 3", d2Attr.Nlink)
		}
		gotE2, err := s.Lookup(ctx, meta.ID, d2.Ino, "e2")
		if err != nil || gotE2.Ino != e1.Ino {
			t.Fatalf("Lookup(e2) = (%+v, %v), want e1(%d)", gotE2, err, e1.Ino)
		}

		if err := s.Rmdir(ctx, meta.ID, d2.Ino, "e2"); err != nil {
			t.Fatalf("Rmdir(e2) error = %v", err)
		}
		d2Attr, _ = s.GetAttr(ctx, meta.ID, d2.Ino)
		if d2Attr.Nlink != 2 {
			t.Fatalf("d2.nlink after Rmdir(e2) = %d, want 2", d2Attr.Nlink)
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("symlinks_and_resolve_path", func(t *testing.T) {
		env := newTestEnv(t, 0, 0)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		dirA, _ := s.Mkdir(ctx, meta.ID, layer.RootIno, "a", layer.CreateMeta{Mode: 0o755})
		dirB, _ := s.Mkdir(ctx, meta.ID, dirA.Ino, "b", layer.CreateMeta{Mode: 0o755})
		targetFile, _ := s.CreateFile(ctx, meta.ID, dirB.Ino, "file.txt", layer.CreateMeta{Mode: 0o644})

		relLink, err := s.Symlink(ctx, meta.ID, dirA.Ino, "rel", "b/file.txt", layer.CreateMeta{Mode: 0o777})
		if err != nil {
			t.Fatalf("Symlink(rel) error = %v", err)
		}
		absLink, err := s.Symlink(ctx, meta.ID, layer.RootIno, "abs", "/a/rel", layer.CreateMeta{Mode: 0o777})
		if err != nil {
			t.Fatalf("Symlink(abs) error = %v", err)
		}
		dirLink, err := s.Symlink(ctx, meta.ID, layer.RootIno, "dirlink", "a/./b/../b", layer.CreateMeta{Mode: 0o777})
		if err != nil {
			t.Fatalf("Symlink(dirlink) error = %v", err)
		}

		gotTarget, err := s.ReadLink(ctx, meta.ID, relLink.Ino)
		if err != nil || gotTarget != "b/file.txt" {
			t.Fatalf("ReadLink(rel) = (%q, %v), want (b/file.txt, nil)", gotTarget, err)
		}
		if _, err := s.ReadLink(ctx, meta.ID, targetFile.Ino); !errors.Is(err, layer.ErrNotSymlink) {
			t.Fatalf("ReadLink(regular) = %v, want ErrNotSymlink", err)
		}

		if r, err := s.ResolvePath(ctx, meta.ID, "///..///./a//b/../b/file.txt", true); err != nil || r.Ino != targetFile.Ino {
			t.Fatalf("ResolvePath complex = (%+v, %v), want %d", r, err, targetFile.Ino)
		}

		if r, err := s.ResolvePath(ctx, meta.ID, "/abs", false); err != nil || r.Ino != absLink.Ino {
			t.Fatalf("ResolvePath(/abs, false) = (%+v, %v), want %d", r, err, absLink.Ino)
		}
		if r, err := s.ResolvePath(ctx, meta.ID, "/abs", true); err != nil || r.Ino != targetFile.Ino {
			t.Fatalf("ResolvePath(/abs, true) = (%+v, %v), want %d", r, err, targetFile.Ino)
		}

		if r, err := s.ResolvePath(ctx, meta.ID, "/dirlink/file.txt", true); err != nil || r.Ino != targetFile.Ino {
			t.Fatalf("ResolvePath(/dirlink/file.txt) = (%+v, %v), want %d", r, err, targetFile.Ino)
		}
		if r, err := s.ResolvePath(ctx, meta.ID, "/dirlink/", false); err != nil || r.Ino != dirB.Ino {
			t.Fatalf("ResolvePath(/dirlink/, false) = (%+v, %v), want dirB(%d) (link=%d)", r, err, dirB.Ino, dirLink.Ino)
		}
		if _, err := s.ResolvePath(ctx, meta.ID, "/abs/", false); !errors.Is(err, layer.ErrNotDir) {
			t.Fatalf("ResolvePath(/abs/) on file symlink = %v, want ErrNotDir", err)
		}

		if _, err := s.Symlink(ctx, meta.ID, layer.RootIno, "loop1", "/loop2", layer.CreateMeta{Mode: 0o777}); err != nil {
			t.Fatalf("Symlink(loop1) error = %v", err)
		}
		if _, err := s.Symlink(ctx, meta.ID, layer.RootIno, "loop2", "/loop1", layer.CreateMeta{Mode: 0o777}); err != nil {
			t.Fatalf("Symlink(loop2) error = %v", err)
		}
		if _, err := s.ResolvePath(ctx, meta.ID, "/loop1", true); !errors.Is(err, layer.ErrLoop) {
			t.Fatalf("ResolvePath(/loop1) = %v, want ErrLoop", err)
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("mknod_special_files", func(t *testing.T) {
		env := newTestEnv(t, 0, 0)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}

		cases := []struct {
			name string
			kind layer.Kind
			rdev uint64
		}{
			{"pipe", layer.KindFIFO, 0},
			{"tty", layer.KindChar, (5 << 8) | 1},
			{"sda", layer.KindBlock, (8 << 8) | 0},
			{"sock", layer.KindSocket, 0},
		}
		for _, tc := range cases {
			a, err := s.Mknod(ctx, meta.ID, layer.RootIno, tc.name, tc.kind, layer.CreateMeta{
				Mode: 0o660,
				UID:  100,
				GID:  200,
				Rdev: tc.rdev,
			})
			if err != nil {
				t.Fatalf("Mknod(%s) error = %v", tc.name, err)
			}
			if a.Kind != tc.kind || a.Rdev != tc.rdev || a.UID != 100 || a.GID != 200 {
				t.Fatalf("Mknod(%s) attr = %+v", tc.name, a)
			}
			if _, err := s.ReadAt(ctx, meta.ID, a.Ino, make([]byte, 1), 0); !errors.Is(err, layer.ErrNotRegular) {
				t.Fatalf("ReadAt(%s) = %v, want ErrNotRegular", tc.name, err)
			}
			if _, err := s.WriteAt(ctx, meta.ID, a.Ino, []byte("x"), 0); !errors.Is(err, layer.ErrNotRegular) {
				t.Fatalf("WriteAt(%s) = %v, want ErrNotRegular", tc.name, err)
			}
		}

		if _, err := s.Mknod(ctx, meta.ID, layer.RootIno, "bad", layer.KindRegular, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, layer.ErrInvalidInput) {
			t.Fatalf("Mknod(regular) = %v, want ErrInvalidInput", err)
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("xattr_binary_empty_sorted_and_cow", func(t *testing.T) {
		env := newTestEnv(t, 0, 0)
		ctx := context.Background()
		s := env.store

		metaA, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create(A) error = %v", err)
		}
		f, err := s.CreateFile(ctx, metaA.ID, layer.RootIno, "x.bin", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile() error = %v", err)
		}

		if _, err := s.GetXattr(ctx, metaA.ID, f.Ino, "user.missing"); !errors.Is(err, layer.ErrXattrNotFound) {
			t.Fatalf("GetXattr(missing) = %v, want ErrXattrNotFound", err)
		}
		if err := s.RemoveXattr(ctx, metaA.ID, f.Ino, "user.missing"); !errors.Is(err, layer.ErrXattrNotFound) {
			t.Fatalf("RemoveXattr(missing) = %v, want ErrXattrNotFound", err)
		}

		binVal := []byte{0x00, 0x01, 0xff, 0x00, 'a', 'b', 0xfe}
		if err := s.SetXattr(ctx, metaA.ID, f.Ino, "user.z", binVal); err != nil {
			t.Fatalf("SetXattr(user.z) error = %v", err)
		}
		if err := s.SetXattr(ctx, metaA.ID, f.Ino, "user.a", []byte{}); err != nil {
			t.Fatalf("SetXattr(user.a empty) error = %v", err)
		}
		if err := s.SetXattr(ctx, metaA.ID, f.Ino, "security.cap", []byte("cap")); err != nil {
			t.Fatalf("SetXattr(security.cap) error = %v", err)
		}

		gotBin, err := s.GetXattr(ctx, metaA.ID, f.Ino, "user.z")
		if err != nil || !bytes.Equal(gotBin, binVal) {
			t.Fatalf("GetXattr(user.z) = (%v, %v), want %v", gotBin, err, binVal)
		}
		gotEmpty, err := s.GetXattr(ctx, metaA.ID, f.Ino, "user.a")
		if err != nil || gotEmpty == nil || len(gotEmpty) != 0 {
			t.Fatalf("GetXattr(user.a) = (%#v, %v), want empty non-nil slice", gotEmpty, err)
		}
		names, err := s.ListXattr(ctx, metaA.ID, f.Ino)
		if err != nil || !slices.Equal(names, []string{"security.cap", "user.a", "user.z"}) {
			t.Fatalf("ListXattr() = (%v, %v)", names, err)
		}

		if _, err := s.Seal(ctx, metaA.ID); err != nil {
			t.Fatalf("Seal(A) error = %v", err)
		}
		metaB, err := s.Clone(ctx, metaA.ID)
		if err != nil {
			t.Fatalf("Clone(A)->B error = %v", err)
		}
		if err := s.RemoveXattr(ctx, metaB.ID, f.Ino, "user.a"); err != nil {
			t.Fatalf("RemoveXattr(B) error = %v", err)
		}
		if err := s.SetXattr(ctx, metaB.ID, f.Ino, "user.z", []byte("changed")); err != nil {
			t.Fatalf("SetXattr(B) error = %v", err)
		}

		namesB, err := s.ListXattr(ctx, metaB.ID, f.Ino)
		if err != nil || !slices.Equal(namesB, []string{"security.cap", "user.z"}) {
			t.Fatalf("B ListXattr() = (%v, %v)", namesB, err)
		}

		gotBinA, err := s.GetXattr(ctx, metaA.ID, f.Ino, "user.z")
		if err != nil || !bytes.Equal(gotBinA, binVal) {
			t.Fatalf("A GetXattr(user.z) altered: (%v, %v)", gotBinA, err)
		}
		namesA, err := s.ListXattr(ctx, metaA.ID, f.Ino)
		if err != nil || !slices.Equal(namesA, []string{"security.cap", "user.a", "user.z"}) {
			t.Fatalf("A ListXattr() altered: (%v, %v)", namesA, err)
		}

		if err := s.Delete(ctx, metaA.ID); err != nil {
			t.Fatalf("Delete(A) error = %v", err)
		}
		if err := s.Delete(ctx, metaB.ID); err != nil {
			t.Fatalf("Delete(B) error = %v", err)
		}
		env.assertAllEmpty(t)
	})

	t.Run("xattr_with_flags_and_name_too_long", func(t *testing.T) {
		env := newTestEnv(t, 0, 0)
		ctx := context.Background()
		s := env.store

		meta, err := s.Create(ctx)
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		f, err := s.CreateFile(ctx, meta.ID, layer.RootIno, "flags.txt", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile() error = %v", err)
		}

		longName := strings.Repeat("n", layer.MaxEntryNameLength+1)
		if _, err := s.CreateFile(ctx, meta.ID, layer.RootIno, longName, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, layer.ErrNameTooLong) || !errors.Is(err, layer.ErrInvalidInput) {
			t.Fatalf("CreateFile(longName) = %v, want ErrNameTooLong and ErrInvalidInput", err)
		}
		if _, err := s.ResolvePath(ctx, meta.ID, "/"+longName, true); !errors.Is(err, layer.ErrNameTooLong) || !errors.Is(err, layer.ErrInvalidInput) {
			t.Fatalf("ResolvePath(longName) = %v, want ErrNameTooLong and ErrInvalidInput", err)
		}

		if err := s.SetXattrWithFlags(ctx, meta.ID, f.Ino, "user.k", []byte("v"), 3); !errors.Is(err, layer.ErrInvalidInput) {
			t.Fatalf("SetXattrWithFlags(flags=3) = %v, want ErrInvalidInput", err)
		}
		if err := s.SetXattrWithFlags(ctx, meta.ID, f.Ino, "user.k", []byte("v"), -1); !errors.Is(err, layer.ErrInvalidInput) {
			t.Fatalf("SetXattrWithFlags(flags=-1) = %v, want ErrInvalidInput", err)
		}
		if err := s.SetXattrWithFlags(ctx, meta.ID, f.Ino, "user.k", []byte("v"), layer.XattrReplace); !errors.Is(err, layer.ErrXattrNotFound) {
			t.Fatalf("SetXattrWithFlags(replace missing) = %v, want ErrXattrNotFound", err)
		}
		if err := s.SetXattrWithFlags(ctx, meta.ID, f.Ino, "user.k", []byte("v1"), layer.XattrCreate); err != nil {
			t.Fatalf("SetXattrWithFlags(create new) error = %v", err)
		}
		if err := s.SetXattrWithFlags(ctx, meta.ID, f.Ino, "user.k", []byte("v2"), layer.XattrCreate); !errors.Is(err, layer.ErrAlreadyExists) {
			t.Fatalf("SetXattrWithFlags(create existing) = %v, want ErrAlreadyExists", err)
		}
		if err := s.SetXattrWithFlags(ctx, meta.ID, f.Ino, "user.k", []byte("v2"), layer.XattrReplace); err != nil {
			t.Fatalf("SetXattrWithFlags(replace existing) error = %v", err)
		}
		got, err := s.GetXattr(ctx, meta.ID, f.Ino, "user.k")
		if err != nil || string(got) != "v2" {
			t.Fatalf("GetXattr(user.k) = (%q, %v), want v2", string(got), err)
		}
		if err := s.SetXattrWithFlags(ctx, meta.ID, f.Ino, "user.k", []byte("v3"), 0); err != nil {
			t.Fatalf("SetXattrWithFlags(upsert existing) error = %v", err)
		}
		got, err = s.GetXattr(ctx, meta.ID, f.Ino, "user.k")
		if err != nil || string(got) != "v3" {
			t.Fatalf("GetXattr(user.k after upsert) = (%q, %v), want v3", string(got), err)
		}

		if err := s.Delete(ctx, meta.ID); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		env.assertAllEmpty(t)
	})
}

func TestRandomIOAndSparseFiles(t *testing.T) {
	const chunkSize int64 = 64 << 10
	env := newTestEnv(t, chunkSize, chunkSize)
	ctx := context.Background()
	s := env.store

	meta, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	f, err := s.CreateFile(ctx, meta.ID, layer.RootIno, "sparse.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile() error = %v", err)
	}

	model := make([]byte, 0)
	applyModelWrite := func(off int64, data []byte) {
		end := int(off) + len(data)
		if end > len(model) {
			grown := make([]byte, end)
			copy(grown, model)
			model = grown
		}
		copy(model[off:], data)
	}
	applyModelTruncate := func(sz int64) {
		if int(sz) < len(model) {
			model = model[:sz]
		} else if int(sz) > len(model) {
			grown := make([]byte, sz)
			copy(grown, model)
			model = grown
		}
	}

	w1 := deterministicBytes("w1", 200)
	if n, err := s.WriteAt(ctx, meta.ID, f.Ino, w1, 100); err != nil || n != len(w1) {
		t.Fatalf("WriteAt(100) = (%d, %v)", n, err)
	}
	applyModelWrite(100, w1)

	w2 := deterministicBytes("w2", 50)
	if _, err := s.WriteAt(ctx, meta.ID, f.Ino, w2, 150); err != nil {
		t.Fatalf("WriteAt(150) error = %v", err)
	}
	applyModelWrite(150, w2)

	w3 := deterministicBytes("w3", 30)
	if _, err := s.WriteAt(ctx, meta.ID, f.Ino, w3, 0); err != nil {
		t.Fatalf("WriteAt(0) error = %v", err)
	}
	applyModelWrite(0, w3)

	w4 := deterministicBytes("w4", 120)
	if _, err := s.WriteAt(ctx, meta.ID, f.Ino, w4, 120); err != nil {
		t.Fatalf("WriteAt(120) error = %v", err)
	}
	applyModelWrite(120, w4)

	if err := s.Truncate(ctx, meta.ID, f.Ino, 500); err != nil {
		t.Fatalf("Truncate(500) error = %v", err)
	}
	applyModelTruncate(500)

	if got := readAllFile(t, s, meta.ID, f.Ino); !bytes.Equal(got, model) {
		t.Fatalf("sparse file mismatch after expand")
	}

	buf := bytes.Repeat([]byte{0xAA}, 100)
	n, err := s.ReadAt(ctx, meta.ID, f.Ino, buf, 450)
	if n != 50 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(450, 100) = (%d, %v), want (50, io.EOF)", n, err)
	}
	if !bytes.Equal(buf[:n], model[450:]) {
		t.Fatalf("partial EOF bytes mismatch")
	}

	if n, err := s.ReadAt(ctx, meta.ID, f.Ino, make([]byte, 10), 500); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(500) = (%d, %v), want (0, io.EOF)", n, err)
	}
	if _, err := s.ReadAt(ctx, meta.ID, f.Ino, make([]byte, 10), -1); !errors.Is(err, layer.ErrOutOfRange) {
		t.Fatalf("ReadAt(-1) = %v, want ErrOutOfRange", err)
	}

	if err := s.Truncate(ctx, meta.ID, f.Ino, 180); err != nil {
		t.Fatalf("Truncate(180) error = %v", err)
	}
	applyModelTruncate(180)
	if got := readAllFile(t, s, meta.ID, f.Ino); !bytes.Equal(got, model) {
		t.Fatalf("file mismatch after shrink to 180")
	}

	oldObjs := env.listObjectStoreObjects(t)
	if len(oldObjs) == 0 {
		t.Fatalf("expected old objects before WriteFile")
	}
	bigPayload := deterministicBytes("writefile-150k", 150<<10)
	written, err := s.WriteFile(ctx, meta.ID, f.Ino, bytes.NewReader(bigPayload))
	if err != nil || written != int64(len(bigPayload)) {
		t.Fatalf("WriteFile(150KiB) = (%d, %v), want (%d, nil)", written, err, len(bigPayload))
	}
	for oldKey := range oldObjs {
		if _, err := env.objects.Stat(ctx, oldKey); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("old exclusive object %s not deleted after WriteFile: err = %v", oldKey, err)
		}
	}
	if got := readAllFile(t, s, meta.ID, f.Ino); !bytes.Equal(got, bigPayload) {
		t.Fatalf("WriteFile content mismatch")
	}

	written, err = s.WriteFile(ctx, meta.ID, f.Ino, bytes.NewReader(nil))
	if err != nil || written != 0 {
		t.Fatalf("WriteFile(empty) = (%d, %v), want (0, nil)", written, err)
	}
	if objs := env.listObjectStoreObjects(t); len(objs) != 0 {
		t.Fatalf("expected 0 objects after empty WriteFile, got %d", len(objs))
	}
	if got := readAllFile(t, s, meta.ID, f.Ino); len(got) != 0 {
		t.Fatalf("expected empty file after empty WriteFile, got len=%d", len(got))
	}

	if err := s.Delete(ctx, meta.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestLargeTreeScaling(t *testing.T) {
	env := newTestEnv(t, 0, 0)
	ctx := context.Background()
	s := env.store

	meta, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if c := env.counts(t); c.dirNodes != 0 {
		t.Fatalf("empty layer dir_nodes = %d, want 0", c.dirNodes)
	}

	bigDir, err := s.Mkdir(ctx, meta.ID, layer.RootIno, "bigdir", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(bigdir) error = %v", err)
	}

	const numFiles = 160
	names := make([]string, numFiles)
	inoByName := make(map[string]layer.Ino, numFiles)
	for i := range numFiles {
		name := fmt.Sprintf("entry-%04d.txt", i)
		names[i] = name
		a, err := s.CreateFile(ctx, meta.ID, bigDir.Ino, name, layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(%s) error = %v", name, err)
		}
		inoByName[name] = a.Ino
	}

	var maxInodeTreeLevel int16
	if err := env.pool.QueryRow(ctx, `SELECT MAX(level) FROM layer.inode_tree_nodes`).Scan(&maxInodeTreeLevel); err != nil {
		t.Fatalf("query max inode_tree_nodes level: %v", err)
	}
	if maxInodeTreeLevel <= 0 {
		t.Fatalf("inode_tree_nodes max level = %d, want > 0 for %d+ inodes", maxInodeTreeLevel, numFiles)
	}

	var maxDirLevel int16
	if err := env.pool.QueryRow(ctx, `SELECT MAX(level) FROM layer.dir_nodes`).Scan(&maxDirLevel); err != nil {
		t.Fatalf("query max dir_nodes level: %v", err)
	}
	if maxDirLevel <= 0 {
		t.Fatalf("dir_nodes max level = %d, want > 0 for %d files in one dir", maxDirLevel, numFiles)
	}

	entries, err := s.ReadDir(ctx, meta.ID, bigDir.Ino)
	if err != nil {
		t.Fatalf("ReadDir(bigdir) error = %v", err)
	}
	if len(entries) != numFiles {
		t.Fatalf("ReadDir(bigdir) len = %d, want %d", len(entries), numFiles)
	}
	slices.Sort(names)
	for i, ent := range entries {
		if ent.Name != names[i] || ent.Ino != inoByName[names[i]] || ent.Kind != layer.KindRegular {
			t.Fatalf("ReadDir[%d] = %+v, want {Name:%s Ino:%d Kind:regular}", i, ent, names[i], inoByName[names[i]])
		}
	}

	for _, name := range names {
		a, err := s.Lookup(ctx, meta.ID, bigDir.Ino, name)
		if err != nil || a.Ino != inoByName[name] {
			t.Fatalf("Lookup(%s) = (%+v, %v), want ino=%d", name, a, err, inoByName[name])
		}
	}

	for _, name := range names {
		if err := s.Unlink(ctx, meta.ID, bigDir.Ino, name); err != nil {
			t.Fatalf("Unlink(%s) error = %v", name, err)
		}
	}
	var bigDirRootID *int64
	if err := env.pool.QueryRow(ctx, `SELECT dir_root_id FROM layer.inodes WHERE ino = $1`, int64(bigDir.Ino)).Scan(&bigDirRootID); err != nil {
		t.Fatalf("query bigdir dir_root_id: %v", err)
	}
	if bigDirRootID != nil {
		t.Fatalf("bigdir dir_root_id after deleting all 160 files = %d, want NULL", *bigDirRootID)
	}
	entriesAfter, err := s.ReadDir(ctx, meta.ID, bigDir.Ino)
	if err != nil || len(entriesAfter) != 0 {
		t.Fatalf("ReadDir(bigdir) after emptying = (%+v, %v), want empty", entriesAfter, err)
	}

	if err := s.Rmdir(ctx, meta.ID, layer.RootIno, "bigdir"); err != nil {
		t.Fatalf("Rmdir(bigdir) error = %v", err)
	}
	var rootDirRootID *int64
	if err := env.pool.QueryRow(ctx, `SELECT dir_root_id FROM layer.inodes WHERE ino = $1`, int64(layer.RootIno)).Scan(&rootDirRootID); err != nil {
		t.Fatalf("query root dir_root_id: %v", err)
	}
	if rootDirRootID != nil {
		t.Fatalf("root dir_root_id after emptying = %d, want NULL", *rootDirRootID)
	}
	if c := env.counts(t); c.dirNodes != 0 {
		t.Fatalf("dir_nodes row count after emptying all dirs = %d, want 0", c.dirNodes)
	}

	if err := s.Delete(ctx, meta.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestConcurrencyAndDeadlockStress(t *testing.T) {
	const chunkSize int64 = 64 << 10
	env := newTestEnv(t, chunkSize, chunkSize)
	ctx := context.Background()
	s := env.store

	baseMeta, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create(base) error = %v", err)
	}
	dir1, err := s.Mkdir(ctx, baseMeta.ID, layer.RootIno, "dir1", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(dir1) error = %v", err)
	}
	dir2, err := s.Mkdir(ctx, baseMeta.ID, layer.RootIno, "dir2", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(dir2) error = %v", err)
	}
	sharedFile, err := s.CreateFile(ctx, baseMeta.ID, dir1.Ino, "shared.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(shared) error = %v", err)
	}
	sharedData := deterministicBytes("base-shared", 8<<10)
	if _, err := s.WriteAt(ctx, baseMeta.ID, sharedFile.Ino, sharedData, 0); err != nil {
		t.Fatalf("WriteAt(shared) error = %v", err)
	}
	f1, err := s.CreateFile(ctx, baseMeta.ID, dir1.Ino, "move-a.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(move-a) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, baseMeta.ID, f1.Ino, []byte("move-a-data"), 0); err != nil {
		t.Fatalf("WriteAt(move-a) error = %v", err)
	}
	f2, err := s.CreateFile(ctx, baseMeta.ID, dir2.Ino, "move-b.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(move-b) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, baseMeta.ID, f2.Ino, []byte("move-b-data"), 0); err != nil {
		t.Fatalf("WriteAt(move-b) error = %v", err)
	}
	if _, err := s.Seal(ctx, baseMeta.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	const workers = 12
	var wg sync.WaitGroup
	errCh := make(chan error, workers*4)

	var createdMu sync.Mutex
	var leftoverLayers []layer.LayerID

	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for round := range 3 {
				cloneMeta, err := s.Clone(ctx, baseMeta.ID)
				if err != nil {
					errCh <- fmt.Errorf("w%d r%d Clone: %w", workerID, round, err)
					return
				}

				if (workerID+round)%2 == 0 {
					if err := s.Rename(ctx, cloneMeta.ID, dir1.Ino, "move-a.bin", dir2.Ino, "moved-a.bin"); err != nil {
						errCh <- fmt.Errorf("w%d r%d Rename dir1->dir2: %w", workerID, round, err)
						return
					}
				} else {
					if err := s.Rename(ctx, cloneMeta.ID, dir2.Ino, "move-b.bin", dir1.Ino, "moved-b.bin"); err != nil {
						errCh <- fmt.Errorf("w%d r%d Rename dir2->dir1: %w", workerID, round, err)
						return
					}
				}

				var myInos []layer.Ino
				var myPayloads [][]byte
				for k := range 4 {
					fa, err := s.CreateFile(ctx, cloneMeta.ID, dir1.Ino, fmt.Sprintf("w%d-r%d-k%d.bin", workerID, round, k), layer.CreateMeta{Mode: 0o644})
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d CreateFile(%d): %w", workerID, round, k, err)
						return
					}
					payload := deterministicBytes(fmt.Sprintf("w%d-r%d-k%d", workerID, round, k), 3000)
					if _, err := s.WriteAt(ctx, cloneMeta.ID, fa.Ino, payload, 0); err != nil {
						errCh <- fmt.Errorf("w%d r%d WriteAt(%d): %w", workerID, round, k, err)
						return
					}
					myInos = append(myInos, fa.Ino)
					myPayloads = append(myPayloads, payload)
				}

				if round%2 == 1 {
					if err := s.Unlink(ctx, cloneMeta.ID, dir1.Ino, fmt.Sprintf("w%d-r%d-k0.bin", workerID, round)); err != nil {
						errCh <- fmt.Errorf("w%d r%d Unlink: %w", workerID, round, err)
						return
					}
					myInos = myInos[1:]
					myPayloads = myPayloads[1:]
				}

				var sealWG sync.WaitGroup
				sealErrs := make([]error, 2)
				for si := range 2 {
					sealWG.Add(1)
					go func(idx int) {
						defer sealWG.Done()
						_, sealErrs[idx] = s.Seal(ctx, cloneMeta.ID)
					}(si)
				}
				sealWG.Wait()
				for si, serr := range sealErrs {
					if serr != nil {
						errCh <- fmt.Errorf("w%d r%d Seal[%d]: %w", workerID, round, si, serr)
						return
					}
				}

				buf := make([]byte, len(sharedData))
				if n, err := s.ReadAt(ctx, cloneMeta.ID, sharedFile.Ino, buf, 0); err != nil || n != len(sharedData) || !bytes.Equal(buf, sharedData) {
					errCh <- fmt.Errorf("w%d r%d ReadAt(shared) = (%d, %v)", workerID, round, n, err)
					return
				}
				for idx, ino := range myInos {
					got := make([]byte, len(myPayloads[idx]))
					if n, err := s.ReadAt(ctx, cloneMeta.ID, ino, got, 0); err != nil || n != len(myPayloads[idx]) || !bytes.Equal(got, myPayloads[idx]) {
						errCh <- fmt.Errorf("w%d r%d ReadAt(ino=%d) mismatch: n=%d err=%v", workerID, round, ino, n, err)
						return
					}
				}

				if round < 2 {
					if err := s.Delete(ctx, cloneMeta.ID); err != nil {
						errCh <- fmt.Errorf("w%d r%d Delete: %w", workerID, round, err)
						return
					}
				} else {
					createdMu.Lock()
					leftoverLayers = append(leftoverLayers, cloneMeta.ID)
					createdMu.Unlock()
				}
			}
		}(w)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrency stress error: %v", err)
	}

	if err := s.Delete(ctx, baseMeta.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	for _, id := range leftoverLayers {
		if got := readAllFile(t, s, id, sharedFile.Ino); !bytes.Equal(got, sharedData) {
			t.Fatalf("leftover layer %s shared data corrupted after Delete(base)", id)
		}
	}

	var delWG sync.WaitGroup
	delErrCh := make(chan error, len(leftoverLayers))
	for _, id := range leftoverLayers {
		delWG.Add(1)
		go func(lid layer.LayerID) {
			defer delWG.Done()
			if err := s.Delete(ctx, lid); err != nil {
				delErrCh <- fmt.Errorf("Delete(%s): %w", lid, err)
			}
		}(id)
	}
	delWG.Wait()
	close(delErrCh)
	for err := range delErrCh {
		t.Fatalf("concurrent Delete error: %v", err)
	}

	env.assertAllEmpty(t)
}

func assertExportedTreesEqual(t *testing.T, got, want []layer.ExportedInode) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("len(tree) = %d, want %d", len(got), len(want))
	}
	for i := range want {
		g := got[i]
		w := want[i]
		if g.Attr != w.Attr {
			t.Fatalf("inode[%d] Attr = %+v, want %+v", i, g.Attr, w.Attr)
		}
		if g.ParentIno != w.ParentIno {
			t.Fatalf("inode[%d] ino=%d ParentIno = %d, want %d", i, w.Attr.Ino, g.ParentIno, w.ParentIno)
		}
		if g.SymlinkTarget != w.SymlinkTarget {
			t.Fatalf("inode[%d] ino=%d SymlinkTarget = %q, want %q", i, w.Attr.Ino, g.SymlinkTarget, w.SymlinkTarget)
		}
		if len(g.Xattrs) != len(w.Xattrs) {
			t.Fatalf("inode[%d] ino=%d len(Xattrs) = %d, want %d", i, w.Attr.Ino, len(g.Xattrs), len(w.Xattrs))
		}
		for k, wv := range w.Xattrs {
			gv, ok := g.Xattrs[k]
			if !ok || !bytes.Equal(gv, wv) {
				t.Fatalf("inode[%d] ino=%d xattr[%q] = (%x, %v), want %x", i, w.Attr.Ino, k, gv, ok, wv)
			}
		}
		if !slices.Equal(g.Extents, w.Extents) {
			t.Fatalf("inode[%d] ino=%d Extents = %+v, want %+v", i, w.Attr.Ino, g.Extents, w.Extents)
		}
		if !slices.Equal(g.Entries, w.Entries) {
			t.Fatalf("inode[%d] ino=%d Entries = %+v, want %+v", i, w.Attr.Ino, g.Entries, w.Entries)
		}
	}
}

func applyTreeDeltaInMemory(base []layer.ExportedInode, delta layer.TreeDelta) []layer.ExportedInode {
	byIno := make(map[layer.Ino]layer.ExportedInode, len(base)+len(delta.Upserted))
	for _, n := range base {
		cp := n
		cp.Entries = slices.Clone(n.Entries)
		cp.Extents = slices.Clone(n.Extents)
		byIno[n.Attr.Ino] = cp
	}
	for _, ino := range delta.DeletedInos {
		delete(byIno, ino)
	}
	for _, n := range delta.Upserted {
		cp := n
		cp.Entries = slices.Clone(n.Entries)
		cp.Extents = slices.Clone(n.Extents)
		byIno[n.Attr.Ino] = cp
	}
	for ino, n := range byIno {
		if n.Attr.Kind != layer.KindDir || len(n.Entries) == 0 {
			continue
		}
		changed := false
		for i := range n.Entries {
			if n.Entries[i].Kind == 0 {
				if child, ok := byIno[n.Entries[i].Ino]; ok {
					n.Entries[i].Kind = child.Attr.Kind
					changed = true
				}
			}
		}
		if changed {
			byIno[ino] = n
		}
	}
	out := make([]layer.ExportedInode, 0, len(byIno))
	for _, n := range byIno {
		out = append(out, n)
	}
	slices.SortFunc(out, func(a, b layer.ExportedInode) int {
		if a.Attr.Ino < b.Attr.Ino {
			return -1
		}
		if a.Attr.Ino > b.Attr.Ino {
			return 1
		}
		return 0
	})
	return out
}

func TestExportTreeAndReadExtent(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, objectstore.MinObjectSize, objectstore.MinObjectSize)
	s := env.store

	if _, err := s.ExportTree(nil, "layer-1"); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("ExportTree(nil ctx) error = %v, want ErrNilContext", err)
	}
	if _, err := s.ExportTree(ctx, "bad/id"); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("ExportTree(invalid) error = %v, want ErrInvalidInput", err)
	}
	if _, err := s.ExportTree(ctx, "missing-layer"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("ExportTree(missing) error = %v, want ErrNotFound", err)
	}

	lm, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := s.ExportTree(ctx, lm.ID); !errors.Is(err, layer.ErrNotSealed) {
		t.Fatalf("ExportTree(writable) error = %v, want ErrNotSealed", err)
	}

	dirBig, err := s.Mkdir(ctx, lm.ID, layer.RootIno, "bigdir", layer.CreateMeta{Mode: 0o755, UID: 1000, GID: 1000})
	if err != nil {
		t.Fatalf("Mkdir(bigdir) error = %v", err)
	}
	if err := s.SetXattr(ctx, lm.ID, dirBig.Ino, "user.dir", []byte("dir-val")); err != nil {
		t.Fatalf("SetXattr(dirBig) error = %v", err)
	}
	if err := s.SetXattr(ctx, lm.ID, dirBig.Ino, "user.empty", []byte{}); err != nil {
		t.Fatalf("SetXattr(empty) error = %v", err)
	}

	emptyDir, err := s.Mkdir(ctx, lm.ID, layer.RootIno, "emptydir", layer.CreateMeta{Mode: 0o700})
	if err != nil {
		t.Fatalf("Mkdir(emptydir) error = %v", err)
	}

	multiFile, err := s.CreateFile(ctx, lm.ID, layer.RootIno, "multi.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(multi) error = %v", err)
	}
	multiData := deterministicBytes("multi-extent", int(objectstore.MinObjectSize)*2+1234)
	if _, err := s.WriteFile(ctx, lm.ID, multiFile.Ino, bytes.NewReader(multiData)); err != nil {
		t.Fatalf("WriteFile(multi) error = %v", err)
	}
	if _, err := s.Link(ctx, lm.ID, dirBig.Ino, "hardlink-multi", multiFile.Ino); err != nil {
		t.Fatalf("Link(multi) error = %v", err)
	}
	if err := s.SetXattr(ctx, lm.ID, multiFile.Ino, "user.bin", []byte{0x00, 0xff, 0x10, 0xab}); err != nil {
		t.Fatalf("SetXattr(multi) error = %v", err)
	}

	emptyFile, err := s.CreateFile(ctx, lm.ID, layer.RootIno, "empty.bin", layer.CreateMeta{Mode: 0o600})
	if err != nil {
		t.Fatalf("CreateFile(empty) error = %v", err)
	}

	sym, err := s.Symlink(ctx, lm.ID, layer.RootIno, "sym", "/target/path", layer.CreateMeta{Mode: 0o777})
	if err != nil {
		t.Fatalf("Symlink() error = %v", err)
	}
	devNode, err := s.Mknod(ctx, lm.ID, layer.RootIno, "devnull", layer.KindChar, layer.CreateMeta{Mode: 0o666, Rdev: 0x0103})
	if err != nil {
		t.Fatalf("Mknod() error = %v", err)
	}

	for i := range 75 {
		f, err := s.CreateFile(ctx, lm.ID, dirBig.Ino, fmt.Sprintf("f-%03d", i), layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(f-%03d) error = %v", i, err)
		}
		if _, err := s.WriteAt(ctx, lm.ID, f.Ino, deterministicBytes(fmt.Sprintf("f-%03d", i), 64), 0); err != nil {
			t.Fatalf("WriteAt(f-%03d) error = %v", i, err)
		}
	}

	if _, err := s.Seal(ctx, lm.ID); err != nil {
		t.Fatalf("Seal() error = %v", err)
	}

	tree, err := s.ExportTree(ctx, lm.ID)
	if err != nil {
		t.Fatalf("ExportTree() error = %v", err)
	}
	if len(tree) != 82 {
		t.Fatalf("len(ExportTree) = %d, want 82", len(tree))
	}

	byIno := make(map[layer.Ino]layer.ExportedInode, len(tree))
	for i, n := range tree {
		if i > 0 && n.Attr.Ino <= tree[i-1].Attr.Ino {
			t.Fatalf("ExportTree not strictly sorted at %d: %d <= %d", i, n.Attr.Ino, tree[i-1].Attr.Ino)
		}
		byIno[n.Attr.Ino] = n

		wantAttr, err := s.GetAttr(ctx, lm.ID, n.Attr.Ino)
		if err != nil {
			t.Fatalf("GetAttr(%d) error = %v", n.Attr.Ino, err)
		}
		if n.Attr != wantAttr {
			t.Fatalf("ino %d Attr = %+v, want %+v", n.Attr.Ino, n.Attr, wantAttr)
		}
		if n.Attr.Kind == layer.KindDir {
			wantEntries, err := s.ReadDir(ctx, lm.ID, n.Attr.Ino)
			if err != nil {
				t.Fatalf("ReadDir(%d) error = %v", n.Attr.Ino, err)
			}
			if !slices.Equal(n.Entries, wantEntries) {
				t.Fatalf("ino %d Entries mismatch: got %d, want %d", n.Attr.Ino, len(n.Entries), len(wantEntries))
			}
			for _, e := range n.Entries {
				if e.Kind == 0 {
					t.Fatalf("dir %d entry %q has unresolved Kind=0", n.Attr.Ino, e.Name)
				}
			}
		}
	}

	if got := byIno[dirBig.Ino]; !bytes.Equal(got.Xattrs["user.dir"], []byte("dir-val")) || got.Xattrs["user.empty"] == nil || len(got.Xattrs["user.empty"]) != 0 {
		t.Fatalf("dirBig xattrs = %+v", got.Xattrs)
	}
	if got := byIno[emptyDir.Ino]; got.Entries == nil || len(got.Entries) != 0 {
		t.Fatalf("emptyDir Entries = %#v, want empty non-nil slice", got.Entries)
	}
	if got := byIno[emptyFile.Ino]; got.Extents == nil || len(got.Extents) != 0 {
		t.Fatalf("emptyFile Extents = %#v, want empty non-nil slice", got.Extents)
	}
	if got := byIno[sym.Ino]; got.SymlinkTarget != "/target/path" {
		t.Fatalf("sym SymlinkTarget = %q, want /target/path", got.SymlinkTarget)
	}
	if got := byIno[devNode.Ino]; got.Attr.Kind != layer.KindChar || got.Attr.Rdev != 0x0103 {
		t.Fatalf("devNode = %+v", got.Attr)
	}

	multiNode := byIno[multiFile.Ino]
	if multiNode.Attr.Nlink != 2 || !bytes.Equal(multiNode.Xattrs["user.bin"], []byte{0x00, 0xff, 0x10, 0xab}) {
		t.Fatalf("multiNode = %+v", multiNode)
	}
	if len(multiNode.Extents) < 2 {
		t.Fatalf("expected multi-object extents for multi.bin, got %d", len(multiNode.Extents))
	}

	reconstructed := make([]byte, len(multiData))
	for _, ext := range multiNode.Extents {
		n, err := s.ReadExtent(ctx, ext, reconstructed[ext.FileOffset:ext.FileOffset+ext.Length], 0)
		if err != nil || int64(n) != ext.Length {
			t.Fatalf("ReadExtent(%+v) = (%d, %v), want (%d, nil)", ext, n, err, ext.Length)
		}
	}
	if !bytes.Equal(reconstructed, multiData) {
		t.Fatalf("ReadExtent reconstructed data mismatch")
	}

	firstExt := multiNode.Extents[0]
	part := make([]byte, 500)
	if n, err := s.ReadExtent(ctx, firstExt, part, 123); err != nil || n != 500 || !bytes.Equal(part, multiData[123:623]) {
		t.Fatalf("ReadExtent(partial) = (%d, %v)", n, err)
	}
	over := make([]byte, 300)
	tailOff := firstExt.Length - 100
	if n, err := s.ReadExtent(ctx, firstExt, over, tailOff); n != 100 || !errors.Is(err, io.EOF) || !bytes.Equal(over[:100], multiData[tailOff:firstExt.Length]) {
		t.Fatalf("ReadExtent(past end) = (%d, %v), want (100, io.EOF)", n, err)
	}
	if n, err := s.ReadExtent(ctx, firstExt, make([]byte, 4), firstExt.Length); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadExtent(at end) = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := s.ReadExtent(ctx, firstExt, nil, firstExt.Length+10); n != 0 || err != nil {
		t.Fatalf("ReadExtent(empty dst) = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := s.ReadExtent(nil, firstExt, make([]byte, 4), 0); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("ReadExtent(nil ctx) error = %v, want ErrNilContext", err)
	}
	if _, err := s.ReadExtent(ctx, firstExt, make([]byte, 4), -1); !errors.Is(err, layer.ErrOutOfRange) {
		t.Fatalf("ReadExtent(negative relOff) error = %v, want ErrOutOfRange", err)
	}
	if _, err := s.ReadExtent(ctx, layer.FileExtent{Key: "bad/key", Length: 10}, make([]byte, 4), 0); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("ReadExtent(invalid extent) error = %v, want ErrInvalidInput", err)
	}

	if _, err := s.ReadExtentBatch(nil, nil); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("ReadExtentBatch(nil ctx) error = %v, want ErrNilContext", err)
	}
	if res, err := s.ReadExtentBatch(ctx, nil); err != nil || res != nil {
		t.Fatalf("ReadExtentBatch(empty) = (%+v, %v), want (nil, nil)", res, err)
	}
	batchRecon := make([]byte, len(multiData))
	batchReqs := make([]layer.ExtentReadRequest, 0, len(multiNode.Extents)+2)
	for _, ext := range multiNode.Extents {
		batchReqs = append(batchReqs, layer.ExtentReadRequest{
			Extent: ext,
			RelOff: 0,
			Dst:    batchRecon[ext.FileOffset : ext.FileOffset+ext.Length],
		})
	}
	overBatch := make([]byte, 300)
	batchReqs = append(batchReqs,
		layer.ExtentReadRequest{Extent: firstExt, RelOff: tailOff, Dst: overBatch},
		layer.ExtentReadRequest{Extent: firstExt, RelOff: -1, Dst: make([]byte, 4)},
	)
	batchRes, err := s.ReadExtentBatch(ctx, batchReqs)
	if err != nil {
		t.Fatalf("ReadExtentBatch() error = %v", err)
	}
	if len(batchRes) != len(batchReqs) {
		t.Fatalf("len(batchRes) = %d, want %d", len(batchRes), len(batchReqs))
	}
	for i, ext := range multiNode.Extents {
		if batchRes[i].Err != nil || int64(batchRes[i].N) != ext.Length {
			t.Fatalf("batchRes[%d] = %+v, want (%d, nil)", i, batchRes[i], ext.Length)
		}
	}
	if !bytes.Equal(batchRecon, multiData) {
		t.Fatalf("ReadExtentBatch reconstructed data mismatch")
	}
	eofIdx := len(multiNode.Extents)
	if batchRes[eofIdx].N != 100 || !errors.Is(batchRes[eofIdx].Err, io.EOF) || !bytes.Equal(overBatch[:100], multiData[tailOff:firstExt.Length]) {
		t.Fatalf("batchRes[eof] = %+v, want (100, io.EOF)", batchRes[eofIdx])
	}
	if !errors.Is(batchRes[eofIdx+1].Err, layer.ErrOutOfRange) {
		t.Fatalf("batchRes[negOff].Err = %v, want ErrOutOfRange", batchRes[eofIdx+1].Err)
	}

	if err := s.Delete(ctx, lm.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestExportTreeDelta(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, objectstore.MinObjectSize, objectstore.MinObjectSize)
	s := env.store

	if _, err := s.ExportTreeDelta(nil, "a", "b"); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("ExportTreeDelta(nil ctx) error = %v, want ErrNilContext", err)
	}
	if _, err := s.ExportTreeDelta(ctx, "bad/id", "b"); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("ExportTreeDelta(invalid base) error = %v, want ErrInvalidInput", err)
	}
	if _, err := s.ExportTreeDelta(ctx, "a", "bad/id"); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("ExportTreeDelta(invalid target) error = %v, want ErrInvalidInput", err)
	}
	if _, err := s.ExportTreeDelta(ctx, "missing-a", "missing-b"); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("ExportTreeDelta(missing) error = %v, want ErrNotFound", err)
	}

	base, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create(base) error = %v", err)
	}
	if _, err := s.ExportTreeDelta(ctx, base.ID, base.ID); !errors.Is(err, layer.ErrNotSealed) {
		t.Fatalf("ExportTreeDelta(unsealed self) error = %v, want ErrNotSealed", err)
	}

	dirKeep, err := s.Mkdir(ctx, base.ID, layer.RootIno, "keep", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(keep) error = %v", err)
	}
	dirMut, err := s.Mkdir(ctx, base.ID, layer.RootIno, "mut", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(mut) error = %v", err)
	}
	dirDel, err := s.Mkdir(ctx, base.ID, layer.RootIno, "del", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(del) error = %v", err)
	}

	unchangedInMut, err := s.CreateFile(ctx, base.ID, dirMut.Ino, "unchanged.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(unchanged) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, base.ID, unchangedInMut.Ino, []byte("stay"), 0); err != nil {
		t.Fatalf("WriteAt(unchanged) error = %v", err)
	}
	modFile, err := s.CreateFile(ctx, base.ID, dirMut.Ino, "mod.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(mod) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, base.ID, modFile.Ino, []byte("old-content"), 0); err != nil {
		t.Fatalf("WriteAt(mod) error = %v", err)
	}
	if err := s.SetXattr(ctx, base.ID, modFile.Ino, "user.k1", []byte("v1")); err != nil {
		t.Fatalf("SetXattr(mod) error = %v", err)
	}
	delFile, err := s.CreateFile(ctx, base.ID, dirDel.Ino, "gone.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(gone) error = %v", err)
	}
	hardFile, err := s.CreateFile(ctx, base.ID, dirKeep.Ino, "hl1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(hl1) error = %v", err)
	}
	if _, err := s.Link(ctx, base.ID, dirMut.Ino, "hl2", hardFile.Ino); err != nil {
		t.Fatalf("Link(hl2) error = %v", err)
	}
	symKeep, err := s.Symlink(ctx, base.ID, dirKeep.Ino, "link", "target1", layer.CreateMeta{Mode: 0o777})
	if err != nil {
		t.Fatalf("Symlink(link) error = %v", err)
	}
	_ = symKeep

	if _, err := s.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	selfDelta, err := s.ExportTreeDelta(ctx, base.ID, base.ID)
	if err != nil || !selfDelta.SameTree || len(selfDelta.DeletedInos) != 0 || len(selfDelta.Upserted) != 0 {
		t.Fatalf("ExportTreeDelta(self) = (%+v, %v), want SameTree=true", selfDelta, err)
	}

	cloneSame, err := s.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone(same) error = %v", err)
	}
	if _, err := s.ExportTreeDelta(ctx, base.ID, cloneSame.ID); !errors.Is(err, layer.ErrNotSealed) {
		t.Fatalf("ExportTreeDelta(unsealed target) error = %v, want ErrNotSealed", err)
	}
	if _, err := s.Seal(ctx, cloneSame.ID); err != nil {
		t.Fatalf("Seal(cloneSame) error = %v", err)
	}
	sameDelta, err := s.ExportTreeDelta(ctx, base.ID, cloneSame.ID)
	if err != nil || !sameDelta.SameTree {
		t.Fatalf("ExportTreeDelta(cloneSame) = (%+v, %v), want SameTree=true", sameDelta, err)
	}

	target, err := s.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone(target) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, target.ID, modFile.Ino, []byte("NEW"), 0); err != nil {
		t.Fatalf("WriteAt(mod) error = %v", err)
	}
	if err := s.SetXattr(ctx, target.ID, modFile.Ino, "user.k2", []byte("v2")); err != nil {
		t.Fatalf("SetXattr(k2) error = %v", err)
	}
	if err := s.RemoveXattr(ctx, target.ID, modFile.Ino, "user.k1"); err != nil {
		t.Fatalf("RemoveXattr(k1) error = %v", err)
	}
	newMode := uint32(0o600)
	if _, err := s.SetAttr(ctx, target.ID, modFile.Ino, layer.SetAttrInput{Mode: &newMode}); err != nil {
		t.Fatalf("SetAttr(mod) error = %v", err)
	}
	if err := s.Unlink(ctx, target.ID, dirMut.Ino, "hl2"); err != nil {
		t.Fatalf("Unlink(hl2) error = %v", err)
	}
	if err := s.Unlink(ctx, target.ID, dirDel.Ino, "gone.txt"); err != nil {
		t.Fatalf("Unlink(gone.txt) error = %v", err)
	}
	if err := s.Rmdir(ctx, target.ID, layer.RootIno, "del"); err != nil {
		t.Fatalf("Rmdir(del) error = %v", err)
	}
	addedFile, err := s.CreateFile(ctx, target.ID, dirMut.Ino, "added.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(added) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, target.ID, addedFile.Ino, []byte("fresh"), 0); err != nil {
		t.Fatalf("WriteAt(added) error = %v", err)
	}
	addedSym, err := s.Symlink(ctx, target.ID, dirMut.Ino, "added-sym", "/dst", layer.CreateMeta{Mode: 0o777})
	if err != nil {
		t.Fatalf("Symlink(added-sym) error = %v", err)
	}
	_ = addedSym
	if _, err := s.Mknod(ctx, target.ID, dirMut.Ino, "added-fifo", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("Mknod(fifo) error = %v", err)
	}

	if _, err := s.Seal(ctx, target.ID); err != nil {
		t.Fatalf("Seal(target) error = %v", err)
	}

	baseTree, err := s.ExportTree(ctx, base.ID)
	if err != nil {
		t.Fatalf("ExportTree(base) error = %v", err)
	}
	targetTree, err := s.ExportTree(ctx, target.ID)
	if err != nil {
		t.Fatalf("ExportTree(target) error = %v", err)
	}
	delta, err := s.ExportTreeDelta(ctx, base.ID, target.ID)
	if err != nil {
		t.Fatalf("ExportTreeDelta(base, target) error = %v", err)
	}
	if delta.SameTree {
		t.Fatalf("expected SameTree=false")
	}

	wantDeleted := []layer.Ino{dirDel.Ino, delFile.Ino}
	slices.Sort(wantDeleted)
	if !slices.Equal(delta.DeletedInos, wantDeleted) {
		t.Fatalf("DeletedInos = %v, want %v", delta.DeletedInos, wantDeleted)
	}
	for i := 1; i < len(delta.Upserted); i++ {
		if delta.Upserted[i].Attr.Ino <= delta.Upserted[i-1].Attr.Ino {
			t.Fatalf("Upserted not strictly sorted at %d", i)
		}
	}

	foundUnchangedZeroKind := false
	for _, u := range delta.Upserted {
		if u.Attr.Ino == dirMut.Ino {
			for _, e := range u.Entries {
				if e.Name == "unchanged.txt" && e.Kind == 0 {
					foundUnchangedZeroKind = true
				}
			}
		}
	}
	if !foundUnchangedZeroKind {
		t.Fatalf("expected unchanged child in modified dir to have Kind==0 in ExportTreeDelta")
	}

	merged := applyTreeDeltaInMemory(baseTree, delta)
	assertExportedTreesEqual(t, merged, targetTree)

	for _, id := range []layer.LayerID{target.ID, cloneSame.ID, base.ID} {
		if err := s.Delete(ctx, id); err != nil {
			t.Fatalf("Delete(%s) error = %v", id, err)
		}
	}
	env.assertAllEmpty(t)
}

func TestWriteFilesBatch(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, objectstore.MinObjectSize, objectstore.MinObjectSize)
	s := env.store

	if err := s.WriteFilesBatch(nil, "layer-1", nil); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("WriteFilesBatch(nil ctx) error = %v, want ErrNilContext", err)
	}
	if err := s.WriteFilesBatch(ctx, "bad/id", nil); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("WriteFilesBatch(invalid id) error = %v, want ErrInvalidInput", err)
	}
	if err := s.WriteFilesBatch(ctx, "missing", nil); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("WriteFilesBatch(missing) error = %v, want ErrNotFound", err)
	}

	base, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	dir, err := s.Mkdir(ctx, base.ID, layer.RootIno, "d", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir() error = %v", err)
	}
	sym, err := s.Symlink(ctx, base.ID, layer.RootIno, "s", "/x", layer.CreateMeta{Mode: 0o777})
	if err != nil {
		t.Fatalf("Symlink() error = %v", err)
	}
	f1, err := s.CreateFile(ctx, base.ID, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1) error = %v", err)
	}
	f2, err := s.CreateFile(ctx, base.ID, layer.RootIno, "f2", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2) error = %v", err)
	}
	f3, err := s.CreateFile(ctx, base.ID, layer.RootIno, "f3", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f3) error = %v", err)
	}

	if err := s.WriteFilesBatch(ctx, base.ID, nil); err != nil {
		t.Fatalf("WriteFilesBatch(empty) error = %v", err)
	}
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{{Ino: dir.Ino, Size: 1, Reader: bytes.NewReader([]byte("a"))}}); !errors.Is(err, layer.ErrIsDir) {
		t.Fatalf("WriteFilesBatch(dir) error = %v, want ErrIsDir", err)
	}
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{{Ino: sym.Ino, Size: 1, Reader: bytes.NewReader([]byte("a"))}}); !errors.Is(err, layer.ErrNotRegular) {
		t.Fatalf("WriteFilesBatch(symlink) error = %v, want ErrNotRegular", err)
	}
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{{Ino: 99999, Size: 1, Reader: bytes.NewReader([]byte("a"))}}); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("WriteFilesBatch(missing ino) error = %v, want ErrNotFound", err)
	}
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{{Ino: f1.Ino, Offset: -1, Size: 1, Reader: bytes.NewReader([]byte("a"))}}); !errors.Is(err, layer.ErrOutOfRange) {
		t.Fatalf("WriteFilesBatch(neg offset) error = %v, want ErrOutOfRange", err)
	}
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{{Ino: f1.Ino, Size: -1}}); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("WriteFilesBatch(neg size) error = %v, want ErrInvalidInput", err)
	}
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{{Ino: f1.Ino, Size: 4, Reader: nil}}); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("WriteFilesBatch(nil reader) error = %v, want ErrInvalidInput", err)
	}

	d1 := deterministicBytes("batch-f1", 40000)
	d2 := deterministicBytes("batch-f2", 40000)
	d3 := deterministicBytes("batch-f3", 10000)
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: int64(len(d1)), Reader: bytes.NewReader(d1), Replace: true},
		{Ino: f2.Ino, Offset: 0, Size: int64(len(d2)), Reader: bytes.NewReader(d2), Replace: true},
		{Ino: f3.Ino, Offset: 0, Size: int64(len(d3)), Reader: bytes.NewReader(d3), Replace: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(multi) error = %v", err)
	}
	if !bytes.Equal(readAllFile(t, s, base.ID, f1.Ino), d1) {
		t.Fatalf("f1 mismatch after WriteFilesBatch")
	}
	if !bytes.Equal(readAllFile(t, s, base.ID, f2.Ino), d2) {
		t.Fatalf("f2 mismatch after WriteFilesBatch")
	}
	if !bytes.Equal(readAllFile(t, s, base.ID, f3.Ino), d3) {
		t.Fatalf("f3 mismatch after WriteFilesBatch")
	}
	if gotObjs := env.counts(t).storeObjects; gotObjs != 2 {
		t.Fatalf("packed storeObjects = %d, want 2 for 90KB across 64KB MaxObjectSize", gotObjs)
	}

	beforeCount := env.counts(t).storeObjects
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 100, Reader: bytes.NewReader(make([]byte, 100)), Replace: true},
		{Ino: f2.Ino, Offset: 0, Size: 50, Reader: bytes.NewReader(make([]byte, 30)), Replace: true},
		{Ino: f3.Ino, Offset: 0, Size: 20, Reader: bytes.NewReader(make([]byte, 20)), Replace: true},
	}); !errors.Is(err, layer.ErrInvalidInput) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("WriteFilesBatch(short read) error = %v, want ErrInvalidInput + io.ErrUnexpectedEOF", err)
	}
	if !bytes.Equal(readAllFile(t, s, base.ID, f1.Ino), d1) || !bytes.Equal(readAllFile(t, s, base.ID, f2.Ino), d2) {
		t.Fatalf("files modified after failed short-read WriteFilesBatch")
	}
	if got := env.counts(t).storeObjects; got != beforeCount {
		t.Fatalf("storeObjects after short-read rollback = %d, want %d", got, beforeCount)
	}

	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 10, Reader: bytes.NewReader(make([]byte, 15)), Replace: true},
	}); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("WriteFilesBatch(over-read) error = %v, want ErrInvalidInput", err)
	}
	if !bytes.Equal(readAllFile(t, s, base.ID, f1.Ino), d1) {
		t.Fatalf("f1 modified after failed over-read WriteFilesBatch")
	}
	if got := env.counts(t).storeObjects; got != beforeCount {
		t.Fatalf("storeObjects after over-read rollback = %d, want %d", got, beforeCount)
	}

	if _, err := s.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}
	if err := s.WriteFilesBatch(ctx, base.ID, nil); !errors.Is(err, layer.ErrReadOnly) {
		t.Fatalf("WriteFilesBatch(sealed) error = %v, want ErrReadOnly", err)
	}

	cloned, err := s.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	partA := deterministicBytes("dup-a", 100)
	partB := deterministicBytes("dup-b", 30)
	partC := deterministicBytes("dup-c", 16)
	if err := s.WriteFilesBatch(ctx, cloned.ID, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: int64(len(partA)), Reader: bytes.NewReader(partA), Replace: true},
		{Ino: f1.Ino, Offset: 20, Size: int64(len(partB)), Reader: bytes.NewReader(partB), Replace: false},
		{Ino: f1.Ino, Offset: 120, Size: int64(len(partC)), Reader: bytes.NewReader(partC), Replace: false},
		{Ino: f2.Ino, Offset: 0, Size: 0, Replace: true},
		{Ino: f3.Ino, Offset: 0, Size: 64, Reader: bytes.NewReader(deterministicBytes("discarded", 64)), Replace: true},
		{Ino: f3.Ino, Offset: 0, Size: 0, Replace: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(cloned dup/replace-empty) error = %v", err)
	}

	wantF1 := make([]byte, 136)
	copy(wantF1[0:100], partA)
	copy(wantF1[20:50], partB)
	copy(wantF1[120:136], partC)
	if got := readAllFile(t, s, cloned.ID, f1.Ino); !bytes.Equal(got, wantF1) {
		t.Fatalf("cloned f1 sequential duplicate write mismatch")
	}
	if got := readAllFile(t, s, cloned.ID, f2.Ino); len(got) != 0 {
		t.Fatalf("cloned f2 len = %d, want 0 after Replace=true Size=0", len(got))
	}
	if got := readAllFile(t, s, cloned.ID, f3.Ino); len(got) != 0 {
		t.Fatalf("cloned f3 len = %d, want 0 after write+Replace=true Size=0", len(got))
	}

	if !bytes.Equal(readAllFile(t, s, base.ID, f1.Ino), d1) ||
		!bytes.Equal(readAllFile(t, s, base.ID, f2.Ino), d2) ||
		!bytes.Equal(readAllFile(t, s, base.ID, f3.Ino), d3) {
		t.Fatalf("base layer modified by WriteFilesBatch on clone")
	}

	if _, err := s.Seal(ctx, cloned.ID); err != nil {
		t.Fatalf("Seal(cloned) error = %v", err)
	}
	if err := s.Delete(ctx, base.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	if got := readAllFile(t, s, cloned.ID, f1.Ino); !bytes.Equal(got, wantF1) {
		t.Fatalf("cloned f1 mismatch after Delete(base)")
	}
	if err := s.Delete(ctx, cloned.ID); err != nil {
		t.Fatalf("Delete(cloned) error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestWriteFilesBatchPunchHoleAndTruncate(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, objectstore.MinObjectSize, objectstore.MinObjectSize)
	s := env.store

	queryInodeObjectKeys := func(ino layer.Ino) []string {
		t.Helper()
		var keys []string
		if err := env.pool.QueryRow(ctx,
			`SELECT object_keys FROM layer.inodes WHERE ino = $1 ORDER BY id DESC LIMIT 1`,
			int64(ino),
		).Scan(&keys); err != nil {
			t.Fatalf("query object_keys for ino %d: %v", ino, err)
		}
		return keys
	}

	base, err := s.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	f1, err := s.CreateFile(ctx, base.ID, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1) error = %v", err)
	}
	f2, err := s.CreateFile(ctx, base.ID, layer.RootIno, "f2", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2) error = %v", err)
	}
	f3, err := s.CreateFile(ctx, base.ID, layer.RootIno, "f3", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f3) error = %v", err)
	}

	invalidWrites := []struct {
		name    string
		w       layer.FileDataWrite
		wantErr error
	}{
		{"punchhole_with_replace", layer.FileDataWrite{Ino: f1.Ino, Offset: 0, Size: 10, PunchHole: true, Replace: true}, layer.ErrInvalidInput},
		{"punchhole_with_truncate", layer.FileDataWrite{Ino: f1.Ino, Offset: 0, Size: 10, PunchHole: true, Truncate: true}, layer.ErrInvalidInput},
		{"punchhole_zero_size", layer.FileDataWrite{Ino: f1.Ino, Offset: 0, Size: 0, PunchHole: true}, layer.ErrInvalidInput},
		{"punchhole_neg_size", layer.FileDataWrite{Ino: f1.Ino, Offset: 0, Size: -5, PunchHole: true}, layer.ErrInvalidInput},
		{"punchhole_non_nil_reader", layer.FileDataWrite{Ino: f1.Ino, Offset: 0, Size: 4, Reader: bytes.NewReader([]byte("abcd")), PunchHole: true}, layer.ErrInvalidInput},
		{"punchhole_neg_offset", layer.FileDataWrite{Ino: f1.Ino, Offset: -1, Size: 4, PunchHole: true}, layer.ErrOutOfRange},
		{"punchhole_overflow", layer.FileDataWrite{Ino: f1.Ino, Offset: math.MaxInt64 - 2, Size: 10, PunchHole: true}, layer.ErrOutOfRange},
		{"truncate_with_replace", layer.FileDataWrite{Ino: f1.Ino, Offset: 10, Truncate: true, Replace: true}, layer.ErrInvalidInput},
		{"truncate_nonzero_size", layer.FileDataWrite{Ino: f1.Ino, Offset: 10, Size: 5, Truncate: true}, layer.ErrInvalidInput},
		{"truncate_neg_size", layer.FileDataWrite{Ino: f1.Ino, Offset: 10, Size: -1, Truncate: true}, layer.ErrInvalidInput},
		{"truncate_non_nil_reader", layer.FileDataWrite{Ino: f1.Ino, Offset: 10, Size: 0, Reader: bytes.NewReader(nil), Truncate: true}, layer.ErrInvalidInput},
		{"truncate_neg_offset", layer.FileDataWrite{Ino: f1.Ino, Offset: -1, Size: 0, Truncate: true}, layer.ErrOutOfRange},
	}
	for _, tc := range invalidWrites {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{tc.w})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("WriteFilesBatch(%s) error = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}

	segA := deterministicBytes("f1-seg-a", 1000)
	segB := deterministicBytes("f1-seg-b", 1000)
	segC := deterministicBytes("f1-seg-c", 1000)
	if _, err := s.WriteAt(ctx, base.ID, f1.Ino, segA, 0); err != nil {
		t.Fatalf("WriteAt(segA) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, base.ID, f1.Ino, segB, 1000); err != nil {
		t.Fatalf("WriteAt(segB) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, base.ID, f1.Ino, segC, 2000); err != nil {
		t.Fatalf("WriteAt(segC) error = %v", err)
	}
	keysBeforePunch := queryInodeObjectKeys(f1.Ino)
	if len(keysBeforePunch) != 3 {
		t.Fatalf("f1 keys before punch = %d, want 3", len(keysBeforePunch))
	}
	objsBeforePunch := env.listObjectStoreObjects(t)

	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 200, Size: 300, PunchHole: true},
		{Ino: f1.Ino, Offset: 1000, Size: 1000, PunchHole: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(PunchHole) error = %v", err)
	}

	attrF1, err := s.GetAttr(ctx, base.ID, f1.Ino)
	if err != nil {
		t.Fatalf("GetAttr(f1) error = %v", err)
	}
	if attrF1.Size != 3000 {
		t.Fatalf("f1 size after PunchHole = %d, want 3000", attrF1.Size)
	}
	wantF1 := make([]byte, 3000)
	copy(wantF1[0:200], segA[0:200])
	copy(wantF1[500:1000], segA[500:1000])
	copy(wantF1[2000:3000], segC)
	if got := readAllFile(t, s, base.ID, f1.Ino); !bytes.Equal(got, wantF1) {
		t.Fatalf("f1 content mismatch after PunchHole")
	}

	keysAfterPunch := queryInodeObjectKeys(f1.Ino)
	if len(keysAfterPunch) != 2 {
		t.Fatalf("f1 keys after punch = %d, want 2 (%v)", len(keysAfterPunch), keysAfterPunch)
	}
	objsAfterPunch := env.listObjectStoreObjects(t)
	if len(objsAfterPunch) != len(objsBeforePunch)-1 {
		t.Fatalf("object store count after punch = %d, want %d", len(objsAfterPunch), len(objsBeforePunch)-1)
	}
	for k := range objsAfterPunch {
		if _, existed := objsBeforePunch[k]; !existed {
			t.Fatalf("unexpected new object %s created by PunchHole", k)
		}
	}
	for _, k := range keysAfterPunch {
		if !slices.Contains(keysBeforePunch, k) {
			t.Fatalf("untouched key %s not from original key set %v", k, keysBeforePunch)
		}
	}
	for _, k := range keysBeforePunch {
		if !slices.Contains(keysAfterPunch, k) {
			if _, err := env.objects.Stat(ctx, objectstore.ObjectKey(k)); !errors.Is(err, objectstore.ErrNotFound) {
				t.Fatalf("dropped object %s still present after PunchHole: err=%v", k, err)
			}
		}
	}
	if c := env.counts(t); c.pendingObjectDeletes != 0 {
		t.Fatalf("pending_object_deletes = %d, want 0", c.pendingObjectDeletes)
	}

	f2Head := deterministicBytes("f2-head", 500)
	f2Tail := deterministicBytes("f2-tail", 500)
	if _, err := s.WriteAt(ctx, base.ID, f2.Ino, f2Head, 0); err != nil {
		t.Fatalf("WriteAt(f2Head) error = %v", err)
	}
	if _, err := s.WriteAt(ctx, base.ID, f2.Ino, f2Tail, 500); err != nil {
		t.Fatalf("WriteAt(f2Tail) error = %v", err)
	}
	f2KeysBefore := queryInodeObjectKeys(f2.Ino)
	if len(f2KeysBefore) != 2 {
		t.Fatalf("f2 keys before truncate = %d, want 2", len(f2KeysBefore))
	}
	objsBeforeTrunc := env.listObjectStoreObjects(t)

	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{
		{Ino: f2.Ino, Offset: 300, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(Truncate shrink) error = %v", err)
	}
	if got := readAllFile(t, s, base.ID, f2.Ino); !bytes.Equal(got, f2Head[:300]) {
		t.Fatalf("f2 content mismatch after shrink truncate")
	}
	f2KeysAfterShrink := queryInodeObjectKeys(f2.Ino)
	if len(f2KeysAfterShrink) != 1 {
		t.Fatalf("f2 keys after shrink = %d, want 1", len(f2KeysAfterShrink))
	}
	objsAfterShrink := env.listObjectStoreObjects(t)
	if len(objsAfterShrink) != len(objsBeforeTrunc)-1 {
		t.Fatalf("object store count after shrink = %d, want %d", len(objsAfterShrink), len(objsBeforeTrunc)-1)
	}
	for k := range objsAfterShrink {
		if _, existed := objsBeforeTrunc[k]; !existed {
			t.Fatalf("unexpected new object %s created by Truncate shrink", k)
		}
	}

	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{
		{Ino: f2.Ino, Offset: 800, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(Truncate grow) error = %v", err)
	}
	wantF2Grown := make([]byte, 800)
	copy(wantF2Grown[:300], f2Head[:300])
	if got := readAllFile(t, s, base.ID, f2.Ino); !bytes.Equal(got, wantF2Grown) {
		t.Fatalf("f2 content mismatch after grow truncate")
	}
	objsAfterGrow := env.listObjectStoreObjects(t)
	if len(objsAfterGrow) != len(objsAfterShrink) {
		t.Fatalf("object store count changed on grow truncate: %d -> %d", len(objsAfterShrink), len(objsAfterGrow))
	}

	f3Part1 := deterministicBytes("f3-p1", 400)
	f3Part2 := deterministicBytes("f3-p2", 200)
	if err := s.WriteFilesBatch(ctx, base.ID, []layer.FileDataWrite{
		{Ino: f3.Ino, Offset: 0, Size: int64(len(f3Part1)), Reader: bytes.NewReader(f3Part1)},
		{Ino: f3.Ino, Offset: 100, Size: 150, PunchHole: true},
		{Ino: f3.Ino, Offset: 350, Size: int64(len(f3Part2)), Reader: bytes.NewReader(f3Part2)},
		{Ino: f3.Ino, Offset: 500, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(combined) error = %v", err)
	}
	wantF3 := make([]byte, 500)
	copy(wantF3[0:100], f3Part1[0:100])
	copy(wantF3[250:350], f3Part1[250:350])
	copy(wantF3[350:500], f3Part2[0:150])
	if got := readAllFile(t, s, base.ID, f3.Ino); !bytes.Equal(got, wantF3) {
		t.Fatalf("f3 content mismatch after combined batch")
	}

	if _, err := s.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}
	cloned, err := s.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	if err := s.WriteFilesBatch(ctx, cloned.ID, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 3000, PunchHole: true},
		{Ino: f2.Ino, Offset: 100, Truncate: true},
		{Ino: f3.Ino, Offset: 0, Size: 128, Reader: bytes.NewReader(deterministicBytes("discarded-by-trunc", 128)), Replace: true},
		{Ino: f3.Ino, Offset: 0, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(cloned punch/trunc) error = %v", err)
	}
	if got := readAllFile(t, s, cloned.ID, f1.Ino); !bytes.Equal(got, make([]byte, 3000)) {
		t.Fatalf("cloned f1 not all zeros after full PunchHole")
	}
	if got := readAllFile(t, s, cloned.ID, f2.Ino); !bytes.Equal(got, f2Head[:100]) {
		t.Fatalf("cloned f2 mismatch after Truncate")
	}
	if got := readAllFile(t, s, cloned.ID, f3.Ino); len(got) != 0 {
		t.Fatalf("cloned f3 len = %d, want 0 after write+Truncate(0)", len(got))
	}

	if got := readAllFile(t, s, base.ID, f1.Ino); !bytes.Equal(got, wantF1) {
		t.Fatalf("base f1 modified by clone PunchHole")
	}
	if got := readAllFile(t, s, base.ID, f2.Ino); !bytes.Equal(got, wantF2Grown) {
		t.Fatalf("base f2 modified by clone Truncate")
	}
	if got := readAllFile(t, s, base.ID, f3.Ino); !bytes.Equal(got, wantF3) {
		t.Fatalf("base f3 modified by clone Truncate")
	}

	if err := s.Delete(ctx, base.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	if err := s.Delete(ctx, cloned.ID); err != nil {
		t.Fatalf("Delete(cloned) error = %v", err)
	}
	env.assertAllEmpty(t)
}
