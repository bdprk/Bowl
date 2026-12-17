package layer_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
)

func assertDiffEntries(t *testing.T, got, want []layer.DiffEntry) {
	t.Helper()
	if got == nil {
		t.Fatalf("Diff() returned nil slice, want non-nil slice")
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Diff() mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
}

func TestDiffValidationAndNotFound(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	l1, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	missingID, err := layer.GenerateLayerID()
	if err != nil {
		t.Fatalf("GenerateLayerID() error = %v", err)
	}

	if _, err := env.store.Diff(nil, l1.ID, l1.ID, ""); !errors.Is(err, layer.ErrNilContext) {
		t.Fatalf("Diff(nil ctx) err = %v, want ErrNilContext", err)
	}
	if _, err := env.store.Diff(ctx, "", l1.ID, ""); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("Diff(empty baseID) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, "bad/id", ""); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("Diff(invalid targetID) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, l1.ID, "/bad\x00path"); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("Diff(NUL subpath) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, l1.ID, "/\xff\xfe"); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("Diff(invalid UTF-8 subpath) err = %v, want ErrInvalidInput", err)
	}
	longComp := "/" + strings.Repeat("a", layer.MaxEntryNameLength+1)
	if _, err := env.store.Diff(ctx, l1.ID, l1.ID, longComp); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("Diff(too long subpath component) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, missingID, l1.ID, ""); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Diff(missing base) err = %v, want ErrNotFound", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, missingID, ""); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Diff(missing target) err = %v, want ErrNotFound", err)
	}
	if _, err := env.store.Diff(ctx, missingID, missingID, ""); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Diff(same missing id) err = %v, want ErrNotFound", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := env.store.Diff(canceledCtx, l1.ID, l1.ID, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("Diff(canceled ctx) err = %v, want context.Canceled", err)
	}
}

func TestDiffIdenticalAndUntouchedClone(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	dirA, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "a", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir() error = %v", err)
	}
	fileF, err := env.store.CreateFile(ctx, base.ID, dirA.Ino, "f.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile() error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, base.ID, fileF.Ino, []byte("hello"), 0); err != nil {
		t.Fatalf("WriteAt() error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal() error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, base.ID, "")
	if err != nil {
		t.Fatalf("Diff(base, base) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})

	clone, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	got, err = env.store.Diff(ctx, base.ID, clone.ID, "/")
	if err != nil {
		t.Fatalf("Diff(base, untouched clone) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})

	now := time.Now().Add(time.Hour).UTC()
	if _, err := env.store.SetAttr(ctx, clone.ID, fileF.Ino, layer.SetAttrInput{
		Atime: &now,
		Mtime: &now,
		Ctime: &now,
	}); err != nil {
		t.Fatalf("SetAttr(file) error = %v", err)
	}
	if _, err := env.store.SetAttr(ctx, clone.ID, dirA.Ino, layer.SetAttrInput{
		Atime: &now,
		Mtime: &now,
		Ctime: &now,
	}); err != nil {
		t.Fatalf("SetAttr(dir) error = %v", err)
	}
	got, err = env.store.Diff(ctx, base.ID, clone.ID, "")
	if err != nil {
		t.Fatalf("Diff(timestamp-only changes) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})
}

func TestDiffAddModifyDeleteNoNoisyAncestorDirs(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	dirA, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "a", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(a) error = %v", err)
	}
	dirB, err := env.store.Mkdir(ctx, base.ID, dirA.Ino, "b", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(b) error = %v", err)
	}
	dirC, err := env.store.Mkdir(ctx, base.ID, dirB.Ino, "c", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(c) error = %v", err)
	}
	modFile, err := env.store.CreateFile(ctx, base.ID, dirC.Ino, "mod.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(mod.txt) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, base.ID, modFile.Ino, []byte("v1"), 0); err != nil {
		t.Fatalf("WriteAt(mod.txt) error = %v", err)
	}
	keepFile, err := env.store.CreateFile(ctx, base.ID, dirC.Ino, "keep.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(keep.txt) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, base.ID, keepFile.Ino, []byte("same"), 0); err != nil {
		t.Fatalf("WriteAt(keep.txt) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, dirA.Ino, "del.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(del.txt) error = %v", err)
	}
	delDir, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "del_dir", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(del_dir) error = %v", err)
	}
	delSub, err := env.store.Mkdir(ctx, base.ID, delDir.Ino, "sub", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(del_dir/sub) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, delSub.Ino, "gone.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(gone.txt) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	if _, err := env.store.WriteAt(ctx, target.ID, modFile.Ino, []byte("v2"), 0); err != nil {
		t.Fatalf("WriteAt(mod.txt v2) error = %v", err)
	}

	newFile, err := env.store.CreateFile(ctx, target.ID, dirB.Ino, "new.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(new.txt) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, target.ID, newFile.Ino, []byte("hello"), 0); err != nil {
		t.Fatalf("WriteAt(new.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, dirA.Ino, "del.txt"); err != nil {
		t.Fatalf("Unlink(del.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, delSub.Ino, "gone.txt"); err != nil {
		t.Fatalf("Unlink(gone.txt) error = %v", err)
	}
	if err := env.store.Rmdir(ctx, target.ID, delDir.Ino, "sub"); err != nil {
		t.Fatalf("Rmdir(sub) error = %v", err)
	}
	if err := env.store.Rmdir(ctx, target.ID, layer.RootIno, "del_dir"); err != nil {
		t.Fatalf("Rmdir(del_dir) error = %v", err)
	}

	addedDir, err := env.store.Mkdir(ctx, target.ID, layer.RootIno, "added_dir", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(added_dir) error = %v", err)
	}
	addedSub, err := env.store.Mkdir(ctx, target.ID, addedDir.Ino, "sub", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(added_dir/sub) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, addedSub.Ino, "f.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(added_dir/sub/f.txt) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff() error = %v", err)
	}
	want := []layer.DiffEntry{
		{Path: "/a/b/c/mod.txt", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
		{Path: "/a/b/new.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
		{Path: "/a/del.txt", Kind: layer.DiffDeleted, OldKind: layer.KindRegular},
		{Path: "/added_dir", Kind: layer.DiffAdded, NewKind: layer.KindDir},
		{Path: "/added_dir/sub", Kind: layer.DiffAdded, NewKind: layer.KindDir},
		{Path: "/added_dir/sub/f.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
		{Path: "/del_dir", Kind: layer.DiffDeleted, OldKind: layer.KindDir},
		{Path: "/del_dir/sub", Kind: layer.DiffDeleted, OldKind: layer.KindDir},
		{Path: "/del_dir/sub/gone.txt", Kind: layer.DiffDeleted, OldKind: layer.KindRegular},
	}
	assertDiffEntries(t, got, want)
}

func TestDiffLargeDirectorySplit(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	smallBase, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	bigDir, err := env.store.Mkdir(ctx, smallBase.ID, layer.RootIno, "big", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(big) error = %v", err)
	}
	subDir, err := env.store.Mkdir(ctx, smallBase.ID, bigDir.Ino, "sub", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(big/sub) error = %v", err)
	}
	subFile, err := env.store.CreateFile(ctx, smallBase.ID, subDir.Ino, "nested.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(nested.txt) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, smallBase.ID, subFile.Ino, []byte("init"), 0); err != nil {
		t.Fatalf("WriteAt(nested.txt) error = %v", err)
	}

	fileInos := make(map[string]layer.Ino)
	for i := 0; i < 50; i++ {
		name := fmt.Sprintf("file-%03d.txt", i)
		attr, err := env.store.CreateFile(ctx, smallBase.ID, bigDir.Ino, name, layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(%s) error = %v", name, err)
		}
		fileInos[name] = attr.Ino
	}
	if _, err := env.store.Seal(ctx, smallBase.ID); err != nil {
		t.Fatalf("Seal(smallBase) error = %v", err)
	}

	largeBase, err := env.store.Clone(ctx, smallBase.ID)
	if err != nil {
		t.Fatalf("Clone(smallBase) error = %v", err)
	}
	var wantAdded []layer.DiffEntry
	var wantDeleted []layer.DiffEntry
	for i := 50; i < 90; i++ {
		name := fmt.Sprintf("file-%03d.txt", i)
		attr, err := env.store.CreateFile(ctx, largeBase.ID, bigDir.Ino, name, layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(%s) error = %v", name, err)
		}
		fileInos[name] = attr.Ino
		p := "/big/" + name
		wantAdded = append(wantAdded, layer.DiffEntry{Path: p, Kind: layer.DiffAdded, NewKind: layer.KindRegular})
		wantDeleted = append(wantDeleted, layer.DiffEntry{Path: p, Kind: layer.DiffDeleted, OldKind: layer.KindRegular})
	}
	if _, err := env.store.Seal(ctx, largeBase.ID); err != nil {
		t.Fatalf("Seal(largeBase) error = %v", err)
	}

	got, err := env.store.Diff(ctx, smallBase.ID, largeBase.ID, "")
	if err != nil {
		t.Fatalf("Diff(leaf -> internal) error = %v", err)
	}
	assertDiffEntries(t, got, wantAdded)

	got, err = env.store.Diff(ctx, largeBase.ID, smallBase.ID, "")
	if err != nil {
		t.Fatalf("Diff(internal -> leaf) error = %v", err)
	}
	assertDiffEntries(t, got, wantDeleted)

	target, err := env.store.Clone(ctx, largeBase.ID)
	if err != nil {
		t.Fatalf("Clone(largeBase) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, bigDir.Ino, "file-999.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(file-999.txt) error = %v", err)
	}
	if err := env.store.Unlink(ctx, target.ID, bigDir.Ino, "file-017.txt"); err != nil {
		t.Fatalf("Unlink(file-017.txt) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, target.ID, fileInos["file-042.txt"], []byte("changed"), 0); err != nil {
		t.Fatalf("WriteAt(file-042.txt) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, target.ID, subFile.Ino, []byte("updated-nested"), 0); err != nil {
		t.Fatalf("WriteAt(nested.txt) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, subDir.Ino, "extra.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(extra.txt) error = %v", err)
	}

	got, err = env.store.Diff(ctx, largeBase.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff(internal -> internal partial) error = %v", err)
	}
	wantPartial := []layer.DiffEntry{
		{Path: "/big/file-017.txt", Kind: layer.DiffDeleted, OldKind: layer.KindRegular},
		{Path: "/big/file-042.txt", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
		{Path: "/big/file-999.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
		{Path: "/big/sub/extra.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
		{Path: "/big/sub/nested.txt", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
	}
	assertDiffEntries(t, got, wantPartial)
}

func TestDiffTypeChanges(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if _, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "f_to_d", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(f_to_d) error = %v", err)
	}

	dToF, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "d_to_f", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(d_to_f) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, dToF.Ino, "old.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(d_to_f/old.txt) error = %v", err)
	}

	if _, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "f_to_sym", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(f_to_sym) error = %v", err)
	}

	if _, err := env.store.Symlink(ctx, base.ID, layer.RootIno, "sym_to_fifo", "/target", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(sym_to_fifo) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, layer.RootIno, "f_to_d"); err != nil {
		t.Fatalf("Unlink(f_to_d) error = %v", err)
	}
	newDir, err := env.store.Mkdir(ctx, target.ID, layer.RootIno, "f_to_d", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(f_to_d) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, newDir.Ino, "child.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(f_to_d/child.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, dToF.Ino, "old.txt"); err != nil {
		t.Fatalf("Unlink(d_to_f/old.txt) error = %v", err)
	}
	if err := env.store.Rmdir(ctx, target.ID, layer.RootIno, "d_to_f"); err != nil {
		t.Fatalf("Rmdir(d_to_f) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, layer.RootIno, "d_to_f", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(d_to_f) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, layer.RootIno, "f_to_sym"); err != nil {
		t.Fatalf("Unlink(f_to_sym) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, target.ID, layer.RootIno, "f_to_sym", "/somewhere", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(f_to_sym) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, layer.RootIno, "sym_to_fifo"); err != nil {
		t.Fatalf("Unlink(sym_to_fifo) error = %v", err)
	}
	if _, err := env.store.Mknod(ctx, target.ID, layer.RootIno, "sym_to_fifo", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("Mknod(sym_to_fifo) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff() error = %v", err)
	}
	want := []layer.DiffEntry{
		{Path: "/d_to_f", Kind: layer.DiffModified, OldKind: layer.KindDir, NewKind: layer.KindRegular},
		{Path: "/d_to_f/old.txt", Kind: layer.DiffDeleted, OldKind: layer.KindRegular},
		{Path: "/f_to_d", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindDir},
		{Path: "/f_to_d/child.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
		{Path: "/f_to_sym", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindSymlink},
		{Path: "/sym_to_fifo", Kind: layer.DiffModified, OldKind: layer.KindSymlink, NewKind: layer.KindFIFO},
	}
	assertDiffEntries(t, got, want)
}

func TestDiffSymlinkModeXattrAndHardlinks(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	dirMode, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "dir_mode", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(dir_mode) error = %v", err)
	}
	dirXattr, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "dir_xattr", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(dir_xattr) error = %v", err)
	}
	fileMode, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "file_mode", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(file_mode) error = %v", err)
	}
	fileXattr, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "file_xattr", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(file_xattr) error = %v", err)
	}
	if err := env.store.SetXattr(ctx, base.ID, fileXattr.Ino, "user.k", []byte("v1")); err != nil {
		t.Fatalf("SetXattr(base) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, base.ID, layer.RootIno, "link", "/old/target", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink() error = %v", err)
	}
	hlFile, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "hl_a", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(hl_a) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, base.ID, hlFile.Ino, []byte("shared"), 0); err != nil {
		t.Fatalf("WriteAt(hl_a) error = %v", err)
	}
	if _, err := env.store.Link(ctx, base.ID, layer.RootIno, "hl_b", hlFile.Ino); err != nil {
		t.Fatalf("Link(hl_b) error = %v", err)
	}
	hlOnlyLink, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "hl_keep", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(hl_keep) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	rootMode := uint32(0o700)
	if _, err := env.store.SetAttr(ctx, target.ID, layer.RootIno, layer.SetAttrInput{Mode: &rootMode}); err != nil {
		t.Fatalf("SetAttr(root) error = %v", err)
	}
	newMode := uint32(0o750)
	if _, err := env.store.SetAttr(ctx, target.ID, dirMode.Ino, layer.SetAttrInput{Mode: &newMode}); err != nil {
		t.Fatalf("SetAttr(dir_mode) error = %v", err)
	}
	if err := env.store.SetXattr(ctx, target.ID, dirXattr.Ino, "user.tag", []byte("yes")); err != nil {
		t.Fatalf("SetXattr(dir_xattr) error = %v", err)
	}
	execMode := uint32(0o755)
	if _, err := env.store.SetAttr(ctx, target.ID, fileMode.Ino, layer.SetAttrInput{Mode: &execMode}); err != nil {
		t.Fatalf("SetAttr(file_mode) error = %v", err)
	}
	if err := env.store.SetXattr(ctx, target.ID, fileXattr.Ino, "user.k", []byte("v2")); err != nil {
		t.Fatalf("SetXattr(file_xattr) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, layer.RootIno, "link"); err != nil {
		t.Fatalf("Unlink(link) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, target.ID, layer.RootIno, "link", "/new/target", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(new) error = %v", err)
	}

	if _, err := env.store.WriteAt(ctx, target.ID, hlFile.Ino, []byte("updated"), 0); err != nil {
		t.Fatalf("WriteAt(hl_a) error = %v", err)
	}

	if _, err := env.store.Link(ctx, target.ID, layer.RootIno, "hl_keep_2", hlOnlyLink.Ino); err != nil {
		t.Fatalf("Link(hl_keep_2) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff() error = %v", err)
	}
	want := []layer.DiffEntry{
		{Path: "/dir_mode", Kind: layer.DiffModified, OldKind: layer.KindDir, NewKind: layer.KindDir},
		{Path: "/dir_xattr", Kind: layer.DiffModified, OldKind: layer.KindDir, NewKind: layer.KindDir},
		{Path: "/file_mode", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
		{Path: "/file_xattr", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
		{Path: "/hl_a", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
		{Path: "/hl_b", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
		{Path: "/hl_keep_2", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
		{Path: "/link", Kind: layer.DiffModified, OldKind: layer.KindSymlink, NewKind: layer.KindSymlink},
	}
	assertDiffEntries(t, got, want)
}

func TestDiffIdenticalContentDifferentExtents(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	largePayload := bytes.Repeat([]byte("0123456789abcdef"), 13*1024)

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	smallF, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "small.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(small.bin) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, smallF.Ino, bytes.NewReader([]byte("identical-content"))); err != nil {
		t.Fatalf("WriteFile(small.bin) error = %v", err)
	}
	largeF, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "large.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(large.bin) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, largeF.Ino, bytes.NewReader(largePayload)); err != nil {
		t.Fatalf("WriteFile(large.bin) error = %v", err)
	}
	sparseF, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "sparse.bin", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(sparse.bin) error = %v", err)
	}
	if err := env.store.Truncate(ctx, base.ID, sparseF.Ino, 70<<10); err != nil {
		t.Fatalf("Truncate(sparse.bin) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	sameTarget, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, sameTarget.ID, smallF.Ino, bytes.NewReader([]byte("identical-content"))); err != nil {
		t.Fatalf("WriteFile(small.bin same) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, sameTarget.ID, largeF.Ino, bytes.NewReader(largePayload)); err != nil {
		t.Fatalf("WriteFile(large.bin same) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, sameTarget.ID, sparseF.Ino, bytes.NewReader(make([]byte, 70<<10))); err != nil {
		t.Fatalf("WriteFile(sparse.bin zeros) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, sameTarget.ID); err != nil {
		t.Fatalf("Seal(sameTarget) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, sameTarget.ID, "")
	if err != nil {
		t.Fatalf("Diff(same content, different extents) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})

	diffTarget, err := env.store.Clone(ctx, sameTarget.ID)
	if err != nil {
		t.Fatalf("Clone(sameTarget) error = %v", err)
	}
	mutated := slices.Clone(largePayload)
	mutated[len(mutated)-1] ^= 0xff
	if _, err := env.store.WriteFile(ctx, diffTarget.ID, largeF.Ino, bytes.NewReader(mutated)); err != nil {
		t.Fatalf("WriteFile(large.bin mutated) error = %v", err)
	}

	got, err = env.store.Diff(ctx, base.ID, diffTarget.ID, "")
	if err != nil {
		t.Fatalf("Diff(last byte differs) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{
		{Path: "/large.bin", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
	})
}

func TestDiffSubpathFiltering(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	subDir, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "sub", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(sub) error = %v", err)
	}
	subFile, err := env.store.CreateFile(ctx, base.ID, subDir.Ino, "a.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(sub/a.txt) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, base.ID, subFile.Ino, []byte("v1"), 0); err != nil {
		t.Fatalf("WriteAt(sub/a.txt) error = %v", err)
	}
	otherDir, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "other", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(other) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, otherDir.Ino, "o.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(other/o.txt) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, base.ID, layer.RootIno, "sym", "/sub", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(sym) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, layer.RootIno, "morph", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(morph) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	if _, err := env.store.WriteAt(ctx, target.ID, subFile.Ino, []byte("v2"), 0); err != nil {
		t.Fatalf("WriteAt(sub/a.txt v2) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, subDir.Ino, "b.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(sub/b.txt) error = %v", err)
	}

	if _, err := env.store.CreateFile(ctx, target.ID, otherDir.Ino, "extra.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(other/extra.txt) error = %v", err)
	}

	onlyDir, err := env.store.Mkdir(ctx, target.ID, layer.RootIno, "only_in_target", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(only_in_target) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, onlyDir.Ino, "x.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(only_in_target/x.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, layer.RootIno, "morph"); err != nil {
		t.Fatalf("Unlink(morph) error = %v", err)
	}
	morphDir, err := env.store.Mkdir(ctx, target.ID, layer.RootIno, "morph", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(morph) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, morphDir.Ino, "child.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(morph/child.txt) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "sub//.")
	if err != nil {
		t.Fatalf("Diff(sub//.) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{
		{Path: "/sub/a.txt", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
		{Path: "/sub/b.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
	})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/sub/a.txt")
	if err != nil {
		t.Fatalf("Diff(/sub/a.txt) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{
		{Path: "/sub/a.txt", Kind: layer.DiffModified, OldKind: layer.KindRegular, NewKind: layer.KindRegular},
	})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/other/o.txt")
	if err != nil {
		t.Fatalf("Diff(/other/o.txt) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/sym")
	if err != nil {
		t.Fatalf("Diff(/sym) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/does/not/exist")
	if err != nil {
		t.Fatalf("Diff(absent both) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/only_in_target")
	if err != nil {
		t.Fatalf("Diff(/only_in_target) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{
		{Path: "/only_in_target", Kind: layer.DiffAdded, NewKind: layer.KindDir},
		{Path: "/only_in_target/x.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
	})

	got, err = env.store.Diff(ctx, target.ID, base.ID, "/only_in_target")
	if err != nil {
		t.Fatalf("Diff(reverse /only_in_target) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{
		{Path: "/only_in_target", Kind: layer.DiffDeleted, OldKind: layer.KindDir},
		{Path: "/only_in_target/x.txt", Kind: layer.DiffDeleted, OldKind: layer.KindRegular},
	})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/morph/child.txt")
	if err != nil {
		t.Fatalf("Diff(/morph/child.txt) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{
		{Path: "/morph/child.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
	})
}

func TestDiffRenameAndUnrelatedLayers(t *testing.T) {
	env := newTestEnv(t, 1<<20, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	d1, err := env.store.Mkdir(ctx, base.ID, layer.RootIno, "d1", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(d1) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, d1.Ino, "f.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(d1/f.txt) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	renamed, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	if err := env.store.Rename(ctx, renamed.ID, layer.RootIno, "d1", layer.RootIno, "d2"); err != nil {
		t.Fatalf("Rename(d1 -> d2) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, renamed.ID, "")
	if err != nil {
		t.Fatalf("Diff(renamed) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{
		{Path: "/d1", Kind: layer.DiffDeleted, OldKind: layer.KindDir},
		{Path: "/d1/f.txt", Kind: layer.DiffDeleted, OldKind: layer.KindRegular},
		{Path: "/d2", Kind: layer.DiffAdded, NewKind: layer.KindDir},
		{Path: "/d2/f.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
	})

	indA, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(indA) error = %v", err)
	}
	fA, err := env.store.CreateFile(ctx, indA.ID, layer.RootIno, "same.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(indA) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, indA.ID, fA.Ino, []byte("abc"), 0); err != nil {
		t.Fatalf("WriteAt(indA) error = %v", err)
	}

	indB, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(indB) error = %v", err)
	}
	fB, err := env.store.CreateFile(ctx, indB.ID, layer.RootIno, "same.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(indB) error = %v", err)
	}
	if _, err := env.store.WriteAt(ctx, indB.ID, fB.Ino, []byte("abc"), 0); err != nil {
		t.Fatalf("WriteAt(indB) error = %v", err)
	}

	got, err = env.store.Diff(ctx, indA.ID, indB.ID, "")
	if err != nil {
		t.Fatalf("Diff(indA, indB) error = %v", err)
	}
	assertDiffEntries(t, got, []layer.DiffEntry{})
}
