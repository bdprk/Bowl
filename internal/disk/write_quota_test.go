package disk

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWriteQuotaWithCapabilityRemoval(t *testing.T) {
	const attr = "security.capability"
	value := []byte{1, 2}
	credit := xattrQuotaBytes(attr, len(value))
	for _, tc := range []struct {
		name   string
		growth uint64
		free   uint64
	}{
		{"shrinks", 1, 0},
		{"unchanged", credit, 0},
		{"grows", credit + 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			initial := []byte("old")
			used := entryQuotaBytes("file") + uint64(len(initial)) + credit
			d, err := openTestDisk(testDiskOptions{Dir: t.TempDir(), Name: "quota", MaxBytes: used + tc.free})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, d.Close()) })
			f, err := d.Create(ctx, DefaultBranchName, RootIno, "file", 0o644, 0, 0)
			require.NoError(t, err)
			_, err = d.Write(ctx, DefaultBranchName, f.Ino, 0, initial)
			require.NoError(t, err)
			require.NoError(t, d.SetXattr(ctx, DefaultBranchName, f.Ino, attr, value, 0))
			checkUsage := func(want uint64) {
				t.Helper()
				require.Equal(t, want, d.UsedBytes())
				bm, err := d.GetBranch(DefaultBranchName)
				require.NoError(t, err)
				require.Equal(t, want, bm.WorkOwnedBytes)
			}
			checkUsage(used)
			tooLarge := make([]byte, uint64(len(initial))+credit+tc.free+1)
			_, err = d.Write(ctx, DefaultBranchName, f.Ino, 0, tooLarge)
			require.ErrorIs(t, err, ErrNoSpace)
			checkUsage(used)
			got, err := d.GetXattr(ctx, DefaultBranchName, f.Ino, attr)
			require.NoError(t, err)
			require.Equal(t, value, got)
			got, err = d.Read(ctx, DefaultBranchName, f.Ino, 0, len(tooLarge))
			require.NoError(t, err)
			require.Equal(t, initial, got)

			data := bytes.Repeat([]byte("x"), len(initial)+int(tc.growth))
			n, err := d.Write(ctx, DefaultBranchName, f.Ino, 0, data)
			require.NoError(t, err)
			require.Equal(t, len(data), n)
			checkUsage(used + tc.growth - credit)
			_, err = d.GetXattr(ctx, DefaultBranchName, f.Ino, attr)
			require.ErrorIs(t, err, ErrNoData)
			got, err = d.Read(ctx, DefaultBranchName, f.Ino, 0, len(data))
			require.NoError(t, err)
			require.Equal(t, data, got)
		})
	}
}
