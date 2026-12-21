package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/control/task"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/oci"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

type mockOCIStore struct {
	mu               sync.Mutex
	images           map[string]oci.Image
	tags             map[string]oci.Tag
	lastPullRef      string
	lastPullPolicy   oci.PullPolicy
	lastPullPlatform oci.Platform
	lastResolveRef   string
	pullErr          error
	resolveErr       error
	pruneResult      oci.PruneResult
	pruneErr         error
	removeResult     oci.RemoveResult
	removeErr        error
}

func newMockOCIStore() *mockOCIStore {
	return &mockOCIStore{
		images: make(map[string]oci.Image),
		tags:   make(map[string]oci.Tag),
	}
}

func (m *mockOCIStore) Pull(_ context.Context, ref string, opts oci.PullOptions) (oci.Image, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastPullRef = ref
	m.lastPullPolicy = opts.Policy
	m.lastPullPlatform = opts.Platform
	if m.pullErr != nil {
		return oci.Image{}, m.pullErr
	}
	if img, ok := m.images[ref]; ok {
		return img, nil
	}
	plat := opts.Platform
	if plat.OS == "" {
		plat = oci.Platform{OS: "linux", Architecture: "amd64"}
	}
	img := oci.Image{
		Digest:       "sha256:" + strings.Repeat("a", 64),
		ConfigDigest: "sha256:" + strings.Repeat("b", 64),
		MediaType:    "application/vnd.oci.image.manifest.v1+json",
		Platform:     plat,
		LayerID:      layer.LayerID("layer-img-1"),
		DiffIDs:      []string{"sha256:" + strings.Repeat("c", 64)},
		ChainIDs:     []string{"sha256:" + strings.Repeat("d", 64)},
		Config: oci.ImageConfig{
			User:       "root",
			Env:        []string{"PATH=/usr/bin"},
			Entrypoint: []string{"/bin/sh"},
			Cmd:        []string{"-l"},
			WorkingDir: "/app",
			Labels:     map[string]string{"org.bowl.test": "1"},
		},
		ManifestSize: 512,
		Usage:        oci.Usage{Bytes: 4096, Files: 12},
		CreatedAt:    time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		PulledAt:     time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
	}
	m.images[ref] = img
	m.images[img.Digest] = img
	m.tags[ref] = oci.Tag{
		Ref:         ref,
		Platform:    plat,
		ImageDigest: img.Digest,
		UpdatedAt:   img.PulledAt,
	}
	return img, nil
}

func (m *mockOCIStore) Resolve(_ context.Context, ref string, _ oci.Platform) (oci.Image, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastResolveRef = ref
	if m.resolveErr != nil {
		return oci.Image{}, m.resolveErr
	}
	if img, ok := m.images[ref]; ok {
		return img, nil
	}
	return oci.Image{}, oci.ErrNotFound
}

func (m *mockOCIStore) GetImage(_ context.Context, digest string) (oci.Image, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if img, ok := m.images[digest]; ok {
		return img, nil
	}
	return oci.Image{}, oci.ErrNotFound
}

func (m *mockOCIStore) ListImages(_ context.Context) ([]oci.Image, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := make(map[string]struct{})
	out := make([]oci.Image, 0, len(m.images))
	for _, img := range m.images {
		if _, ok := seen[img.Digest]; ok {
			continue
		}
		seen[img.Digest] = struct{}{}
		out = append(out, img)
	}
	return out, nil
}

func (m *mockOCIStore) Tag(_ context.Context, digest, ref string, platform oci.Platform) (oci.Tag, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.images[digest]; !ok {
		return oci.Tag{}, oci.ErrNotFound
	}
	if platform.OS == "" {
		platform = oci.Platform{OS: "linux", Architecture: "amd64"}
	}
	t := oci.Tag{
		Ref:         ref,
		Platform:    platform,
		ImageDigest: digest,
		UpdatedAt:   time.Now().UTC(),
	}
	m.tags[ref] = t
	m.images[ref] = m.images[digest]
	return t, nil
}

func (m *mockOCIStore) GetTag(_ context.Context, ref string, _ oci.Platform) (oci.Tag, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tags[ref]; ok {
		return t, nil
	}
	return oci.Tag{}, oci.ErrNotFound
}

func (m *mockOCIStore) ListTags(_ context.Context) ([]oci.Tag, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]oci.Tag, 0, len(m.tags))
	for _, t := range m.tags {
		out = append(out, t)
	}
	return out, nil
}

func (m *mockOCIStore) Remove(_ context.Context, refOrDigest string, _ oci.RemoveOptions) (oci.RemoveResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removeErr != nil {
		return oci.RemoveResult{}, m.removeErr
	}
	if m.removeResult.Digest != "" {
		return m.removeResult, nil
	}
	img, ok := m.images[refOrDigest]
	if !ok {
		return oci.RemoveResult{}, oci.ErrNotFound
	}
	delete(m.tags, refOrDigest)
	return oci.RemoveResult{
		Digest:          img.Digest,
		Untagged:        []string{refOrDigest},
		Deleted:         true,
		DeletedLayerIDs: []layer.LayerID{img.LayerID},
	}, nil
}

func (m *mockOCIStore) Prune(_ context.Context) (oci.PruneResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pruneErr != nil {
		return oci.PruneResult{}, m.pruneErr
	}
	return m.pruneResult, nil
}

type mockVolumeStore struct {
	volume.Store

	mu        sync.Mutex
	seq       int
	volumes   map[volume.VolumeID]volume.Volume
	branches  map[volume.VolumeID]map[string]volume.Branch
	commits   map[volume.VolumeID]map[volume.CommitID]volume.Commit
	tags      map[volume.VolumeID]map[string]volume.Tag
	mounts    map[volume.VolumeID][]volume.Mount
	files     map[string][]byte
	fileModes map[string]uint32
	waitCalls int
	lastWrite struct {
		branch string
		path   string
		mode   uint32
		data   []byte
	}
	lastMergeSubpath string
	mergeErr         error
	diffEntries      []layer.DiffEntry
	forceErr         error
	fuseMounts       map[volume.MountID]*mockFuseMount
	lastAcquireOpts  volume.AcquireMountOptions
	lastHeartbeatTTL time.Duration
}

func newMockVolumeStore() *mockVolumeStore {
	return &mockVolumeStore{
		volumes:    make(map[volume.VolumeID]volume.Volume),
		branches:   make(map[volume.VolumeID]map[string]volume.Branch),
		commits:    make(map[volume.VolumeID]map[volume.CommitID]volume.Commit),
		tags:       make(map[volume.VolumeID]map[string]volume.Tag),
		mounts:     make(map[volume.VolumeID][]volume.Mount),
		files:      make(map[string][]byte),
		fileModes:  make(map[string]uint32),
		fuseMounts: make(map[volume.MountID]*mockFuseMount),
	}
}

func (m *mockVolumeStore) nextID(prefix string) string {
	m.seq++
	return fmt.Sprintf("%s-%d", prefix, m.seq)
}

func (m *mockVolumeStore) Close() error { return nil }

func (m *mockVolumeStore) CreateVolume(_ context.Context, opts volume.CreateVolumeOptions) (volume.Volume, volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.forceErr != nil {
		return volume.Volume{}, volume.Commit{}, m.forceErr
	}
	kind := opts.Kind
	if kind == "" {
		kind = volume.VolumeKindData
	}
	if kind == volume.VolumeKindRootfs && opts.Rootfs == nil {
		return volume.Volume{}, volume.Commit{}, fmt.Errorf("%w: rootfs source required", volume.ErrInvalidInput)
	}
	id := opts.ID
	if id == "" {
		id = volume.VolumeID(m.nextID("vol"))
	}
	if _, exists := m.volumes[id]; exists {
		return volume.Volume{}, volume.Commit{}, volume.ErrAlreadyExists
	}
	defBranch := opts.DefaultBranch
	if defBranch == "" {
		defBranch = volume.DefaultBranchName
	}
	now := time.Now().UTC()
	var imgRef string
	var usage volume.Usage
	var baseLayer layer.LayerID = "layer-init"
	if opts.Rootfs != nil {
		imgRef = opts.Rootfs.ImageRef
		usage = opts.Rootfs.BaseUsage
		baseLayer = opts.Rootfs.BaseLayerID
	}
	vol := volume.Volume{
		ID:            id,
		Name:          opts.Name,
		Kind:          kind,
		ImageRef:      imgRef,
		DefaultBranch: defBranch,
		Quota:         opts.Quota,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	cid := volume.CommitID(m.nextID("commit"))
	commit := volume.Commit{
		ID:          cid,
		VolumeID:    id,
		LayerID:     baseLayer,
		ParentIDs:   []volume.CommitID{},
		Message:     opts.Message,
		Author:      opts.Author,
		Usage:       usage,
		Status:      volume.CommitStatusProcessing,
		CacheTaskID: m.nextID("task"),
		CreatedAt:   now,
	}
	m.volumes[id] = vol
	m.commits[id] = map[volume.CommitID]volume.Commit{cid: commit}
	m.branches[id] = map[string]volume.Branch{
		defBranch: {
			VolumeID:     id,
			Name:         defBranch,
			CommitID:     cid,
			UpperLayerID: layer.LayerID("upper-" + string(id)),
			CreatedAt:    now,
			UpdatedAt:    now,
		},
	}
	m.tags[id] = make(map[string]volume.Tag)
	return vol, commit, nil
}

func (m *mockVolumeStore) GetVolume(_ context.Context, id volume.VolumeID) (volume.Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.forceErr != nil {
		return volume.Volume{}, m.forceErr
	}
	v, ok := m.volumes[id]
	if !ok {
		return volume.Volume{}, volume.ErrNotFound
	}
	return v, nil
}

func (m *mockVolumeStore) ListVolumes(_ context.Context) ([]volume.Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]volume.Volume, 0, len(m.volumes))
	for _, v := range m.volumes {
		out = append(out, v)
	}
	return out, nil
}

func (m *mockVolumeStore) UpdateQuota(_ context.Context, id volume.VolumeID, q volume.Quota) (volume.Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.volumes[id]
	if !ok {
		return volume.Volume{}, volume.ErrNotFound
	}
	v.Quota = q
	v.UpdatedAt = time.Now().UTC()
	m.volumes[id] = v
	return v, nil
}

func (m *mockVolumeStore) DeleteVolume(_ context.Context, id volume.VolumeID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[id]; !ok {
		return volume.ErrNotFound
	}
	delete(m.volumes, id)
	delete(m.branches, id)
	delete(m.commits, id)
	delete(m.tags, id)
	delete(m.mounts, id)
	return nil
}

func (m *mockVolumeStore) CreateBranch(_ context.Context, volID volume.VolumeID, name, fromRef string) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	branches, ok := m.branches[volID]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	if _, exists := branches[name]; exists {
		return volume.Branch{}, volume.ErrAlreadyExists
	}
	cid := volume.CommitID(fromRef)
	if b, ok := branches[fromRef]; ok {
		cid = b.CommitID
	}
	now := time.Now().UTC()
	br := volume.Branch{
		VolumeID:  volID,
		Name:      name,
		CommitID:  cid,
		CreatedAt: now,
		UpdatedAt: now,
	}
	branches[name] = br
	return br, nil
}

func (m *mockVolumeStore) GetBranch(_ context.Context, volID volume.VolumeID, name string) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][name]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	return br, nil
}

func (m *mockVolumeStore) ListBranches(_ context.Context, volID volume.VolumeID) ([]volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	branches, ok := m.branches[volID]
	if !ok {
		return nil, volume.ErrNotFound
	}
	out := make([]volume.Branch, 0, len(branches))
	for _, b := range branches {
		out = append(out, b)
	}
	return out, nil
}

func (m *mockVolumeStore) ResetBranch(_ context.Context, volID volume.VolumeID, name, targetRef string, _ volume.ResetBranchOptions) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][name]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	br.CommitID = volume.CommitID(targetRef)
	br.UpdatedAt = time.Now().UTC()
	m.branches[volID][name] = br
	return br, nil
}

func (m *mockVolumeStore) DeleteBranch(_ context.Context, volID volume.VolumeID, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.volumes[volID]
	if !ok {
		return volume.ErrNotFound
	}
	if name == v.DefaultBranch {
		return volume.ErrProtectedBranch
	}
	if _, ok := m.branches[volID][name]; !ok {
		return volume.ErrNotFound
	}
	delete(m.branches[volID], name)
	return nil
}

func (m *mockVolumeStore) DiscardUpper(_ context.Context, volID volume.VolumeID, branch string) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][branch]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	br.UpperDirty = false
	m.branches[volID][branch] = br
	return br, nil
}

func (m *mockVolumeStore) Commit(_ context.Context, volID volume.VolumeID, branch string, opts volume.CommitOptions) (volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][branch]
	if !ok {
		return volume.Commit{}, volume.ErrNotFound
	}
	now := time.Now().UTC()
	cid := volume.CommitID(m.nextID("commit"))
	c := volume.Commit{
		ID:          cid,
		VolumeID:    volID,
		LayerID:     layer.LayerID(m.nextID("layer")),
		ParentIDs:   []volume.CommitID{br.CommitID},
		Message:     opts.Message,
		Author:      opts.Author,
		Status:      volume.CommitStatusProcessing,
		CacheTaskID: m.nextID("task"),
		CreatedAt:   now,
	}
	m.commits[volID][cid] = c
	br.CommitID = cid
	br.UpperDirty = false
	br.UpdatedAt = now
	m.branches[volID][branch] = br
	return c, nil
}

func (m *mockVolumeStore) GetCommit(_ context.Context, volID volume.VolumeID, commitID volume.CommitID) (volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.commits[volID][commitID]
	if !ok {
		return volume.Commit{}, volume.ErrNotFound
	}
	return c, nil
}

func (m *mockVolumeStore) WaitCommitReady(_ context.Context, volID volume.VolumeID, commitID volume.CommitID) (volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitCalls++
	c, ok := m.commits[volID][commitID]
	if !ok {
		return volume.Commit{}, volume.ErrNotFound
	}
	c.Status = volume.CommitStatusSuccess
	m.commits[volID][commitID] = c
	return c, nil
}

func (m *mockVolumeStore) ResetCommitForRetry(
	ctx context.Context,
	volID volume.VolumeID,
	commitID volume.CommitID,
	_ bool,
	beforeCommit func(ctx context.Context, tx pgx.Tx, c volume.Commit) error,
) (volume.Commit, error) {
	m.mu.Lock()
	c, ok := m.commits[volID][commitID]
	if !ok {
		m.mu.Unlock()
		return volume.Commit{}, volume.ErrNotFound
	}
	c.Status = volume.CommitStatusProcessing
	c.StatusError = ""
	m.mu.Unlock()
	if beforeCommit != nil {
		if err := beforeCommit(ctx, nil, c); err != nil {
			return volume.Commit{}, err
		}
	}
	m.mu.Lock()
	m.commits[volID][commitID] = c
	m.mu.Unlock()
	return c, nil
}

func (m *mockVolumeStore) Log(_ context.Context, volID volume.VolumeID, _ string, opts volume.LogOptions) ([]volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	commits, ok := m.commits[volID]
	if !ok {
		return nil, volume.ErrNotFound
	}
	out := make([]volume.Commit, 0, len(commits))
	for _, c := range commits {
		out = append(out, c)
	}
	if opts.Offset > 0 && opts.Offset < len(out) {
		out = out[opts.Offset:]
	}
	if opts.Limit > 0 && opts.Limit < len(out) {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (m *mockVolumeStore) ResolveRef(_ context.Context, volID volume.VolumeID, ref string) (volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if br, ok := m.branches[volID][ref]; ok {
		return m.commits[volID][br.CommitID], nil
	}
	if tg, ok := m.tags[volID][ref]; ok {
		return m.commits[volID][tg.CommitID], nil
	}
	if c, ok := m.commits[volID][volume.CommitID(ref)]; ok {
		return c, nil
	}
	return volume.Commit{}, volume.ErrNotFound
}

func (m *mockVolumeStore) CreateTag(_ context.Context, volID volume.VolumeID, name, targetRef, message string) (volume.Tag, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tags, ok := m.tags[volID]
	if !ok {
		return volume.Tag{}, volume.ErrNotFound
	}
	if _, exists := tags[name]; exists {
		return volume.Tag{}, volume.ErrAlreadyExists
	}
	cid := volume.CommitID(targetRef)
	if br, ok := m.branches[volID][targetRef]; ok {
		cid = br.CommitID
	}
	t := volume.Tag{
		VolumeID:  volID,
		Name:      name,
		CommitID:  cid,
		Message:   message,
		CreatedAt: time.Now().UTC(),
	}
	tags[name] = t
	return t, nil
}

func (m *mockVolumeStore) GetTag(_ context.Context, volID volume.VolumeID, name string) (volume.Tag, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tags[volID][name]
	if !ok {
		return volume.Tag{}, volume.ErrNotFound
	}
	return t, nil
}

func (m *mockVolumeStore) ListTags(_ context.Context, volID volume.VolumeID) ([]volume.Tag, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tags, ok := m.tags[volID]
	if !ok {
		return nil, volume.ErrNotFound
	}
	out := make([]volume.Tag, 0, len(tags))
	for _, t := range tags {
		out = append(out, t)
	}
	return out, nil
}

func (m *mockVolumeStore) DeleteTag(_ context.Context, volID volume.VolumeID, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.tags[volID][name]; !ok {
		return volume.ErrNotFound
	}
	delete(m.tags[volID], name)
	return nil
}

func (m *mockVolumeStore) Diff(_ context.Context, volID volume.VolumeID, _, _, _ string) ([]layer.DiffEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[volID]; !ok {
		return nil, volume.ErrNotFound
	}
	return slices.Clone(m.diffEntries), nil
}

func (m *mockVolumeStore) Merge(_ context.Context, volID volume.VolumeID, targetBranch, _ string, opts volume.MergeOptions) (volume.MergeResult, error) {
	return m.doMerge(volID, targetBranch, "", opts)
}

func (m *mockVolumeStore) MergeSubpath(_ context.Context, volID volume.VolumeID, targetBranch, _, subpath string, opts volume.MergeOptions) (volume.MergeResult, error) {
	return m.doMerge(volID, targetBranch, subpath, opts)
}

func (m *mockVolumeStore) doMerge(volID volume.VolumeID, targetBranch, subpath string, opts volume.MergeOptions) (volume.MergeResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastMergeSubpath = subpath
	if m.mergeErr != nil {
		return volume.MergeResult{}, m.mergeErr
	}
	br, ok := m.branches[volID][targetBranch]
	if !ok {
		return volume.MergeResult{}, volume.ErrNotFound
	}
	now := time.Now().UTC()
	cid := volume.CommitID(m.nextID("merge"))
	c := volume.Commit{
		ID:            cid,
		VolumeID:      volID,
		LayerID:       layer.LayerID(m.nextID("layer")),
		ParentIDs:     []volume.CommitID{br.CommitID},
		MergedSubpath: subpath,
		Message:       opts.Message,
		Author:        opts.Author,
		Status:        volume.CommitStatusProcessing,
		CacheTaskID:   m.nextID("task"),
		CreatedAt:     now,
	}
	m.commits[volID][cid] = c
	br.CommitID = cid
	m.branches[volID][targetBranch] = br
	return volume.MergeResult{Commit: c}, nil
}

func (m *mockVolumeStore) StatPath(_ context.Context, volID volume.VolumeID, ref, path string) (layer.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[string(volID)+":"+ref+":"+path]
	if !ok {
		return layer.Attr{}, volume.ErrNotFound
	}
	mode := m.fileModes[string(volID)+":"+ref+":"+path]
	if mode == 0 {
		mode = 0o644
	}
	return layer.Attr{
		Ino:   7,
		Kind:  layer.KindRegular,
		Mode:  mode,
		Nlink: 1,
		Size:  int64(len(data)),
	}, nil
}

func (m *mockVolumeStore) ReadDir(_ context.Context, volID volume.VolumeID, ref, path string) ([]layer.DirEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[volID]; !ok {
		return nil, volume.ErrNotFound
	}
	prefix := string(volID) + ":" + ref + ":"
	var entries []layer.DirEntry
	for k := range m.files {
		if strings.HasPrefix(k, prefix) {
			p := strings.TrimPrefix(k, prefix)
			if path == "/" || strings.HasPrefix(p, strings.TrimRight(path, "/")+"/") {
				entries = append(entries, layer.DirEntry{
					Name: filepath.Base(p),
					Ino:  7,
					Kind: layer.KindRegular,
				})
			}
		}
	}
	return entries, nil
}

func (m *mockVolumeStore) ReadFile(_ context.Context, volID volume.VolumeID, ref, path string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[string(volID)+":"+ref+":"+path]
	if !ok {
		return nil, volume.ErrNotFound
	}
	return slices.Clone(data), nil
}

func (m *mockVolumeStore) WriteFile(_ context.Context, volID volume.VolumeID, branch, path string, data []byte, opts volume.WritePathOptions) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.branches[volID][branch]; !ok {
		return volume.ErrNotFound
	}
	key := string(volID) + ":" + branch + ":" + path
	m.files[key] = slices.Clone(data)
	m.fileModes[key] = opts.Mode
	m.lastWrite.branch = branch
	m.lastWrite.path = path
	m.lastWrite.mode = opts.Mode
	m.lastWrite.data = slices.Clone(data)
	br := m.branches[volID][branch]
	br.UpperDirty = true
	m.branches[volID][branch] = br
	return nil
}

func (m *mockVolumeStore) DeletePath(_ context.Context, volID volume.VolumeID, branch, path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := string(volID) + ":" + branch + ":" + path
	if _, ok := m.files[key]; !ok {
		return volume.ErrNotFound
	}
	delete(m.files, key)
	delete(m.fileModes, key)
	return nil
}

func (m *mockVolumeStore) ListMounts(_ context.Context, volID volume.VolumeID) ([]volume.Mount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[volID]; !ok {
		return nil, volume.ErrNotFound
	}
	return slices.Clone(m.mounts[volID]), nil
}

func (m *mockVolumeStore) OpenBlockMount(_ context.Context, _ volume.AcquireMountOptions) (*volume.BlockMount, error) {
	return nil, nil
}

func (m *mockVolumeStore) AcquireMount(_ context.Context, opts volume.AcquireMountOptions) (volume.Mount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastAcquireOpts = opts
	if m.forceErr != nil {
		return volume.Mount{}, m.forceErr
	}
	if _, ok := m.volumes[opts.VolumeID]; !ok {
		return volume.Mount{}, volume.ErrNotFound
	}
	br, ok := m.branches[opts.VolumeID][opts.Branch]
	if !ok {
		return volume.Mount{}, volume.ErrNotFound
	}
	if opts.Mode != volume.MountModeRO && opts.Mode != volume.MountModeRW {
		return volume.Mount{}, fmt.Errorf("%w: invalid mount mode %q", volume.ErrInvalidInput, opts.Mode)
	}
	if opts.HolderID == "" {
		return volume.Mount{}, fmt.Errorf("%w: holder_id required", volume.ErrInvalidInput)
	}
	ttl := opts.TTL
	if ttl == 0 {
		ttl = volume.DefaultMountTTL
	}
	subpath := opts.Subpath
	if subpath == "" {
		subpath = "/"
	}
	rootIno := layer.RootIno
	if subpath != "/" {
		rootIno = 50
	}
	now := time.Now().UTC()
	id := volume.MountID(m.nextID("mnt"))
	mnt := volume.Mount{
		ID:           id,
		VolumeID:     opts.VolumeID,
		Branch:       opts.Branch,
		CommitID:     br.CommitID,
		LayerID:      "layer-base",
		UpperLayerID: br.UpperLayerID,
		UpperDirty:   br.UpperDirty,
		Mode:         opts.Mode,
		HolderKind:   opts.HolderKind,
		HolderID:     opts.HolderID,
		Subpath:      subpath,
		RootIno:      rootIno,
		CreatedAt:    now,
		HeartbeatAt:  now,
		ExpiresAt:    now.Add(ttl),
	}
	m.mounts[opts.VolumeID] = append(m.mounts[opts.VolumeID], mnt)
	if opts.HolderKind == volume.MountHolderFUSE {
		fm := newMockFuseMount(opts.VolumeID, subpath, rootIno, opts.Mode == volume.MountModeRO)
		m.fuseMounts[id] = fm
	}
	return mnt, nil
}

func (m *mockVolumeStore) HeartbeatMount(_ context.Context, id volume.MountID, ttl time.Duration) (volume.Mount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastHeartbeatTTL = ttl
	if ttl <= 0 {
		return volume.Mount{}, fmt.Errorf("%w: TTL must be positive", volume.ErrInvalidInput)
	}
	now := time.Now().UTC()
	for volID, list := range m.mounts {
		for i, item := range list {
			if item.ID == id {
				item.HeartbeatAt = now
				item.ExpiresAt = now.Add(ttl)
				list[i] = item
				m.mounts[volID] = list
				return item, nil
			}
		}
	}
	return volume.Mount{}, volume.ErrNotFound
}

func (m *mockVolumeStore) ReleaseMount(_ context.Context, id volume.MountID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.fuseMounts, id)
	for volID, list := range m.mounts {
		for i, item := range list {
			if item.ID == id {
				m.mounts[volID] = append(list[:i], list[i+1:]...)
				return nil
			}
		}
	}
	return nil
}

func (m *mockVolumeStore) FuseMount(_ context.Context, volID volume.VolumeID, id volume.MountID) (volume.FuseMount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fm, ok := m.fuseMounts[id]
	if !ok || fm.volID != volID {
		return nil, volume.ErrNotFound
	}
	return fm, nil
}

type mockFuseInode struct {
	attr    layer.Attr
	data    []byte
	target  string
	entries map[string]layer.Ino
	xattrs  map[string][]byte
}

type mockFuseMount struct {
	mu       sync.Mutex
	volID    volume.VolumeID
	subpath  string
	rootIno  layer.Ino
	readOnly bool
	nextIno  layer.Ino
	inodes   map[layer.Ino]*mockFuseInode
	quota    volume.Quota
	usage    volume.Usage
	syncs    int
	nextErr  error
}

func newMockFuseMount(volID volume.VolumeID, subpath string, rootIno layer.Ino, readOnly bool) *mockFuseMount {
	now := time.Now().UTC()
	root := &mockFuseInode{
		attr: layer.Attr{
			Ino:   rootIno,
			Kind:  layer.KindDir,
			Mode:  0o755,
			Nlink: 2,
			Atime: now,
			Mtime: now,
			Ctime: now,
		},
		entries: make(map[string]layer.Ino),
		xattrs:  make(map[string][]byte),
	}
	return &mockFuseMount{
		volID:    volID,
		subpath:  subpath,
		rootIno:  rootIno,
		readOnly: readOnly,
		nextIno:  rootIno + 1,
		inodes:   map[layer.Ino]*mockFuseInode{rootIno: root},
		quota:    volume.Quota{MaxBytes: 10 << 20, MaxFiles: 1000},
		usage:    volume.Usage{Bytes: 4096, Files: 1},
	}
}

func (f *mockFuseMount) popErrLocked() error {
	err := f.nextErr
	f.nextErr = nil
	return err
}

func (f *mockFuseMount) RootIno() layer.Ino { return f.rootIno }
func (f *mockFuseMount) Subpath() string    { return f.subpath }

func (f *mockFuseMount) StatFS(_ context.Context) (volume.Quota, volume.Usage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return volume.Quota{}, volume.Usage{}, err
	}
	return f.quota, f.usage, nil
}

func (f *mockFuseMount) Lookup(_ context.Context, dirIno layer.Ino, name string) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	if err := layer.ValidateEntryName(name); err != nil {
		return layer.Attr{}, err
	}
	dir, ok := f.inodes[dirIno]
	if !ok {
		return layer.Attr{}, layer.ErrNotFound
	}
	if dir.attr.Kind != layer.KindDir {
		return layer.Attr{}, layer.ErrNotDir
	}
	childIno, ok := dir.entries[name]
	if !ok {
		return layer.Attr{}, layer.ErrNotFound
	}
	return f.inodes[childIno].attr, nil
}

func (f *mockFuseMount) GetAttr(_ context.Context, ino layer.Ino) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	node, ok := f.inodes[ino]
	if !ok {
		return layer.Attr{}, layer.ErrNotFound
	}
	return node.attr, nil
}

func (f *mockFuseMount) SetAttr(_ context.Context, ino layer.Ino, input layer.SetAttrInput, size *int64) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	if f.readOnly {
		return layer.Attr{}, volume.ErrReadOnly
	}
	node, ok := f.inodes[ino]
	if !ok {
		return layer.Attr{}, layer.ErrNotFound
	}
	if input.Mode != nil {
		node.attr.Mode = *input.Mode
	}
	if input.UID != nil {
		node.attr.UID = *input.UID
	}
	if input.GID != nil {
		node.attr.GID = *input.GID
	}
	if input.Rdev != nil {
		node.attr.Rdev = *input.Rdev
	}
	if input.Atime != nil {
		node.attr.Atime = input.Atime.UTC()
	}
	if input.Mtime != nil {
		node.attr.Mtime = input.Mtime.UTC()
	}
	if input.Ctime != nil {
		node.attr.Ctime = input.Ctime.UTC()
	}
	if size != nil {
		if node.attr.Kind == layer.KindDir {
			return layer.Attr{}, layer.ErrIsDir
		}
		if *size < 0 {
			return layer.Attr{}, layer.ErrInvalidInput
		}
		if int64(len(node.data)) > *size {
			node.data = node.data[:*size]
		} else if int64(len(node.data)) < *size {
			padded := make([]byte, *size)
			copy(padded, node.data)
			node.data = padded
		}
		node.attr.Size = *size
	}
	return node.attr, nil
}

func (f *mockFuseMount) ReadDir(_ context.Context, dirIno layer.Ino) ([]layer.DirEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return nil, err
	}
	dir, ok := f.inodes[dirIno]
	if !ok {
		return nil, layer.ErrNotFound
	}
	if dir.attr.Kind != layer.KindDir {
		return nil, layer.ErrNotDir
	}
	names := make([]string, 0, len(dir.entries))
	for name := range dir.entries {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]layer.DirEntry, 0, len(names))
	for _, name := range names {
		ino := dir.entries[name]
		out = append(out, layer.DirEntry{
			Name: name,
			Ino:  ino,
			Kind: f.inodes[ino].attr.Kind,
		})
	}
	return out, nil
}

func (f *mockFuseMount) ReadLink(_ context.Context, ino layer.Ino) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return "", err
	}
	node, ok := f.inodes[ino]
	if !ok {
		return "", layer.ErrNotFound
	}
	if node.attr.Kind != layer.KindSymlink {
		return "", layer.ErrNotSymlink
	}
	return node.target, nil
}

func (f *mockFuseMount) createEntryLocked(dirIno layer.Ino, name string, kind layer.Kind, target string, meta layer.CreateMeta) (layer.Attr, error) {
	if f.readOnly {
		return layer.Attr{}, volume.ErrReadOnly
	}
	if err := layer.ValidateEntryName(name); err != nil {
		return layer.Attr{}, err
	}
	dir, ok := f.inodes[dirIno]
	if !ok {
		return layer.Attr{}, layer.ErrNotFound
	}
	if dir.attr.Kind != layer.KindDir {
		return layer.Attr{}, layer.ErrNotDir
	}
	if _, exists := dir.entries[name]; exists {
		return layer.Attr{}, layer.ErrAlreadyExists
	}
	ino := f.nextIno
	f.nextIno++
	now := time.Now().UTC()
	nlink := uint32(1)
	if kind == layer.KindDir {
		nlink = 2
	}
	node := &mockFuseInode{
		attr: layer.Attr{
			Ino:   ino,
			Kind:  kind,
			Mode:  meta.Mode,
			UID:   meta.UID,
			GID:   meta.GID,
			Nlink: nlink,
			Size:  int64(len(target)),
			Rdev:  meta.Rdev,
			Atime: now,
			Mtime: now,
			Ctime: now,
		},
		target:  target,
		entries: make(map[string]layer.Ino),
		xattrs:  make(map[string][]byte),
	}
	f.inodes[ino] = node
	dir.entries[name] = ino
	f.usage.Files++
	return node.attr, nil
}

func (f *mockFuseMount) CreateFile(_ context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	return f.createEntryLocked(dirIno, name, layer.KindRegular, "", meta)
}

func (f *mockFuseMount) Mkdir(_ context.Context, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	return f.createEntryLocked(dirIno, name, layer.KindDir, "", meta)
}

func (f *mockFuseMount) Symlink(_ context.Context, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	return f.createEntryLocked(dirIno, name, layer.KindSymlink, target, meta)
}

func (f *mockFuseMount) Mknod(_ context.Context, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	if !kind.IsSpecial() {
		return layer.Attr{}, fmt.Errorf("%w: mknod requires special kind", layer.ErrInvalidInput)
	}
	return f.createEntryLocked(dirIno, name, kind, "", meta)
}

func (f *mockFuseMount) Link(_ context.Context, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return layer.Attr{}, err
	}
	if f.readOnly {
		return layer.Attr{}, volume.ErrReadOnly
	}
	dir, ok := f.inodes[dirIno]
	if !ok {
		return layer.Attr{}, layer.ErrNotFound
	}
	if dir.attr.Kind != layer.KindDir {
		return layer.Attr{}, layer.ErrNotDir
	}
	target, ok := f.inodes[targetIno]
	if !ok {
		return layer.Attr{}, layer.ErrNotFound
	}
	if target.attr.Kind == layer.KindDir {
		return layer.Attr{}, layer.ErrIsDir
	}
	if _, exists := dir.entries[name]; exists {
		return layer.Attr{}, layer.ErrAlreadyExists
	}
	dir.entries[name] = targetIno
	target.attr.Nlink++
	return target.attr, nil
}

func (f *mockFuseMount) Unlink(_ context.Context, dirIno layer.Ino, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return err
	}
	if f.readOnly {
		return volume.ErrReadOnly
	}
	dir, ok := f.inodes[dirIno]
	if !ok {
		return layer.ErrNotFound
	}
	childIno, ok := dir.entries[name]
	if !ok {
		return layer.ErrNotFound
	}
	if f.inodes[childIno].attr.Kind == layer.KindDir {
		return layer.ErrIsDir
	}
	delete(dir.entries, name)
	if f.inodes[childIno].attr.Nlink > 1 {
		f.inodes[childIno].attr.Nlink--
	} else {
		delete(f.inodes, childIno)
	}
	return nil
}

func (f *mockFuseMount) Rmdir(_ context.Context, dirIno layer.Ino, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return err
	}
	if f.readOnly {
		return volume.ErrReadOnly
	}
	dir, ok := f.inodes[dirIno]
	if !ok {
		return layer.ErrNotFound
	}
	childIno, ok := dir.entries[name]
	if !ok {
		return layer.ErrNotFound
	}
	child := f.inodes[childIno]
	if child.attr.Kind != layer.KindDir {
		return layer.ErrNotDir
	}
	if len(child.entries) > 0 {
		return layer.ErrNotEmpty
	}
	delete(dir.entries, name)
	delete(f.inodes, childIno)
	return nil
}

func (f *mockFuseMount) Rename(_ context.Context, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return err
	}
	if f.readOnly {
		return volume.ErrReadOnly
	}
	oldDir, ok := f.inodes[oldDirIno]
	if !ok {
		return layer.ErrNotFound
	}
	newDir, ok := f.inodes[newDirIno]
	if !ok {
		return layer.ErrNotFound
	}
	ino, ok := oldDir.entries[oldName]
	if !ok {
		return layer.ErrNotFound
	}
	delete(oldDir.entries, oldName)
	newDir.entries[newName] = ino
	return nil
}

func (f *mockFuseMount) ReadAt(_ context.Context, ino layer.Ino, dst []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return 0, err
	}
	node, ok := f.inodes[ino]
	if !ok {
		return 0, layer.ErrNotFound
	}
	if node.attr.Kind == layer.KindDir {
		return 0, layer.ErrIsDir
	}
	if node.attr.Kind != layer.KindRegular {
		return 0, layer.ErrNotRegular
	}
	if off < 0 {
		return 0, layer.ErrOutOfRange
	}
	if off >= int64(len(node.data)) {
		return 0, io.EOF
	}
	n := copy(dst, node.data[off:])
	if n < len(dst) {
		return n, io.EOF
	}
	return n, nil
}

func (f *mockFuseMount) WriteAt(_ context.Context, ino layer.Ino, src io.Reader, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return 0, err
	}
	if f.readOnly {
		return 0, volume.ErrReadOnly
	}
	node, ok := f.inodes[ino]
	if !ok {
		return 0, layer.ErrNotFound
	}
	if node.attr.Kind == layer.KindDir {
		return 0, layer.ErrIsDir
	}
	if node.attr.Kind != layer.KindRegular {
		return 0, layer.ErrNotRegular
	}
	data, err := io.ReadAll(src)
	if err != nil {
		return 0, err
	}
	end := int(off) + len(data)
	if end > len(node.data) {
		grown := make([]byte, end)
		copy(grown, node.data)
		node.data = grown
	}
	copy(node.data[off:], data)
	node.attr.Size = int64(len(node.data))
	return len(data), nil
}

func (f *mockFuseMount) GetXattr(_ context.Context, ino layer.Ino, name string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return nil, err
	}
	node, ok := f.inodes[ino]
	if !ok {
		return nil, layer.ErrNotFound
	}
	v, ok := node.xattrs[name]
	if !ok {
		return nil, layer.ErrXattrNotFound
	}
	return slices.Clone(v), nil
}

func (f *mockFuseMount) ListXattr(_ context.Context, ino layer.Ino) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return nil, err
	}
	node, ok := f.inodes[ino]
	if !ok {
		return nil, layer.ErrNotFound
	}
	names := make([]string, 0, len(node.xattrs))
	for name := range node.xattrs {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

func (f *mockFuseMount) SetXattr(_ context.Context, ino layer.Ino, name string, value []byte, flags int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return err
	}
	if f.readOnly {
		return volume.ErrReadOnly
	}
	node, ok := f.inodes[ino]
	if !ok {
		return layer.ErrNotFound
	}
	_, exists := node.xattrs[name]
	switch flags {
	case 0:
	case layer.XattrCreate:
		if exists {
			return layer.ErrAlreadyExists
		}
	case layer.XattrReplace:
		if !exists {
			return layer.ErrXattrNotFound
		}
	default:
		return layer.ErrInvalidInput
	}
	node.xattrs[name] = slices.Clone(value)
	return nil
}

func (f *mockFuseMount) RemoveXattr(_ context.Context, ino layer.Ino, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return err
	}
	if f.readOnly {
		return volume.ErrReadOnly
	}
	node, ok := f.inodes[ino]
	if !ok {
		return layer.ErrNotFound
	}
	if _, exists := node.xattrs[name]; !exists {
		return layer.ErrXattrNotFound
	}
	delete(node.xattrs, name)
	return nil
}

func (f *mockFuseMount) Sync(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.popErrLocked(); err != nil {
		return err
	}
	f.syncs++
	return nil
}

type mockEgressManager struct {
	mu       sync.Mutex
	seq      int
	policies map[egress.PolicyID]egress.Policy
	secrets  map[egress.SecretID]egress.Secret
	audits   []egress.AuditEvent
}

func newMockEgressManager() *mockEgressManager {
	return &mockEgressManager{
		policies: make(map[egress.PolicyID]egress.Policy),
		secrets:  make(map[egress.SecretID]egress.Secret),
	}
}

func (m *mockEgressManager) Close() error { return nil }

func (m *mockEgressManager) Attach(_ context.Context, _ egress.AttachOptions) (egress.Attachment, error) {
	return egress.Attachment{}, nil
}

func (m *mockEgressManager) Detach(_ context.Context, _ string) error { return nil }

func (m *mockEgressManager) GetAttachment(_ string) (egress.Attachment, bool) {
	return egress.Attachment{}, false
}

func (m *mockEgressManager) CreatePolicy(_ context.Context, opts egress.CreatePolicyOptions) (egress.Policy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := opts.ID
	if id == "" {
		m.seq++
		id = egress.PolicyID(fmt.Sprintf("pol-%d", m.seq))
	}
	if _, ok := m.policies[id]; ok {
		return egress.Policy{}, egress.ErrAlreadyExists
	}
	act := opts.DefaultAction
	if act == "" {
		act = egress.ActionDeny
	}
	now := time.Now().UTC()
	p := egress.Policy{
		ID:              id,
		Name:            opts.Name,
		DefaultAction:   act,
		AllowDomains:    slices.Clone(opts.AllowDomains),
		DenyDomains:     slices.Clone(opts.DenyDomains),
		AllowCIDRs:      slices.Clone(opts.AllowCIDRs),
		DenyCIDRs:       slices.Clone(opts.DenyCIDRs),
		AllowedPorts:    slices.Clone(opts.AllowedPorts),
		AllowPrivateIPs: opts.AllowPrivateIPs,
		SecretIDs:       slices.Clone(opts.SecretIDs),
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	m.policies[id] = p
	return p, nil
}

func (m *mockEgressManager) GetPolicy(_ context.Context, id egress.PolicyID) (egress.Policy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.policies[id]
	if !ok {
		return egress.Policy{}, egress.ErrNotFound
	}
	return p, nil
}

func (m *mockEgressManager) ListPolicies(_ context.Context) ([]egress.Policy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]egress.Policy, 0, len(m.policies))
	for _, p := range m.policies {
		out = append(out, p)
	}
	return out, nil
}

func (m *mockEgressManager) UpdatePolicy(_ context.Context, id egress.PolicyID, opts egress.UpdatePolicyOptions) (egress.Policy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.policies[id]
	if !ok {
		return egress.Policy{}, egress.ErrNotFound
	}
	p.Name = opts.Name
	p.DefaultAction = opts.DefaultAction
	p.AllowDomains = slices.Clone(opts.AllowDomains)
	p.DenyDomains = slices.Clone(opts.DenyDomains)
	p.AllowCIDRs = slices.Clone(opts.AllowCIDRs)
	p.DenyCIDRs = slices.Clone(opts.DenyCIDRs)
	p.AllowedPorts = slices.Clone(opts.AllowedPorts)
	p.AllowPrivateIPs = opts.AllowPrivateIPs
	p.UpdatedAt = time.Now().UTC()
	m.policies[id] = p
	return p, nil
}

func (m *mockEgressManager) DeletePolicy(_ context.Context, id egress.PolicyID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.policies[id]; !ok {
		return egress.ErrNotFound
	}
	delete(m.policies, id)
	return nil
}

func (m *mockEgressManager) BindSecret(_ context.Context, policyID egress.PolicyID, secretID egress.SecretID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.policies[policyID]
	if !ok {
		return egress.ErrNotFound
	}
	if _, ok := m.secrets[secretID]; !ok {
		return egress.ErrNotFound
	}
	if !slices.Contains(p.SecretIDs, secretID) {
		p.SecretIDs = append(p.SecretIDs, secretID)
	}
	m.policies[policyID] = p
	return nil
}

func (m *mockEgressManager) UnbindSecret(_ context.Context, policyID egress.PolicyID, secretID egress.SecretID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.policies[policyID]
	if !ok {
		return egress.ErrNotFound
	}
	p.SecretIDs = slices.DeleteFunc(p.SecretIDs, func(id egress.SecretID) bool { return id == secretID })
	m.policies[policyID] = p
	return nil
}

func (m *mockEgressManager) CreateSecret(_ context.Context, opts egress.CreateSecretOptions) (egress.Secret, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := opts.ID
	if id == "" {
		m.seq++
		id = egress.SecretID(fmt.Sprintf("sec-%d", m.seq))
	}
	if _, ok := m.secrets[id]; ok {
		return egress.Secret{}, egress.ErrAlreadyExists
	}
	now := time.Now().UTC()
	s := egress.Secret{
		ID:           id,
		Name:         opts.Name,
		Placeholder:  opts.Placeholder,
		AllowedHosts: slices.Clone(opts.AllowedHosts),
		HeaderNames:  slices.Clone(opts.HeaderNames),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	m.secrets[id] = s
	return s, nil
}

func (m *mockEgressManager) GetSecret(_ context.Context, id egress.SecretID) (egress.Secret, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.secrets[id]
	if !ok {
		return egress.Secret{}, egress.ErrNotFound
	}
	return s, nil
}

func (m *mockEgressManager) ListSecrets(_ context.Context) ([]egress.Secret, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]egress.Secret, 0, len(m.secrets))
	for _, s := range m.secrets {
		out = append(out, s)
	}
	return out, nil
}

func (m *mockEgressManager) UpdateSecret(_ context.Context, id egress.SecretID, opts egress.UpdateSecretOptions) (egress.Secret, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.secrets[id]
	if !ok {
		return egress.Secret{}, egress.ErrNotFound
	}
	s.Name = opts.Name
	s.Placeholder = opts.Placeholder
	s.AllowedHosts = slices.Clone(opts.AllowedHosts)
	s.HeaderNames = slices.Clone(opts.HeaderNames)
	s.UpdatedAt = time.Now().UTC()
	m.secrets[id] = s
	return s, nil
}

func (m *mockEgressManager) DeleteSecret(_ context.Context, id egress.SecretID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.secrets[id]; !ok {
		return egress.ErrNotFound
	}
	delete(m.secrets, id)
	return nil
}

func (m *mockEgressManager) ListAuditEvents(_ context.Context, filter egress.AuditFilter) ([]egress.AuditEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]egress.AuditEvent, 0, len(m.audits))
	for _, ev := range m.audits {
		if filter.SandboxID != "" && ev.SandboxID != filter.SandboxID {
			continue
		}
		if filter.Decision != "" && ev.Decision != filter.Decision {
			continue
		}
		out = append(out, ev)
	}
	if filter.Offset > 0 && filter.Offset < len(out) {
		out = out[filter.Offset:]
	}
	if filter.Limit > 0 && filter.Limit < len(out) {
		out = out[:filter.Limit]
	}
	return out, nil
}

type mockTaskStore struct {
	mu    sync.Mutex
	tasks map[task.TaskID]task.Task
	logs  map[task.TaskID][]task.TaskLog
}

func newMockTaskStore() *mockTaskStore {
	return &mockTaskStore{
		tasks: make(map[task.TaskID]task.Task),
		logs:  make(map[task.TaskID][]task.TaskLog),
	}
}

func (m *mockTaskStore) Enqueue(_ context.Context, _ task.EnqueueRequest) (task.Task, error) {
	return task.Task{}, nil
}

func (m *mockTaskStore) EnqueueTx(_ context.Context, _ pgx.Tx, _ task.EnqueueRequest) (task.Task, error) {
	return task.Task{}, nil
}

func (m *mockTaskStore) CancelPendingTx(_ context.Context, _ pgx.Tx, _ []task.TaskID, _ string) (map[task.TaskID]task.Status, error) {
	return nil, nil
}

func (m *mockTaskStore) Get(_ context.Context, id task.TaskID) (task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return task.Task{}, task.ErrNotFound
	}
	return t, nil
}

func (m *mockTaskStore) List(_ context.Context, filter task.ListFilter) ([]task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]task.Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		if filter.Module != "" && t.Module != filter.Module {
			continue
		}
		if filter.Kind != "" && t.Kind != filter.Kind {
			continue
		}
		if filter.Status != "" && t.Status != filter.Status {
			continue
		}
		out = append(out, t)
	}
	if filter.Offset > 0 && filter.Offset < len(out) {
		out = out[filter.Offset:]
	}
	if filter.Limit > 0 && filter.Limit < len(out) {
		out = out[:filter.Limit]
	}
	return out, nil
}

func (m *mockTaskStore) ListLogs(_ context.Context, id task.TaskID, limit int) ([]task.TaskLog, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.tasks[id]; !ok {
		return nil, task.ErrNotFound
	}
	logs := slices.Clone(m.logs[id])
	if limit > 0 && limit < len(logs) {
		logs = logs[:limit]
	}
	return logs, nil
}

func (m *mockTaskStore) Retry(_ context.Context, id task.TaskID, opts task.RetryOptions) (task.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return task.Task{}, task.ErrNotFound
	}
	if t.Status != task.StatusFailed && !opts.BypassDependency {
		return task.Task{}, task.ErrConflict
	}
	t.Status = task.StatusPending
	if opts.ResetAttempts {
		t.Attempt = 0
	}
	m.tasks[id] = t
	return t, nil
}

func (m *mockTaskStore) RetryTx(_ context.Context, _ pgx.Tx, _ task.TaskID, _ task.RetryOptions) (task.Task, error) {
	return task.Task{}, nil
}

func (m *mockTaskStore) CountByStatus(_ context.Context) (map[task.Status]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[task.Status]int64)
	for _, t := range m.tasks {
		out[t.Status]++
	}
	return out, nil
}

type fakeSockBlockServer struct {
	sockPath string
}

func (s *fakeSockBlockServer) SocketPath() string { return s.sockPath }
func (s *fakeSockBlockServer) Close() error {
	_ = os.Remove(s.sockPath)
	return nil
}

type fakeSockBlockDriver struct{}

func (fakeSockBlockDriver) Serve(_ context.Context, sockPath string, _ vhostblk.BlockBackend) (vhostblk.Server, error) {
	if err := os.WriteFile(sockPath, nil, 0o600); err != nil {
		return nil, err
	}
	return &fakeSockBlockServer{sockPath: sockPath}, nil
}

type testHarness struct {
	svc        *Service
	images     *mockOCIStore
	volumes    *mockVolumeStore
	egress     *mockEgressManager
	tasks      *mockTaskStore
	routeStore *ingress.MemoryRouteStore
	sandboxes  *sandbox.Manager
	tcpClient  *client.Client
	udsClient  *client.Client
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	images := newMockOCIStore()
	volumes := newMockVolumeStore()
	egressMgr := newMockEgressManager()
	tasks := newMockTaskStore()
	routeStore := ingress.NewMemoryRouteStore()

	workDir, err := os.MkdirTemp("/tmp", "bowl-ctrl-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	vmmDriver := vmm.NewMockDriver(vmm.MockHooks{
		OnExec: func(_ context.Context, _ *vmm.MockVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			return agentproto.ExecResponse{
				ExitCode: 0,
				Stdout:   append([]byte("ran:"+req.Command+":"), req.Stdin...),
				Stderr:   []byte("warn"),
			}, nil
		},
	})
	sbMgr, err := sandbox.NewManager(sandbox.Options{
		Volumes:     volumes,
		Ingress:     routeStore,
		VMM:         vmmDriver,
		BlockServer: fakeSockBlockDriver{},
		Images: sandbox.ImageResolverFunc(func(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
			img, err := images.Pull(ctx, imageRef, oci.PullOptions{Policy: oci.PullIfNotPresent})
			if err != nil {
				return volume.RootfsSource{}, err
			}
			return volume.RootfsSource{
				ImageRef:    imageRef,
				BaseLayerID: img.LayerID,
				BaseUsage:   volume.Usage{Bytes: img.Usage.Bytes, Files: img.Usage.Files},
			}, nil
		}),
		WorkDir: workDir,
	})
	if err != nil {
		t.Fatalf("sandbox.NewManager: %v", err)
	}
	t.Cleanup(func() { _ = sbMgr.Close() })

	svc, err := New(Options{
		Images:        images,
		Volumes:       volumes,
		Sandboxes:     sbMgr,
		Egress:        egressMgr,
		Tasks:         tasks,
		SandboxDomain: "sandbox.local",
		IngressScheme: "https",
		DriverName:    "mock",
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	handler := NewHTTPHandler(svc)
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)

	tcpCli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New TCP: %v", err)
	}

	sockPath := filepath.Join(workDir, "bowld.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Listen unix: %v", err)
	}
	udsSrv := &http.Server{Handler: handler}
	go func() { _ = udsSrv.Serve(ln) }()
	t.Cleanup(func() {
		_ = udsSrv.Close()
		_ = ln.Close()
	})

	udsCli, err := client.New(client.Options{SocketPath: sockPath})
	if err != nil {
		t.Fatalf("client.New UDS: %v", err)
	}

	return &testHarness{
		svc:        svc,
		images:     images,
		volumes:    volumes,
		egress:     egressMgr,
		tasks:      tasks,
		routeStore: routeStore,
		sandboxes:  sbMgr,
		tcpClient:  tcpCli,
		udsClient:  udsCli,
	}
}

func TestSystemAndImagesRoundTrip(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	for name, cli := range map[string]*client.Client{"tcp": h.tcpClient, "uds": h.udsClient} {
		t.Run(name, func(t *testing.T) {
			health, err := cli.Health(ctx)
			if err != nil {
				t.Fatalf("Health: %v", err)
			}
			if health.Status != "ok" || health.Driver != "mock" || !health.EgressEnabled || !health.IngressEnabled || health.SandboxDomain != "sandbox.local" {
				t.Fatalf("unexpected health: %+v", health)
			}
		})
	}

	img, err := h.tcpClient.PullImage(ctx, api.PullImageRequest{
		Ref:      "docker.io/library/alpine:3.20",
		Platform: "linux/arm64/v8",
		Policy:   "always",
	})
	if err != nil {
		t.Fatalf("PullImage: %v", err)
	}
	if img.Platform != "linux/arm64/v8" || h.images.lastPullPolicy != oci.PullAlways {
		t.Fatalf("unexpected pulled image: %+v policy=%q", img, h.images.lastPullPolicy)
	}

	imgs, err := h.tcpClient.ListImages(ctx)
	if err != nil || len(imgs) != 1 {
		t.Fatalf("ListImages: len=%d err=%v", len(imgs), err)
	}

	inspected, err := h.udsClient.InspectImage(ctx, "docker.io/library/alpine:3.20", "linux/arm64/v8")
	if err != nil || inspected.Digest != img.Digest {
		t.Fatalf("InspectImage: %+v err=%v", inspected, err)
	}

	tag, err := h.tcpClient.TagImage(ctx, api.TagImageRequest{
		Digest:   img.Digest,
		Ref:      "local/alpine:dev",
		Platform: "linux/arm64",
	})
	if err != nil || tag.Ref != "local/alpine:dev" {
		t.Fatalf("TagImage: %+v err=%v", tag, err)
	}

	tags, err := h.tcpClient.ListImageTags(ctx)
	if err != nil || len(tags) < 2 {
		t.Fatalf("ListImageTags: len=%d err=%v", len(tags), err)
	}

	rm, err := h.tcpClient.RemoveImage(ctx, "local/alpine:dev", "linux/arm64", true)
	if err != nil || !rm.Deleted || rm.Digest != img.Digest {
		t.Fatalf("RemoveImage: %+v err=%v", rm, err)
	}

	h.images.pruneResult = oci.PruneResult{
		DeletedImages:   2,
		DeletedLayerIDs: []layer.LayerID{"l1", "l2"},
	}
	pruned, err := h.tcpClient.PruneImages(ctx)
	if err != nil || pruned.DeletedImages != 2 || !slices.Equal(pruned.DeletedLayerIDs, []string{"l1", "l2"}) {
		t.Fatalf("PruneImages: %+v err=%v", pruned, err)
	}

	gcRes, err := h.udsClient.GC(ctx)
	if err != nil || gcRes.DeletedImages != 2 || !slices.Equal(gcRes.DeletedLayerIDs, []string{"l1", "l2"}) {
		t.Fatalf("GC: %+v err=%v", gcRes, err)
	}
}

func TestVolumesRoundTripWaitBinaryAndGuards(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	asyncResp, err := h.tcpClient.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:       "rootfs-vol",
		Kind:       "rootfs",
		ImageRef:   "alpine:3.20",
		Platform:   "linux/amd64",
		PullPolicy: "if_not_present",
	}, false)
	if err != nil {
		t.Fatalf("CreateVolume async: %v", err)
	}
	if asyncResp.Volume.Kind != "rootfs" || asyncResp.Volume.ImageRef != "alpine:3.20" {
		t.Fatalf("unexpected volume: %+v", asyncResp.Volume)
	}
	if asyncResp.Commit.Status != string(volume.CommitStatusProcessing) {
		t.Fatalf("expected async processing commit, got %q", asyncResp.Commit.Status)
	}

	waitResp, err := h.udsClient.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:       "rootfs-wait",
		Kind:       "rootfs",
		ImageRef:   "alpine:3.20",
		PullPolicy: "never",
	}, true)
	if err != nil {
		t.Fatalf("CreateVolume wait: %v", err)
	}
	if waitResp.Commit.Status != string(volume.CommitStatusSuccess) {
		t.Fatalf("expected settled commit with wait=true, got %q", waitResp.Commit.Status)
	}
	if h.images.lastResolveRef != "alpine:3.20" {
		t.Fatalf("expected pull_policy=never to call Resolve, got %q", h.images.lastResolveRef)
	}

	volID := waitResp.Volume.ID

	vols, err := h.tcpClient.ListVolumes(ctx)
	if err != nil || len(vols) != 2 {
		t.Fatalf("ListVolumes: len=%d err=%v", len(vols), err)
	}
	gotVol, err := h.tcpClient.GetVolume(ctx, volID)
	if err != nil || gotVol.ID != volID {
		t.Fatalf("GetVolume: %+v err=%v", gotVol, err)
	}
	updatedVol, err := h.tcpClient.UpdateVolumeQuota(ctx, volID, api.UpdateQuotaRequest{MaxBytes: 10 << 20, MaxFiles: 500})
	if err != nil || updatedVol.Quota.MaxBytes != 10<<20 || updatedVol.Quota.MaxFiles != 500 {
		t.Fatalf("UpdateVolumeQuota: %+v err=%v", updatedVol, err)
	}

	payload := []byte{0x00, 0x01, 0x02, 0xff, 'h', 'i', '\n', 0x00}
	if err := h.tcpClient.WriteFile(ctx, volID, "main", "/dir/bin.dat", 0o755, bytes.NewReader(payload)); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if h.volumes.lastWrite.mode != 0o755 || !bytes.Equal(h.volumes.lastWrite.data, payload) {
		t.Fatalf("WriteFile recorded mode=%o data=%v", h.volumes.lastWrite.mode, h.volumes.lastWrite.data)
	}

	rc, err := h.udsClient.ReadFile(ctx, volID, "main", "/dir/bin.dat")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	gotBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(gotBytes, payload) {
		t.Fatalf("ReadFile bytes mismatch: got=%v want=%v err=%v", gotBytes, payload, err)
	}

	attr, err := h.tcpClient.StatPath(ctx, volID, "main", "/dir/bin.dat")
	if err != nil || attr.Mode != 0o755 || attr.Size != int64(len(payload)) || attr.Kind != "regular" {
		t.Fatalf("StatPath: %+v err=%v", attr, err)
	}
	entries, err := h.tcpClient.ReadDir(ctx, volID, "main", "/dir")
	if err != nil || len(entries) != 1 || entries[0].Name != "bin.dat" {
		t.Fatalf("ReadDir: %+v err=%v", entries, err)
	}

	cAsync, err := h.tcpClient.CommitVolume(ctx, volID, api.CommitRequest{Branch: "main", Message: "m1", Author: "alice"}, false)
	if err != nil || cAsync.Status != string(volume.CommitStatusProcessing) {
		t.Fatalf("CommitVolume async: %+v err=%v", cAsync, err)
	}
	cGot, err := h.tcpClient.GetCommit(ctx, volID, cAsync.ID)
	if err != nil || cGot.ID != cAsync.ID {
		t.Fatalf("GetCommit: %+v err=%v", cGot, err)
	}
	cReady, err := h.tcpClient.WaitCommitReady(ctx, volID, cAsync.ID)
	if err != nil || cReady.Status != string(volume.CommitStatusSuccess) {
		t.Fatalf("WaitCommitReady: %+v err=%v", cReady, err)
	}
	h.tasks.tasks[task.TaskID(cAsync.CacheTaskID)] = task.Task{
		ID:          task.TaskID(cAsync.CacheTaskID),
		Module:      VolumeTaskModule,
		Kind:        VolumeTaskKindBuildLayerCache,
		Status:      task.StatusFailed,
		MaxAttempts: 3,
	}
	cRetried, err := h.tcpClient.RetryCommitCache(ctx, volID, cAsync.ID, api.RetryCommitCacheRequest{ResetAttempts: true})
	if err != nil || cRetried.Status != string(volume.CommitStatusProcessing) {
		t.Fatalf("RetryCommitCache: %+v err=%v", cRetried, err)
	}

	cWait, err := h.tcpClient.CommitVolume(ctx, volID, api.CommitRequest{Branch: "main", Message: "m2"}, true)
	if err != nil || cWait.Status != string(volume.CommitStatusSuccess) {
		t.Fatalf("CommitVolume wait: %+v err=%v", cWait, err)
	}

	br, err := h.tcpClient.CreateBranch(ctx, volID, api.CreateBranchRequest{Name: "feat/auth", FromRef: "main"})
	if err != nil || br.Name != "feat/auth" {
		t.Fatalf("CreateBranch: %+v err=%v", br, err)
	}
	branches, err := h.tcpClient.ListBranches(ctx, volID)
	if err != nil || len(branches) != 2 {
		t.Fatalf("ListBranches: len=%d err=%v", len(branches), err)
	}
	gotBr, err := h.tcpClient.GetBranch(ctx, volID, "feat/auth")
	if err != nil || gotBr.Name != "feat/auth" {
		t.Fatalf("GetBranch: %+v err=%v", gotBr, err)
	}
	if _, err := h.tcpClient.ResetBranch(ctx, volID, api.ResetBranchRequest{Name: "feat/auth", TargetRef: cAsync.ID, Prune: true}); err != nil {
		t.Fatalf("ResetBranch: %v", err)
	}
	if _, err := h.tcpClient.DiscardUpper(ctx, volID, api.DiscardUpperRequest{Name: "feat/auth"}); err != nil {
		t.Fatalf("DiscardUpper: %v", err)
	}

	tag, err := h.tcpClient.CreateTag(ctx, volID, api.CreateTagRequest{Name: "releases/v1", TargetRef: "main", Message: "v1"})
	if err != nil || tag.Name != "releases/v1" {
		t.Fatalf("CreateTag: %+v err=%v", tag, err)
	}
	tags, err := h.tcpClient.ListTags(ctx, volID)
	if err != nil || len(tags) != 1 {
		t.Fatalf("ListTags: len=%d err=%v", len(tags), err)
	}
	gotTag, err := h.tcpClient.GetTag(ctx, volID, "releases/v1")
	if err != nil || gotTag.Name != "releases/v1" {
		t.Fatalf("GetTag: %+v err=%v", gotTag, err)
	}

	resolved, err := h.tcpClient.ResolveRef(ctx, volID, "releases/v1")
	if err != nil || resolved.ID != cWait.ID {
		t.Fatalf("ResolveRef: %+v err=%v", resolved, err)
	}
	commits, err := h.tcpClient.LogCommits(ctx, volID, "main", 2, 0)
	if err != nil || len(commits) != 2 {
		t.Fatalf("LogCommits: len=%d err=%v", len(commits), err)
	}

	h.volumes.diffEntries = []layer.DiffEntry{
		{Path: "/a.txt", Kind: layer.DiffAdded, NewKind: layer.KindRegular},
		{Path: "/b.txt", Kind: layer.DiffDeleted, OldKind: layer.KindRegular},
	}
	diff, err := h.tcpClient.DiffVolume(ctx, volID, "feat/auth", "main", "/a.txt")
	if err != nil || len(diff) != 2 || diff[0].OldKind != "" || diff[0].NewKind != "regular" || diff[1].OldKind != "regular" || diff[1].NewKind != "" {
		t.Fatalf("DiffVolume: %+v err=%v", diff, err)
	}

	mergeResp, err := h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{
		TargetBranch: "main",
		SourceRef:    "feat/auth",
		Subpath:      "/dir",
	}, true)
	if err != nil || mergeResp.Commit.Status != string(volume.CommitStatusSuccess) || mergeResp.Commit.MergedSubpath != "/dir" {
		t.Fatalf("MergeVolume wait subpath: %+v err=%v", mergeResp, err)
	}

	h.volumes.mergeErr = &volume.ConflictError{
		Conflicts: []volume.Conflict{
			{Path: "/a.txt", Reason: volume.ConflictBothModified},
			{Path: "/b.txt", Reason: volume.ConflictTypeMismatch},
		},
	}
	_, err = h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{TargetBranch: "main", SourceRef: "feat/auth"}, false)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeConflict {
		t.Fatalf("expected 409 conflict, got %v", err)
	}
	wantConflicts := []api.MergeConflict{
		{Path: "/a.txt", Reason: "both_modified"},
		{Path: "/b.txt", Reason: "type_mismatch"},
	}
	if !reflect.DeepEqual(apiErr.Conflicts, wantConflicts) {
		t.Fatalf("conflicts mismatch: got %+v want %+v", apiErr.Conflicts, wantConflicts)
	}
	h.volumes.mergeErr = nil

	now := time.Now().UTC()
	h.volumes.mounts[volume.VolumeID(volID)] = []volume.Mount{
		{
			ID:         "mnt-rw-active",
			VolumeID:   volume.VolumeID(volID),
			Branch:     "main",
			Mode:       volume.MountModeRW,
			HolderKind: volume.MountHolderSandbox,
			HolderID:   "sb-guard-1",
			ExpiresAt:  now.Add(time.Minute),
		},
		{
			ID:         "mnt-ro-active",
			VolumeID:   volume.VolumeID(volID),
			Branch:     "feat/auth",
			Mode:       volume.MountModeRO,
			HolderKind: volume.MountHolderSandbox,
			HolderID:   "sb-ro-1",
			ExpiresAt:  now.Add(time.Minute),
		},
		{
			ID:         "mnt-rw-expired",
			VolumeID:   volume.VolumeID(volID),
			Branch:     "feat/auth",
			Mode:       volume.MountModeRW,
			HolderKind: volume.MountHolderSandbox,
			HolderID:   "sb-exp-1",
			ExpiresAt:  now.Add(-time.Minute),
		},
	}

	mounts, err := h.tcpClient.ListMounts(ctx, volID)
	if err != nil || len(mounts) != 3 {
		t.Fatalf("ListMounts: len=%d err=%v", len(mounts), err)
	}

	assertMountActive := func(t *testing.T, op string, err error) {
		t.Helper()
		var ae *client.APIError
		if !errors.As(err, &ae) || ae.StatusCode != http.StatusConflict || ae.Code != api.CodeMountActive {
			t.Fatalf("%s: expected 409 mount_active, got %v", op, err)
		}
		if !strings.Contains(ae.Message, "sb-guard-1") {
			t.Fatalf("%s: expected holder id in message, got %q", op, ae.Message)
		}
	}

	assertMountActive(t, "WriteFile", h.tcpClient.WriteFile(ctx, volID, "main", "/blocked", 0o644, strings.NewReader("x")))
	assertMountActive(t, "DeletePath", h.tcpClient.DeletePath(ctx, volID, "main", "/dir/bin.dat"))
	_, err = h.tcpClient.CommitVolume(ctx, volID, api.CommitRequest{Branch: "main"}, false)
	assertMountActive(t, "CommitVolume", err)
	_, err = h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{TargetBranch: "main", SourceRef: "feat/auth"}, false)
	assertMountActive(t, "MergeVolume", err)
	_, err = h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{TargetBranch: "main", SourceRef: "feat/auth", Subpath: "/dir"}, false)
	assertMountActive(t, "MergeVolume subpath", err)

	if err := h.tcpClient.WriteFile(ctx, volID, "feat/auth", "/allowed", 0o644, strings.NewReader("ok")); err != nil {
		t.Fatalf("WriteFile on branch with only RO + expired RW mount should succeed: %v", err)
	}

	h.volumes.mounts[volume.VolumeID(volID)] = nil
	if err := h.tcpClient.DeletePath(ctx, volID, "main", "/dir/bin.dat"); err != nil {
		t.Fatalf("DeletePath after mount cleared: %v", err)
	}
	if err := h.tcpClient.DeleteTag(ctx, volID, "releases/v1"); err != nil {
		t.Fatalf("DeleteTag: %v", err)
	}
	if err := h.tcpClient.DeleteBranch(ctx, volID, "feat/auth"); err != nil {
		t.Fatalf("DeleteBranch: %v", err)
	}
	if err := h.tcpClient.DeleteVolume(ctx, asyncResp.Volume.ID); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
}

func TestSandboxesEgressAndTasksRoundTrip(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	volResp, err := h.tcpClient.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:     "sb-rootfs",
		Kind:     "rootfs",
		ImageRef: "alpine:3.20",
	}, true)
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	sb, err := h.tcpClient.CreateSandbox(ctx, api.CreateSandboxRequest{
		ID:           "sb-e2e-1",
		Existing:     &api.ExistingVolumeSpec{VolumeID: volResp.Volume.ID, Branch: "main"},
		VCPUCount:    2,
		MemSizeMiB:   512,
		ExposedPorts: []uint16{8080, 3000},
		Ingress:      &api.IngressConfig{Public: false, MaxBytesPerSec: 1024},
	})
	if err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}
	if sb.ID != "sb-e2e-1" || sb.Status != "running" || sb.VCPUCount != 2 || sb.MemSizeMiB != 512 {
		t.Fatalf("unexpected sandbox: %+v", sb)
	}

	sbs, err := h.tcpClient.ListSandboxes(ctx, false)
	if err != nil || len(sbs) != 1 {
		t.Fatalf("ListSandboxes: len=%d err=%v", len(sbs), err)
	}
	allSbs, err := h.tcpClient.ListSandboxes(ctx, true)
	if err != nil || len(allSbs) != 1 {
		t.Fatalf("ListSandboxes(all=true): len=%d err=%v", len(allSbs), err)
	}
	gotSB, err := h.udsClient.GetSandbox(ctx, sb.ID)
	if err != nil || gotSB.ID != sb.ID {
		t.Fatalf("GetSandbox: %+v err=%v", gotSB, err)
	}

	execResp, err := h.tcpClient.ExecSandbox(ctx, sb.ID, api.ExecRequest{
		Command: "echo",
		Args:    []string{"hello"},
		Stdin:   []byte("stdin-data"),
	})
	if err != nil || execResp.ExitCode != 0 || string(execResp.Stdout) != "ran:echo:stdin-data" || string(execResp.Stderr) != "warn" {
		t.Fatalf("ExecSandbox: %+v err=%v", execResp, err)
	}

	tokResp, err := h.tcpClient.MintIngressToken(ctx, sb.ID, api.IngressTokenRequest{TTLSeconds: 120})
	if err != nil {
		t.Fatalf("MintIngressToken: %v", err)
	}
	if tokResp.SandboxID != sb.ID || tokResp.Token == "" {
		t.Fatalf("unexpected token response: %+v", tokResp)
	}
	wantURL8080 := fmt.Sprintf("https://8080-%s.sandbox.local/_bowl/auth?token=%s", sb.ID, tokResp.Token)
	wantURL3000 := fmt.Sprintf("https://3000-%s.sandbox.local/_bowl/auth?token=%s", sb.ID, tokResp.Token)
	if tokResp.URLs[8080] != wantURL8080 || tokResp.URLs[3000] != wantURL3000 {
		t.Fatalf("unexpected ingress URLs: %+v", tokResp.URLs)
	}
	route, ok := h.routeStore.Lookup(sb.ID)
	if !ok {
		t.Fatalf("expected ingress route registered")
	}
	if _, err := ingress.VerifyToken(route.AuthSecret, sb.ID, tokResp.Token, time.Now().UTC()); err != nil {
		t.Fatalf("VerifyToken failed: %v", err)
	}

	forked, err := h.tcpClient.ForkSandbox(ctx, sb.ID, api.ForkSandboxRequest{
		NewBranch: "fork/b1",
		SandboxID: "sb-e2e-2",
		ReadOnly:  true,
	})
	if err != nil || forked.ID != "sb-e2e-2" || forked.Branch != "fork/b1" || !forked.ReadOnly {
		t.Fatalf("ForkSandbox: %+v err=%v", forked, err)
	}

	_, err = h.tcpClient.CommitSandbox(ctx, forked.ID, api.SandboxCommitRequest{Message: "ro"}, false)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusForbidden || apiErr.Code != api.CodeForbidden {
		t.Fatalf("expected 403 forbidden committing read-only sandbox, got %v", err)
	}

	if err := h.tcpClient.DestroySandbox(ctx, forked.ID); err != nil {
		t.Fatalf("DestroySandbox forked: %v", err)
	}
	if err := h.tcpClient.DestroySandbox(ctx, sb.ID); err != nil {
		t.Fatalf("DestroySandbox: %v", err)
	}

	sec, err := h.tcpClient.CreateEgressSecret(ctx, api.CreateEgressSecretRequest{
		Name:         "openai",
		Placeholder:  "BOWL_OPENAI_KEY",
		Value:        "sk-secret",
		AllowedHosts: []string{"api.openai.com"},
		HeaderNames:  []string{"Authorization"},
	})
	if err != nil || sec.ID == "" {
		t.Fatalf("CreateEgressSecret: %+v err=%v", sec, err)
	}
	pol, err := h.tcpClient.CreateEgressPolicy(ctx, api.CreateEgressPolicyRequest{
		Name:          "default-deny",
		DefaultAction: "deny",
		AllowDomains:  []string{"api.openai.com"},
		AllowedPorts:  []int{443},
	})
	if err != nil || pol.ID == "" {
		t.Fatalf("CreateEgressPolicy: %+v err=%v", pol, err)
	}
	if err := h.tcpClient.BindEgressSecret(ctx, pol.ID, sec.ID); err != nil {
		t.Fatalf("BindEgressSecret: %v", err)
	}
	gotPol, err := h.tcpClient.GetEgressPolicy(ctx, pol.ID)
	if err != nil || !slices.Equal(gotPol.SecretIDs, []string{sec.ID}) {
		t.Fatalf("GetEgressPolicy: %+v err=%v", gotPol, err)
	}
	pols, err := h.tcpClient.ListEgressPolicies(ctx)
	if err != nil || len(pols) != 1 {
		t.Fatalf("ListEgressPolicies: len=%d err=%v", len(pols), err)
	}
	updPol, err := h.tcpClient.UpdateEgressPolicy(ctx, pol.ID, api.UpdateEgressPolicyRequest{
		Name:          "updated",
		DefaultAction: "allow",
	})
	if err != nil || updPol.Name != "updated" || updPol.DefaultAction != "allow" {
		t.Fatalf("UpdateEgressPolicy: %+v err=%v", updPol, err)
	}
	if err := h.tcpClient.UnbindEgressSecret(ctx, pol.ID, sec.ID); err != nil {
		t.Fatalf("UnbindEgressSecret: %v", err)
	}
	secs, err := h.tcpClient.ListEgressSecrets(ctx)
	if err != nil || len(secs) != 1 {
		t.Fatalf("ListEgressSecrets: len=%d err=%v", len(secs), err)
	}
	gotSec, err := h.tcpClient.GetEgressSecret(ctx, sec.ID)
	if err != nil || gotSec.Name != "openai" {
		t.Fatalf("GetEgressSecret: %+v err=%v", gotSec, err)
	}
	newVal := "sk-rotated"
	updSec, err := h.tcpClient.UpdateEgressSecret(ctx, sec.ID, api.UpdateEgressSecretRequest{
		Name:         "openai-v2",
		Placeholder:  "BOWL_OPENAI_KEY",
		Value:        &newVal,
		AllowedHosts: []string{"api.openai.com"},
	})
	if err != nil || updSec.Name != "openai-v2" {
		t.Fatalf("UpdateEgressSecret: %+v err=%v", updSec, err)
	}
	h.egress.audits = []egress.AuditEvent{
		{
			ID:             1,
			SandboxID:      "sb-e2e-1",
			PolicyID:       egress.PolicyID(pol.ID),
			Protocol:       "https",
			Host:           "api.openai.com",
			Port:           443,
			Decision:       egress.ActionAllow,
			SecretInjected: true,
			SecretIDs:      []egress.SecretID{egress.SecretID(sec.ID)},
			CreatedAt:      time.Now().UTC(),
		},
	}
	audits, err := h.tcpClient.ListEgressAudit(ctx, client.EgressAuditFilter{SandboxID: "sb-e2e-1", Decision: "allow", Limit: 10})
	if err != nil || len(audits) != 1 || audits[0].Host != "api.openai.com" {
		t.Fatalf("ListEgressAudit: %+v err=%v", audits, err)
	}
	if err := h.tcpClient.DeleteEgressPolicy(ctx, pol.ID); err != nil {
		t.Fatalf("DeleteEgressPolicy: %v", err)
	}
	if err := h.tcpClient.DeleteEgressSecret(ctx, sec.ID); err != nil {
		t.Fatalf("DeleteEgressSecret: %v", err)
	}

	now := time.Now().UTC()
	h.tasks.tasks["task-1"] = task.Task{
		ID:          "task-1",
		Module:      "volume",
		Kind:        "build_layer_cache",
		Status:      task.StatusFailed,
		Payload:     json.RawMessage(`{"layer_id":"l1"}`),
		LastError:   "disk full",
		Attempt:     3,
		MaxAttempts: 3,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	h.tasks.logs["task-1"] = []task.TaskLog{
		{
			ID:         1,
			TaskID:     "task-1",
			Attempt:    1,
			Status:     task.StatusFailed,
			Message:    "boom",
			DurationMS: 42,
			CreatedAt:  now,
		},
	}

	taskList, err := h.tcpClient.ListTasks(ctx, client.TaskListFilter{Module: "volume", Kind: "build_layer_cache", Status: "failed", Limit: 5})
	if err != nil || len(taskList) != 1 || taskList[0].ID != "task-1" {
		t.Fatalf("ListTasks: %+v err=%v", taskList, err)
	}
	gotTask, err := h.tcpClient.GetTask(ctx, "task-1")
	if err != nil || gotTask.LastError != "disk full" {
		t.Fatalf("GetTask: %+v err=%v", gotTask, err)
	}
	taskLogs, err := h.tcpClient.ListTaskLogs(ctx, "task-1", 10)
	if err != nil || len(taskLogs) != 1 || taskLogs[0].DurationMs != 42 {
		t.Fatalf("ListTaskLogs: %+v err=%v", taskLogs, err)
	}
	retried, err := h.tcpClient.RetryTask(ctx, "task-1", api.RetryTaskRequest{ResetAttempts: true})
	if err != nil || retried.Status != "pending" || retried.Attempt != 0 {
		t.Fatalf("RetryTask: %+v err=%v", retried, err)
	}
}

func TestExposeDefaultsPrivateIngress(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	volResp, err := h.tcpClient.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:     "expose-rootfs",
		Kind:     "rootfs",
		ImageRef: "alpine:3.20",
	}, true)
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	sb, err := h.tcpClient.CreateSandbox(ctx, api.CreateSandboxRequest{
		ID:           "sb-expose-default",
		Existing:     &api.ExistingVolumeSpec{VolumeID: volResp.Volume.ID, Branch: "main"},
		ExposedPorts: []uint16{8080},
	})
	if err != nil {
		t.Fatalf("CreateSandbox with --expose only: %v", err)
	}
	if sb.Ingress == nil || sb.Ingress.Public {
		t.Fatalf("expected private ingress summary, got %+v", sb.Ingress)
	}
	route, ok := h.routeStore.Lookup(sb.ID)
	if !ok || route.Public || len(route.AuthSecret) < ingress.MinAuthSecretBytes {
		t.Fatalf("expected private ingress route with auto-generated secret, ok=%v route=%+v", ok, route)
	}
	tok, err := h.tcpClient.MintIngressToken(ctx, sb.ID, api.IngressTokenRequest{TTLSeconds: 60})
	if err != nil || tok.Token == "" {
		t.Fatalf("MintIngressToken on default private ingress: %+v err=%v", tok, err)
	}

	forked, err := h.tcpClient.ForkSandbox(ctx, sb.ID, api.ForkSandboxRequest{
		NewBranch:    "fork/expose",
		SandboxID:    "sb-fork-expose-default",
		ExposedPorts: []uint16{9090},
	})
	if err != nil {
		t.Fatalf("ForkSandbox with --expose only: %v", err)
	}
	if forked.Ingress == nil || forked.Ingress.Public {
		t.Fatalf("expected private ingress summary on fork, got %+v", forked.Ingress)
	}
	forkTok, err := h.tcpClient.MintIngressToken(ctx, forked.ID, api.IngressTokenRequest{TTLSeconds: 60})
	if err != nil || forkTok.Token == "" {
		t.Fatalf("MintIngressToken on forked default private ingress: %+v err=%v", forkTok, err)
	}
}

func TestPullPolicyAliases(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	if _, err := h.tcpClient.PullImage(ctx, api.PullImageRequest{
		Ref:    "docker.io/library/alpine:3.20",
		Policy: "if-not-present",
	}); err != nil {
		t.Fatalf("PullImage(if-not-present): %v", err)
	}
	if h.images.lastPullPolicy != oci.PullIfNotPresent {
		t.Fatalf("PullImage(if-not-present) mapped to %q, want %q", h.images.lastPullPolicy, oci.PullIfNotPresent)
	}

	if _, err := h.tcpClient.PullImage(ctx, api.PullImageRequest{
		Ref:    "docker.io/library/alpine:3.20",
		Policy: "if_not_present",
	}); err != nil {
		t.Fatalf("PullImage(if_not_present): %v", err)
	}
	if h.images.lastPullPolicy != oci.PullIfNotPresent {
		t.Fatalf("PullImage(if_not_present) mapped to %q, want %q", h.images.lastPullPolicy, oci.PullIfNotPresent)
	}

	_, err := h.tcpClient.PullImage(ctx, api.PullImageRequest{
		Ref:    "docker.io/library/alpine:3.20",
		Policy: "never",
	})
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadRequest || apiErr.Code != api.CodeInvalidInput {
		t.Fatalf("PullImage(never) = %v, want 400 invalid_input", err)
	}

	h.images.lastPullPolicy = ""
	if _, err := h.tcpClient.CreateVolume(ctx, api.CreateVolumeRequest{
		Name:       "vol-pull-alias",
		Kind:       "rootfs",
		ImageRef:   "docker.io/library/alpine:3.20",
		PullPolicy: "if-not-present",
	}, false); err != nil {
		t.Fatalf("CreateVolume(if-not-present): %v", err)
	}
	if h.images.lastPullPolicy != oci.PullIfNotPresent {
		t.Fatalf("CreateVolume(if-not-present) mapped to %q, want %q", h.images.lastPullPolicy, oci.PullIfNotPresent)
	}
}

func TestErrorMappingCoverage(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
		wantErrno  string
	}{
		{"invalid_input_oci", oci.ErrInvalidInput, http.StatusBadRequest, api.CodeInvalidInput, ""},
		{"invalid_ref", oci.ErrInvalidReference, http.StatusBadRequest, api.CodeInvalidInput, ""},
		{"invalid_image", oci.ErrInvalidImage, http.StatusBadRequest, api.CodeInvalidInput, ""},
		{"volume_kind_mismatch", sandbox.ErrVolumeKindMismatch, http.StatusBadRequest, api.CodeInvalidInput, ""},
		{"not_dir", layer.ErrNotDir, http.StatusBadRequest, api.CodeInvalidInput, "ENOTDIR"},
		{"is_dir", layer.ErrIsDir, http.StatusBadRequest, api.CodeInvalidInput, "EISDIR"},
		{"not_regular", layer.ErrNotRegular, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL"},
		{"not_symlink", layer.ErrNotSymlink, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL"},
		{"out_of_range", layer.ErrOutOfRange, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL"},
		{"loop", layer.ErrLoop, http.StatusBadRequest, api.CodeInvalidInput, "ELOOP"},
		{"name_too_long_bare", layer.ErrNameTooLong, http.StatusBadRequest, api.CodeInvalidInput, "ENAMETOOLONG"},
		{"name_too_long_wrapped", fmt.Errorf("%w: %w", volume.ErrInvalidInput, fmt.Errorf("%w: %w", layer.ErrNameTooLong, layer.ErrInvalidInput)), http.StatusBadRequest, api.CodeInvalidInput, "ENAMETOOLONG"},
		{"invalid_input_layer", layer.ErrInvalidInput, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL"},
		{"invalid_input_vol", volume.ErrInvalidInput, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL"},
		{"forbidden_port", ingress.ErrForbiddenPort, http.StatusBadRequest, api.CodeInvalidInput, ""},
		{"invalid_host", ingress.ErrInvalidHost, http.StatusBadRequest, api.CodeInvalidInput, ""},
		{"read_only_vol", volume.ErrReadOnly, http.StatusForbidden, api.CodeForbidden, "EROFS"},
		{"read_only_layer", layer.ErrReadOnly, http.StatusForbidden, api.CodeForbidden, "EROFS"},
		{"protected_branch", volume.ErrProtectedBranch, http.StatusForbidden, api.CodeForbidden, ""},
		{"policy_denied", egress.ErrPolicyDenied, http.StatusForbidden, api.CodeForbidden, ""},
		{"private_ip_blocked", egress.ErrPrivateIPBlocked, http.StatusForbidden, api.CodeForbidden, ""},
		{"not_found_vol", volume.ErrNotFound, http.StatusNotFound, api.CodeNotFound, "ENOENT"},
		{"not_found_layer", layer.ErrNotFound, http.StatusNotFound, api.CodeNotFound, "ENOENT"},
		{"xattr_not_found", layer.ErrXattrNotFound, http.StatusNotFound, api.CodeNotFound, "ENODATA"},
		{"xattr_not_found_wrapped", fmt.Errorf("%w: %w", layer.ErrXattrNotFound, layer.ErrNotFound), http.StatusNotFound, api.CodeNotFound, "ENODATA"},
		{"platform_not_found", oci.ErrPlatformNotFound, http.StatusNotFound, api.CodeNotFound, ""},
		{"not_found_task", task.ErrNotFound, http.StatusNotFound, api.CodeNotFound, ""},
		{"already_exists", volume.ErrAlreadyExists, http.StatusConflict, api.CodeAlreadyExists, "EEXIST"},
		{"already_exists_layer", layer.ErrAlreadyExists, http.StatusConflict, api.CodeAlreadyExists, "EEXIST"},
		{"conflict_error", &volume.ConflictError{Conflicts: []volume.Conflict{{Path: "/x", Reason: volume.ConflictBothAdded}}}, http.StatusConflict, api.CodeConflict, ""},
		{"upper_dirty", volume.ErrUpperDirty, http.StatusConflict, api.CodeConflict, ""},
		{"mount_active", volume.ErrMountActive, http.StatusConflict, api.CodeMountActive, ""},
		{"image_in_use", oci.ErrImageInUse, http.StatusConflict, api.CodeConflict, ""},
		{"not_empty", layer.ErrNotEmpty, http.StatusConflict, api.CodeConflict, "ENOTEMPTY"},
		{"not_running", sandbox.ErrNotRunning, http.StatusConflict, api.CodeNotRunning, ""},
		{"commit_not_ready", volume.ErrCommitNotReady, http.StatusConflict, api.CodeCommitNotReady, ""},
		{"quota_exceeded", volume.ErrQuotaExceeded, http.StatusRequestEntityTooLarge, api.CodeQuotaExceeded, "EDQUOT"},
		{"commit_failed", volume.ErrCommitFailed, http.StatusUnprocessableEntity, api.CodeCommitFailed, ""},
		{"digest_mismatch", oci.ErrDigestMismatch, http.StatusUnprocessableEntity, api.CodeIntegrityMismatch, ""},
		{"integrity_mismatch", volume.ErrIntegrityMismatch, http.StatusUnprocessableEntity, api.CodeIntegrityMismatch, ""},
		{"unsupported", egress.ErrUnsupported, http.StatusNotImplemented, api.CodeUnsupported, ""},
		{"registry_err", oci.ErrRegistry, http.StatusBadGateway, api.CodeUpstreamError, ""},
		{"vmm_api_failed", vmm.ErrAPIFailed, http.StatusBadGateway, api.CodeUpstreamError, ""},
		{"ingress_handshake", sandbox.ErrIngressHandshake, http.StatusBadGateway, api.CodeUpstreamError, ""},
		{"unknown_internal", errors.New("boom"), http.StatusInternalServerError, api.CodeInternal, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, body := mapError(tc.err)
			if status != tc.wantStatus || body.Code != tc.wantCode || body.Errno != tc.wantErrno {
				t.Fatalf("mapError(%v) = (%d, %q, errno=%q), want (%d, %q, errno=%q)", tc.err, status, body.Code, body.Errno, tc.wantStatus, tc.wantCode, tc.wantErrno)
			}
		})
	}
}

func TestFuseMountRoutesLifecycleAndErrors(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	volA, err := h.tcpClient.CreateVolume(ctx, api.CreateVolumeRequest{
		ID:            "vol-fuse-a",
		Name:          "fuse-a",
		DefaultBranch: "trunk",
	}, true)
	if err != nil {
		t.Fatalf("CreateVolume A: %v", err)
	}
	volB, err := h.tcpClient.CreateVolume(ctx, api.CreateVolumeRequest{
		ID:   "vol-fuse-b",
		Name: "fuse-b",
	}, true)
	if err != nil {
		t.Fatalf("CreateVolume B: %v", err)
	}

	assertAPIError := func(t *testing.T, op string, err error, wantStatus int, wantCode, wantErrno string) {
		t.Helper()
		var ae *client.APIError
		if !errors.As(err, &ae) {
			t.Fatalf("%s: expected APIError, got %v", op, err)
		}
		if ae.StatusCode != wantStatus || ae.Code != wantCode || ae.Errno != wantErrno {
			t.Fatalf("%s: got status=%d code=%q errno=%q, want status=%d code=%q errno=%q (msg=%q)",
				op, ae.StatusCode, ae.Code, ae.Errno, wantStatus, wantCode, wantErrno, ae.Message)
		}
	}

	_, err = h.tcpClient.AcquireMount(ctx, volA.Volume.ID, api.AcquireMountRequest{
		Mode:       "rw",
		HolderID:   "host:1",
		TTLSeconds: -5,
	})
	assertAPIError(t, "AcquireMount negative ttl", err, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL")

	mnt, err := h.tcpClient.AcquireMount(ctx, volA.Volume.ID, api.AcquireMountRequest{
		Subpath:    "/work",
		Mode:       "rw",
		HolderID:   "host:100",
		TTLSeconds: 60,
	})
	if err != nil {
		t.Fatalf("AcquireMount default branch/holder: %v", err)
	}
	if mnt.Branch != "trunk" || mnt.HolderKind != string(volume.MountHolderFUSE) || mnt.Subpath != "/work" || mnt.RootIno != 50 {
		t.Fatalf("unexpected mount info: %+v", mnt)
	}
	if h.volumes.lastAcquireOpts.Branch != "trunk" || h.volumes.lastAcquireOpts.HolderKind != volume.MountHolderFUSE {
		t.Fatalf("unexpected acquire opts: %+v", h.volumes.lastAcquireOpts)
	}

	mounts, err := h.tcpClient.ListMounts(ctx, volA.Volume.ID)
	if err != nil || len(mounts) != 1 || mounts[0].Subpath != "/work" || mounts[0].RootIno != 50 {
		t.Fatalf("ListMounts: %+v err=%v", mounts, err)
	}

	err = h.tcpClient.WriteFile(ctx, volA.Volume.ID, "trunk", "/blocked.txt", 0o644, strings.NewReader("x"))
	var mountActiveErr *client.APIError
	if !errors.As(err, &mountActiveErr) || mountActiveErr.StatusCode != http.StatusConflict || mountActiveErr.Code != api.CodeMountActive {
		t.Fatalf("WriteFile with FUSE rw mount: got %v", err)
	}
	if !strings.Contains(mountActiveErr.Message, "unmount fuse holder first") || strings.Contains(mountActiveErr.Message, "sandbox commit") {
		t.Fatalf("unexpected FUSE mount_active message: %q", mountActiveErr.Message)
	}

	hb, err := h.tcpClient.HeartbeatMount(ctx, volA.Volume.ID, mnt.ID, api.HeartbeatMountRequest{})
	if err != nil {
		t.Fatalf("HeartbeatMount default ttl: %v", err)
	}
	if hb.ID != mnt.ID || hb.Subpath != "/work" || hb.RootIno != 50 {
		t.Fatalf("unexpected heartbeat info: %+v", hb)
	}
	if h.volumes.lastHeartbeatTTL != volume.DefaultMountTTL {
		t.Fatalf("HeartbeatMount default TTL = %v, want %v", h.volumes.lastHeartbeatTTL, volume.DefaultMountTTL)
	}

	_, err = h.tcpClient.HeartbeatMount(ctx, volA.Volume.ID, mnt.ID, api.HeartbeatMountRequest{TTLSeconds: 90})
	if err != nil {
		t.Fatalf("HeartbeatMount 90s: %v", err)
	}
	if h.volumes.lastHeartbeatTTL != 90*time.Second {
		t.Fatalf("HeartbeatMount TTL = %v, want 90s", h.volumes.lastHeartbeatTTL)
	}

	_, err = h.tcpClient.HeartbeatMount(ctx, volB.Volume.ID, mnt.ID, api.HeartbeatMountRequest{TTLSeconds: 60})
	assertAPIError(t, "HeartbeatMount cross-volume", err, http.StatusNotFound, api.CodeNotFound, "ENOENT")

	err = h.tcpClient.ReleaseMount(ctx, volB.Volume.ID, mnt.ID)
	assertAPIError(t, "ReleaseMount cross-volume", err, http.StatusNotFound, api.CodeNotFound, "ENOENT")

	_, err = h.tcpClient.MountStatFS(ctx, volB.Volume.ID, mnt.ID)
	assertAPIError(t, "MountStatFS cross-volume", err, http.StatusNotFound, api.CodeNotFound, "ENOENT")

	st, err := h.tcpClient.MountStatFS(ctx, volA.Volume.ID, mnt.ID)
	if err != nil {
		t.Fatalf("MountStatFS: %v", err)
	}
	if st.BlockSize != 4096 || st.MaxNameLen != layer.MaxEntryNameLength || st.Quota.MaxBytes != 10<<20 || st.Usage.Bytes != 4096 {
		t.Fatalf("unexpected StatFS: %+v", st)
	}

	rootIno := mnt.RootIno
	fileAttr, err := h.tcpClient.MountCreate(ctx, volA.Volume.ID, mnt.ID, api.MountCreateRequest{
		DirIno: rootIno,
		Name:   "data.bin",
		Mode:   0o640,
		UID:    1000,
		GID:    1001,
	})
	if err != nil || fileAttr.Kind != "regular" || fileAttr.Mode != 0o640 || fileAttr.UID != 1000 || fileAttr.GID != 1001 {
		t.Fatalf("MountCreate: %+v err=%v", fileAttr, err)
	}

	looked, err := h.tcpClient.MountLookup(ctx, volA.Volume.ID, mnt.ID, rootIno, "data.bin")
	if err != nil || looked.Ino != fileAttr.Ino {
		t.Fatalf("MountLookup: %+v err=%v", looked, err)
	}

	gotAttr, err := h.tcpClient.MountGetAttr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino)
	if err != nil || gotAttr.Ino != fileAttr.Ino {
		t.Fatalf("MountGetAttr: %+v err=%v", gotAttr, err)
	}

	dirAttr, err := h.tcpClient.MountMkdir(ctx, volA.Volume.ID, mnt.ID, api.MountCreateRequest{
		DirIno: rootIno,
		Name:   "sub",
		Mode:   0o755,
	})
	if err != nil || dirAttr.Kind != "dir" {
		t.Fatalf("MountMkdir: %+v err=%v", dirAttr, err)
	}

	symAttr, err := h.tcpClient.MountSymlink(ctx, volA.Volume.ID, mnt.ID, api.MountCreateRequest{
		DirIno: rootIno,
		Name:   "sym",
		Target: "data.bin",
		Mode:   0o777,
	})
	if err != nil || symAttr.Kind != "symlink" {
		t.Fatalf("MountSymlink: %+v err=%v", symAttr, err)
	}
	target, err := h.tcpClient.MountReadLink(ctx, volA.Volume.ID, mnt.ID, symAttr.Ino)
	if err != nil || target != "data.bin" {
		t.Fatalf("MountReadLink: %q err=%v", target, err)
	}

	fifoAttr, err := h.tcpClient.MountMknod(ctx, volA.Volume.ID, mnt.ID, api.MountCreateRequest{
		DirIno: rootIno,
		Name:   "pipe",
		Kind:   "fifo",
		Mode:   0o600,
		Rdev:   7,
	})
	if err != nil || fifoAttr.Kind != "fifo" || fifoAttr.Rdev != 7 {
		t.Fatalf("MountMknod fifo: %+v err=%v", fifoAttr, err)
	}

	regNodAttr, err := h.tcpClient.MountMknod(ctx, volA.Volume.ID, mnt.ID, api.MountCreateRequest{
		DirIno: rootIno,
		Name:   "mknod-reg",
		Kind:   "regular",
		Mode:   0o644,
	})
	if err != nil || regNodAttr.Kind != "regular" {
		t.Fatalf("MountMknod regular: %+v err=%v", regNodAttr, err)
	}

	_, err = h.tcpClient.MountMknod(ctx, volA.Volume.ID, mnt.ID, api.MountCreateRequest{
		DirIno: rootIno,
		Name:   "bad",
		Kind:   "invalid",
		Mode:   0o644,
	})
	assertAPIError(t, "MountMknod invalid kind", err, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL")

	linkAttr, err := h.tcpClient.MountLink(ctx, volA.Volume.ID, mnt.ID, api.MountLinkRequest{
		DirIno:    dirAttr.Ino,
		Name:      "hard.bin",
		TargetIno: fileAttr.Ino,
	})
	if err != nil || linkAttr.Ino != fileAttr.Ino || linkAttr.Nlink != 2 {
		t.Fatalf("MountLink: %+v err=%v", linkAttr, err)
	}

	entries, err := h.tcpClient.MountReadDir(ctx, volA.Volume.ID, mnt.ID, rootIno)
	if err != nil || len(entries) != 5 {
		t.Fatalf("MountReadDir: %+v err=%v", entries, err)
	}

	payload := []byte{0x00, 0x01, 'a', 'b', 'c', 0xfe, 0xff}
	nw, err := h.tcpClient.MountWriteData(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, payload, 3)
	if err != nil || nw != len(payload) {
		t.Fatalf("MountWriteData: nw=%d err=%v", nw, err)
	}

	readBuf := make([]byte, 32)
	nr, err := h.tcpClient.MountReadData(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, readBuf, 0)
	if err != nil {
		t.Fatalf("MountReadData EOF short read: %v", err)
	}
	wantData := append([]byte{0, 0, 0}, payload...)
	if !bytes.Equal(readBuf[:nr], wantData) {
		t.Fatalf("MountReadData got %x, want %x", readBuf[:nr], wantData)
	}

	nrEOF, err := h.tcpClient.MountReadData(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, make([]byte, 8), 100)
	if err != nil || nrEOF != 0 {
		t.Fatalf("MountReadData past EOF: nr=%d err=%v", nrEOF, err)
	}

	_, err = h.tcpClient.MountReadData(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, make([]byte, 4), -1)
	assertAPIError(t, "MountReadData negative offset", err, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL")
	_, err = h.tcpClient.MountWriteData(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, []byte("x"), -1)
	assertAPIError(t, "MountWriteData negative offset", err, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL")

	newMode := uint32(0o755)
	newSize := int64(5)
	tsVal := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	updated, err := h.tcpClient.MountSetAttr(ctx, volA.Volume.ID, mnt.ID, api.MountSetAttrRequest{
		Ino:   fileAttr.Ino,
		Mode:  &newMode,
		Size:  &newSize,
		Mtime: &tsVal,
	})
	if err != nil || updated.Mode != 0o755 || updated.Size != 5 || !updated.Mtime.Equal(tsVal) {
		t.Fatalf("MountSetAttr: %+v err=%v", updated, err)
	}

	xval := []byte{0x00, 0x10, 0xff, 'z'}
	if err := h.tcpClient.MountSetXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "user.bin", xval, layer.XattrCreate); err != nil {
		t.Fatalf("MountSetXattr create: %v", err)
	}
	err = h.tcpClient.MountSetXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "user.bin", xval, layer.XattrCreate)
	assertAPIError(t, "MountSetXattr duplicate create", err, http.StatusConflict, api.CodeAlreadyExists, "EEXIST")

	gotXval, err := h.tcpClient.MountGetXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "user.bin")
	if err != nil || !bytes.Equal(gotXval, xval) {
		t.Fatalf("MountGetXattr: %x err=%v", gotXval, err)
	}
	xnames, err := h.tcpClient.MountListXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino)
	if err != nil || !reflect.DeepEqual(xnames, []string{"user.bin"}) {
		t.Fatalf("MountListXattr: %v err=%v", xnames, err)
	}
	if err := h.tcpClient.MountSetXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "user.bin", []byte("v2"), layer.XattrReplace); err != nil {
		t.Fatalf("MountSetXattr replace: %v", err)
	}
	if err := h.tcpClient.MountRemoveXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "user.bin"); err != nil {
		t.Fatalf("MountRemoveXattr: %v", err)
	}
	_, err = h.tcpClient.MountGetXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "user.bin")
	assertAPIError(t, "MountGetXattr missing", err, http.StatusNotFound, api.CodeNotFound, "ENODATA")

	err = h.tcpClient.MountSetXattr(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "user.big", make([]byte, maxMountXattrBytes+1), 0)
	assertAPIError(t, "MountSetXattr oversized", err, http.StatusBadRequest, api.CodeInvalidInput, "EINVAL")

	if err := h.tcpClient.MountSync(ctx, volA.Volume.ID, mnt.ID); err != nil {
		t.Fatalf("MountSync: %v", err)
	}

	err = h.tcpClient.MountRmdir(ctx, volA.Volume.ID, mnt.ID, api.MountEntryRequest{DirIno: rootIno, Name: "sub"})
	assertAPIError(t, "MountRmdir non-empty", err, http.StatusConflict, api.CodeConflict, "ENOTEMPTY")

	if err := h.tcpClient.MountRename(ctx, volA.Volume.ID, mnt.ID, api.MountRenameRequest{
		OldDirIno: dirAttr.Ino,
		OldName:   "hard.bin",
		NewDirIno: rootIno,
		NewName:   "moved.bin",
	}); err != nil {
		t.Fatalf("MountRename: %v", err)
	}
	if err := h.tcpClient.MountRmdir(ctx, volA.Volume.ID, mnt.ID, api.MountEntryRequest{DirIno: rootIno, Name: "sub"}); err != nil {
		t.Fatalf("MountRmdir empty: %v", err)
	}
	if err := h.tcpClient.MountUnlink(ctx, volA.Volume.ID, mnt.ID, api.MountEntryRequest{DirIno: rootIno, Name: "moved.bin"}); err != nil {
		t.Fatalf("MountUnlink: %v", err)
	}

	_, err = h.tcpClient.MountLookup(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, "x")
	assertAPIError(t, "MountLookup on non-dir", err, http.StatusBadRequest, api.CodeInvalidInput, "ENOTDIR")

	_, err = h.tcpClient.MountReadData(ctx, volA.Volume.ID, mnt.ID, rootIno, make([]byte, 8), 0)
	assertAPIError(t, "MountReadData on dir", err, http.StatusBadRequest, api.CodeInvalidInput, "EISDIR")

	_, err = h.tcpClient.MountLookup(ctx, volA.Volume.ID, mnt.ID, rootIno, strings.Repeat("a", layer.MaxEntryNameLength+1))
	assertAPIError(t, "MountLookup name too long", err, http.StatusBadRequest, api.CodeInvalidInput, "ENAMETOOLONG")

	fm := h.volumes.fuseMounts[volume.MountID(mnt.ID)]
	fm.mu.Lock()
	fm.nextErr = layer.ErrLoop
	fm.mu.Unlock()
	_, err = h.tcpClient.MountLookup(ctx, volA.Volume.ID, mnt.ID, rootIno, "loop")
	assertAPIError(t, "MountLookup ELOOP", err, http.StatusBadRequest, api.CodeInvalidInput, "ELOOP")

	fm.mu.Lock()
	fm.nextErr = volume.ErrQuotaExceeded
	fm.mu.Unlock()
	_, err = h.tcpClient.MountWriteData(ctx, volA.Volume.ID, mnt.ID, fileAttr.Ino, []byte("over"), 0)
	assertAPIError(t, "MountWriteData EDQUOT", err, http.StatusRequestEntityTooLarge, api.CodeQuotaExceeded, "EDQUOT")

	roMnt, err := h.tcpClient.AcquireMount(ctx, volB.Volume.ID, api.AcquireMountRequest{
		Mode:     "ro",
		HolderID: "host:ro",
	})
	if err != nil {
		t.Fatalf("AcquireMount RO: %v", err)
	}
	_, err = h.tcpClient.MountCreate(ctx, volB.Volume.ID, roMnt.ID, api.MountCreateRequest{
		DirIno: roMnt.RootIno,
		Name:   "nope",
		Mode:   0o644,
	})
	assertAPIError(t, "MountCreate on RO mount", err, http.StatusForbidden, api.CodeForbidden, "EROFS")

	if err := h.tcpClient.ReleaseMount(ctx, volA.Volume.ID, mnt.ID); err != nil {
		t.Fatalf("ReleaseMount A: %v", err)
	}
	err = h.tcpClient.ReleaseMount(ctx, volA.Volume.ID, mnt.ID)
	assertAPIError(t, "ReleaseMount already released", err, http.StatusNotFound, api.CodeNotFound, "ENOENT")
	_, err = h.tcpClient.MountStatFS(ctx, volA.Volume.ID, mnt.ID)
	assertAPIError(t, "MountStatFS after release", err, http.StatusNotFound, api.CodeNotFound, "ENOENT")
}

func TestNilOptionalModulesReturn501(t *testing.T) {
	svc, err := New(Options{DriverName: "mock"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)

	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	assert501 := func(t *testing.T, name string, err error) {
		t.Helper()
		var ae *client.APIError
		if !errors.As(err, &ae) || ae.StatusCode != http.StatusNotImplemented || ae.Code != api.CodeUnsupported {
			t.Fatalf("%s: expected 501 unsupported, got %v", name, err)
		}
	}

	_, err = cli.ListEgressPolicies(ctx)
	assert501(t, "ListEgressPolicies", err)
	_, err = cli.ListSandboxes(ctx, false)
	assert501(t, "ListSandboxes", err)
	_, err = cli.ListImages(ctx)
	assert501(t, "ListImages", err)
	_, err = cli.ListVolumes(ctx)
	assert501(t, "ListVolumes", err)
	_, err = cli.AcquireMount(ctx, "vol-1", api.AcquireMountRequest{Mode: "rw", HolderID: "h1"})
	assert501(t, "AcquireMount", err)
	_, err = cli.MountStatFS(ctx, "vol-1", "mnt-1")
	assert501(t, "MountStatFS", err)
	_, err = cli.ListTasks(ctx, client.TaskListFilter{})
	assert501(t, "ListTasks", err)
	_, err = cli.GC(ctx)
	assert501(t, "GC", err)
}

func TestPostgresEndToEndOptional(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	tmpDir := t.TempDir()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	layerStore, err := layer.New(ctx, layer.Options{DB: pool, Objects: objStore})
	if err != nil {
		t.Fatalf("layer.New: %v", err)
	}
	sched, err := NewScheduler(ctx, SchedulerOptions{DB: pool, Concurrency: 2})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close(context.Background()) })

	ociStore, err := oci.New(ctx, oci.Options{DB: pool, Layers: layerStore})
	if err != nil {
		t.Fatalf("oci.New: %v", err)
	}
	volStore, err := volume.New(ctx, volume.Options{
		DB:           pool,
		Layers:       layerStore,
		Objects:      objStore,
		Outbox:       sched.VolumeOutbox(),
		BlockDataDir: filepath.Join(tmpDir, "blocks"),
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volStore.Close() })

	if err := sched.Start(ctx, SchedulerTargets{Volumes: volStore}); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}

	svc, err := New(Options{
		DB:         pool,
		Images:     ociStore,
		Volumes:    volStore,
		Scheduler:  sched,
		DriverName: "mock",
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)
	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	health, err := cli.Health(ctx)
	if err != nil || health.Database != "ok" {
		t.Fatalf("Health with PG: %+v err=%v", health, err)
	}

	created, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{Name: "pg-vol"}, true)
	if err != nil || created.Commit.Status != string(volume.CommitStatusSuccess) {
		t.Fatalf("CreateVolume PG: %+v err=%v", created, err)
	}
	if err := cli.WriteFile(ctx, created.Volume.ID, "main", "/hello.txt", 0o644, strings.NewReader("world")); err != nil {
		t.Fatalf("WriteFile PG: %v", err)
	}
	c, err := cli.CommitVolume(ctx, created.Volume.ID, api.CommitRequest{Branch: "main", Message: "init"}, true)
	if err != nil || c.Status != string(volume.CommitStatusSuccess) {
		t.Fatalf("CommitVolume PG: %+v err=%v", c, err)
	}
	rc, err := cli.ReadFile(ctx, created.Volume.ID, c.ID, "/hello.txt")
	if err != nil {
		t.Fatalf("ReadFile PG: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "world" {
		t.Fatalf("ReadFile PG = %q, want world", string(got))
	}

	mnt, err := cli.AcquireMount(ctx, created.Volume.ID, api.AcquireMountRequest{
		Mode:     "rw",
		HolderID: "pg-test:1",
	})
	if err != nil {
		t.Fatalf("AcquireMount PG: %v", err)
	}
	fAttr, err := cli.MountCreate(ctx, created.Volume.ID, mnt.ID, api.MountCreateRequest{
		DirIno: mnt.RootIno,
		Name:   "fuse.txt",
		Mode:   0o644,
	})
	if err != nil {
		t.Fatalf("MountCreate PG: %v", err)
	}
	if _, err := cli.MountWriteData(ctx, created.Volume.ID, mnt.ID, fAttr.Ino, []byte("from-fuse"), 0); err != nil {
		t.Fatalf("MountWriteData PG: %v", err)
	}
	buf := make([]byte, 32)
	n, err := cli.MountReadData(ctx, created.Volume.ID, mnt.ID, fAttr.Ino, buf, 0)
	if err != nil || string(buf[:n]) != "from-fuse" {
		t.Fatalf("MountReadData PG: %q err=%v", string(buf[:n]), err)
	}
	if err := cli.MountSetXattr(ctx, created.Volume.ID, mnt.ID, fAttr.Ino, "user.pg", []byte("ok"), layer.XattrCreate); err != nil {
		t.Fatalf("MountSetXattr PG: %v", err)
	}
	xv, err := cli.MountGetXattr(ctx, created.Volume.ID, mnt.ID, fAttr.Ino, "user.pg")
	if err != nil || string(xv) != "ok" {
		t.Fatalf("MountGetXattr PG: %q err=%v", string(xv), err)
	}
	if err := cli.MountSync(ctx, created.Volume.ID, mnt.ID); err != nil {
		t.Fatalf("MountSync PG: %v", err)
	}
	if err := cli.ReleaseMount(ctx, created.Volume.ID, mnt.ID); err != nil {
		t.Fatalf("ReleaseMount PG: %v", err)
	}
}
