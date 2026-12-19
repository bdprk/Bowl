package sandbox

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

func TestMigrateInvalidInputs(t *testing.T) {
	if err := Migrate(nil, nil); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Migrate(nil, nil) = %v, want ErrNilContext", err)
	}
	if err := Migrate(context.Background(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Migrate(ctx, nil) = %v, want ErrInvalidInput", err)
	}
}

func TestSandboxRowConversionRoundTrip(t *testing.T) {
	createdAt := time.Unix(1700000000, 123456789).UTC()
	stoppedAt := time.Unix(1700000100, 987654321).UTC()
	orig := Sandbox{
		ID:             "sb-rt-1",
		Status:         StatusStopped,
		VolumeID:       volume.VolumeID("vol-1"),
		Branch:         "main",
		BaseCommitID:   volume.CommitID("commit-1"),
		BaseLayerID:    layer.LayerID("layer-1"),
		MountID:        volume.MountID("mount-1"),
		ReadOnly:       true,
		VCPUCount:      4,
		MemSizeMiB:     1024,
		EgressPolicyID: egress.PolicyID("pol-1"),
		WorkDir:        "/tmp/sb-rt-1",
		VhostSocket:    "/tmp/sb-rt-1/blk.sock",
		ExposedPorts:   []uint16{3000, 8080},
		Ingress: &IngressSummary{
			Public:         false,
			MaxConns:       32,
			MaxBytesPerSec: 1 << 20,
		},
		CreatedAt: createdAt,
		StoppedAt: stoppedAt,
	}

	params := insertSandboxParams(orig)
	got := sandboxFromRow(sqlcgen.SandboxSandbox{
		ID:                    params.ID,
		Status:                params.Status,
		VolumeID:              params.VolumeID,
		Branch:                params.Branch,
		BaseCommitID:          params.BaseCommitID,
		BaseLayerID:           params.BaseLayerID,
		MountID:               params.MountID,
		ReadOnly:              params.ReadOnly,
		VcpuCount:             params.VcpuCount,
		MemSizeMib:            params.MemSizeMib,
		EgressPolicyID:        params.EgressPolicyID,
		ExposedPorts:          params.ExposedPorts,
		IngressPublic:         params.IngressPublic,
		IngressMaxConns:       params.IngressMaxConns,
		IngressMaxBytesPerSec: params.IngressMaxBytesPerSec,
		WorkDir:               params.WorkDir,
		VhostSocket:           params.VhostSocket,
		CreatedAtNs:           params.CreatedAtNs,
		StoppedAtNs:           params.StoppedAtNs,
	})

	if got.ID != orig.ID || got.Status != orig.Status || got.VolumeID != orig.VolumeID ||
		got.Branch != orig.Branch || got.BaseCommitID != orig.BaseCommitID ||
		got.BaseLayerID != orig.BaseLayerID || got.MountID != orig.MountID ||
		got.ReadOnly != orig.ReadOnly || got.VCPUCount != orig.VCPUCount ||
		got.MemSizeMiB != orig.MemSizeMiB || got.EgressPolicyID != orig.EgressPolicyID ||
		got.WorkDir != orig.WorkDir || got.VhostSocket != orig.VhostSocket ||
		!slices.Equal(got.ExposedPorts, orig.ExposedPorts) ||
		!got.CreatedAt.Equal(orig.CreatedAt) || !got.StoppedAt.Equal(orig.StoppedAt) {
		t.Fatalf("round-trip mismatch:\n got: %+v\nwant: %+v", got, orig)
	}
	if got.Ingress == nil || *got.Ingress != *orig.Ingress {
		t.Fatalf("Ingress mismatch: got %+v, want %+v", got.Ingress, orig.Ingress)
	}

	noIng := sandboxFromRow(sqlcgen.SandboxSandbox{
		ID:          "sb-no-ing",
		Status:      string(StatusRunning),
		CreatedAtNs: createdAt.UnixNano(),
	})
	if noIng.Ingress != nil {
		t.Fatalf("expected nil Ingress, got %+v", noIng.Ingress)
	}
	if !noIng.StoppedAt.IsZero() {
		t.Fatalf("expected zero StoppedAt, got %v", noIng.StoppedAt)
	}
}

func TestCreateAutoGeneratesAuthSecretAndMintIngressTokenInMemory(t *testing.T) {
	ctx := context.Background()
	workDir, err := os.MkdirTemp("/tmp", "bowl-tok-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	routeStore := ingress.NewMemoryRouteStore()
	mgr, err := NewManager(Options{
		Volumes:     &stubVolumeStore{},
		Ingress:     routeStore,
		VMM:         vmm.NewMockDriver(),
		BlockServer: fakeSockBlockDriver{},
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	sbPriv, err := mgr.Create(ctx, CreateOptions{
		ID:           "sb-priv-auto",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		VCPUCount:    2,
		MemSizeMiB:   512,
		ExposedPorts: []uint16{8080, 3000},
		Ingress: &IngressOptions{
			Public:         false,
			MaxBytesPerSec: 4096,
		},
	})
	if err != nil {
		t.Fatalf("Create private auto-secret: %v", err)
	}
	if sbPriv.VCPUCount != 2 || sbPriv.MemSizeMiB != 512 {
		t.Fatalf("unexpected vcpu/mem: %+v", sbPriv)
	}
	if sbPriv.Ingress == nil || sbPriv.Ingress.Public || sbPriv.Ingress.MaxConns != ingress.DefaultMaxConns || sbPriv.Ingress.MaxBytesPerSec != 4096 {
		t.Fatalf("unexpected IngressSummary: %+v", sbPriv.Ingress)
	}
	if !sbPriv.StoppedAt.IsZero() {
		t.Fatalf("running sandbox StoppedAt should be zero, got %v", sbPriv.StoppedAt)
	}

	route, ok := routeStore.Lookup(string(sbPriv.ID))
	if !ok {
		t.Fatalf("expected route registered for %s", sbPriv.ID)
	}
	if len(route.AuthSecret) != ingress.MinAuthSecretBytes {
		t.Fatalf("auto-generated AuthSecret length = %d, want %d", len(route.AuthSecret), ingress.MinAuthSecretBytes)
	}

	beforeMint := time.Now().UTC()
	tokDefault, err := mgr.MintIngressToken(ctx, sbPriv.ID, 0)
	if err != nil {
		t.Fatalf("MintIngressToken default ttl: %v", err)
	}
	if tokDefault.SandboxID != sbPriv.ID {
		t.Fatalf("SandboxID = %s, want %s", tokDefault.SandboxID, sbPriv.ID)
	}
	if !slices.Equal(tokDefault.ExposedPorts, []uint16{3000, 8080}) {
		t.Fatalf("ExposedPorts = %v, want [3000 8080]", tokDefault.ExposedPorts)
	}
	if ttl := tokDefault.ExpiresAt.Sub(beforeMint); ttl < 14*time.Minute || ttl > 16*time.Minute {
		t.Fatalf("default TTL out of range: %v", ttl)
	}
	verifiedExp, err := ingress.VerifyToken(route.AuthSecret, string(sbPriv.ID), tokDefault.Token, time.Now().UTC())
	if err != nil {
		t.Fatalf("ingress.VerifyToken failed: %v", err)
	}
	if !verifiedExp.Equal(tokDefault.ExpiresAt) {
		t.Fatalf("verified exp = %v, want %v", verifiedExp, tokDefault.ExpiresAt)
	}

	tokCustom, err := mgr.MintIngressToken(ctx, sbPriv.ID, 2*time.Minute)
	if err != nil {
		t.Fatalf("MintIngressToken custom ttl: %v", err)
	}
	if _, err := ingress.VerifyToken(route.AuthSecret, string(sbPriv.ID), tokCustom.Token, time.Now().UTC()); err != nil {
		t.Fatalf("ingress.VerifyToken custom failed: %v", err)
	}
	if ttl := tokCustom.ExpiresAt.Sub(beforeMint); ttl < time.Minute || ttl > 3*time.Minute {
		t.Fatalf("custom TTL out of range: %v", ttl)
	}

	sbPub, err := mgr.Create(ctx, CreateOptions{
		ID:           "sb-pub",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{Public: true, MaxConns: 10},
	})
	if err != nil {
		t.Fatalf("Create public: %v", err)
	}
	if _, err := mgr.MintIngressToken(ctx, sbPub.ID, time.Minute); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("MintIngressToken(public) = %v, want ErrInvalidInput", err)
	}

	sbNoIng, err := mgr.Create(ctx, CreateOptions{
		ID:       "sb-no-ing",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create without ingress: %v", err)
	}
	if sbNoIng.Ingress != nil {
		t.Fatalf("expected nil Ingress, got %+v", sbNoIng.Ingress)
	}
	if _, err := mgr.MintIngressToken(ctx, sbNoIng.ID, time.Minute); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("MintIngressToken(no ingress) = %v, want ErrInvalidInput", err)
	}

	if _, err := mgr.MintIngressToken(nil, sbPriv.ID, time.Minute); !errors.Is(err, ErrNilContext) {
		t.Fatalf("MintIngressToken(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := mgr.MintIngressToken(ctx, "", time.Minute); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("MintIngressToken(empty id) = %v, want ErrInvalidInput", err)
	}
	if _, err := mgr.MintIngressToken(ctx, "sb-missing", time.Minute); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MintIngressToken(missing) = %v, want ErrNotFound", err)
	}

	listRunning, err := mgr.ListSandboxes(ctx, ListOptions{IncludeStopped: false})
	if err != nil || len(listRunning) != 3 {
		t.Fatalf("ListSandboxes(false) = (%d, %v), want 3", len(listRunning), err)
	}
	listAll, err := mgr.ListSandboxes(ctx, ListOptions{IncludeStopped: true})
	if err != nil || len(listAll) != 3 {
		t.Fatalf("ListSandboxes(true) = (%d, %v), want 3", len(listAll), err)
	}

	mgr.mu.RLock()
	instPriv := mgr.sandboxes[sbPriv.ID]
	mgr.mu.RUnlock()
	instPriv.commitMu.Lock()
	instPriv.destroyed = true
	instPriv.commitMu.Unlock()
	if _, err := mgr.MintIngressToken(ctx, sbPriv.ID, time.Minute); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("MintIngressToken(destroyed) = %v, want ErrNotRunning", err)
	}
}

func TestPostgresMetadataPersistenceReconciliationAndMintIngressToken(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	workDir, err := os.MkdirTemp("/tmp", "bowl-pgsb-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	routeStore := ingress.NewMemoryRouteStore()
	mgr1, err := NewManager(Options{
		DB:          pool,
		Volumes:     &stubVolumeStore{},
		Ingress:     routeStore,
		VMM:         vmm.NewMockDriver(),
		BlockServer: fakeSockBlockDriver{},
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("NewManager #1: %v", err)
	}
	defer mgr1.Close()

	sb1, err := mgr1.Create(ctx, CreateOptions{
		ID:           "sb-pg-1",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		VCPUCount:    2,
		MemSizeMiB:   256,
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{MaxConns: 16, MaxBytesPerSec: 8192},
	})
	if err != nil {
		t.Fatalf("Create sb-pg-1: %v", err)
	}

	tok, err := mgr1.MintIngressToken(ctx, sb1.ID, 5*time.Minute)
	if err != nil {
		t.Fatalf("MintIngressToken sb-pg-1: %v", err)
	}
	route1, ok := routeStore.Lookup(string(sb1.ID))
	if !ok {
		t.Fatalf("missing route for sb-pg-1")
	}
	if _, err := ingress.VerifyToken(route1.AuthSecret, string(sb1.ID), tok.Token, time.Now().UTC()); err != nil {
		t.Fatalf("VerifyToken sb-pg-1: %v", err)
	}

	sb2, err := mgr1.Create(ctx, CreateOptions{
		ID:         "sb-pg-2",
		Existing:   &ExistingVolumeSpec{VolumeID: "vol-2", Branch: "dev", ReadOnly: true},
		VCPUCount:  4,
		MemSizeMiB: 1024,
	})
	if err != nil {
		t.Fatalf("Create sb-pg-2: %v", err)
	}

	if err := mgr1.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb-pg-1: %v", err)
	}

	gotStopped, err := mgr1.Get(ctx, sb1.ID)
	if err != nil {
		t.Fatalf("Get stopped sb-pg-1: %v", err)
	}
	if gotStopped.Status != StatusStopped || gotStopped.StoppedAt.IsZero() {
		t.Fatalf("expected stopped status with StoppedAt, got %+v", gotStopped)
	}
	if gotStopped.VCPUCount != 2 || gotStopped.MemSizeMiB != 256 || !slices.Equal(gotStopped.ExposedPorts, []uint16{8080}) {
		t.Fatalf("persisted metadata mismatch: %+v", gotStopped)
	}
	if gotStopped.Ingress == nil || gotStopped.Ingress.Public || gotStopped.Ingress.MaxConns != 16 || gotStopped.Ingress.MaxBytesPerSec != 8192 {
		t.Fatalf("persisted IngressSummary mismatch: %+v", gotStopped.Ingress)
	}

	if _, err := mgr1.MintIngressToken(ctx, sb1.ID, time.Minute); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("MintIngressToken(stopped in DB) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr1.MintIngressToken(ctx, "sb-does-not-exist", time.Minute); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MintIngressToken(missing) = %v, want ErrNotFound", err)
	}

	if _, err := mgr1.Create(ctx, CreateOptions{
		ID:       sb1.ID,
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("Create duplicate stopped ID = %v, want ErrAlreadyExists", err)
	}

	runningLegacy, err := mgr1.List(ctx)
	if err != nil || len(runningLegacy) != 1 || runningLegacy[0].ID != sb2.ID {
		t.Fatalf("List = (%+v, %v), want [sb-pg-2]", runningLegacy, err)
	}
	runningOnly, err := mgr1.ListSandboxes(ctx, ListOptions{IncludeStopped: false})
	if err != nil || len(runningOnly) != 1 || runningOnly[0].ID != sb2.ID {
		t.Fatalf("ListSandboxes(false) = (%+v, %v), want [sb-pg-2]", runningOnly, err)
	}
	allList, err := mgr1.ListSandboxes(ctx, ListOptions{IncludeStopped: true})
	if err != nil || len(allList) != 2 {
		t.Fatalf("ListSandboxes(true) = (%+v, %v), want 2", allList, err)
	}

	workDir2, err := os.MkdirTemp("/tmp", "bowl-pgsb2-*")
	if err != nil {
		t.Fatalf("MkdirTemp #2: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir2) })

	mgr2, err := NewManager(Options{
		DB:          pool,
		SkipMigrate: true,
		Volumes:     &stubVolumeStore{},
		Ingress:     ingress.NewMemoryRouteStore(),
		VMM:         vmm.NewMockDriver(),
		BlockServer: fakeSockBlockDriver{},
		WorkDir:     workDir2,
	})
	if err != nil {
		t.Fatalf("NewManager #2: %v", err)
	}

	reconciled, err := mgr2.Get(ctx, sb2.ID)
	if err != nil {
		t.Fatalf("Get reconciled sb-pg-2: %v", err)
	}
	if reconciled.Status != StatusStopped || reconciled.StoppedAt.IsZero() {
		t.Fatalf("expected sb-pg-2 reconciled to stopped, got %+v", reconciled)
	}
	if !reconciled.ReadOnly || reconciled.VCPUCount != 4 || reconciled.MemSizeMiB != 1024 {
		t.Fatalf("reconciled fields mismatch: %+v", reconciled)
	}

	runningAfterRestart, err := mgr2.ListSandboxes(ctx, ListOptions{IncludeStopped: false})
	if err != nil || len(runningAfterRestart) != 0 {
		t.Fatalf("ListSandboxes(false) after restart = (%+v, %v), want empty", runningAfterRestart, err)
	}
	allAfterRestart, err := mgr2.ListSandboxes(ctx, ListOptions{IncludeStopped: true})
	if err != nil || len(allAfterRestart) != 2 {
		t.Fatalf("ListSandboxes(true) after restart = (%+v, %v), want 2", allAfterRestart, err)
	}
	if _, err := mgr2.MintIngressToken(ctx, sb2.ID, time.Minute); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("MintIngressToken(reconciled) = %v, want ErrNotRunning", err)
	}

	sb3, err := mgr2.Create(ctx, CreateOptions{
		ID:       "sb-pg-3",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-3", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create sb-pg-3: %v", err)
	}
	if err := mgr2.Close(); err != nil {
		t.Fatalf("mgr2.Close: %v", err)
	}
	row3, err := sqlcgen.New(pool).GetSandbox(ctx, string(sb3.ID))
	if err != nil {
		t.Fatalf("GetSandbox sb-pg-3 after Close: %v", err)
	}
	if row3.Status != string(StatusStopped) || row3.StoppedAtNs <= 0 {
		t.Fatalf("expected sb-pg-3 stopped after Close, got %+v", row3)
	}

	workDir3, err := os.MkdirTemp("/tmp", "bowl-pgsb3-*")
	if err != nil {
		t.Fatalf("MkdirTemp #3: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir3) })
	mgr3, err := NewManager(Options{
		DB:          pool,
		SkipMigrate: true,
		Volumes:     &stubVolumeStore{},
		VMM:         &failingJailerVMM{chrootBase: workDir3, startErr: errors.New("boot failed")},
		BlockServer: fakeSockBlockDriver{},
		WorkDir:     workDir3,
	})
	if err != nil {
		t.Fatalf("NewManager #3: %v", err)
	}
	defer mgr3.Close()

	if _, err := mgr3.Create(ctx, CreateOptions{
		ID:       "sb-boot-err",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	}); err == nil {
		t.Fatalf("expected boot failure")
	}
	if _, err := mgr3.Get(ctx, "sb-boot-err"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed boot leaked DB row: Get err = %v, want ErrNotFound", err)
	}
}
