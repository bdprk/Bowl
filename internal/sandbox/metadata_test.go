package sandbox

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	if _, err := mgr1.Exec(ctx, sb1.ID, ExecRequest{Command: "echo"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Exec(stopped in DB) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr1.Commit(ctx, sb1.ID, CommitOptions{}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Commit(stopped in DB) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr1.Fork(ctx, sb1.ID, ForkOptions{NewBranch: "fork-stopped"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Fork(stopped in DB) = %v, want ErrNotRunning", err)
	}
	if err := mgr1.Destroy(ctx, sb1.ID); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Destroy(stopped in DB) = %v, want ErrNotRunning", err)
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
	if _, err := mgr2.Exec(ctx, sb2.ID, ExecRequest{Command: "echo"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Exec(reconciled) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr2.Commit(ctx, sb2.ID, CommitOptions{}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Commit(reconciled) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr2.Fork(ctx, sb2.ID, ForkOptions{NewBranch: "fork-reconciled"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Fork(reconciled) = %v, want ErrNotRunning", err)
	}
	if err := mgr2.Destroy(ctx, sb2.ID); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Destroy(reconciled) = %v, want ErrNotRunning", err)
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

type fakeSandboxRow struct {
	row *sqlcgen.SandboxSandbox
}

func (r fakeSandboxRow) Scan(dest ...any) error {
	if r.row == nil {
		return pgx.ErrNoRows
	}
	*(dest[0].(*string)) = r.row.ID
	*(dest[1].(*string)) = r.row.Status
	*(dest[2].(*string)) = r.row.VolumeID
	*(dest[3].(*string)) = r.row.Branch
	*(dest[4].(*string)) = r.row.BaseCommitID
	*(dest[5].(*string)) = r.row.BaseLayerID
	*(dest[6].(*string)) = r.row.MountID
	*(dest[7].(*bool)) = r.row.ReadOnly
	*(dest[8].(*int32)) = r.row.VcpuCount
	*(dest[9].(*int32)) = r.row.MemSizeMib
	*(dest[10].(*string)) = r.row.EgressPolicyID
	*(dest[11].(*[]int32)) = r.row.ExposedPorts
	*(dest[12].(*bool)) = r.row.IngressPublic
	*(dest[13].(*int32)) = r.row.IngressMaxConns
	*(dest[14].(*int64)) = r.row.IngressMaxBytesPerSec
	*(dest[15].(*string)) = r.row.WorkDir
	*(dest[16].(*string)) = r.row.VhostSocket
	*(dest[17].(*int64)) = r.row.CreatedAtNs
	*(dest[18].(*int64)) = r.row.StoppedAtNs
	return nil
}

type fakeSandboxDB struct {
	rows map[string]sqlcgen.SandboxSandbox
}

func (db *fakeSandboxDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (db *fakeSandboxDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query call")
}

func (db *fakeSandboxDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	if len(args) == 1 {
		if id, ok := args[0].(string); ok {
			if row, found := db.rows[id]; found {
				cp := row
				return fakeSandboxRow{row: &cp}
			}
		}
	}
	return fakeSandboxRow{}
}

func TestStoppedPersistedSandboxReturnsErrNotRunning(t *testing.T) {
	ctx := context.Background()
	workDir, err := os.MkdirTemp("/tmp", "bowl-stopped-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	mgr, err := NewManager(Options{
		Volumes:     &stubVolumeStore{},
		VMM:         vmm.NewMockDriver(),
		BlockServer: fakeSockBlockDriver{},
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	now := time.Now().UTC().UnixNano()
	mgr.queries = sqlcgen.New(&fakeSandboxDB{
		rows: map[string]sqlcgen.SandboxSandbox{
			"sb-stopped-1": {
				ID:          "sb-stopped-1",
				Status:      string(StatusStopped),
				VolumeID:    "vol-1",
				Branch:      "main",
				CreatedAtNs: now - int64(time.Minute),
				StoppedAtNs: now,
			},
		},
	})

	got, err := mgr.Get(ctx, "sb-stopped-1")
	if err != nil || got.Status != StatusStopped {
		t.Fatalf("Get(stopped) = (%+v, %v), want StatusStopped", got, err)
	}

	if _, err := mgr.Exec(ctx, "sb-stopped-1", ExecRequest{Command: "echo"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Exec(stopped) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr.Commit(ctx, "sb-stopped-1", CommitOptions{}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Commit(stopped) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr.Fork(ctx, "sb-stopped-1", ForkOptions{NewBranch: "fork-1"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Fork(stopped) = %v, want ErrNotRunning", err)
	}
	if err := mgr.Destroy(ctx, "sb-stopped-1"); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Destroy(stopped) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr.DialIngress(ctx, "sb-stopped-1", 8080); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("DialIngress(stopped) = %v, want ErrNotRunning", err)
	}
	if _, err := mgr.MintIngressToken(ctx, "sb-stopped-1", time.Minute); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("MintIngressToken(stopped) = %v, want ErrNotRunning", err)
	}

	if _, err := mgr.Exec(ctx, "sb-missing-1", ExecRequest{Command: "echo"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Exec(missing) = %v, want ErrNotFound", err)
	}
	if _, err := mgr.Commit(ctx, "sb-missing-1", CommitOptions{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Commit(missing) = %v, want ErrNotFound", err)
	}
	if _, err := mgr.Fork(ctx, "sb-missing-1", ForkOptions{NewBranch: "fork-1"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Fork(missing) = %v, want ErrNotFound", err)
	}
	if err := mgr.Destroy(ctx, "sb-missing-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Destroy(missing) = %v, want ErrNotFound", err)
	}
	if _, err := mgr.DialIngress(ctx, "sb-missing-1", 8080); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DialIngress(missing) = %v, want ErrNotFound", err)
	}
	if _, err := mgr.MintIngressToken(ctx, "sb-missing-1", time.Minute); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MintIngressToken(missing) = %v, want ErrNotFound", err)
	}
}
