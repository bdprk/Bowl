package sandbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/metadata"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/volume"
)

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func insertSandboxParams(sb Sandbox) sqlcgen.InsertSandboxParams {
	var (
		ingressPublic         bool
		ingressMaxConns       int32
		ingressMaxBytesPerSec int64
	)
	if sb.Ingress != nil {
		ingressPublic = sb.Ingress.Public
		ingressMaxConns = int32(sb.Ingress.MaxConns)
		ingressMaxBytesPerSec = sb.Ingress.MaxBytesPerSec
	}
	var stoppedAtNS int64
	if !sb.StoppedAt.IsZero() {
		stoppedAtNS = sb.StoppedAt.UTC().UnixNano()
	}
	return sqlcgen.InsertSandboxParams{
		ID:                    string(sb.ID),
		Status:                string(sb.Status),
		VolumeID:              string(sb.VolumeID),
		Branch:                sb.Branch,
		BaseCommitID:          string(sb.BaseCommitID),
		BaseLayerID:           string(sb.BaseLayerID),
		MountID:               string(sb.MountID),
		ReadOnly:              sb.ReadOnly,
		VcpuCount:             int32(sb.VCPUCount),
		MemSizeMib:            int32(sb.MemSizeMiB),
		EgressPolicyID:        string(sb.EgressPolicyID),
		ExposedPorts:          portsToInt32(sb.ExposedPorts),
		IngressPublic:         ingressPublic,
		IngressMaxConns:       ingressMaxConns,
		IngressMaxBytesPerSec: ingressMaxBytesPerSec,
		WorkDir:               sb.WorkDir,
		VhostSocket:           sb.VhostSocket,
		CreatedAtNs:           sb.CreatedAt.UTC().UnixNano(),
		StoppedAtNs:           stoppedAtNS,
	}
}

func sandboxFromRow(row sqlcgen.SandboxSandbox) Sandbox {
	var ports []uint16
	if len(row.ExposedPorts) > 0 {
		ports = make([]uint16, 0, len(row.ExposedPorts))
		for _, p := range row.ExposedPorts {
			if p > 0 && p <= math.MaxUint16 {
				ports = append(ports, uint16(p))
			}
		}
	}
	var ingressSummary *IngressSummary
	if row.IngressPublic || row.IngressMaxConns > 0 || row.IngressMaxBytesPerSec > 0 {
		ingressSummary = &IngressSummary{
			Public:         row.IngressPublic,
			MaxConns:       int(row.IngressMaxConns),
			MaxBytesPerSec: row.IngressMaxBytesPerSec,
		}
	}
	var createdAt time.Time
	if row.CreatedAtNs > 0 {
		createdAt = time.Unix(0, row.CreatedAtNs).UTC()
	}
	var stoppedAt time.Time
	if row.StoppedAtNs > 0 {
		stoppedAt = time.Unix(0, row.StoppedAtNs).UTC()
	}
	return Sandbox{
		ID:             SandboxID(row.ID),
		Status:         Status(row.Status),
		VolumeID:       volume.VolumeID(row.VolumeID),
		Branch:         row.Branch,
		BaseCommitID:   volume.CommitID(row.BaseCommitID),
		BaseLayerID:    layer.LayerID(row.BaseLayerID),
		MountID:        volume.MountID(row.MountID),
		ReadOnly:       row.ReadOnly,
		VCPUCount:      int(row.VcpuCount),
		MemSizeMiB:     int(row.MemSizeMib),
		EgressPolicyID: egress.PolicyID(row.EgressPolicyID),
		WorkDir:        row.WorkDir,
		VhostSocket:    row.VhostSocket,
		ExposedPorts:   ports,
		Ingress:        ingressSummary,
		CreatedAt:      createdAt,
		StoppedAt:      stoppedAt,
	}
}

func portsToInt32(ports []uint16) []int32 {
	out := make([]int32, len(ports))
	for i, p := range ports {
		out[i] = int32(p)
	}
	return out
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func sortSandboxesByCreatedDesc(items []Sandbox) {
	slices.SortFunc(items, func(a, b Sandbox) int {
		if c := cmp.Compare(b.CreatedAt.UnixNano(), a.CreatedAt.UnixNano()); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
}
