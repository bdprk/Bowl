package sandbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

type ImageResolver interface {
	Resolve(ctx context.Context, imageRef string) (volume.RootfsSource, error)
}

type ImageResolverFunc func(ctx context.Context, imageRef string) (volume.RootfsSource, error)

func (f ImageResolverFunc) Resolve(ctx context.Context, imageRef string) (volume.RootfsSource, error) {
	return f(ctx, imageRef)
}

type Options struct {
	DB                     *pgxpool.Pool
	SkipMigrate            bool
	Volumes                volume.Store
	Egress                 egress.Manager
	Ingress                ingress.RouteStore
	VMM                    vmm.Driver
	BlockServer            vhostblk.Driver
	Images                 ImageResolver
	WorkDir                string
	LeaseTTL               time.Duration
	IngressRateBytesPerSec int64
	Logger                 *slog.Logger
	TraceIDExtractor       func(context.Context) string
}

type IngressSummary struct {
	Public         bool
	MaxConns       int
	MaxBytesPerSec int64
}

type ListOptions struct {
	IncludeStopped bool
}

type IngressToken struct {
	Token        string
	ExpiresAt    time.Time
	SandboxID    SandboxID
	ExposedPorts []uint16
}

type IngressOptions struct {
	Public         bool
	AuthSecret     []byte
	MaxConns       int
	MaxBytesPerSec int64
}

type ExistingVolumeSpec struct {
	VolumeID volume.VolumeID
	Branch   string
	ReadOnly bool
}

type NewRootfsVolumeSpec struct {
	ImageRef      string
	VolumeName    string
	Quota         volume.Quota
	DefaultBranch string
	Message       string
	Author        string
}

type CreateOptions struct {
	ID             SandboxID
	Existing       *ExistingVolumeSpec
	NewVolume      *NewRootfsVolumeSpec
	EgressPolicyID egress.PolicyID
	InlineEgress   *egress.Policy
	InlineSecrets  []egress.InlineSecret
	VCPUCount      int
	MemSizeMiB     int
	KernelImage    string
	KernelBootArgs string
	AgentPort      uint32
	ExposedPorts   []uint16
	Ingress        *IngressOptions
	Env            map[string]string
}

type CommitOptions struct {
	Message string
	Author  string
}

type ForkOptions struct {
	NewBranch        string
	SandboxID        SandboxID
	CommitBeforeFork bool
	CommitOptions    CommitOptions
	ReadOnly         bool
	EgressPolicyID   egress.PolicyID
	InlineEgress     *egress.Policy
	InlineSecrets    []egress.InlineSecret
	VCPUCount        int
	MemSizeMiB       int
	KernelImage      string
	KernelBootArgs   string
	AgentPort        uint32
	ExposedPorts     []uint16
	Ingress          *IngressOptions
	Env              map[string]string
}

type ExecRequest = agentproto.ExecRequest
type ExecResponse = agentproto.ExecResponse

type Status string

const (
	StatusRunning Status = "running"
	StatusStopped Status = "stopped"
)

type Sandbox struct {
	ID             SandboxID
	Status         Status
	VolumeID       volume.VolumeID
	Branch         string
	BaseCommitID   volume.CommitID
	BaseLayerID    layer.LayerID
	MountID        volume.MountID
	ReadOnly       bool
	VCPUCount      int
	MemSizeMiB     int
	EgressPolicyID egress.PolicyID
	WorkDir        string
	VhostSocket    string
	ExposedPorts   []uint16
	Ingress        *IngressSummary
	Egress         *egress.Attachment
	CreatedAt      time.Time
	StoppedAt      time.Time
}
