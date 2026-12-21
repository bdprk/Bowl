package api

import (
	"encoding/json"
	"time"
)

type HealthDBPoolInfo struct {
	AcquiredConns int32 `json:"acquired_conns"`
	IdleConns     int32 `json:"idle_conns"`
	TotalConns    int32 `json:"total_conns"`
	MaxConns      int32 `json:"max_conns"`
	EmptyAcquire  int64 `json:"empty_acquire_count"`
}

type HealthResponse struct {
	Status          string            `json:"status"`
	Driver          string            `json:"driver,omitempty"`
	Database        string            `json:"database,omitempty"`
	EgressEnabled   bool              `json:"egress_enabled"`
	IngressEnabled  bool              `json:"ingress_enabled"`
	SandboxDomain   string            `json:"sandbox_domain,omitempty"`
	DBPool          *HealthDBPoolInfo `json:"db_pool,omitempty"`
	TasksByStatus   map[string]int64  `json:"tasks_by_status,omitempty"`
	ActiveSandboxes int               `json:"active_sandboxes,omitempty"`
	ActiveMounts    int               `json:"active_mounts,omitempty"`
	ImageCacheTotal int               `json:"image_cache_total,omitempty"`
	ImageCacheIdle  int               `json:"image_cache_idle,omitempty"`
}

type GCResponse struct {
	DeletedImages   int64    `json:"deleted_images"`
	DeletedLayerIDs []string `json:"deleted_layer_ids,omitempty"`
}

type PullImageRequest struct {
	Ref      string `json:"ref"`
	Platform string `json:"platform,omitempty"`
	Policy   string `json:"policy,omitempty"`
}

type TagImageRequest struct {
	Digest   string `json:"digest"`
	Ref      string `json:"ref"`
	Platform string `json:"platform,omitempty"`
}

type ImageConfigInfo struct {
	User         string            `json:"user,omitempty"`
	ExposedPorts []string          `json:"exposed_ports,omitempty"`
	Env          []string          `json:"env,omitempty"`
	Entrypoint   []string          `json:"entrypoint,omitempty"`
	Cmd          []string          `json:"cmd,omitempty"`
	Volumes      []string          `json:"volumes,omitempty"`
	WorkingDir   string            `json:"working_dir,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	StopSignal   string            `json:"stop_signal,omitempty"`
}

type ImageInfo struct {
	Digest       string          `json:"digest"`
	ConfigDigest string          `json:"config_digest,omitempty"`
	MediaType    string          `json:"media_type,omitempty"`
	Platform     string          `json:"platform"`
	LayerID      string          `json:"layer_id"`
	DiffIDs      []string        `json:"diff_ids,omitempty"`
	ChainIDs     []string        `json:"chain_ids,omitempty"`
	Config       ImageConfigInfo `json:"config"`
	ManifestSize int64           `json:"manifest_size"`
	Usage        UsageInfo       `json:"usage"`
	CreatedAt    time.Time       `json:"created_at,omitzero"`
	PulledAt     time.Time       `json:"pulled_at"`
}

type ImageTagInfo struct {
	Ref         string    `json:"ref"`
	Platform    string    `json:"platform"`
	ImageDigest string    `json:"image_digest"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type RemoveImageResponse struct {
	Digest          string   `json:"digest"`
	Untagged        []string `json:"untagged,omitempty"`
	Deleted         bool     `json:"deleted"`
	DeletedLayerIDs []string `json:"deleted_layer_ids,omitempty"`
}

type PruneImagesResponse struct {
	DeletedImages   int64    `json:"deleted_images"`
	DeletedLayerIDs []string `json:"deleted_layer_ids,omitempty"`
}

type QuotaInfo struct {
	MaxBytes int64 `json:"max_bytes,omitempty"`
	MaxFiles int64 `json:"max_files,omitempty"`
}

type UsageInfo struct {
	Bytes int64 `json:"bytes"`
	Files int64 `json:"files"`
}

type CreateVolumeRequest struct {
	ID            string    `json:"id,omitempty"`
	Name          string    `json:"name,omitempty"`
	Kind          string    `json:"kind,omitempty"`
	ImageRef      string    `json:"image_ref,omitempty"`
	Platform      string    `json:"platform,omitempty"`
	PullPolicy    string    `json:"pull_policy,omitempty"`
	DefaultBranch string    `json:"default_branch,omitempty"`
	Quota         QuotaInfo `json:"quota,omitzero"`
	Message       string    `json:"message,omitempty"`
	Author        string    `json:"author,omitempty"`
}

type CreateVolumeResponse struct {
	Volume VolumeInfo `json:"volume"`
	Commit CommitInfo `json:"commit"`
}

type VolumeInfo struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Kind          string    `json:"kind"`
	ImageRef      string    `json:"image_ref,omitempty"`
	DefaultBranch string    `json:"default_branch"`
	Quota         QuotaInfo `json:"quota"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type UpdateQuotaRequest struct {
	MaxBytes int64 `json:"max_bytes"`
	MaxFiles int64 `json:"max_files"`
}

type CreateBranchRequest struct {
	Name    string `json:"name"`
	FromRef string `json:"from_ref"`
}

type BranchInfo struct {
	VolumeID     string    `json:"volume_id"`
	Name         string    `json:"name"`
	CommitID     string    `json:"commit_id"`
	UpperLayerID string    `json:"upper_layer_id,omitempty"`
	UpperUsage   UsageInfo `json:"upper_usage"`
	UpperDirty   bool      `json:"upper_dirty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type ResetBranchRequest struct {
	Name      string `json:"name"`
	TargetRef string `json:"target_ref"`
	Prune     bool   `json:"prune,omitempty"`
}

type DiscardUpperRequest struct {
	Name string `json:"name"`
}

type CommitRequest struct {
	Branch         string `json:"branch"`
	ExpectedParent string `json:"expected_parent,omitempty"`
	Message        string `json:"message,omitempty"`
	Author         string `json:"author,omitempty"`
}

type CommitInfo struct {
	ID            string    `json:"id"`
	VolumeID      string    `json:"volume_id"`
	LayerID       string    `json:"layer_id"`
	ParentIDs     []string  `json:"parent_ids"`
	MergedSubpath string    `json:"merged_subpath,omitempty"`
	Message       string    `json:"message,omitempty"`
	Author        string    `json:"author,omitempty"`
	Usage         UsageInfo `json:"usage"`
	Status        string    `json:"status"`
	CacheTaskID   string    `json:"cache_task_id,omitempty"`
	StatusError   string    `json:"status_error,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

type RetryCommitCacheRequest struct {
	BypassDependency bool `json:"bypass_dependency,omitempty"`
	ResetAttempts    bool `json:"reset_attempts,omitempty"`
}

type CreateTagRequest struct {
	Name      string `json:"name"`
	TargetRef string `json:"target_ref"`
	Message   string `json:"message,omitempty"`
}

type TagInfo struct {
	VolumeID  string    `json:"volume_id"`
	Name      string    `json:"name"`
	CommitID  string    `json:"commit_id"`
	Message   string    `json:"message,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type DiffEntryInfo struct {
	Path    string `json:"path"`
	Kind    string `json:"kind"`
	OldKind string `json:"old_kind,omitempty"`
	NewKind string `json:"new_kind,omitempty"`
}

type MergeRequest struct {
	TargetBranch  string `json:"target_branch"`
	SourceRef     string `json:"source_ref"`
	Subpath       string `json:"subpath,omitempty"`
	Strategy      string `json:"strategy,omitempty"`
	NoFastForward bool   `json:"no_fast_forward,omitempty"`
	Message       string `json:"message,omitempty"`
	Author        string `json:"author,omitempty"`
}

type MergeResponse struct {
	Commit          CommitInfo `json:"commit"`
	FastForward     bool       `json:"fast_forward"`
	AlreadyUpToDate bool       `json:"already_up_to_date"`
}

type MergeConflict struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

type FileAttrInfo struct {
	Ino   uint64    `json:"ino"`
	Kind  string    `json:"kind"`
	Mode  uint32    `json:"mode"`
	UID   uint32    `json:"uid"`
	GID   uint32    `json:"gid"`
	Nlink uint32    `json:"nlink"`
	Size  int64     `json:"size"`
	Rdev  uint64    `json:"rdev,omitempty"`
	Atime time.Time `json:"atime,omitzero"`
	Mtime time.Time `json:"mtime,omitzero"`
	Ctime time.Time `json:"ctime,omitzero"`
}

type DirEntryInfo struct {
	Name string `json:"name"`
	Ino  uint64 `json:"ino"`
	Kind string `json:"kind"`
}

type MountInfo struct {
	ID           string    `json:"id"`
	VolumeID     string    `json:"volume_id"`
	Branch       string    `json:"branch"`
	Subpath      string    `json:"subpath,omitempty"`
	RootIno      uint64    `json:"root_ino,omitempty"`
	CommitID     string    `json:"commit_id"`
	LayerID      string    `json:"layer_id"`
	UpperLayerID string    `json:"upper_layer_id,omitempty"`
	UpperDirty   bool      `json:"upper_dirty"`
	Mode         string    `json:"mode"`
	HolderKind   string    `json:"holder_kind"`
	HolderID     string    `json:"holder_id"`
	CreatedAt    time.Time `json:"created_at"`
	HeartbeatAt  time.Time `json:"heartbeat_at"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type AcquireMountRequest struct {
	Branch     string `json:"branch"`
	Subpath    string `json:"subpath,omitempty"`
	Mode       string `json:"mode"`
	HolderKind string `json:"holder_kind,omitempty"`
	HolderID   string `json:"holder_id"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"`
}

type HeartbeatMountRequest struct {
	TTLSeconds int64 `json:"ttl_seconds,omitempty"`
}

type MountStatFSResponse struct {
	Quota      QuotaInfo `json:"quota"`
	Usage      UsageInfo `json:"usage"`
	BlockSize  uint32    `json:"block_size"`
	MaxNameLen uint32    `json:"max_name_len"`
}

type MountSetAttrRequest struct {
	Ino   uint64     `json:"ino"`
	Mode  *uint32    `json:"mode,omitempty"`
	UID   *uint32    `json:"uid,omitempty"`
	GID   *uint32    `json:"gid,omitempty"`
	Rdev  *uint64    `json:"rdev,omitempty"`
	Size  *int64     `json:"size,omitempty"`
	Atime *time.Time `json:"atime,omitempty"`
	Mtime *time.Time `json:"mtime,omitempty"`
	Ctime *time.Time `json:"ctime,omitempty"`
}

type MountReadLinkResponse struct {
	Target string `json:"target"`
}

type MountCreateRequest struct {
	DirIno uint64 `json:"dir_ino"`
	Name   string `json:"name"`
	Kind   string `json:"kind,omitempty"`
	Target string `json:"target,omitempty"`
	Mode   uint32 `json:"mode"`
	UID    uint32 `json:"uid"`
	GID    uint32 `json:"gid"`
	Rdev   uint64 `json:"rdev,omitempty"`
}

type MountLinkRequest struct {
	DirIno    uint64 `json:"dir_ino"`
	Name      string `json:"name"`
	TargetIno uint64 `json:"target_ino"`
}

type MountEntryRequest struct {
	DirIno uint64 `json:"dir_ino"`
	Name   string `json:"name"`
}

type MountRenameRequest struct {
	OldDirIno uint64 `json:"old_dir_ino"`
	OldName   string `json:"old_name"`
	NewDirIno uint64 `json:"new_dir_ino"`
	NewName   string `json:"new_name"`
}

type MountWriteDataResponse struct {
	Written int `json:"written"`
}

type MountListXattrResponse struct {
	Names []string `json:"names"`
}

type ExistingVolumeSpec struct {
	VolumeID string `json:"volume_id"`
	Branch   string `json:"branch,omitempty"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

type NewRootfsVolumeSpec struct {
	ImageRef      string    `json:"image_ref"`
	VolumeName    string    `json:"volume_name,omitempty"`
	Quota         QuotaInfo `json:"quota,omitzero"`
	DefaultBranch string    `json:"default_branch,omitempty"`
	Message       string    `json:"message,omitempty"`
	Author        string    `json:"author,omitempty"`
}

type IngressConfig struct {
	Public         bool   `json:"public,omitempty"`
	AuthSecret     string `json:"auth_secret,omitempty"`
	MaxConns       int    `json:"max_conns,omitempty"`
	MaxBytesPerSec int64  `json:"max_bytes_per_sec,omitempty"`
}

type IngressSummary struct {
	Public         bool  `json:"public"`
	MaxConns       int   `json:"max_conns,omitempty"`
	MaxBytesPerSec int64 `json:"max_bytes_per_sec,omitempty"`
}

type EgressAttachmentInfo struct {
	PolicyID      string `json:"policy_id,omitempty"`
	ProxyAddr     string `json:"proxy_addr,omitempty"`
	ProxyURL      string `json:"proxy_url,omitempty"`
	TapDeviceName string `json:"tap_device_name,omitempty"`
	HostIP        string `json:"host_ip,omitempty"`
	GuestIP       string `json:"guest_ip,omitempty"`
	SubnetCIDR    string `json:"subnet_cidr,omitempty"`
	GuestMAC      string `json:"guest_mac,omitempty"`
}

type InlineEgressPolicy struct {
	DefaultAction   string   `json:"default_action,omitempty"`
	AllowDomains    []string `json:"allow_domains,omitempty"`
	DenyDomains     []string `json:"deny_domains,omitempty"`
	AllowCIDRs      []string `json:"allow_cidrs,omitempty"`
	DenyCIDRs       []string `json:"deny_cidrs,omitempty"`
	AllowedPorts    []int    `json:"allowed_ports,omitempty"`
	AllowPrivateIPs bool     `json:"allow_private_ips,omitempty"`
}

type InlineSecretInput struct {
	ID           string   `json:"id,omitempty"`
	Name         string   `json:"name,omitempty"`
	Placeholder  string   `json:"placeholder"`
	Value        string   `json:"value"`
	AllowedHosts []string `json:"allowed_hosts"`
	HeaderNames  []string `json:"header_names,omitempty"`
}

type CreateSandboxRequest struct {
	ID             string               `json:"id,omitempty"`
	Existing       *ExistingVolumeSpec  `json:"existing,omitempty"`
	NewVolume      *NewRootfsVolumeSpec `json:"new_volume,omitempty"`
	EgressPolicyID string               `json:"egress_policy_id,omitempty"`
	InlineEgress   *InlineEgressPolicy  `json:"inline_egress,omitempty"`
	InlineSecrets  []InlineSecretInput  `json:"inline_secrets,omitempty"`
	VCPUCount      int                  `json:"vcpu_count,omitempty"`
	MemSizeMiB     int                  `json:"mem_size_mib,omitempty"`
	KernelImage    string               `json:"kernel_image,omitempty"`
	KernelBootArgs string               `json:"kernel_boot_args,omitempty"`
	AgentPort      uint32               `json:"agent_port,omitempty"`
	ExposedPorts   []uint16             `json:"exposed_ports,omitempty"`
	Ingress        *IngressConfig       `json:"ingress,omitempty"`
	Env            map[string]string    `json:"env,omitempty"`
}

type SandboxInfo struct {
	ID             string                `json:"id"`
	Status         string                `json:"status"`
	VolumeID       string                `json:"volume_id"`
	Branch         string                `json:"branch"`
	BaseCommitID   string                `json:"base_commit_id"`
	BaseLayerID    string                `json:"base_layer_id"`
	MountID        string                `json:"mount_id,omitempty"`
	ReadOnly       bool                  `json:"read_only"`
	VCPUCount      int                   `json:"vcpu_count,omitempty"`
	MemSizeMiB     int                   `json:"mem_size_mib,omitempty"`
	EgressPolicyID string                `json:"egress_policy_id,omitempty"`
	ExposedPorts   []uint16              `json:"exposed_ports,omitempty"`
	Ingress        *IngressSummary       `json:"ingress,omitempty"`
	Egress         *EgressAttachmentInfo `json:"egress,omitempty"`
	WorkDir        string                `json:"work_dir,omitempty"`
	VhostSocket    string                `json:"vhost_socket,omitempty"`
	CreatedAt      time.Time             `json:"created_at"`
	StoppedAt      time.Time             `json:"stopped_at,omitzero"`
}

type ExecRequest struct {
	Command   string   `json:"command"`
	Args      []string `json:"args,omitempty"`
	Env       []string `json:"env,omitempty"`
	WorkDir   string   `json:"workdir,omitempty"`
	Stdin     []byte   `json:"stdin,omitempty"`
	TimeoutMs int64    `json:"timeout_ms,omitempty"`
}

type ExecResponse struct {
	ExitCode int    `json:"exit_code"`
	Stdout   []byte `json:"stdout,omitempty"`
	Stderr   []byte `json:"stderr,omitempty"`
	TimedOut bool   `json:"timed_out,omitempty"`
}

type SandboxCommitRequest struct {
	Message string `json:"message,omitempty"`
	Author  string `json:"author,omitempty"`
}

type ForkSandboxRequest struct {
	NewBranch        string              `json:"new_branch"`
	SandboxID        string              `json:"sandbox_id,omitempty"`
	CommitBeforeFork bool                `json:"commit_before_fork,omitempty"`
	CommitMessage    string              `json:"commit_message,omitempty"`
	CommitAuthor     string              `json:"commit_author,omitempty"`
	ReadOnly         bool                `json:"read_only,omitempty"`
	EgressPolicyID   string              `json:"egress_policy_id,omitempty"`
	InlineEgress     *InlineEgressPolicy `json:"inline_egress,omitempty"`
	InlineSecrets    []InlineSecretInput `json:"inline_secrets,omitempty"`
	VCPUCount        int                 `json:"vcpu_count,omitempty"`
	MemSizeMiB       int                 `json:"mem_size_mib,omitempty"`
	KernelImage      string              `json:"kernel_image,omitempty"`
	KernelBootArgs   string              `json:"kernel_boot_args,omitempty"`
	AgentPort        uint32              `json:"agent_port,omitempty"`
	ExposedPorts     []uint16            `json:"exposed_ports,omitempty"`
	Ingress          *IngressConfig      `json:"ingress,omitempty"`
	Env              map[string]string   `json:"env,omitempty"`
}

type IngressTokenRequest struct {
	TTLSeconds int64 `json:"ttl_seconds,omitempty"`
}

type IngressTokenResponse struct {
	SandboxID    string            `json:"sandbox_id"`
	Token        string            `json:"token"`
	ExpiresAt    time.Time         `json:"expires_at"`
	ExposedPorts []uint16          `json:"exposed_ports,omitempty"`
	URLs         map[uint16]string `json:"urls,omitempty"`
}

type EgressPolicyInfo struct {
	ID              string    `json:"id"`
	Name            string    `json:"name"`
	DefaultAction   string    `json:"default_action"`
	AllowDomains    []string  `json:"allow_domains,omitempty"`
	DenyDomains     []string  `json:"deny_domains,omitempty"`
	AllowCIDRs      []string  `json:"allow_cidrs,omitempty"`
	DenyCIDRs       []string  `json:"deny_cidrs,omitempty"`
	AllowedPorts    []int     `json:"allowed_ports,omitempty"`
	AllowPrivateIPs bool      `json:"allow_private_ips"`
	SecretIDs       []string  `json:"secret_ids,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type CreateEgressPolicyRequest struct {
	ID              string   `json:"id,omitempty"`
	Name            string   `json:"name"`
	DefaultAction   string   `json:"default_action,omitempty"`
	AllowDomains    []string `json:"allow_domains,omitempty"`
	DenyDomains     []string `json:"deny_domains,omitempty"`
	AllowCIDRs      []string `json:"allow_cidrs,omitempty"`
	DenyCIDRs       []string `json:"deny_cidrs,omitempty"`
	AllowedPorts    []int    `json:"allowed_ports,omitempty"`
	AllowPrivateIPs bool     `json:"allow_private_ips,omitempty"`
	SecretIDs       []string `json:"secret_ids,omitempty"`
}

type UpdateEgressPolicyRequest struct {
	Name            string   `json:"name"`
	DefaultAction   string   `json:"default_action"`
	AllowDomains    []string `json:"allow_domains,omitempty"`
	DenyDomains     []string `json:"deny_domains,omitempty"`
	AllowCIDRs      []string `json:"allow_cidrs,omitempty"`
	DenyCIDRs       []string `json:"deny_cidrs,omitempty"`
	AllowedPorts    []int    `json:"allowed_ports,omitempty"`
	AllowPrivateIPs bool     `json:"allow_private_ips"`
}

type EgressSecretInfo struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	Placeholder  string    `json:"placeholder"`
	AllowedHosts []string  `json:"allowed_hosts,omitempty"`
	HeaderNames  []string  `json:"header_names,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type CreateEgressSecretRequest struct {
	ID           string   `json:"id,omitempty"`
	Name         string   `json:"name"`
	Placeholder  string   `json:"placeholder"`
	Value        string   `json:"value"`
	AllowedHosts []string `json:"allowed_hosts"`
	HeaderNames  []string `json:"header_names,omitempty"`
}

type UpdateEgressSecretRequest struct {
	Name         string   `json:"name"`
	Placeholder  string   `json:"placeholder"`
	Value        *string  `json:"value,omitempty"`
	AllowedHosts []string `json:"allowed_hosts"`
	HeaderNames  []string `json:"header_names,omitempty"`
}

type EgressAuditEventInfo struct {
	ID             int64     `json:"id"`
	SandboxID      string    `json:"sandbox_id"`
	PolicyID       string    `json:"policy_id,omitempty"`
	Protocol       string    `json:"protocol"`
	Method         string    `json:"method,omitempty"`
	Host           string    `json:"host"`
	Port           int       `json:"port"`
	ResolvedIP     string    `json:"resolved_ip,omitempty"`
	Path           string    `json:"path,omitempty"`
	Decision       string    `json:"decision"`
	Reason         string    `json:"reason,omitempty"`
	StatusCode     int       `json:"status_code,omitempty"`
	SecretInjected bool      `json:"secret_injected"`
	SecretIDs      []string  `json:"secret_ids,omitempty"`
	BytesSent      int64     `json:"bytes_sent"`
	BytesReceived  int64     `json:"bytes_received"`
	DurationMs     int64     `json:"duration_ms"`
	CreatedAt      time.Time `json:"created_at"`
}

type TaskInfo struct {
	ID              string          `json:"id"`
	Module          string          `json:"module"`
	Kind            string          `json:"kind"`
	DedupeKey       string          `json:"dedupe_key,omitempty"`
	DependsOnTaskID string          `json:"depends_on_task_id,omitempty"`
	DependsOnMode   string          `json:"depends_on_mode,omitempty"`
	Status          string          `json:"status"`
	Payload         json.RawMessage `json:"payload,omitempty"`
	Result          json.RawMessage `json:"result,omitempty"`
	LastError       string          `json:"last_error,omitempty"`
	Attempt         int             `json:"attempt"`
	MaxAttempts     int             `json:"max_attempts"`
	WorkerID        string          `json:"worker_id,omitempty"`
	LeaseExpiresAt  time.Time       `json:"lease_expires_at,omitzero"`
	NextRunAt       time.Time       `json:"next_run_at,omitzero"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
	StartedAt       time.Time       `json:"started_at,omitzero"`
	FinishedAt      time.Time       `json:"finished_at,omitzero"`
}

type TaskLogInfo struct {
	ID         int64           `json:"id"`
	TaskID     string          `json:"task_id"`
	Attempt    int             `json:"attempt"`
	Status     string          `json:"status"`
	WorkerID   string          `json:"worker_id,omitempty"`
	Message    string          `json:"message,omitempty"`
	Detail     json.RawMessage `json:"detail,omitempty"`
	DurationMs int64           `json:"duration_ms"`
	CreatedAt  time.Time       `json:"created_at"`
}

type RetryTaskRequest struct {
	BypassDependency bool `json:"bypass_dependency,omitempty"`
	ResetAttempts    bool `json:"reset_attempts,omitempty"`
}
