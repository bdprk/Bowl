package config

import (
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultConfigName = "bowl"
	DefaultConfigType = "yaml"
	DefaultConfigFile = "bowl.yaml"

	DefaultDataDir    = "./data"
	DefaultUnixSocket = "/tmp/bowl/bowld.sock"
	DefaultDriver     = "auto"

	DefaultServerShutdownTimeout   = 15 * time.Second
	DefaultServerReadHeaderTimeout = 10 * time.Second
	DefaultServerIdleTimeout       = 60 * time.Second

	DefaultObjectStoreMaxObjectSize int64 = 64 << 20
	DefaultLayerPackThreshold       int64 = 64 << 20

	DefaultVolumeMaxCachedImages       = 16
	DefaultVolumeMaxBytes        int64 = 16 << 30

	DefaultTaskConcurrency  = 4
	DefaultTaskPollInterval = time.Second
	DefaultTaskLeaseTTL     = 30 * time.Second
	DefaultTaskBaseBackoff  = time.Second
	DefaultTaskMaxBackoff   = 60 * time.Second

	DefaultSandboxLeaseTTL                     = 60 * time.Second
	DefaultSandboxIngressRateBytesPerSec int64 = 50 << 20

	DefaultFirecrackerSocketWaitTimeout = 5 * time.Second
	DefaultFirecrackerShutdownTimeout   = 5 * time.Second
	DefaultFirecrackerAPITimeout        = 10 * time.Second
	DefaultFirecrackerCgroupVersion     = "2"

	DefaultVhostblkNumQueues    = 1
	DefaultVhostblkMaxQueueSize = 256

	DefaultEgressDialTimeout = 15 * time.Second

	DefaultIngressResponseHeaderTimeout        = 15 * time.Second
	DefaultIngressIdleConnTimeout              = 60 * time.Second
	DefaultIngressMaxResponseHeaderBytes int64 = 64 << 10

	DefaultLogLevel  = "info"
	DefaultLogFormat = "json"

	DefaultSlowFUSEThreshold            = 100 * time.Millisecond
	DefaultSlowBlockThreshold           = 100 * time.Millisecond
	DefaultFlightRecorderMinAge         = 10 * time.Second
	DefaultFlightRecorderMaxBytes int64 = 10 << 20
)

type Config struct {
	DataDir     string            `mapstructure:"data_dir"`
	UnixSocket  string            `mapstructure:"unix_socket"`
	ListenAddr  string            `mapstructure:"listen_addr"`
	Driver      string            `mapstructure:"driver"`
	Server      ServerConfig      `mapstructure:"server"`
	Database    DatabaseConfig    `mapstructure:"database"`
	ObjectStore ObjectStoreConfig `mapstructure:"objectstore"`
	Layer       LayerConfig       `mapstructure:"layer"`
	OCI         OCIConfig         `mapstructure:"oci"`
	Volume      VolumeConfig      `mapstructure:"volume"`
	Task        TaskConfig        `mapstructure:"task"`
	Sandbox     SandboxConfig     `mapstructure:"sandbox"`
	Firecracker FirecrackerConfig `mapstructure:"firecracker"`
	Vhostblk    VhostblkConfig    `mapstructure:"vhostblk"`
	Egress        EgressConfig        `mapstructure:"egress"`
	Ingress       IngressConfig       `mapstructure:"ingress"`
	Logging       LoggingConfig       `mapstructure:"logging"`
	Observability ObservabilityConfig `mapstructure:"observability"`
	Client        ClientConfig        `mapstructure:"client"`
}

type ServerConfig struct {
	ShutdownTimeout   time.Duration `mapstructure:"shutdown_timeout"`
	ReadHeaderTimeout time.Duration `mapstructure:"read_header_timeout"`
	IdleTimeout       time.Duration `mapstructure:"idle_timeout"`
}

type DatabaseConfig struct {
	URL string `mapstructure:"url"`
}

type ObjectStoreConfig struct {
	MaxObjectSize int64 `mapstructure:"max_object_size"`
}

type LayerConfig struct {
	PackThreshold int64 `mapstructure:"pack_threshold"`
}

type OCIConfig struct {
	DefaultPlatform string `mapstructure:"default_platform"`
	Insecure        bool   `mapstructure:"insecure"`
}

type VolumeConfig struct {
	BlockDataDir    string `mapstructure:"block_data_dir"`
	BlockDirectIO   bool   `mapstructure:"block_direct_io"`
	MaxCachedImages int    `mapstructure:"max_cached_images"`
	DefaultMaxBytes int64  `mapstructure:"default_max_bytes"`
}

type TaskConfig struct {
	Concurrency     int           `mapstructure:"concurrency"`
	WorkerID        string        `mapstructure:"worker_id"`
	PollInterval    time.Duration `mapstructure:"poll_interval"`
	LeaseTTL        time.Duration `mapstructure:"lease_ttl"`
	ReclaimInterval time.Duration `mapstructure:"reclaim_interval"`
	BaseBackoff     time.Duration `mapstructure:"base_backoff"`
	MaxBackoff      time.Duration `mapstructure:"max_backoff"`
}

type SandboxConfig struct {
	WorkDir                string        `mapstructure:"work_dir"`
	LeaseTTL               time.Duration `mapstructure:"lease_ttl"`
	IngressRateBytesPerSec int64         `mapstructure:"ingress_rate_bytes_per_sec"`
}

type TokenBucketConfig struct {
	Size         int64 `mapstructure:"size"`
	OneTimeBurst int64 `mapstructure:"one_time_burst"`
	RefillTimeMs int64 `mapstructure:"refill_time_ms"`
}

func (b TokenBucketConfig) IsZero() bool {
	return b.Size == 0 && b.OneTimeBurst == 0 && b.RefillTimeMs == 0
}

type RateLimiterConfig struct {
	Bandwidth TokenBucketConfig `mapstructure:"bandwidth"`
	Ops       TokenBucketConfig `mapstructure:"ops"`
}

func (r RateLimiterConfig) IsZero() bool {
	return r.Bandwidth.IsZero() && r.Ops.IsZero()
}

type FirecrackerConfig struct {
	Bin               string            `mapstructure:"bin"`
	JailerBin         string            `mapstructure:"jailer_bin"`
	KernelImage       string            `mapstructure:"kernel_image"`
	KernelBootArgs    string            `mapstructure:"kernel_boot_args"`
	ChrootBaseDir     string            `mapstructure:"chroot_base_dir"`
	JailerUID         int               `mapstructure:"jailer_uid"`
	JailerGID         int               `mapstructure:"jailer_gid"`
	SocketWaitTimeout time.Duration     `mapstructure:"socket_wait_timeout"`
	ShutdownTimeout   time.Duration     `mapstructure:"shutdown_timeout"`
	APITimeout        time.Duration     `mapstructure:"api_timeout"`
	CgroupVersion     string            `mapstructure:"cgroup_version"`
	CgroupCPUQuota    string            `mapstructure:"cgroup_cpu_quota"`
	CgroupMemoryMax   string            `mapstructure:"cgroup_memory_max"`
	CgroupPidsMax     int               `mapstructure:"cgroup_pids_max"`
	RequireJailer     bool              `mapstructure:"require_jailer"`
	DefaultNetRxRate  RateLimiterConfig `mapstructure:"default_net_rx_rate"`
	DefaultNetTxRate  RateLimiterConfig `mapstructure:"default_net_tx_rate"`
}

type VhostblkConfig struct {
	NumQueues    int   `mapstructure:"num_queues"`
	MaxQueueSize int   `mapstructure:"max_queue_size"`
	IOPSPerSec   int64 `mapstructure:"iops_per_sec"`
	BytesPerSec  int64 `mapstructure:"bytes_per_sec"`
}

type EgressConfig struct {
	Disabled    bool          `mapstructure:"disabled"`
	MasterKey   string        `mapstructure:"master_key"`
	TAPCIDR     string        `mapstructure:"tap_cidr"`
	TAPPrefix   string        `mapstructure:"tap_prefix"`
	DialTimeout time.Duration `mapstructure:"dial_timeout"`
}

type IngressConfig struct {
	Addr                   string        `mapstructure:"addr"`
	SandboxDomain          string        `mapstructure:"sandbox_domain"`
	TLSCert                string        `mapstructure:"tls_cert"`
	TLSKey                 string        `mapstructure:"tls_key"`
	AllowInsecure          bool          `mapstructure:"allow_insecure"`
	ResponseHeaderTimeout  time.Duration `mapstructure:"response_header_timeout"`
	IdleConnTimeout        time.Duration `mapstructure:"idle_conn_timeout"`
	MaxResponseHeaderBytes int64         `mapstructure:"max_response_header_bytes"`
}

type LoggingConfig struct {
	Level  string `mapstructure:"level"`
	Format string `mapstructure:"format"`
}

type ObservabilityConfig struct {
	AdminAddr              string        `mapstructure:"admin_addr"`
	SlowFUSEThreshold      time.Duration `mapstructure:"slow_fuse_threshold"`
	SlowBlockThreshold     time.Duration `mapstructure:"slow_block_threshold"`
	FlightRecorderEnabled  bool          `mapstructure:"flight_recorder_enabled"`
	FlightRecorderMinAge   time.Duration `mapstructure:"flight_recorder_min_age"`
	FlightRecorderMaxBytes int64         `mapstructure:"flight_recorder_max_bytes"`
}

type ClientConfig struct {
	Host   string `mapstructure:"host"`
	Socket string `mapstructure:"socket"`
	JSON   bool   `mapstructure:"json"`
	Quiet  bool   `mapstructure:"quiet"`
}

func Default() Config {
	return Config{
		DataDir:    DefaultDataDir,
		UnixSocket: DefaultUnixSocket,
		Driver:     DefaultDriver,
		Server: ServerConfig{
			ShutdownTimeout:   DefaultServerShutdownTimeout,
			ReadHeaderTimeout: DefaultServerReadHeaderTimeout,
			IdleTimeout:       DefaultServerIdleTimeout,
		},
		ObjectStore: ObjectStoreConfig{
			MaxObjectSize: DefaultObjectStoreMaxObjectSize,
		},
		Layer: LayerConfig{
			PackThreshold: DefaultLayerPackThreshold,
		},
		Volume: VolumeConfig{
			MaxCachedImages: DefaultVolumeMaxCachedImages,
			DefaultMaxBytes: DefaultVolumeMaxBytes,
		},
		Task: TaskConfig{
			Concurrency:  DefaultTaskConcurrency,
			PollInterval: DefaultTaskPollInterval,
			LeaseTTL:     DefaultTaskLeaseTTL,
			BaseBackoff:  DefaultTaskBaseBackoff,
			MaxBackoff:   DefaultTaskMaxBackoff,
		},
		Sandbox: SandboxConfig{
			LeaseTTL:               DefaultSandboxLeaseTTL,
			IngressRateBytesPerSec: DefaultSandboxIngressRateBytesPerSec,
		},
		Firecracker: FirecrackerConfig{
			SocketWaitTimeout: DefaultFirecrackerSocketWaitTimeout,
			ShutdownTimeout:   DefaultFirecrackerShutdownTimeout,
			APITimeout:        DefaultFirecrackerAPITimeout,
			CgroupVersion:     DefaultFirecrackerCgroupVersion,
		},
		Vhostblk: VhostblkConfig{
			NumQueues:    DefaultVhostblkNumQueues,
			MaxQueueSize: DefaultVhostblkMaxQueueSize,
		},
		Egress: EgressConfig{
			DialTimeout: DefaultEgressDialTimeout,
		},
		Ingress: IngressConfig{
			ResponseHeaderTimeout:  DefaultIngressResponseHeaderTimeout,
			IdleConnTimeout:        DefaultIngressIdleConnTimeout,
			MaxResponseHeaderBytes: DefaultIngressMaxResponseHeaderBytes,
		},
		Logging: LoggingConfig{
			Level:  DefaultLogLevel,
			Format: DefaultLogFormat,
		},
		Observability: ObservabilityConfig{
			SlowFUSEThreshold:      DefaultSlowFUSEThreshold,
			SlowBlockThreshold:     DefaultSlowBlockThreshold,
			FlightRecorderMinAge:   DefaultFlightRecorderMinAge,
			FlightRecorderMaxBytes: DefaultFlightRecorderMaxBytes,
		},
	}
}

func (c Config) EffectiveVolumeBlockDataDir() string {
	if v := strings.TrimSpace(c.Volume.BlockDataDir); v != "" {
		return v
	}
	if d := strings.TrimSpace(c.DataDir); d != "" {
		return filepath.Join(d, "blocks")
	}
	return ""
}

func (c Config) EffectiveSandboxWorkDir() string {
	if v := strings.TrimSpace(c.Sandbox.WorkDir); v != "" {
		return v
	}
	return strings.TrimSpace(c.DataDir)
}

func (c *Config) Normalize() {
	c.trimStrings()
	c.Driver = strings.ToLower(c.Driver)
	if c.Driver == "" {
		c.Driver = DefaultDriver
	}
	c.Logging.Level = strings.ToLower(c.Logging.Level)
	if c.Logging.Level == "" {
		c.Logging.Level = DefaultLogLevel
	}
	c.Logging.Format = strings.ToLower(c.Logging.Format)
	if c.Logging.Format == "" {
		c.Logging.Format = DefaultLogFormat
	}
}

func (c *Config) trimStrings() {
	c.DataDir = strings.TrimSpace(c.DataDir)
	c.UnixSocket = strings.TrimSpace(c.UnixSocket)
	c.ListenAddr = strings.TrimSpace(c.ListenAddr)
	c.Driver = strings.TrimSpace(c.Driver)
	c.Database.URL = strings.TrimSpace(c.Database.URL)
	c.OCI.DefaultPlatform = strings.TrimSpace(c.OCI.DefaultPlatform)
	c.Volume.BlockDataDir = strings.TrimSpace(c.Volume.BlockDataDir)
	c.Task.WorkerID = strings.TrimSpace(c.Task.WorkerID)
	c.Sandbox.WorkDir = strings.TrimSpace(c.Sandbox.WorkDir)
	c.Firecracker.Bin = strings.TrimSpace(c.Firecracker.Bin)
	c.Firecracker.JailerBin = strings.TrimSpace(c.Firecracker.JailerBin)
	c.Firecracker.KernelImage = strings.TrimSpace(c.Firecracker.KernelImage)
	c.Firecracker.KernelBootArgs = strings.TrimSpace(c.Firecracker.KernelBootArgs)
	c.Firecracker.ChrootBaseDir = strings.TrimSpace(c.Firecracker.ChrootBaseDir)
	c.Firecracker.CgroupVersion = strings.TrimSpace(c.Firecracker.CgroupVersion)
	c.Firecracker.CgroupCPUQuota = strings.TrimSpace(c.Firecracker.CgroupCPUQuota)
	c.Firecracker.CgroupMemoryMax = strings.TrimSpace(c.Firecracker.CgroupMemoryMax)
	c.Egress.MasterKey = strings.TrimSpace(c.Egress.MasterKey)
	c.Egress.TAPCIDR = strings.TrimSpace(c.Egress.TAPCIDR)
	c.Egress.TAPPrefix = strings.TrimSpace(c.Egress.TAPPrefix)
	c.Ingress.Addr = strings.TrimSpace(c.Ingress.Addr)
	c.Ingress.SandboxDomain = strings.TrimSpace(c.Ingress.SandboxDomain)
	c.Ingress.TLSCert = strings.TrimSpace(c.Ingress.TLSCert)
	c.Ingress.TLSKey = strings.TrimSpace(c.Ingress.TLSKey)
	c.Logging.Level = strings.TrimSpace(c.Logging.Level)
	c.Logging.Format = strings.TrimSpace(c.Logging.Format)
	c.Observability.AdminAddr = strings.TrimSpace(c.Observability.AdminAddr)
	c.Client.Host = strings.TrimSpace(c.Client.Host)
	c.Client.Socket = strings.TrimSpace(c.Client.Socket)
}
