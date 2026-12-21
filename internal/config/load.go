package config

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

const EnvConfigPath = "BOWL_CONFIG"

type LoadOptions struct {
	ConfigPath    string
	ConfigPathSet bool
	LookupEnv     func(string) (string, bool)
	SearchPaths   []string
	FlagValues    map[string]viper.FlagValue
}

type LoadResult struct {
	Config         Config
	YAMLConfig     Config
	ConfigFileUsed string
}

type valueKind uint8

const (
	kindString valueKind = iota
	kindBool
	kindInt
	kindInt64
	kindDuration
)

type envBinding struct {
	key      string
	envNames []string
	kind     valueKind
}

var envBindings = []envBinding{
	{key: "data_dir", envNames: []string{"BOWL_DATA_DIR"}, kind: kindString},
	{key: "unix_socket", envNames: []string{"BOWL_UNIX_SOCKET"}, kind: kindString},
	{key: "listen_addr", envNames: []string{"BOWL_LISTEN_ADDR"}, kind: kindString},
	{key: "driver", envNames: []string{"BOWL_DRIVER"}, kind: kindString},

	{key: "server.shutdown_timeout", envNames: []string{"BOWL_SERVER_SHUTDOWN_TIMEOUT"}, kind: kindDuration},
	{key: "server.read_header_timeout", envNames: []string{"BOWL_SERVER_READ_HEADER_TIMEOUT"}, kind: kindDuration},
	{key: "server.idle_timeout", envNames: []string{"BOWL_SERVER_IDLE_TIMEOUT"}, kind: kindDuration},

	{key: "database.url", envNames: []string{"BOWL_DATABASE_URL"}, kind: kindString},

	{key: "objectstore.max_object_size", envNames: []string{"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE"}, kind: kindInt64},

	{key: "layer.pack_threshold", envNames: []string{"BOWL_LAYER_PACK_THRESHOLD"}, kind: kindInt64},

	{key: "oci.default_platform", envNames: []string{"BOWL_OCI_DEFAULT_PLATFORM"}, kind: kindString},
	{key: "oci.insecure", envNames: []string{"BOWL_OCI_INSECURE"}, kind: kindBool},

	{key: "volume.block_data_dir", envNames: []string{"BOWL_VOLUME_BLOCK_DATA_DIR"}, kind: kindString},
	{key: "volume.block_direct_io", envNames: []string{"BOWL_VOLUME_BLOCK_DIRECT_IO"}, kind: kindBool},
	{key: "volume.max_cached_images", envNames: []string{"BOWL_VOLUME_MAX_CACHED_IMAGES"}, kind: kindInt},
	{key: "volume.default_max_bytes", envNames: []string{"BOWL_VOLUME_DEFAULT_MAX_BYTES"}, kind: kindInt64},

	{key: "task.concurrency", envNames: []string{"BOWL_TASK_CONCURRENCY"}, kind: kindInt},
	{key: "task.worker_id", envNames: []string{"BOWL_TASK_WORKER_ID"}, kind: kindString},
	{key: "task.poll_interval", envNames: []string{"BOWL_TASK_POLL_INTERVAL"}, kind: kindDuration},
	{key: "task.lease_ttl", envNames: []string{"BOWL_TASK_LEASE_TTL"}, kind: kindDuration},
	{key: "task.reclaim_interval", envNames: []string{"BOWL_TASK_RECLAIM_INTERVAL"}, kind: kindDuration},
	{key: "task.base_backoff", envNames: []string{"BOWL_TASK_BASE_BACKOFF"}, kind: kindDuration},
	{key: "task.max_backoff", envNames: []string{"BOWL_TASK_MAX_BACKOFF"}, kind: kindDuration},

	{key: "sandbox.work_dir", envNames: []string{"BOWL_SANDBOX_WORK_DIR"}, kind: kindString},
	{key: "sandbox.lease_ttl", envNames: []string{"BOWL_SANDBOX_LEASE_TTL"}, kind: kindDuration},
	{key: "sandbox.ingress_rate_bytes_per_sec", envNames: []string{"BOWL_SANDBOX_INGRESS_RATE_BYTES_PER_SEC"}, kind: kindInt64},

	{key: "firecracker.bin", envNames: []string{"BOWL_FIRECRACKER_BIN"}, kind: kindString},
	{key: "firecracker.jailer_bin", envNames: []string{"BOWL_JAILER_BIN", "BOWL_FIRECRACKER_JAILER_BIN"}, kind: kindString},
	{key: "firecracker.kernel_image", envNames: []string{"BOWL_KERNEL_IMAGE", "BOWL_FIRECRACKER_KERNEL_IMAGE"}, kind: kindString},
	{key: "firecracker.kernel_boot_args", envNames: []string{"BOWL_KERNEL_BOOT_ARGS", "BOWL_FIRECRACKER_KERNEL_BOOT_ARGS"}, kind: kindString},
	{key: "firecracker.chroot_base_dir", envNames: []string{"BOWL_CHROOT_BASE_DIR", "BOWL_FIRECRACKER_CHROOT_BASE_DIR"}, kind: kindString},
	{key: "firecracker.jailer_uid", envNames: []string{"BOWL_JAILER_UID", "BOWL_FIRECRACKER_JAILER_UID"}, kind: kindInt},
	{key: "firecracker.jailer_gid", envNames: []string{"BOWL_JAILER_GID", "BOWL_FIRECRACKER_JAILER_GID"}, kind: kindInt},
	{key: "firecracker.socket_wait_timeout", envNames: []string{"BOWL_FIRECRACKER_SOCKET_WAIT_TIMEOUT"}, kind: kindDuration},
	{key: "firecracker.shutdown_timeout", envNames: []string{"BOWL_FIRECRACKER_SHUTDOWN_TIMEOUT"}, kind: kindDuration},
	{key: "firecracker.api_timeout", envNames: []string{"BOWL_FIRECRACKER_API_TIMEOUT"}, kind: kindDuration},
	{key: "firecracker.cgroup_version", envNames: []string{"BOWL_FIRECRACKER_CGROUP_VERSION"}, kind: kindString},
	{key: "firecracker.cgroup_cpu_quota", envNames: []string{"BOWL_FIRECRACKER_CGROUP_CPU_QUOTA"}, kind: kindString},
	{key: "firecracker.cgroup_memory_max", envNames: []string{"BOWL_FIRECRACKER_CGROUP_MEMORY_MAX"}, kind: kindString},
	{key: "firecracker.cgroup_pids_max", envNames: []string{"BOWL_FIRECRACKER_CGROUP_PIDS_MAX"}, kind: kindInt},
	{key: "firecracker.require_jailer", envNames: []string{"BOWL_FIRECRACKER_REQUIRE_JAILER"}, kind: kindBool},

	{key: "firecracker.default_net_rx_rate.bandwidth.size", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_RX_RATE_BANDWIDTH_SIZE"}, kind: kindInt64},
	{key: "firecracker.default_net_rx_rate.bandwidth.one_time_burst", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_RX_RATE_BANDWIDTH_ONE_TIME_BURST"}, kind: kindInt64},
	{key: "firecracker.default_net_rx_rate.bandwidth.refill_time_ms", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_RX_RATE_BANDWIDTH_REFILL_TIME_MS"}, kind: kindInt64},
	{key: "firecracker.default_net_rx_rate.ops.size", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_RX_RATE_OPS_SIZE"}, kind: kindInt64},
	{key: "firecracker.default_net_rx_rate.ops.one_time_burst", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_RX_RATE_OPS_ONE_TIME_BURST"}, kind: kindInt64},
	{key: "firecracker.default_net_rx_rate.ops.refill_time_ms", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_RX_RATE_OPS_REFILL_TIME_MS"}, kind: kindInt64},
	{key: "firecracker.default_net_tx_rate.bandwidth.size", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_TX_RATE_BANDWIDTH_SIZE"}, kind: kindInt64},
	{key: "firecracker.default_net_tx_rate.bandwidth.one_time_burst", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_TX_RATE_BANDWIDTH_ONE_TIME_BURST"}, kind: kindInt64},
	{key: "firecracker.default_net_tx_rate.bandwidth.refill_time_ms", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_TX_RATE_BANDWIDTH_REFILL_TIME_MS"}, kind: kindInt64},
	{key: "firecracker.default_net_tx_rate.ops.size", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_TX_RATE_OPS_SIZE"}, kind: kindInt64},
	{key: "firecracker.default_net_tx_rate.ops.one_time_burst", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_TX_RATE_OPS_ONE_TIME_BURST"}, kind: kindInt64},
	{key: "firecracker.default_net_tx_rate.ops.refill_time_ms", envNames: []string{"BOWL_FIRECRACKER_DEFAULT_NET_TX_RATE_OPS_REFILL_TIME_MS"}, kind: kindInt64},

	{key: "vhostblk.num_queues", envNames: []string{"BOWL_VHOSTBLK_NUM_QUEUES"}, kind: kindInt},
	{key: "vhostblk.max_queue_size", envNames: []string{"BOWL_VHOSTBLK_MAX_QUEUE_SIZE"}, kind: kindInt},
	{key: "vhostblk.iops_per_sec", envNames: []string{"BOWL_VHOSTBLK_IOPS_PER_SEC"}, kind: kindInt64},
	{key: "vhostblk.bytes_per_sec", envNames: []string{"BOWL_VHOSTBLK_BYTES_PER_SEC"}, kind: kindInt64},

	{key: "egress.disabled", envNames: []string{"BOWL_DISABLE_EGRESS", "BOWL_EGRESS_DISABLED"}, kind: kindBool},
	{key: "egress.master_key", envNames: []string{"BOWL_EGRESS_MASTER_KEY"}, kind: kindString},
	{key: "egress.tap_cidr", envNames: []string{"BOWL_TAP_CIDR", "BOWL_EGRESS_TAP_CIDR"}, kind: kindString},
	{key: "egress.tap_prefix", envNames: []string{"BOWL_TAP_PREFIX", "BOWL_EGRESS_TAP_PREFIX"}, kind: kindString},
	{key: "egress.dial_timeout", envNames: []string{"BOWL_EGRESS_DIAL_TIMEOUT"}, kind: kindDuration},

	{key: "ingress.addr", envNames: []string{"BOWL_INGRESS_ADDR"}, kind: kindString},
	{key: "ingress.sandbox_domain", envNames: []string{"BOWL_SANDBOX_DOMAIN", "BOWL_INGRESS_SANDBOX_DOMAIN"}, kind: kindString},
	{key: "ingress.tls_cert", envNames: []string{"BOWL_INGRESS_TLS_CERT"}, kind: kindString},
	{key: "ingress.tls_key", envNames: []string{"BOWL_INGRESS_TLS_KEY"}, kind: kindString},
	{key: "ingress.allow_insecure", envNames: []string{"BOWL_INGRESS_ALLOW_INSECURE"}, kind: kindBool},
	{key: "ingress.response_header_timeout", envNames: []string{"BOWL_INGRESS_RESPONSE_HEADER_TIMEOUT"}, kind: kindDuration},
	{key: "ingress.idle_conn_timeout", envNames: []string{"BOWL_INGRESS_IDLE_CONN_TIMEOUT"}, kind: kindDuration},
	{key: "ingress.max_response_header_bytes", envNames: []string{"BOWL_INGRESS_MAX_RESPONSE_HEADER_BYTES"}, kind: kindInt64},

	{key: "logging.level", envNames: []string{"BOWL_LOG_LEVEL", "BOWL_LOGGING_LEVEL"}, kind: kindString},
	{key: "logging.format", envNames: []string{"BOWL_LOG_FORMAT", "BOWL_LOGGING_FORMAT"}, kind: kindString},

	{key: "observability.admin_addr", envNames: []string{"BOWL_ADMIN_ADDR", "BOWL_OBSERVABILITY_ADMIN_ADDR"}, kind: kindString},
	{key: "observability.slow_fuse_threshold", envNames: []string{"BOWL_OBSERVABILITY_SLOW_FUSE_THRESHOLD"}, kind: kindDuration},
	{key: "observability.slow_block_threshold", envNames: []string{"BOWL_OBSERVABILITY_SLOW_BLOCK_THRESHOLD"}, kind: kindDuration},
	{key: "observability.flight_recorder_enabled", envNames: []string{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED"}, kind: kindBool},
	{key: "observability.flight_recorder_min_age", envNames: []string{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MIN_AGE"}, kind: kindDuration},
	{key: "observability.flight_recorder_max_bytes", envNames: []string{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MAX_BYTES"}, kind: kindInt64},

	{key: "client.host", envNames: []string{"BOWL_HOST", "BOWL_CLIENT_HOST"}, kind: kindString},
	{key: "client.socket", envNames: []string{"BOWL_SOCKET", "BOWL_CLIENT_SOCKET"}, kind: kindString},
	{key: "client.json", envNames: []string{"BOWL_JSON", "BOWL_CLIENT_JSON"}, kind: kindBool},
	{key: "client.quiet", envNames: []string{"BOWL_QUIET", "BOWL_CLIENT_QUIET"}, kind: kindBool},
}

func DefaultSearchPaths(lookupEnv func(string) (string, bool)) []string {
	paths := []string{"."}
	var home string
	if lookupEnv != nil {
		if h, ok := lookupEnv("HOME"); ok {
			home = strings.TrimSpace(h)
		}
	} else if h, err := os.UserHomeDir(); err == nil {
		home = strings.TrimSpace(h)
	}
	if home != "" {
		paths = append(paths, filepath.Join(home, ".config", "bowl"))
	}
	paths = append(paths, "/etc/bowl")
	return paths
}

type stdlibFlagValue struct {
	flag    *flag.Flag
	changed bool
	valType string
}

func (f stdlibFlagValue) HasChanged() bool    { return f.changed }
func (f stdlibFlagValue) Name() string        { return f.flag.Name }
func (f stdlibFlagValue) ValueString() string { return f.flag.Value.String() }
func (f stdlibFlagValue) ValueType() string   { return f.valType }

func stdlibValueType(v flag.Value) string {
	if bf, ok := v.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
		return "bool"
	}
	if v == nil {
		return "string"
	}
	switch reflect.TypeOf(v).String() {
	case "*flag.intValue":
		return "int"
	case "*flag.durationValue":
		return "duration"
	default:
		return "string"
	}
}

func NewStdlibFlagValues(fs *flag.FlagSet, keyByFlag map[string]string) map[string]viper.FlagValue {
	if fs == nil || len(keyByFlag) == 0 {
		return nil
	}
	changed := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		changed[f.Name] = true
	})
	out := make(map[string]viper.FlagValue, len(keyByFlag))
	fs.VisitAll(func(f *flag.Flag) {
		key, ok := keyByFlag[f.Name]
		if !ok || key == "" {
			return
		}
		out[key] = stdlibFlagValue{
			flag:    f,
			changed: changed[f.Name],
			valType: stdlibValueType(f.Value),
		}
	})
	return out
}

type pflagAdapter struct {
	flag *pflag.Flag
}

func (f pflagAdapter) HasChanged() bool    { return f.flag.Changed }
func (f pflagAdapter) Name() string        { return f.flag.Name }
func (f pflagAdapter) ValueString() string { return f.flag.Value.String() }
func (f pflagAdapter) ValueType() string   { return f.flag.Value.Type() }

func NewPFlagValues(fs *pflag.FlagSet, keyByFlag map[string]string) map[string]viper.FlagValue {
	if fs == nil || len(keyByFlag) == 0 {
		return nil
	}
	out := make(map[string]viper.FlagValue, len(keyByFlag))
	for flagName, key := range keyByFlag {
		if key == "" {
			continue
		}
		f := fs.Lookup(flagName)
		if f == nil {
			continue
		}
		out[key] = pflagAdapter{flag: f}
	}
	return out
}

func Load(opts LoadOptions) (LoadResult, error) {
	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}

	v := viper.New()
	v.SetConfigType(DefaultConfigType)

	var (
		yamlCfg        Config
		configFileUsed string
	)

	shouldRead, required := configureFileSource(v, opts, lookup)
	if shouldRead {
		if err := v.ReadInConfig(); err != nil {
			var notFound viper.ConfigFileNotFoundError
			if required || (!errors.As(err, &notFound) && !errors.Is(err, os.ErrNotExist)) {
				return LoadResult{}, fmt.Errorf("config: read config file: %w", err)
			}
		} else {
			configFileUsed = v.ConfigFileUsed()
			if err := v.UnmarshalExact(&yamlCfg); err != nil {
				return LoadResult{}, fmt.Errorf("config: decode yaml %s: %w", configFileUsed, err)
			}
			yamlCfg.trimStrings()
		}
	}

	setDefaults(v, Default())

	envMap, err := buildEnvOverlayMap(lookup)
	if err != nil {
		return LoadResult{}, err
	}
	if len(envMap) > 0 {
		if err := v.MergeConfigMap(envMap); err != nil {
			return LoadResult{}, fmt.Errorf("config: merge environment: %w", err)
		}
	}

	for key, fv := range opts.FlagValues {
		if fv == nil {
			continue
		}
		if err := v.BindFlagValue(key, fv); err != nil {
			return LoadResult{}, fmt.Errorf("config: bind flag %q: %w", key, err)
		}
	}

	cfg := Default()
	if err := v.UnmarshalExact(&cfg); err != nil {
		return LoadResult{}, fmt.Errorf("config: unmarshal: %w", err)
	}
	cfg.Normalize()

	return LoadResult{
		Config:         cfg,
		YAMLConfig:     yamlCfg,
		ConfigFileUsed: configFileUsed,
	}, nil
}

func configureFileSource(v *viper.Viper, opts LoadOptions, lookup func(string) (string, bool)) (shouldRead bool, required bool) {
	if opts.ConfigPathSet {
		trimmed := strings.TrimSpace(opts.ConfigPath)
		if trimmed == "" {
			return false, false
		}
		v.SetConfigFile(trimmed)
		return true, true
	}

	if envPath, ok := lookup(EnvConfigPath); ok && strings.TrimSpace(envPath) != "" {
		v.SetConfigFile(strings.TrimSpace(envPath))
		return true, true
	}

	added := 0
	for _, dir := range opts.SearchPaths {
		trimmed := strings.TrimSpace(dir)
		if trimmed == "" {
			continue
		}
		v.AddConfigPath(trimmed)
		added++
	}
	if added == 0 {
		return false, false
	}
	v.SetConfigName(DefaultConfigName)
	return true, false
}

func setDefaults(v *viper.Viper, d Config) {
	v.SetDefault("data_dir", d.DataDir)
	v.SetDefault("unix_socket", d.UnixSocket)
	v.SetDefault("listen_addr", d.ListenAddr)
	v.SetDefault("driver", d.Driver)

	v.SetDefault("server.shutdown_timeout", d.Server.ShutdownTimeout)
	v.SetDefault("server.read_header_timeout", d.Server.ReadHeaderTimeout)
	v.SetDefault("server.idle_timeout", d.Server.IdleTimeout)

	v.SetDefault("database.url", d.Database.URL)

	v.SetDefault("objectstore.max_object_size", d.ObjectStore.MaxObjectSize)

	v.SetDefault("layer.pack_threshold", d.Layer.PackThreshold)

	v.SetDefault("oci.default_platform", d.OCI.DefaultPlatform)
	v.SetDefault("oci.insecure", d.OCI.Insecure)

	v.SetDefault("volume.block_data_dir", d.Volume.BlockDataDir)
	v.SetDefault("volume.block_direct_io", d.Volume.BlockDirectIO)
	v.SetDefault("volume.max_cached_images", d.Volume.MaxCachedImages)
	v.SetDefault("volume.default_max_bytes", d.Volume.DefaultMaxBytes)

	v.SetDefault("task.concurrency", d.Task.Concurrency)
	v.SetDefault("task.worker_id", d.Task.WorkerID)
	v.SetDefault("task.poll_interval", d.Task.PollInterval)
	v.SetDefault("task.lease_ttl", d.Task.LeaseTTL)
	v.SetDefault("task.reclaim_interval", d.Task.ReclaimInterval)
	v.SetDefault("task.base_backoff", d.Task.BaseBackoff)
	v.SetDefault("task.max_backoff", d.Task.MaxBackoff)

	v.SetDefault("sandbox.work_dir", d.Sandbox.WorkDir)
	v.SetDefault("sandbox.lease_ttl", d.Sandbox.LeaseTTL)
	v.SetDefault("sandbox.ingress_rate_bytes_per_sec", d.Sandbox.IngressRateBytesPerSec)

	v.SetDefault("firecracker.bin", d.Firecracker.Bin)
	v.SetDefault("firecracker.jailer_bin", d.Firecracker.JailerBin)
	v.SetDefault("firecracker.kernel_image", d.Firecracker.KernelImage)
	v.SetDefault("firecracker.kernel_boot_args", d.Firecracker.KernelBootArgs)
	v.SetDefault("firecracker.chroot_base_dir", d.Firecracker.ChrootBaseDir)
	v.SetDefault("firecracker.jailer_uid", d.Firecracker.JailerUID)
	v.SetDefault("firecracker.jailer_gid", d.Firecracker.JailerGID)
	v.SetDefault("firecracker.socket_wait_timeout", d.Firecracker.SocketWaitTimeout)
	v.SetDefault("firecracker.shutdown_timeout", d.Firecracker.ShutdownTimeout)
	v.SetDefault("firecracker.api_timeout", d.Firecracker.APITimeout)
	v.SetDefault("firecracker.cgroup_version", d.Firecracker.CgroupVersion)
	v.SetDefault("firecracker.cgroup_cpu_quota", d.Firecracker.CgroupCPUQuota)
	v.SetDefault("firecracker.cgroup_memory_max", d.Firecracker.CgroupMemoryMax)
	v.SetDefault("firecracker.cgroup_pids_max", d.Firecracker.CgroupPidsMax)
	v.SetDefault("firecracker.require_jailer", d.Firecracker.RequireJailer)

	v.SetDefault("firecracker.default_net_rx_rate.bandwidth.size", d.Firecracker.DefaultNetRxRate.Bandwidth.Size)
	v.SetDefault("firecracker.default_net_rx_rate.bandwidth.one_time_burst", d.Firecracker.DefaultNetRxRate.Bandwidth.OneTimeBurst)
	v.SetDefault("firecracker.default_net_rx_rate.bandwidth.refill_time_ms", d.Firecracker.DefaultNetRxRate.Bandwidth.RefillTimeMs)
	v.SetDefault("firecracker.default_net_rx_rate.ops.size", d.Firecracker.DefaultNetRxRate.Ops.Size)
	v.SetDefault("firecracker.default_net_rx_rate.ops.one_time_burst", d.Firecracker.DefaultNetRxRate.Ops.OneTimeBurst)
	v.SetDefault("firecracker.default_net_rx_rate.ops.refill_time_ms", d.Firecracker.DefaultNetRxRate.Ops.RefillTimeMs)
	v.SetDefault("firecracker.default_net_tx_rate.bandwidth.size", d.Firecracker.DefaultNetTxRate.Bandwidth.Size)
	v.SetDefault("firecracker.default_net_tx_rate.bandwidth.one_time_burst", d.Firecracker.DefaultNetTxRate.Bandwidth.OneTimeBurst)
	v.SetDefault("firecracker.default_net_tx_rate.bandwidth.refill_time_ms", d.Firecracker.DefaultNetTxRate.Bandwidth.RefillTimeMs)
	v.SetDefault("firecracker.default_net_tx_rate.ops.size", d.Firecracker.DefaultNetTxRate.Ops.Size)
	v.SetDefault("firecracker.default_net_tx_rate.ops.one_time_burst", d.Firecracker.DefaultNetTxRate.Ops.OneTimeBurst)
	v.SetDefault("firecracker.default_net_tx_rate.ops.refill_time_ms", d.Firecracker.DefaultNetTxRate.Ops.RefillTimeMs)

	v.SetDefault("vhostblk.num_queues", d.Vhostblk.NumQueues)
	v.SetDefault("vhostblk.max_queue_size", d.Vhostblk.MaxQueueSize)
	v.SetDefault("vhostblk.iops_per_sec", d.Vhostblk.IOPSPerSec)
	v.SetDefault("vhostblk.bytes_per_sec", d.Vhostblk.BytesPerSec)

	v.SetDefault("egress.disabled", d.Egress.Disabled)
	v.SetDefault("egress.master_key", d.Egress.MasterKey)
	v.SetDefault("egress.tap_cidr", d.Egress.TAPCIDR)
	v.SetDefault("egress.tap_prefix", d.Egress.TAPPrefix)
	v.SetDefault("egress.dial_timeout", d.Egress.DialTimeout)

	v.SetDefault("ingress.addr", d.Ingress.Addr)
	v.SetDefault("ingress.sandbox_domain", d.Ingress.SandboxDomain)
	v.SetDefault("ingress.tls_cert", d.Ingress.TLSCert)
	v.SetDefault("ingress.tls_key", d.Ingress.TLSKey)
	v.SetDefault("ingress.allow_insecure", d.Ingress.AllowInsecure)
	v.SetDefault("ingress.response_header_timeout", d.Ingress.ResponseHeaderTimeout)
	v.SetDefault("ingress.idle_conn_timeout", d.Ingress.IdleConnTimeout)
	v.SetDefault("ingress.max_response_header_bytes", d.Ingress.MaxResponseHeaderBytes)

	v.SetDefault("logging.level", d.Logging.Level)
	v.SetDefault("logging.format", d.Logging.Format)

	v.SetDefault("observability.admin_addr", d.Observability.AdminAddr)
	v.SetDefault("observability.slow_fuse_threshold", d.Observability.SlowFUSEThreshold)
	v.SetDefault("observability.slow_block_threshold", d.Observability.SlowBlockThreshold)
	v.SetDefault("observability.flight_recorder_enabled", d.Observability.FlightRecorderEnabled)
	v.SetDefault("observability.flight_recorder_min_age", d.Observability.FlightRecorderMinAge)
	v.SetDefault("observability.flight_recorder_max_bytes", d.Observability.FlightRecorderMaxBytes)

	v.SetDefault("client.host", d.Client.Host)
	v.SetDefault("client.socket", d.Client.Socket)
	v.SetDefault("client.json", d.Client.JSON)
	v.SetDefault("client.quiet", d.Client.Quiet)
}

func buildEnvOverlayMap(lookup func(string) (string, bool)) (map[string]any, error) {
	if lookup == nil {
		return nil, nil
	}
	overlay := make(map[string]any)
	for _, b := range envBindings {
		val, found, err := lookupTypedEnv(lookup, b)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		setNestedKey(overlay, b.key, val)
	}
	return overlay, nil
}

func lookupTypedEnv(lookup func(string) (string, bool), b envBinding) (any, bool, error) {
	for _, name := range b.envNames {
		raw, ok := lookup(name)
		if !ok {
			continue
		}
		if b.kind == kindString {
			return raw, true, nil
		}
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		switch b.kind {
		case kindBool:
			parsed, err := strconv.ParseBool(trimmed)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		case kindInt:
			parsed, err := strconv.Atoi(trimmed)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		case kindInt64:
			parsed, err := strconv.ParseInt(trimmed, 10, 64)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		case kindDuration:
			parsed, err := time.ParseDuration(trimmed)
			if err != nil {
				return nil, false, fmt.Errorf("config: invalid %s=%q: %w", name, raw, err)
			}
			return parsed, true, nil
		}
	}
	return nil, false, nil
}

func setNestedKey(root map[string]any, dottedKey string, val any) {
	parts := strings.Split(dottedKey, ".")
	cur := root
	for i := 0; i < len(parts)-1; i++ {
		part := parts[i]
		next, ok := cur[part].(map[string]any)
		if !ok {
			next = make(map[string]any)
			cur[part] = next
		}
		cur = next
	}
	cur[parts[len(parts)-1]] = val
}
