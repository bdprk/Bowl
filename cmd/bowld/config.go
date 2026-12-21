package main

import (
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/oci"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

type Config = config.Config

type DriverBundle struct {
	Name        string
	VMM         vmm.Driver
	BlockServer vhostblk.Driver
	Isolator    egress.NetIsolator
}

type parseOptions struct {
	searchPaths []string
	usageOut    io.Writer
}

var bowldFlagKeyMap = map[string]string{
	"data-dir":                           "data_dir",
	"unix-socket":                        "unix_socket",
	"listen-addr":                        "listen_addr",
	"driver":                             "driver",
	"server-shutdown-timeout":            "server.shutdown_timeout",
	"server-read-header-timeout":         "server.read_header_timeout",
	"server-idle-timeout":                "server.idle_timeout",
	"database-url":                       "database.url",
	"objectstore-max-object-size":        "objectstore.max_object_size",
	"layer-pack-threshold":               "layer.pack_threshold",
	"oci-default-platform":               "oci.default_platform",
	"oci-insecure":                       "oci.insecure",
	"volume-block-data-dir":              "volume.block_data_dir",
	"volume-block-direct-io":             "volume.block_direct_io",
	"volume-max-cached-images":           "volume.max_cached_images",
	"volume-default-max-bytes":           "volume.default_max_bytes",
	"task-concurrency":                   "task.concurrency",
	"task-worker-id":                     "task.worker_id",
	"task-poll-interval":                 "task.poll_interval",
	"task-lease-ttl":                     "task.lease_ttl",
	"task-reclaim-interval":              "task.reclaim_interval",
	"task-base-backoff":                  "task.base_backoff",
	"task-max-backoff":                   "task.max_backoff",
	"sandbox-work-dir":                   "sandbox.work_dir",
	"sandbox-lease-ttl":                  "sandbox.lease_ttl",
	"sandbox-ingress-rate-bytes-per-sec": "sandbox.ingress_rate_bytes_per_sec",
	"firecracker-bin":                    "firecracker.bin",
	"jailer-bin":                         "firecracker.jailer_bin",
	"kernel-image":                       "firecracker.kernel_image",
	"kernel-boot-args":                   "firecracker.kernel_boot_args",
	"chroot-base-dir":                    "firecracker.chroot_base_dir",
	"jailer-uid":                         "firecracker.jailer_uid",
	"jailer-gid":                         "firecracker.jailer_gid",
	"firecracker-socket-wait-timeout":    "firecracker.socket_wait_timeout",
	"firecracker-shutdown-timeout":       "firecracker.shutdown_timeout",
	"firecracker-api-timeout":            "firecracker.api_timeout",
	"firecracker-cgroup-version":         "firecracker.cgroup_version",
	"firecracker-cgroup-cpu-quota":       "firecracker.cgroup_cpu_quota",
	"firecracker-cgroup-memory-max":      "firecracker.cgroup_memory_max",
	"firecracker-cgroup-pids-max":        "firecracker.cgroup_pids_max",
	"firecracker-require-jailer":         "firecracker.require_jailer",
	"vhostblk-num-queues":                "vhostblk.num_queues",
	"vhostblk-max-queue-size":            "vhostblk.max_queue_size",
	"vhostblk-iops-per-sec":              "vhostblk.iops_per_sec",
	"vhostblk-bytes-per-sec":             "vhostblk.bytes_per_sec",
	"disable-egress":                     "egress.disabled",
	"egress-master-key":                  "egress.master_key",
	"tap-cidr":                           "egress.tap_cidr",
	"tap-prefix":                         "egress.tap_prefix",
	"egress-dial-timeout":                "egress.dial_timeout",
	"ingress-addr":                       "ingress.addr",
	"sandbox-domain":                     "ingress.sandbox_domain",
	"ingress-tls-cert":                   "ingress.tls_cert",
	"ingress-tls-key":                    "ingress.tls_key",
	"ingress-allow-insecure":             "ingress.allow_insecure",
	"ingress-response-header-timeout":    "ingress.response_header_timeout",
	"ingress-idle-conn-timeout":          "ingress.idle_conn_timeout",
	"ingress-max-response-header-bytes":         "ingress.max_response_header_bytes",
	"log-level":                                 "logging.level",
	"log-format":                                "logging.format",
	"observability-admin-addr":                  "observability.admin_addr",
	"observability-slow-fuse-threshold":         "observability.slow_fuse_threshold",
	"observability-slow-block-threshold":        "observability.slow_block_threshold",
	"observability-flight-recorder-enabled":     "observability.flight_recorder_enabled",
	"observability-flight-recorder-min-age":     "observability.flight_recorder_min_age",
	"observability-flight-recorder-max-bytes":   "observability.flight_recorder_max_bytes",
}

func parseConfig(args []string, lookupEnv func(string) (string, bool)) (Config, error) {
	return parseConfigWithOptions(args, lookupEnv, parseOptions{usageOut: io.Discard})
}

func parseConfigWithSearchPaths(args []string, lookupEnv func(string) (string, bool), searchPaths []string) (Config, error) {
	return parseConfigWithOptions(args, lookupEnv, parseOptions{
		searchPaths: searchPaths,
		usageOut:    io.Discard,
	})
}

func parseConfigWithOptions(args []string, lookupEnv func(string) (string, bool), opts parseOptions) (Config, error) {
	defaults := config.Default()
	cfg := defaults
	var configPath string

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.StringVar(&configPath, "config", "", "Path to YAML config file (empty disables default config search; env: BOWL_CONFIG)")

	fs.StringVar(&cfg.Database.URL, "database-url", defaults.Database.URL, "Postgres connection URL")
	fs.StringVar(&cfg.DataDir, "data-dir", defaults.DataDir, "Data directory")
	fs.StringVar(&cfg.UnixSocket, "unix-socket", defaults.UnixSocket, "Unix socket path (empty disables UDS)")
	fs.StringVar(&cfg.ListenAddr, "listen-addr", defaults.ListenAddr, "Optional TCP listen address")
	fs.StringVar(&cfg.Driver, "driver", defaults.Driver, "Sandbox driver: auto, firecracker, or mock")

	fs.DurationVar(&cfg.Server.ShutdownTimeout, "server-shutdown-timeout", defaults.Server.ShutdownTimeout, "Graceful shutdown timeout")
	fs.DurationVar(&cfg.Server.ReadHeaderTimeout, "server-read-header-timeout", defaults.Server.ReadHeaderTimeout, "Control HTTP server read header timeout")
	fs.DurationVar(&cfg.Server.IdleTimeout, "server-idle-timeout", defaults.Server.IdleTimeout, "Control HTTP server idle timeout")

	fs.Int64Var(&cfg.ObjectStore.MaxObjectSize, "objectstore-max-object-size", defaults.ObjectStore.MaxObjectSize, "Maximum objectstore object size in bytes")
	fs.Int64Var(&cfg.Layer.PackThreshold, "layer-pack-threshold", defaults.Layer.PackThreshold, "Layer pack threshold in bytes")

	fs.StringVar(&cfg.OCI.DefaultPlatform, "oci-default-platform", defaults.OCI.DefaultPlatform, "Default OCI image platform (e.g. linux/amd64)")
	fs.BoolVar(&cfg.OCI.Insecure, "oci-insecure", defaults.OCI.Insecure, "Allow insecure HTTP OCI registries")

	fs.StringVar(&cfg.Volume.BlockDataDir, "volume-block-data-dir", defaults.Volume.BlockDataDir, "Directory for volume block cache images (default: <data-dir>/blocks)")
	fs.BoolVar(&cfg.Volume.BlockDirectIO, "volume-block-direct-io", defaults.Volume.BlockDirectIO, "Open sandbox CoW delta files with O_DIRECT on Linux")
	fs.IntVar(&cfg.Volume.MaxCachedImages, "volume-max-cached-images", defaults.Volume.MaxCachedImages, "Maximum idle cached ext4 block images")
	fs.Int64Var(&cfg.Volume.DefaultMaxBytes, "volume-default-max-bytes", defaults.Volume.DefaultMaxBytes, "Default maximum volume size in bytes")

	fs.IntVar(&cfg.Task.Concurrency, "task-concurrency", defaults.Task.Concurrency, "Background task runner concurrency")
	fs.StringVar(&cfg.Task.WorkerID, "task-worker-id", defaults.Task.WorkerID, "Background task runner worker ID")
	fs.DurationVar(&cfg.Task.PollInterval, "task-poll-interval", defaults.Task.PollInterval, "Background task runner poll interval")
	fs.DurationVar(&cfg.Task.LeaseTTL, "task-lease-ttl", defaults.Task.LeaseTTL, "Background task runner lease TTL")
	fs.DurationVar(&cfg.Task.ReclaimInterval, "task-reclaim-interval", defaults.Task.ReclaimInterval, "Background task runner expired-lease reclaim interval")
	fs.DurationVar(&cfg.Task.BaseBackoff, "task-base-backoff", defaults.Task.BaseBackoff, "Background task runner base retry backoff")
	fs.DurationVar(&cfg.Task.MaxBackoff, "task-max-backoff", defaults.Task.MaxBackoff, "Background task runner max retry backoff")

	fs.StringVar(&cfg.Sandbox.WorkDir, "sandbox-work-dir", defaults.Sandbox.WorkDir, "Sandbox runtime working directory (default: <data-dir>)")
	fs.DurationVar(&cfg.Sandbox.LeaseTTL, "sandbox-lease-ttl", defaults.Sandbox.LeaseTTL, "Sandbox volume mount lease TTL")
	fs.Int64Var(&cfg.Sandbox.IngressRateBytesPerSec, "sandbox-ingress-rate-bytes-per-sec", defaults.Sandbox.IngressRateBytesPerSec, "Default sandbox ingress rate limit in bytes/sec")

	fs.StringVar(&cfg.Firecracker.Bin, "firecracker-bin", defaults.Firecracker.Bin, "Path to firecracker binary")
	fs.StringVar(&cfg.Firecracker.JailerBin, "jailer-bin", defaults.Firecracker.JailerBin, "Path to jailer binary")
	fs.StringVar(&cfg.Firecracker.KernelImage, "kernel-image", defaults.Firecracker.KernelImage, "Path to guest kernel image")
	fs.StringVar(&cfg.Firecracker.KernelBootArgs, "kernel-boot-args", defaults.Firecracker.KernelBootArgs, "Default guest kernel boot arguments")
	fs.StringVar(&cfg.Firecracker.ChrootBaseDir, "chroot-base-dir", defaults.Firecracker.ChrootBaseDir, "Jailer chroot base directory")
	fs.IntVar(&cfg.Firecracker.JailerUID, "jailer-uid", defaults.Firecracker.JailerUID, "Jailer UID")
	fs.IntVar(&cfg.Firecracker.JailerGID, "jailer-gid", defaults.Firecracker.JailerGID, "Jailer GID")
	fs.DurationVar(&cfg.Firecracker.SocketWaitTimeout, "firecracker-socket-wait-timeout", defaults.Firecracker.SocketWaitTimeout, "Firecracker API socket wait timeout")
	fs.DurationVar(&cfg.Firecracker.ShutdownTimeout, "firecracker-shutdown-timeout", defaults.Firecracker.ShutdownTimeout, "Firecracker graceful VM shutdown timeout")
	fs.DurationVar(&cfg.Firecracker.APITimeout, "firecracker-api-timeout", defaults.Firecracker.APITimeout, "Firecracker API request timeout")
	fs.StringVar(&cfg.Firecracker.CgroupVersion, "firecracker-cgroup-version", defaults.Firecracker.CgroupVersion, "Firecracker jailer cgroup version (1 or 2)")
	fs.StringVar(&cfg.Firecracker.CgroupCPUQuota, "firecracker-cgroup-cpu-quota", defaults.Firecracker.CgroupCPUQuota, "Firecracker jailer cgroup CPU quota")
	fs.StringVar(&cfg.Firecracker.CgroupMemoryMax, "firecracker-cgroup-memory-max", defaults.Firecracker.CgroupMemoryMax, "Firecracker jailer cgroup memory max")
	fs.IntVar(&cfg.Firecracker.CgroupPidsMax, "firecracker-cgroup-pids-max", defaults.Firecracker.CgroupPidsMax, "Firecracker jailer cgroup pids max")
	fs.BoolVar(&cfg.Firecracker.RequireJailer, "firecracker-require-jailer", defaults.Firecracker.RequireJailer, "Require Firecracker jailer")

	fs.IntVar(&cfg.Vhostblk.NumQueues, "vhostblk-num-queues", defaults.Vhostblk.NumQueues, "vhost-user-blk queue count")
	fs.IntVar(&cfg.Vhostblk.MaxQueueSize, "vhostblk-max-queue-size", defaults.Vhostblk.MaxQueueSize, "vhost-user-blk max queue size (power of 2)")
	fs.Int64Var(&cfg.Vhostblk.IOPSPerSec, "vhostblk-iops-per-sec", defaults.Vhostblk.IOPSPerSec, "vhost-user-blk IOPS limit (0 disables)")
	fs.Int64Var(&cfg.Vhostblk.BytesPerSec, "vhostblk-bytes-per-sec", defaults.Vhostblk.BytesPerSec, "vhost-user-blk throughput limit in bytes/sec (0 disables)")

	fs.StringVar(&cfg.Egress.MasterKey, "egress-master-key", defaults.Egress.MasterKey, "64-char hex egress master key")
	fs.BoolVar(&cfg.Egress.Disabled, "disable-egress", defaults.Egress.Disabled, "Disable egress manager")
	fs.StringVar(&cfg.Egress.TAPCIDR, "tap-cidr", defaults.Egress.TAPCIDR, "Base IPv4 CIDR for TAP subnets")
	fs.StringVar(&cfg.Egress.TAPPrefix, "tap-prefix", defaults.Egress.TAPPrefix, "TAP interface name prefix")
	fs.DurationVar(&cfg.Egress.DialTimeout, "egress-dial-timeout", defaults.Egress.DialTimeout, "Egress upstream dial timeout")

	fs.StringVar(&cfg.Ingress.Addr, "ingress-addr", defaults.Ingress.Addr, "Optional ingress proxy listen address")
	fs.StringVar(&cfg.Ingress.SandboxDomain, "sandbox-domain", defaults.Ingress.SandboxDomain, "Base domain for sandbox ingress")
	fs.StringVar(&cfg.Ingress.TLSCert, "ingress-tls-cert", defaults.Ingress.TLSCert, "TLS certificate file for ingress")
	fs.StringVar(&cfg.Ingress.TLSKey, "ingress-tls-key", defaults.Ingress.TLSKey, "TLS private key file for ingress")
	fs.BoolVar(&cfg.Ingress.AllowInsecure, "ingress-allow-insecure", defaults.Ingress.AllowInsecure, "Allow insecure HTTP on ingress proxy")
	fs.DurationVar(&cfg.Ingress.ResponseHeaderTimeout, "ingress-response-header-timeout", defaults.Ingress.ResponseHeaderTimeout, "Ingress upstream response header timeout")
	fs.DurationVar(&cfg.Ingress.IdleConnTimeout, "ingress-idle-conn-timeout", defaults.Ingress.IdleConnTimeout, "Ingress upstream idle connection timeout")
	fs.Int64Var(&cfg.Ingress.MaxResponseHeaderBytes, "ingress-max-response-header-bytes", defaults.Ingress.MaxResponseHeaderBytes, "Ingress upstream max response header bytes")

	fs.StringVar(&cfg.Logging.Level, "log-level", defaults.Logging.Level, "Log level: debug, info, warn, or error")
	fs.StringVar(&cfg.Logging.Format, "log-format", defaults.Logging.Format, "Log format: json or text")

	fs.StringVar(&cfg.Observability.AdminAddr, "observability-admin-addr", defaults.Observability.AdminAddr, "Optional admin HTTP listen address (tcp host:port or unix:///path) for /metrics and /debug/pprof")
	fs.DurationVar(&cfg.Observability.SlowFUSEThreshold, "observability-slow-fuse-threshold", defaults.Observability.SlowFUSEThreshold, "Duration threshold for slow FUSE operation warnings")
	fs.DurationVar(&cfg.Observability.SlowBlockThreshold, "observability-slow-block-threshold", defaults.Observability.SlowBlockThreshold, "Duration threshold for slow block I/O warnings")
	fs.BoolVar(&cfg.Observability.FlightRecorderEnabled, "observability-flight-recorder-enabled", defaults.Observability.FlightRecorderEnabled, "Enable Go runtime/trace FlightRecorder")
	fs.DurationVar(&cfg.Observability.FlightRecorderMinAge, "observability-flight-recorder-min-age", defaults.Observability.FlightRecorderMinAge, "Minimum age of trace events kept by FlightRecorder")
	fs.Int64Var(&cfg.Observability.FlightRecorderMaxBytes, "observability-flight-recorder-max-bytes", defaults.Observability.FlightRecorderMaxBytes, "Approximate maximum memory in bytes for FlightRecorder")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) && opts.usageOut != nil {
			fs.SetOutput(opts.usageOut)
			fs.Usage()
		}
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("bowld: unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	configPathSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "config" {
			configPathSet = true
		}
	})

	res, err := config.Load(config.LoadOptions{
		ConfigPath:    configPath,
		ConfigPathSet: configPathSet,
		LookupEnv:     lookupEnv,
		SearchPaths:   opts.searchPaths,
		FlagValues:    config.NewStdlibFlagValues(fs, bowldFlagKeyMap),
	})
	if err != nil {
		return Config{}, fmt.Errorf("bowld: %w", err)
	}

	if err := validateCommon(res.Config); err != nil {
		return Config{}, err
	}
	return res.Config, nil
}

func validateCommon(c Config) error {
	switch c.Driver {
	case "auto", "firecracker", "mock":
	default:
		return fmt.Errorf("bowld: invalid --driver %q (expected auto, firecracker, or mock)", c.Driver)
	}
	if c.DataDir == "" {
		return errors.New("bowld: --data-dir must not be empty")
	}
	if c.Server.ShutdownTimeout < 0 {
		return fmt.Errorf("bowld: server.shutdown_timeout must be >= 0, got %s", c.Server.ShutdownTimeout)
	}
	if c.Server.ReadHeaderTimeout < 0 {
		return fmt.Errorf("bowld: server.read_header_timeout must be >= 0, got %s", c.Server.ReadHeaderTimeout)
	}
	if c.Server.IdleTimeout < 0 {
		return fmt.Errorf("bowld: server.idle_timeout must be >= 0, got %s", c.Server.IdleTimeout)
	}
	if c.ObjectStore.MaxObjectSize != 0 && c.ObjectStore.MaxObjectSize < objectstore.MinObjectSize {
		return fmt.Errorf("bowld: objectstore.max_object_size must be 0 or >= %d, got %d", objectstore.MinObjectSize, c.ObjectStore.MaxObjectSize)
	}
	if c.Layer.PackThreshold < 0 {
		return fmt.Errorf("bowld: layer.pack_threshold must be >= 0, got %d", c.Layer.PackThreshold)
	}
	if c.OCI.DefaultPlatform != "" {
		if _, err := parseOCIPlatform(c.OCI.DefaultPlatform); err != nil {
			return fmt.Errorf("bowld: invalid oci.default_platform %q: %w", c.OCI.DefaultPlatform, err)
		}
	}
	if c.Volume.MaxCachedImages < 0 {
		return fmt.Errorf("bowld: volume.max_cached_images must be >= 0, got %d", c.Volume.MaxCachedImages)
	}
	if c.Volume.DefaultMaxBytes < 0 {
		return fmt.Errorf("bowld: volume.default_max_bytes must be >= 0, got %d", c.Volume.DefaultMaxBytes)
	}
	if c.Task.Concurrency < 1 {
		return fmt.Errorf("bowld: --task-concurrency must be >= 1, got %d", c.Task.Concurrency)
	}
	if c.Task.PollInterval < 0 || c.Task.LeaseTTL < 0 || c.Task.ReclaimInterval < 0 || c.Task.BaseBackoff < 0 || c.Task.MaxBackoff < 0 {
		return errors.New("bowld: task durations must be >= 0")
	}
	if c.Task.BaseBackoff > 0 && c.Task.MaxBackoff > 0 && c.Task.MaxBackoff < c.Task.BaseBackoff {
		return fmt.Errorf("bowld: task.max_backoff (%s) must be >= task.base_backoff (%s)", c.Task.MaxBackoff, c.Task.BaseBackoff)
	}
	if c.Sandbox.LeaseTTL < 0 {
		return fmt.Errorf("bowld: sandbox.lease_ttl must be >= 0, got %s", c.Sandbox.LeaseTTL)
	}
	if c.Sandbox.IngressRateBytesPerSec < 0 {
		return fmt.Errorf("bowld: sandbox.ingress_rate_bytes_per_sec must be >= 0, got %d", c.Sandbox.IngressRateBytesPerSec)
	}
	if c.Firecracker.JailerUID < 0 || c.Firecracker.JailerGID < 0 {
		return errors.New("bowld: --jailer-uid and --jailer-gid must be >= 0")
	}
	if c.Firecracker.SocketWaitTimeout < 0 || c.Firecracker.ShutdownTimeout < 0 || c.Firecracker.APITimeout < 0 {
		return errors.New("bowld: firecracker timeouts must be >= 0")
	}
	if c.Firecracker.CgroupVersion != "" && c.Firecracker.CgroupVersion != "1" && c.Firecracker.CgroupVersion != "2" {
		return fmt.Errorf("bowld: invalid firecracker.cgroup_version %q (expected 1 or 2)", c.Firecracker.CgroupVersion)
	}
	if c.Firecracker.CgroupPidsMax < 0 {
		return fmt.Errorf("bowld: firecracker.cgroup_pids_max must be >= 0, got %d", c.Firecracker.CgroupPidsMax)
	}
	if err := validateRateLimiter("firecracker.default_net_rx_rate", c.Firecracker.DefaultNetRxRate); err != nil {
		return err
	}
	if err := validateRateLimiter("firecracker.default_net_tx_rate", c.Firecracker.DefaultNetTxRate); err != nil {
		return err
	}
	if c.Vhostblk.NumQueues < 0 {
		return fmt.Errorf("bowld: vhostblk.num_queues must be >= 0, got %d", c.Vhostblk.NumQueues)
	}
	if c.Vhostblk.MaxQueueSize < 0 {
		return fmt.Errorf("bowld: vhostblk.max_queue_size must be >= 0, got %d", c.Vhostblk.MaxQueueSize)
	}
	if c.Vhostblk.MaxQueueSize > 0 && (c.Vhostblk.MaxQueueSize > math.MaxUint16 || c.Vhostblk.MaxQueueSize&(c.Vhostblk.MaxQueueSize-1) != 0) {
		return fmt.Errorf("bowld: vhostblk.max_queue_size must be a power of 2 <= %d, got %d", math.MaxUint16, c.Vhostblk.MaxQueueSize)
	}
	if c.Vhostblk.IOPSPerSec < 0 || c.Vhostblk.BytesPerSec < 0 {
		return errors.New("bowld: vhostblk rate limits must be >= 0")
	}
	if c.Egress.DialTimeout < 0 {
		return fmt.Errorf("bowld: egress.dial_timeout must be >= 0, got %s", c.Egress.DialTimeout)
	}
	if (c.Ingress.TLSCert == "") != (c.Ingress.TLSKey == "") {
		return errors.New("bowld: --ingress-tls-cert and --ingress-tls-key must be set together")
	}
	if c.Ingress.Addr != "" && c.Ingress.SandboxDomain == "" {
		return errors.New("bowld: --sandbox-domain is required when --ingress-addr is set")
	}
	if c.Ingress.Addr != "" && !c.Ingress.AllowInsecure && c.Ingress.TLSCert == "" {
		return errors.New("bowld: --ingress-tls-cert and --ingress-tls-key are required unless --ingress-allow-insecure is set")
	}
	if c.Ingress.ResponseHeaderTimeout < 0 || c.Ingress.IdleConnTimeout < 0 {
		return errors.New("bowld: ingress timeouts must be >= 0")
	}
	if c.Ingress.MaxResponseHeaderBytes < 0 {
		return fmt.Errorf("bowld: ingress.max_response_header_bytes must be >= 0, got %d", c.Ingress.MaxResponseHeaderBytes)
	}
	if _, err := obs.ParseLogLevel(c.Logging.Level); err != nil {
		return fmt.Errorf("bowld: %w", err)
	}
	if _, err := obs.NormalizeLogFormat(c.Logging.Format); err != nil {
		return fmt.Errorf("bowld: %w", err)
	}
	if c.Observability.SlowFUSEThreshold < 0 || c.Observability.SlowBlockThreshold < 0 {
		return errors.New("bowld: observability slow thresholds must be >= 0")
	}
	if c.Observability.FlightRecorderMinAge < 0 || c.Observability.FlightRecorderMaxBytes < 0 {
		return errors.New("bowld: observability flight recorder settings must be >= 0")
	}
	return nil
}

func validateRateLimiter(name string, r config.RateLimiterConfig) error {
	if r.Bandwidth.Size < 0 || r.Bandwidth.OneTimeBurst < 0 || r.Bandwidth.RefillTimeMs < 0 {
		return fmt.Errorf("bowld: %s.bandwidth values must be >= 0", name)
	}
	if r.Ops.Size < 0 || r.Ops.OneTimeBurst < 0 || r.Ops.RefillTimeMs < 0 {
		return fmt.Errorf("bowld: %s.ops values must be >= 0", name)
	}
	return nil
}

func validateConfig(c Config) error {
	if err := validateCommon(c); err != nil {
		return err
	}
	if c.Database.URL == "" {
		return errors.New("bowld: --database-url, BOWL_DATABASE_URL, or database.url is required")
	}
	if c.UnixSocket == "" && c.ListenAddr == "" {
		return errors.New("bowld: at least one of --unix-socket or --listen-addr must be set")
	}
	return nil
}

func parseOCIPlatform(raw string) (oci.Platform, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return oci.Platform{}, nil
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 && len(parts) != 3 {
		return oci.Platform{}, fmt.Errorf("%w: expected os/arch[/variant]", oci.ErrInvalidInput)
	}
	if parts[0] == "" || parts[1] == "" {
		return oci.Platform{}, fmt.Errorf("%w: expected os/arch[/variant]", oci.ErrInvalidInput)
	}
	if len(parts) == 3 && parts[2] == "" {
		return oci.Platform{}, fmt.Errorf("%w: expected os/arch[/variant]", oci.ErrInvalidInput)
	}
	p := oci.Platform{
		OS:           parts[0],
		Architecture: parts[1],
	}
	if len(parts) == 3 {
		p.Variant = parts[2]
	}
	return oci.NormalizePlatform(p, oci.DefaultPlatform())
}

func toVMMRateLimiter(r config.RateLimiterConfig) *vmm.RateLimiterConfig {
	if r.IsZero() {
		return nil
	}
	out := &vmm.RateLimiterConfig{}
	if !r.Bandwidth.IsZero() {
		out.Bandwidth = &vmm.TokenBucket{
			Size:         r.Bandwidth.Size,
			OneTimeBurst: r.Bandwidth.OneTimeBurst,
			RefillTimeMs: r.Bandwidth.RefillTimeMs,
		}
	}
	if !r.Ops.IsZero() {
		out.Ops = &vmm.TokenBucket{
			Size:         r.Ops.Size,
			OneTimeBurst: r.Ops.OneTimeBurst,
			RefillTimeMs: r.Ops.RefillTimeMs,
		}
	}
	return out
}

func shutdownTimeout(c Config) time.Duration {
	if c.Server.ShutdownTimeout > 0 {
		return c.Server.ShutdownTimeout
	}
	return config.DefaultServerShutdownTimeout
}

func ingressScheme(c Config) string {
	if c.Ingress.TLSCert != "" && c.Ingress.TLSKey != "" {
		return "https"
	}
	if c.Ingress.AllowInsecure {
		return "http"
	}
	return "https"
}

func loadIngressTLSConfig(c Config) (*tls.Config, error) {
	if c.Ingress.TLSCert == "" && c.Ingress.TLSKey == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(c.Ingress.TLSCert, c.Ingress.TLSKey)
	if err != nil {
		return nil, fmt.Errorf("bowld: load ingress TLS keypair: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}, nil
}

func resolveEgressMasterKey(cfg Config, driverName string) ([]byte, error) {
	if cfg.Egress.Disabled {
		return nil, nil
	}
	if cfg.Egress.MasterKey != "" {
		key, err := decodeMasterKeyHex(cfg.Egress.MasterKey)
		if err != nil {
			return nil, fmt.Errorf("bowld: invalid --egress-master-key: %w", err)
		}
		return key, nil
	}
	if driverName != "mock" {
		return nil, errors.New("bowld: --egress-master-key is required unless --disable-egress is set or running with mock driver")
	}

	keyPath := filepath.Join(cfg.DataDir, "egress.key")
	if raw, err := os.ReadFile(keyPath); err == nil {
		if len(raw) == egress.MasterKeySize {
			return raw, nil
		}
		key, err := decodeMasterKeyHex(string(raw))
		if err != nil {
			return nil, fmt.Errorf("bowld: invalid persisted dev key %s: %w", keyPath, err)
		}
		return key, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("bowld: read dev egress key %s: %w", keyPath, err)
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("bowld: create data dir: %w", err)
	}
	key := make([]byte, egress.MasterKeySize)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("bowld: generate dev egress key: %w", err)
	}
	encoded := hex.EncodeToString(key) + "\n"
	if err := os.WriteFile(keyPath, []byte(encoded), 0o600); err != nil {
		return nil, fmt.Errorf("bowld: write dev egress key %s: %w", keyPath, err)
	}
	if err := os.Chmod(keyPath, 0o600); err != nil {
		return nil, fmt.Errorf("bowld: chmod dev egress key %s: %w", keyPath, err)
	}
	return key, nil
}

func decodeMasterKeyHex(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	key, err := hex.DecodeString(trimmed)
	if err != nil {
		return nil, fmt.Errorf("must be hex-encoded: %w", err)
	}
	if len(key) != egress.MasterKeySize {
		return nil, fmt.Errorf("expected %d bytes (%d hex chars), got %d bytes", egress.MasterKeySize, egress.MasterKeySize*2, len(key))
	}
	return key, nil
}
