package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestParseConfigEnvAndFlagPrecedence(t *testing.T) {
	env := map[string]string{
		"BOWL_DATABASE_URL":           "postgres://env/db",
		"BOWL_DATA_DIR":               "/var/lib/bowl",
		"BOWL_UNIX_SOCKET":            "/tmp/env.sock",
		"BOWL_LISTEN_ADDR":            "127.0.0.1:9090",
		"BOWL_DRIVER":                 "mock",
		"BOWL_EGRESS_MASTER_KEY":      strings.Repeat("ab", 32),
		"BOWL_DISABLE_EGRESS":         "true",
		"BOWL_INGRESS_ADDR":           "127.0.0.1:8443",
		"BOWL_SANDBOX_DOMAIN":         "sandbox.example.com",
		"BOWL_INGRESS_ALLOW_INSECURE": "true",
		"BOWL_TASK_CONCURRENCY":       "8",
		"BOWL_FIRECRACKER_BIN":        "/usr/bin/firecracker",
		"BOWL_JAILER_BIN":             "/usr/bin/jailer",
		"BOWL_KERNEL_IMAGE":           "/boot/vmlinux",
		"BOWL_KERNEL_BOOT_ARGS":       "console=ttyS0",
		"BOWL_CHROOT_BASE_DIR":        "/srv/jailer",
		"BOWL_JAILER_UID":             "1000",
		"BOWL_JAILER_GID":             "1000",
		"BOWL_TAP_CIDR":               "10.210.0.0/16",
		"BOWL_TAP_PREFIX":             "bt",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfg, err := parseConfig(nil, lookup)
	if err != nil {
		t.Fatalf("parseConfig from env: %v", err)
	}
	if cfg.Database.URL != "postgres://env/db" ||
		cfg.DataDir != "/var/lib/bowl" ||
		cfg.UnixSocket != "/tmp/env.sock" ||
		cfg.ListenAddr != "127.0.0.1:9090" ||
		cfg.Driver != "mock" ||
		!cfg.Egress.Disabled ||
		cfg.Ingress.Addr != "127.0.0.1:8443" ||
		cfg.Ingress.SandboxDomain != "sandbox.example.com" ||
		!cfg.Ingress.AllowInsecure ||
		cfg.Task.Concurrency != 8 ||
		cfg.Firecracker.Bin != "/usr/bin/firecracker" ||
		cfg.Firecracker.JailerBin != "/usr/bin/jailer" ||
		cfg.Firecracker.KernelImage != "/boot/vmlinux" ||
		cfg.Firecracker.JailerUID != 1000 ||
		cfg.Firecracker.JailerGID != 1000 ||
		cfg.Egress.TAPCIDR != "10.210.0.0/16" ||
		cfg.Egress.TAPPrefix != "bt" {
		t.Fatalf("unexpected config from env: %+v", cfg)
	}
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("validateConfig: %v", err)
	}

	cfgOverride, err := parseConfig([]string{
		"--database-url", "postgres://flag/db",
		"--unix-socket", "",
		"--task-concurrency", "2",
	}, lookup)
	if err != nil {
		t.Fatalf("parseConfig override: %v", err)
	}
	if cfgOverride.Database.URL != "postgres://flag/db" || cfgOverride.UnixSocket != "" || cfgOverride.Task.Concurrency != 2 {
		t.Fatalf("unexpected override config: %+v", cfgOverride)
	}
	if err := validateConfig(cfgOverride); err != nil {
		t.Fatalf("validateConfig override: %v", err)
	}
}

func TestParseConfigDefaultsAndValidationErrors(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }

	cfg, err := parseConfig(nil, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig defaults: %v", err)
	}
	if cfg.DataDir != "./data" || cfg.UnixSocket != client.DefaultSocketPath || cfg.Driver != "auto" || cfg.Task.Concurrency != 4 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if err := validateConfig(cfg); err == nil {
		t.Fatalf("expected error when database-url missing")
	}

	invalidCases := [][]string{
		{"--driver", "invalid"},
		{"--ingress-addr", ":8443"},
		{"--ingress-addr", ":8443", "--sandbox-domain", "sb.local"},
		{"--ingress-tls-cert", "/tmp/c.pem"},
		{"--oci-default-platform", "invalid-platform"},
		{"--objectstore-max-object-size", "1024"},
		{"--layer-pack-threshold", "-1"},
		{"--server-shutdown-timeout", "-1s"},
		{"--task-concurrency", "0"},
		{"--task-base-backoff", "10s", "--task-max-backoff", "5s"},
		{"--firecracker-cgroup-version", "3"},
		{"--vhostblk-max-queue-size", "300"},
		{"--vhostblk-iops-per-sec", "-1"},
		{"--sandbox-lease-ttl", "-5s"},
		{"--egress-dial-timeout", "-1s"},
		{"--ingress-max-response-header-bytes", "-1"},
	}
	for _, args := range invalidCases {
		if _, err := parseConfig(args, emptyEnv); err == nil {
			t.Fatalf("expected error for args %v", args)
		}
	}

	cfgNoListeners, err := parseConfig([]string{"--database-url", "postgres://x", "--unix-socket", ""}, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig no listeners: %v", err)
	}
	if err := validateConfig(cfgNoListeners); err == nil {
		t.Fatalf("expected error when neither unix-socket nor listen-addr is set")
	}
}

func TestParseConfigYAMLSearchPathsAndFourTierPrecedence(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	dir3 := t.TempDir()
	emptyEnv := func(string) (string, bool) { return "", false }

	writeYAML := func(dir, name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		return p
	}

	p1 := writeYAML(dir1, "bowl.yaml", `
data_dir: "/dir1/data"
unix_socket: "/dir1/bowld.sock"
listen_addr: "127.0.0.1:7101"
driver: "mock"
database:
  url: "postgres://dir1/db"
server:
  shutdown_timeout: "22s"
  read_header_timeout: "7s"
  idle_timeout: "45s"
objectstore:
  max_object_size: 8388608
layer:
  pack_threshold: 4194304
oci:
  default_platform: "linux/arm64"
  insecure: true
volume:
  block_data_dir: "/dir1/blocks"
  max_cached_images: 32
  default_max_bytes: 1073741824
task:
  concurrency: 6
  worker_id: "yaml-worker"
  poll_interval: "2s"
  lease_ttl: "40s"
  reclaim_interval: "15s"
  base_backoff: "2s"
  max_backoff: "30s"
sandbox:
  work_dir: "/dir1/sandboxes"
  lease_ttl: "90s"
  ingress_rate_bytes_per_sec: 10485760
firecracker:
  socket_wait_timeout: "8s"
  shutdown_timeout: "9s"
  api_timeout: "12s"
  cgroup_version: "2"
  cgroup_cpu_quota: "50000 100000"
  cgroup_memory_max: "512M"
  cgroup_pids_max: 256
  require_jailer: true
  default_net_rx_rate:
    bandwidth:
      size: 1000000
      one_time_burst: 500000
      refill_time_ms: 100
  default_net_tx_rate:
    ops:
      size: 1000
      refill_time_ms: 1000
vhostblk:
  num_queues: 4
  max_queue_size: 512
  iops_per_sec: 2000
  bytes_per_sec: 52428800
egress:
  disabled: true
  dial_timeout: "25s"
ingress:
  addr: "127.0.0.1:8443"
  sandbox_domain: "sb.yaml.local"
  allow_insecure: true
  response_header_timeout: "20s"
  idle_conn_timeout: "120s"
  max_response_header_bytes: 131072
`)
	p2 := writeYAML(dir2, "bowl.yaml", "data_dir: \"/dir2/data\"\ndatabase:\n  url: \"postgres://dir2/db\"\n")
	writeYAML(dir3, "bowl.yaml", "data_dir: \"/dir3/data\"\ndatabase:\n  url: \"postgres://dir3/db\"\n")

	searchPaths := []string{dir1, dir2, dir3}

	cfg1, err := parseConfigWithSearchPaths(nil, emptyEnv, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths(dir1): %v", err)
	}
	if cfg1.DataDir != "/dir1/data" ||
		cfg1.UnixSocket != "/dir1/bowld.sock" ||
		cfg1.Server.ShutdownTimeout != 22*time.Second ||
		cfg1.Server.ReadHeaderTimeout != 7*time.Second ||
		cfg1.Server.IdleTimeout != 45*time.Second ||
		cfg1.ObjectStore.MaxObjectSize != 8388608 ||
		cfg1.Layer.PackThreshold != 4194304 ||
		cfg1.OCI.DefaultPlatform != "linux/arm64" ||
		!cfg1.OCI.Insecure ||
		cfg1.EffectiveVolumeBlockDataDir() != "/dir1/blocks" ||
		cfg1.Volume.MaxCachedImages != 32 ||
		cfg1.Volume.DefaultMaxBytes != 1073741824 ||
		cfg1.Task.Concurrency != 6 ||
		cfg1.Task.WorkerID != "yaml-worker" ||
		cfg1.Task.PollInterval != 2*time.Second ||
		cfg1.Task.LeaseTTL != 40*time.Second ||
		cfg1.Task.ReclaimInterval != 15*time.Second ||
		cfg1.Task.BaseBackoff != 2*time.Second ||
		cfg1.Task.MaxBackoff != 30*time.Second ||
		cfg1.EffectiveSandboxWorkDir() != "/dir1/sandboxes" ||
		cfg1.Sandbox.LeaseTTL != 90*time.Second ||
		cfg1.Sandbox.IngressRateBytesPerSec != 10485760 ||
		cfg1.Firecracker.SocketWaitTimeout != 8*time.Second ||
		cfg1.Firecracker.ShutdownTimeout != 9*time.Second ||
		cfg1.Firecracker.APITimeout != 12*time.Second ||
		cfg1.Firecracker.CgroupCPUQuota != "50000 100000" ||
		cfg1.Firecracker.CgroupMemoryMax != "512M" ||
		cfg1.Firecracker.CgroupPidsMax != 256 ||
		!cfg1.Firecracker.RequireJailer ||
		cfg1.Vhostblk.NumQueues != 4 ||
		cfg1.Vhostblk.MaxQueueSize != 512 ||
		cfg1.Vhostblk.IOPSPerSec != 2000 ||
		cfg1.Vhostblk.BytesPerSec != 52428800 ||
		!cfg1.Egress.Disabled ||
		cfg1.Egress.DialTimeout != 25*time.Second ||
		cfg1.Ingress.ResponseHeaderTimeout != 20*time.Second ||
		cfg1.Ingress.IdleConnTimeout != 120*time.Second ||
		cfg1.Ingress.MaxResponseHeaderBytes != 131072 {
		t.Fatalf("unexpected YAML config: %+v", cfg1)
	}

	rx := toVMMRateLimiter(cfg1.Firecracker.DefaultNetRxRate)
	if rx == nil || rx.Bandwidth == nil || rx.Bandwidth.Size != 1000000 || rx.Bandwidth.OneTimeBurst != 500000 || rx.Bandwidth.RefillTimeMs != 100 || rx.Ops != nil {
		t.Fatalf("unexpected rx rate limiter: %+v", rx)
	}
	tx := toVMMRateLimiter(cfg1.Firecracker.DefaultNetTxRate)
	if tx == nil || tx.Ops == nil || tx.Ops.Size != 1000 || tx.Ops.RefillTimeMs != 1000 || tx.Bandwidth != nil {
		t.Fatalf("unexpected tx rate limiter: %+v", tx)
	}
	if toVMMRateLimiter(config.RateLimiterConfig{}) != nil {
		t.Fatalf("expected nil rate limiter for zero config")
	}

	env := map[string]string{
		"BOWL_UNIX_SOCKET":           "",
		"BOWL_TASK_CONCURRENCY":      "9",
		"BOWL_SERVER_IDLE_TIMEOUT":   "75s",
		"BOWL_OCI_INSECURE":          "false",
		"BOWL_VHOSTBLK_NUM_QUEUES":   "2",
		"BOWL_EGRESS_DIAL_TIMEOUT":   "11s",
		"BOWL_SANDBOX_LEASE_TTL":     "50s",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfgEnv, err := parseConfigWithSearchPaths(nil, lookup, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths env>yaml: %v", err)
	}
	if cfgEnv.UnixSocket != "" {
		t.Fatalf("expected BOWL_UNIX_SOCKET=\"\" to clear YAML unix_socket, got %q", cfgEnv.UnixSocket)
	}
	if cfgEnv.Task.Concurrency != 9 ||
		cfgEnv.Server.IdleTimeout != 75*time.Second ||
		cfgEnv.OCI.Insecure ||
		cfgEnv.Vhostblk.NumQueues != 2 ||
		cfgEnv.Egress.DialTimeout != 11*time.Second ||
		cfgEnv.Sandbox.LeaseTTL != 50*time.Second ||
		cfgEnv.DataDir != "/dir1/data" {
		t.Fatalf("unexpected env>yaml config: %+v", cfgEnv)
	}

	cfgFlag, err := parseConfigWithSearchPaths([]string{
		"--unix-socket", "",
		"--task-concurrency", "3",
		"--server-idle-timeout", "33s",
		"--oci-insecure=true",
		"--vhostblk-num-queues", "8",
		"--egress-dial-timeout", "5s",
		"--sandbox-lease-ttl", "25s",
	}, func(k string) (string, bool) {
		if k == "BOWL_UNIX_SOCKET" {
			return "/env/override.sock", true
		}
		return lookup(k)
	}, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths flag>env>yaml: %v", err)
	}
	if cfgFlag.UnixSocket != "" ||
		cfgFlag.Task.Concurrency != 3 ||
		cfgFlag.Server.IdleTimeout != 33*time.Second ||
		!cfgFlag.OCI.Insecure ||
		cfgFlag.Vhostblk.NumQueues != 8 ||
		cfgFlag.Egress.DialTimeout != 5*time.Second ||
		cfgFlag.Sandbox.LeaseTTL != 25*time.Second ||
		cfgFlag.DataDir != "/dir1/data" {
		t.Fatalf("unexpected flag>env>yaml config: %+v", cfgFlag)
	}

	cfgDisabled, err := parseConfigWithSearchPaths([]string{"--config", ""}, func(k string) (string, bool) {
		if k == "BOWL_CONFIG" {
			return p1, true
		}
		return "", false
	}, searchPaths)
	if err != nil {
		t.Fatalf("parseConfigWithSearchPaths(--config \"\"): %v", err)
	}
	if cfgDisabled.DataDir != config.DefaultDataDir || cfgDisabled.Database.URL != "" {
		t.Fatalf("expected --config \"\" to disable config loading, got %+v", cfgDisabled)
	}

	if err := os.Remove(p1); err != nil {
		t.Fatalf("remove p1: %v", err)
	}
	cfg2, err := parseConfigWithSearchPaths(nil, emptyEnv, searchPaths)
	if err != nil || cfg2.DataDir != "/dir2/data" {
		t.Fatalf("expected dir2 fallback: cfg=%+v err=%v", cfg2, err)
	}

	if err := os.Remove(p2); err != nil {
		t.Fatalf("remove p2: %v", err)
	}
	cfg3, err := parseConfigWithSearchPaths(nil, emptyEnv, searchPaths)
	if err != nil || cfg3.DataDir != "/dir3/data" {
		t.Fatalf("expected dir3 fallback: cfg=%+v err=%v", cfg3, err)
	}

	unknownYAML := writeYAML(t.TempDir(), "bad.yaml", "unknown_field: 123\n")
	if _, err := parseConfig([]string{"--config", unknownYAML}, emptyEnv); err == nil {
		t.Fatalf("expected error for unknown YAML key")
	}

	if _, err := parseConfig([]string{"--config", filepath.Join(t.TempDir(), "missing.yaml")}, emptyEnv); err == nil {
		t.Fatalf("expected error for missing explicit --config file")
	}
}

func TestRunMainWithSearchPaths(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "bowl.yaml")
	if err := os.WriteFile(yamlPath, []byte("database:\n  url: \"postgres://yaml/db\"\nlisten_addr: \"127.0.0.1:0\"\n"), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	var gotCfg Config
	var stdout, stderr bytes.Buffer
	code := runMainWithSearchPaths(nil, func(string) (string, bool) { return "", false }, []string{dir}, &stdout, &stderr, func(_ context.Context, cfg Config) error {
		gotCfg = cfg
		return nil
	})
	if code != 0 {
		t.Fatalf("runMainWithSearchPaths = %d, stderr=%q", code, stderr.String())
	}
	if gotCfg.Database.URL != "postgres://yaml/db" || gotCfg.ListenAddr != "127.0.0.1:0" {
		t.Fatalf("unexpected runMainWithSearchPaths config: %+v", gotCfg)
	}
}

func TestParseOCIPlatform(t *testing.T) {
	p, err := parseOCIPlatform("")
	if err != nil || p.OS != "" || p.Architecture != "" {
		t.Fatalf("empty platform: p=%+v err=%v", p, err)
	}
	p, err = parseOCIPlatform("linux/aarch64")
	if err != nil || p.OS != "linux" || p.Architecture != "arm64" {
		t.Fatalf("linux/aarch64: p=%+v err=%v", p, err)
	}
	p, err = parseOCIPlatform("linux/arm/v7")
	if err != nil || p.OS != "linux" || p.Architecture != "arm" || p.Variant != "v7" {
		t.Fatalf("linux/arm/v7: p=%+v err=%v", p, err)
	}
	if _, err := parseOCIPlatform("linux"); err == nil {
		t.Fatalf("expected error for single-segment platform")
	}
	if _, err := parseOCIPlatform("linux/amd64/"); err == nil {
		t.Fatalf("expected error for trailing slash platform")
	}
}

func TestDriverResolutionAndDevMasterKey(t *testing.T) {
	bundle, err := resolveDrivers(Config{Driver: "auto"})
	if err != nil {
		t.Fatalf("resolveDrivers(auto): %v", err)
	}
	if bundle.Name != "mock" || bundle.VMM == nil || bundle.BlockServer == nil || bundle.Isolator == nil {
		t.Fatalf("unexpected auto bundle: %+v", bundle)
	}

	bundleNoEgress, err := resolveDrivers(Config{Driver: "mock", Egress: config.EgressConfig{Disabled: true}})
	if err != nil {
		t.Fatalf("resolveDrivers(mock, disable-egress): %v", err)
	}
	if bundleNoEgress.Isolator != nil {
		t.Fatalf("expected nil isolator when Egress.Disabled=true")
	}

	if runtime.GOOS != "linux" {
		if _, err := resolveDrivers(Config{Driver: "firecracker"}); err == nil {
			t.Fatalf("expected error requesting firecracker on %s", runtime.GOOS)
		}
	}

	tmpDir := t.TempDir()
	key1, err := resolveEgressMasterKey(Config{DataDir: tmpDir}, "mock")
	if err != nil || len(key1) != egress.MasterKeySize {
		t.Fatalf("resolveEgressMasterKey generate: len=%d err=%v", len(key1), err)
	}
	fi, err := os.Stat(filepath.Join(tmpDir, "egress.key"))
	if err != nil {
		t.Fatalf("stat egress.key: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("egress.key mode = %o, want 0600", fi.Mode().Perm())
	}

	key2, err := resolveEgressMasterKey(Config{DataDir: tmpDir}, "mock")
	if err != nil || hex.EncodeToString(key1) != hex.EncodeToString(key2) {
		t.Fatalf("resolveEgressMasterKey reload mismatch: %x vs %x err=%v", key1, key2, err)
	}

	explicitHex := strings.Repeat("0f", 32)
	key3, err := resolveEgressMasterKey(Config{DataDir: tmpDir, Egress: config.EgressConfig{MasterKey: explicitHex}}, "firecracker")
	if err != nil || hex.EncodeToString(key3) != explicitHex {
		t.Fatalf("explicit master key mismatch: %x err=%v", key3, err)
	}

	if _, err := resolveEgressMasterKey(Config{DataDir: tmpDir}, "firecracker"); err == nil {
		t.Fatalf("expected error for firecracker without egress master key")
	}
}

func TestStartServersUDSTCPAndGracefulShutdown(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "bowld-srv-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	sockPath := filepath.Join(tmpDir, "bowld.sock")

	svc, err := control.New(control.Options{
		DriverName:    "mock",
		SandboxDomain: "sandbox.local",
		IngressScheme: "http",
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	cfg := Config{
		UnixSocket: sockPath,
		ListenAddr: "127.0.0.1:0",
		Server: config.ServerConfig{
			ShutdownTimeout:   7 * time.Second,
			ReadHeaderTimeout: 3 * time.Second,
			IdleTimeout:       12 * time.Second,
		},
	}
	sg, err := StartServers(cfg, control.NewHTTPHandler(svc), nil, nil)
	if err != nil {
		t.Fatalf("StartServers: %v", err)
	}
	if sg.controlServer.ReadHeaderTimeout != 3*time.Second || sg.controlServer.IdleTimeout != 12*time.Second || sg.shutdownTimeout != 7*time.Second {
		t.Fatalf("server timeouts not wired: readHeader=%s idle=%s shutdown=%s", sg.controlServer.ReadHeaderTimeout, sg.controlServer.IdleTimeout, sg.shutdownTimeout)
	}

	fi, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("Lstat unix socket: %v", err)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		t.Fatalf("expected socket mode, got %v", fi.Mode())
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("socket perm = %o, want 0600", fi.Mode().Perm())
	}

	udsCli, err := client.New(client.Options{SocketPath: sockPath})
	if err != nil {
		t.Fatalf("client.New UDS: %v", err)
	}
	tcpCli, err := client.New(client.Options{BaseURL: "http://" + sg.TCPAddr()})
	if err != nil {
		t.Fatalf("client.New TCP: %v", err)
	}

	ctx := context.Background()
	hUDS, err := udsCli.Health(ctx)
	if err != nil || hUDS.Status != "ok" || hUDS.Driver != "mock" {
		t.Fatalf("UDS Health: %+v err=%v", hUDS, err)
	}
	hTCP, err := tcpCli.Health(ctx)
	if err != nil || hTCP.Status != "ok" || !hTCP.IngressEnabled {
		t.Fatalf("TCP Health: %+v err=%v", hTCP, err)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sg.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if _, err := os.Lstat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected unix socket removed on shutdown, stat err=%v", err)
	}

	regularFile := filepath.Join(tmpDir, "not-a-socket")
	if err := os.WriteFile(regularFile, []byte("keep"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := StartServers(Config{UnixSocket: regularFile}, http.NewServeMux(), nil, nil); err == nil {
		t.Fatalf("expected error refusing to overwrite non-socket file")
	}
}

func TestHelpFlagOutputsUsageAndExitsZero(t *testing.T) {
	secretEnv := func(k string) (string, bool) {
		switch k {
		case "BOWL_DATABASE_URL":
			return "postgres://secret-user:secret-pass@db/bowl", true
		case "BOWL_EGRESS_MASTER_KEY":
			return strings.Repeat("ff", 32), true
		default:
			return "", false
		}
	}
	noopRun := func(context.Context, Config) error {
		t.Fatalf("Run should not be called on help or flag error")
		return nil
	}

	for _, helpArg := range []string{"-h", "--help"} {
		t.Run(helpArg, func(t *testing.T) {
			var stdout bytes.Buffer
			var stderr bytes.Buffer
			code := runMain([]string{helpArg}, secretEnv, &stdout, &stderr, noopRun)
			if code != 0 {
				t.Fatalf("runMain(%q) = %d, want 0 (stderr=%q)", helpArg, code, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("expected empty stderr for %s, got %q", helpArg, stderr.String())
			}
			out := stdout.String()
			if !strings.Contains(out, "Usage of bowld:") || !strings.Contains(out, "-database-url") || !strings.Contains(out, "-config") {
				t.Fatalf("expected usage text on stdout for %s, got %q", helpArg, out)
			}
			if strings.Contains(out, "secret-pass") || strings.Contains(out, strings.Repeat("ff", 32)) {
				t.Fatalf("help output leaked environment secrets: %q", out)
			}
		})
	}

	if _, err := parseConfig([]string{"-h"}, secretEnv); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("parseConfig(-h) = %v, want flag.ErrHelp", err)
	}

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runMain([]string{"--no-such-flag"}, secretEnv, &stdout, &stderr, noopRun)
	if code != 2 {
		t.Fatalf("runMain(--no-such-flag) = %d, want 2", code)
	}
	if stdout.Len() != 0 || !strings.Contains(stderr.String(), "no-such-flag") {
		t.Fatalf("unexpected invalid flag output: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}

func TestParseConfigVolumeBlockDirectIO(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }

	cfgDefault, err := parseConfig(nil, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig default: %v", err)
	}
	if cfgDefault.Volume.BlockDirectIO {
		t.Fatalf("expected default volume.block_direct_io=false")
	}

	cfgEnv, err := parseConfig(nil, func(k string) (string, bool) {
		if k == "BOWL_VOLUME_BLOCK_DIRECT_IO" {
			return "true", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("parseConfig env: %v", err)
	}
	if !cfgEnv.Volume.BlockDirectIO {
		t.Fatalf("expected BOWL_VOLUME_BLOCK_DIRECT_IO=true to enable BlockDirectIO")
	}

	cfgFlagFalse, err := parseConfig([]string{"--volume-block-direct-io=false"}, func(k string) (string, bool) {
		if k == "BOWL_VOLUME_BLOCK_DIRECT_IO" {
			return "true", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("parseConfig flag=false: %v", err)
	}
	if cfgFlagFalse.Volume.BlockDirectIO {
		t.Fatalf("expected --volume-block-direct-io=false to override env")
	}

	cfgFlagTrue, err := parseConfig([]string{"--volume-block-direct-io"}, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig flag=true: %v", err)
	}
	if !cfgFlagTrue.Volume.BlockDirectIO {
		t.Fatalf("expected --volume-block-direct-io to enable BlockDirectIO")
	}
}
