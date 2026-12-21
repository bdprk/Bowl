package config

import (
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/spf13/pflag"
)

func emptyLookup(string) (string, bool) {
	return "", false
}

func mapLookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func writeYAML(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	return p
}

func TestDefaultAndEffectivePaths(t *testing.T) {
	cfg := Default()
	if cfg.DataDir != "./data" || cfg.UnixSocket != DefaultUnixSocket || cfg.Driver != "auto" {
		t.Fatalf("unexpected core defaults: %+v", cfg)
	}
	if cfg.Server.ShutdownTimeout != 15*time.Second || cfg.Server.ReadHeaderTimeout != 10*time.Second || cfg.Server.IdleTimeout != 60*time.Second {
		t.Fatalf("unexpected server defaults: %+v", cfg.Server)
	}
	if cfg.ObjectStore.MaxObjectSize != 64<<20 || cfg.Layer.PackThreshold != 64<<20 {
		t.Fatalf("unexpected storage defaults: obj=%d layer=%d", cfg.ObjectStore.MaxObjectSize, cfg.Layer.PackThreshold)
	}
	if cfg.Volume.BlockDirectIO || cfg.Volume.MaxCachedImages != 16 || cfg.Volume.DefaultMaxBytes != 16<<30 {
		t.Fatalf("unexpected volume defaults: %+v", cfg.Volume)
	}
	if cfg.Task.Concurrency != 4 || cfg.Task.PollInterval != time.Second || cfg.Task.LeaseTTL != 30*time.Second || cfg.Task.BaseBackoff != time.Second || cfg.Task.MaxBackoff != 60*time.Second {
		t.Fatalf("unexpected task defaults: %+v", cfg.Task)
	}
	if cfg.Sandbox.LeaseTTL != 60*time.Second || cfg.Sandbox.IngressRateBytesPerSec != 50<<20 {
		t.Fatalf("unexpected sandbox defaults: %+v", cfg.Sandbox)
	}
	if cfg.Firecracker.SocketWaitTimeout != 5*time.Second || cfg.Firecracker.ShutdownTimeout != 5*time.Second || cfg.Firecracker.APITimeout != 10*time.Second || cfg.Firecracker.CgroupVersion != "2" {
		t.Fatalf("unexpected firecracker defaults: %+v", cfg.Firecracker)
	}
	if !cfg.Firecracker.DefaultNetRxRate.IsZero() || !cfg.Firecracker.DefaultNetTxRate.IsZero() {
		t.Fatalf("expected zero net rate limiters by default")
	}
	if cfg.Vhostblk.NumQueues != 1 || cfg.Vhostblk.MaxQueueSize != 256 {
		t.Fatalf("unexpected vhostblk defaults: %+v", cfg.Vhostblk)
	}
	if cfg.Egress.DialTimeout != 15*time.Second {
		t.Fatalf("unexpected egress defaults: %+v", cfg.Egress)
	}
	if cfg.Ingress.ResponseHeaderTimeout != 15*time.Second || cfg.Ingress.IdleConnTimeout != 60*time.Second || cfg.Ingress.MaxResponseHeaderBytes != 64<<10 {
		t.Fatalf("unexpected ingress defaults: %+v", cfg.Ingress)
	}

	if got := cfg.EffectiveVolumeBlockDataDir(); got != filepath.Join("./data", "blocks") {
		t.Fatalf("EffectiveVolumeBlockDataDir() = %q", got)
	}
	if got := cfg.EffectiveSandboxWorkDir(); got != "./data" {
		t.Fatalf("EffectiveSandboxWorkDir() = %q", got)
	}

	cfg.Volume.BlockDataDir = "/mnt/blocks"
	cfg.Sandbox.WorkDir = "/var/run/sandboxes"
	if got := cfg.EffectiveVolumeBlockDataDir(); got != "/mnt/blocks" {
		t.Fatalf("explicit EffectiveVolumeBlockDataDir() = %q", got)
	}
	if got := cfg.EffectiveSandboxWorkDir(); got != "/var/run/sandboxes" {
		t.Fatalf("explicit EffectiveSandboxWorkDir() = %q", got)
	}

	gotPaths := DefaultSearchPaths(mapLookup(map[string]string{"HOME": "/tmp/test-home"}))
	wantPaths := []string{".", filepath.Join("/tmp/test-home", ".config", "bowl"), "/etc/bowl"}
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("DefaultSearchPaths = %v, want %v", gotPaths, wantPaths)
	}
	gotNoHome := DefaultSearchPaths(emptyLookup)
	wantNoHome := []string{".", "/etc/bowl"}
	if !reflect.DeepEqual(gotNoHome, wantNoHome) {
		t.Fatalf("DefaultSearchPaths(no home) = %v, want %v", gotNoHome, wantNoHome)
	}
}

func TestExampleYAMLMatchesDefaults(t *testing.T) {
	examplePath := filepath.Join("..", "..", "bowl.example.yaml")
	res, err := Load(LoadOptions{
		ConfigPath:    examplePath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil {
		t.Fatalf("Load(bowl.example.yaml): %v", err)
	}
	if res.ConfigFileUsed != examplePath {
		t.Fatalf("ConfigFileUsed = %q, want %q", res.ConfigFileUsed, examplePath)
	}
	if !reflect.DeepEqual(res.Config, Default()) {
		t.Fatalf("bowl.example.yaml config differs from Default():\ngot:  %+v\nwant: %+v", res.Config, Default())
	}
}

func TestFourTierPrecedenceAndEmptyOverrides(t *testing.T) {
	dir := t.TempDir()
	yamlPath := writeYAML(t, dir, "bowl.yaml", `
data_dir: "/yaml/data"
unix_socket: "/yaml/bowld.sock"
listen_addr: "127.0.0.1:7000"
driver: "mock"
database:
  url: "postgres://yaml/db"
task:
  concurrency: 8
  poll_interval: "3s"
egress:
  disabled: true
objectstore:
  max_object_size: 1048576
`)

	resYAML, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil {
		t.Fatalf("Load YAML: %v", err)
	}
	if resYAML.Config.DataDir != "/yaml/data" ||
		resYAML.Config.UnixSocket != "/yaml/bowld.sock" ||
		resYAML.Config.Database.URL != "postgres://yaml/db" ||
		resYAML.Config.Task.Concurrency != 8 ||
		resYAML.Config.Task.PollInterval != 3*time.Second ||
		!resYAML.Config.Egress.Disabled ||
		resYAML.Config.ObjectStore.MaxObjectSize != 1048576 {
		t.Fatalf("unexpected YAML config: %+v", resYAML.Config)
	}

	env := mapLookup(map[string]string{
		"BOWL_UNIX_SOCKET":                "",
		"BOWL_DATABASE_URL":               "postgres://env/db",
		"BOWL_TASK_CONCURRENCY":           "12",
		"BOWL_TASK_POLL_INTERVAL":         "5s",
		"BOWL_DISABLE_EGRESS":             "false",
		"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE": "2097152",
	})
	resEnv, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     env,
	})
	if err != nil {
		t.Fatalf("Load Env > YAML: %v", err)
	}
	if resEnv.Config.UnixSocket != "" {
		t.Fatalf("expected BOWL_UNIX_SOCKET=\"\" to clear YAML unix_socket, got %q", resEnv.Config.UnixSocket)
	}
	if resEnv.Config.DataDir != "/yaml/data" ||
		resEnv.Config.Database.URL != "postgres://env/db" ||
		resEnv.Config.Task.Concurrency != 12 ||
		resEnv.Config.Task.PollInterval != 5*time.Second ||
		resEnv.Config.Egress.Disabled ||
		resEnv.Config.ObjectStore.MaxObjectSize != 2097152 {
		t.Fatalf("unexpected Env > YAML config: %+v", resEnv.Config)
	}

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	var (
		dataDir       string
		unixSocket    string
		dbURL         string
		concurrency   int
		pollInterval  time.Duration
		disableEgress bool
		maxObjSize    int64
	)
	fs.StringVar(&dataDir, "data-dir", DefaultDataDir, "")
	fs.StringVar(&unixSocket, "unix-socket", DefaultUnixSocket, "")
	fs.StringVar(&dbURL, "database-url", "", "")
	fs.IntVar(&concurrency, "task-concurrency", DefaultTaskConcurrency, "")
	fs.DurationVar(&pollInterval, "task-poll-interval", DefaultTaskPollInterval, "")
	fs.BoolVar(&disableEgress, "disable-egress", false, "")
	fs.Int64Var(&maxObjSize, "objectstore-max-object-size", DefaultObjectStoreMaxObjectSize, "")

	if err := fs.Parse([]string{
		"--unix-socket", "",
		"--task-concurrency", "2",
		"--task-poll-interval", "250ms",
		"--disable-egress=false",
		"--objectstore-max-object-size", "4194304",
	}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}

	keyByFlag := map[string]string{
		"data-dir":                    "data_dir",
		"unix-socket":                 "unix_socket",
		"database-url":                "database.url",
		"task-concurrency":            "task.concurrency",
		"task-poll-interval":          "task.poll_interval",
		"disable-egress":              "egress.disabled",
		"objectstore-max-object-size": "objectstore.max_object_size",
	}

	envWithSock := mapLookup(map[string]string{
		"BOWL_UNIX_SOCKET":    "/env/bowld.sock",
		"BOWL_DATABASE_URL":   "postgres://env/db",
		"BOWL_DISABLE_EGRESS": "true",
	})
	resFlag, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     envWithSock,
		FlagValues:    NewStdlibFlagValues(fs, keyByFlag),
	})
	if err != nil {
		t.Fatalf("Load Flag > Env > YAML: %v", err)
	}
	if resFlag.Config.DataDir != "/yaml/data" {
		t.Fatalf("unset --data-dir clobbered YAML: got %q", resFlag.Config.DataDir)
	}
	if resFlag.Config.Database.URL != "postgres://env/db" {
		t.Fatalf("unset --database-url clobbered env: got %q", resFlag.Config.Database.URL)
	}
	if resFlag.Config.UnixSocket != "" {
		t.Fatalf("explicit --unix-socket \"\" failed to override env/YAML: got %q", resFlag.Config.UnixSocket)
	}
	if resFlag.Config.Task.Concurrency != 2 || resFlag.Config.Task.PollInterval != 250*time.Millisecond {
		t.Fatalf("explicit task flags did not override env/YAML: %+v", resFlag.Config.Task)
	}
	if resFlag.Config.Egress.Disabled {
		t.Fatalf("explicit --disable-egress=false did not override BOWL_DISABLE_EGRESS=true")
	}
	if resFlag.Config.ObjectStore.MaxObjectSize != 4194304 {
		t.Fatalf("explicit int64 flag did not override YAML: got %d", resFlag.Config.ObjectStore.MaxObjectSize)
	}
}

func TestSearchPathsAndConfigPathResolution(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	dir3 := t.TempDir()
	explicitDir := t.TempDir()

	p1 := writeYAML(t, dir1, "bowl.yaml", "data_dir: /from/dir1\n")
	p2 := writeYAML(t, dir2, "bowl.yaml", "data_dir: /from/dir2\n")
	p3 := writeYAML(t, dir3, "bowl.yaml", "data_dir: /from/dir3\n")
	pEnv := writeYAML(t, explicitDir, "env.yaml", "data_dir: /from/env-file\n")
	pFlag := writeYAML(t, explicitDir, "flag.yaml", "data_dir: /from/flag-file\n")

	searchPaths := []string{dir1, dir2, dir3}

	res, err := Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.Config.DataDir != "/from/dir1" || res.ConfigFileUsed != p1 {
		t.Fatalf("search dir1: cfg=%q used=%q err=%v", res.Config.DataDir, res.ConfigFileUsed, err)
	}

	_ = os.Remove(p1)
	res, err = Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.Config.DataDir != "/from/dir2" || res.ConfigFileUsed != p2 {
		t.Fatalf("search dir2: cfg=%q used=%q err=%v", res.Config.DataDir, res.ConfigFileUsed, err)
	}

	_ = os.Remove(p2)
	res, err = Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.Config.DataDir != "/from/dir3" || res.ConfigFileUsed != p3 {
		t.Fatalf("search dir3: cfg=%q used=%q err=%v", res.Config.DataDir, res.ConfigFileUsed, err)
	}

	res, err = Load(LoadOptions{
		LookupEnv:   mapLookup(map[string]string{"BOWL_CONFIG": pEnv}),
		SearchPaths: searchPaths,
	})
	if err != nil || res.Config.DataDir != "/from/env-file" || res.ConfigFileUsed != pEnv {
		t.Fatalf("BOWL_CONFIG override: cfg=%q used=%q err=%v", res.Config.DataDir, res.ConfigFileUsed, err)
	}

	res, err = Load(LoadOptions{
		ConfigPath:    pFlag,
		ConfigPathSet: true,
		LookupEnv:     mapLookup(map[string]string{"BOWL_CONFIG": pEnv}),
		SearchPaths:   searchPaths,
	})
	if err != nil || res.Config.DataDir != "/from/flag-file" || res.ConfigFileUsed != pFlag {
		t.Fatalf("--config override: cfg=%q used=%q err=%v", res.Config.DataDir, res.ConfigFileUsed, err)
	}

	res, err = Load(LoadOptions{
		ConfigPath:    "",
		ConfigPathSet: true,
		LookupEnv:     mapLookup(map[string]string{"BOWL_CONFIG": pEnv}),
		SearchPaths:   searchPaths,
	})
	if err != nil || res.Config.DataDir != DefaultDataDir || res.ConfigFileUsed != "" {
		t.Fatalf("explicit empty --config should disable YAML loading: cfg=%q used=%q err=%v", res.Config.DataDir, res.ConfigFileUsed, err)
	}

	_ = os.Remove(p3)
	res, err = Load(LoadOptions{LookupEnv: emptyLookup, SearchPaths: searchPaths})
	if err != nil || res.ConfigFileUsed != "" || res.Config.DataDir != DefaultDataDir {
		t.Fatalf("missing search path config should silently skip: cfg=%q used=%q err=%v", res.Config.DataDir, res.ConfigFileUsed, err)
	}

	if _, err := Load(LoadOptions{
		ConfigPath:    filepath.Join(explicitDir, "does-not-exist.yaml"),
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	}); err == nil {
		t.Fatalf("expected error for missing explicit --config")
	}

	if _, err := Load(LoadOptions{
		LookupEnv: mapLookup(map[string]string{"BOWL_CONFIG": filepath.Join(explicitDir, "does-not-exist.yaml")}),
	}); err == nil {
		t.Fatalf("expected error for missing BOWL_CONFIG")
	}
}

func TestYAMLStrictValidationAndEmptySections(t *testing.T) {
	dir := t.TempDir()

	unknownPath := writeYAML(t, dir, "unknown.yaml", "unknown_field: 123\n")
	if _, err := Load(LoadOptions{ConfigPath: unknownPath, ConfigPathSet: true, LookupEnv: emptyLookup}); err == nil {
		t.Fatalf("expected error for unknown YAML key")
	}

	nestedUnknownPath := writeYAML(t, dir, "nested-unknown.yaml", "task:\n  bogus_option: 1\n")
	if _, err := Load(LoadOptions{ConfigPath: nestedUnknownPath, ConfigPathSet: true, LookupEnv: emptyLookup}); err == nil {
		t.Fatalf("expected error for unknown nested YAML key")
	}

	emptyFile := writeYAML(t, dir, "empty.yaml", "# only comments\n")
	resEmpty, err := Load(LoadOptions{ConfigPath: emptyFile, ConfigPathSet: true, LookupEnv: emptyLookup})
	if err != nil {
		t.Fatalf("Load empty YAML: %v", err)
	}
	if !reflect.DeepEqual(resEmpty.Config, Default()) {
		t.Fatalf("empty YAML altered defaults: %+v", resEmpty.Config)
	}

	nilSection := writeYAML(t, dir, "nil-section.yaml", "task:\nserver:\n")
	resNil, err := Load(LoadOptions{ConfigPath: nilSection, ConfigPathSet: true, LookupEnv: emptyLookup})
	if err != nil {
		t.Fatalf("Load nil-section YAML: %v", err)
	}
	if resNil.Config.Task.Concurrency != DefaultTaskConcurrency || resNil.Config.Task.PollInterval != DefaultTaskPollInterval {
		t.Fatalf("empty task: YAML block zeroed defaults: %+v", resNil.Config.Task)
	}
	if resNil.Config.Server.ShutdownTimeout != DefaultServerShutdownTimeout {
		t.Fatalf("empty server: YAML block zeroed defaults: %+v", resNil.Config.Server)
	}
}

func TestAllSubsystemSectionsEnvAliasesAndErrors(t *testing.T) {
	dir := t.TempDir()
	fullYAML := writeYAML(t, dir, "full.yaml", `
data_dir: "/srv/bowl"
unix_socket: "/run/bowl.sock"
listen_addr: "127.0.0.1:8080"
driver: "FIRECRACKER"
server:
  shutdown_timeout: "20s"
  read_header_timeout: "12s"
  idle_timeout: "90s"
database:
  url: "postgres://user:pass@127.0.0.1:5432/bowl"
objectstore:
  max_object_size: 8388608
layer:
  pack_threshold: 4194304
oci:
  default_platform: "linux/arm64"
  insecure: true
volume:
  block_data_dir: "/srv/blocks"
  max_cached_images: 32
  default_max_bytes: 34359738368
task:
  concurrency: 6
  worker_id: "node-a"
  poll_interval: "2s"
  lease_ttl: "45s"
  reclaim_interval: "15s"
  base_backoff: "2s"
  max_backoff: "120s"
sandbox:
  work_dir: "/srv/sandboxes"
  lease_ttl: "90s"
  ingress_rate_bytes_per_sec: 104857600
firecracker:
  bin: "/usr/bin/fc"
  jailer_bin: "/usr/bin/jailer"
  kernel_image: "/boot/vmlinux"
  kernel_boot_args: "console=ttyS0"
  chroot_base_dir: "/srv/chroot"
  jailer_uid: 1001
  jailer_gid: 1002
  socket_wait_timeout: "8s"
  shutdown_timeout: "7s"
  api_timeout: "14s"
  cgroup_version: "2"
  cgroup_cpu_quota: "50000 100000"
  cgroup_memory_max: "536870912"
  cgroup_pids_max: 256
  require_jailer: true
  default_net_rx_rate:
    bandwidth:
      size: 1000
      one_time_burst: 200
      refill_time_ms: 100
    ops:
      size: 50
      one_time_burst: 10
      refill_time_ms: 1000
  default_net_tx_rate:
    bandwidth:
      size: 2000
      one_time_burst: 400
      refill_time_ms: 200
    ops:
      size: 60
      one_time_burst: 15
      refill_time_ms: 1000
vhostblk:
  num_queues: 2
  max_queue_size: 512
  iops_per_sec: 5000
  bytes_per_sec: 209715200
egress:
  disabled: true
  master_key: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  tap_cidr: "10.220.0.0/16"
  tap_prefix: "bt"
  dial_timeout: "9s"
ingress:
  addr: ":8443"
  sandbox_domain: "sb.example.com"
  tls_cert: "/etc/tls.crt"
  tls_key: "/etc/tls.key"
  allow_insecure: true
  response_header_timeout: "25s"
  idle_conn_timeout: "75s"
  max_response_header_bytes: 131072
client:
  host: "https://api.example.com"
  socket: "/run/client.sock"
  json: true
  quiet: true
`)

	res, err := Load(LoadOptions{ConfigPath: fullYAML, ConfigPathSet: true, LookupEnv: emptyLookup})
	if err != nil {
		t.Fatalf("Load full YAML: %v", err)
	}
	c := res.Config
	if c.Driver != "firecracker" ||
		c.Server.ShutdownTimeout != 20*time.Second ||
		c.ObjectStore.MaxObjectSize != 8388608 ||
		c.Layer.PackThreshold != 4194304 ||
		c.OCI.DefaultPlatform != "linux/arm64" || !c.OCI.Insecure ||
		c.Volume.BlockDataDir != "/srv/blocks" || c.Volume.MaxCachedImages != 32 || c.Volume.DefaultMaxBytes != 34359738368 ||
		c.Task.WorkerID != "node-a" || c.Task.ReclaimInterval != 15*time.Second ||
		c.Sandbox.WorkDir != "/srv/sandboxes" || c.Sandbox.IngressRateBytesPerSec != 104857600 ||
		!c.Firecracker.RequireJailer || c.Firecracker.CgroupPidsMax != 256 ||
		c.Firecracker.DefaultNetRxRate.Bandwidth.Size != 1000 ||
		c.Firecracker.DefaultNetTxRate.Ops.Size != 60 ||
		c.Vhostblk.NumQueues != 2 || c.Vhostblk.IOPSPerSec != 5000 ||
		c.Egress.DialTimeout != 9*time.Second ||
		c.Ingress.MaxResponseHeaderBytes != 131072 ||
		c.Client.Host != "https://api.example.com" || !c.Client.JSON || !c.Client.Quiet {
		t.Fatalf("unexpected full YAML decode: %+v", c)
	}

	aliasRes, err := Load(LoadOptions{
		LookupEnv: mapLookup(map[string]string{
			"BOWL_FIRECRACKER_JAILER_BIN":                      "/canonical/jailer",
			"BOWL_JAILER_BIN":                                  "/legacy/jailer",
			"BOWL_FIRECRACKER_CHROOT_BASE_DIR":                 "/canonical/chroot",
			"BOWL_EGRESS_DISABLED":                             "true",
			"BOWL_DISABLE_EGRESS":                              " ",
			"BOWL_INGRESS_SANDBOX_DOMAIN":                      "canonical.example.com",
			"BOWL_FIRECRACKER_DEFAULT_NET_RX_RATE_BANDWIDTH_SIZE": "9999",
			"BOWL_CLIENT_HOST":                                 "http://canonical:8080",
			"BOWL_TASK_CONCURRENCY":                            "   ",
		}),
	})
	if err != nil {
		t.Fatalf("Load aliases: %v", err)
	}
	if aliasRes.Config.Firecracker.JailerBin != "/legacy/jailer" {
		t.Fatalf("expected legacy BOWL_JAILER_BIN to win over canonical alias, got %q", aliasRes.Config.Firecracker.JailerBin)
	}
	if aliasRes.Config.Firecracker.ChrootBaseDir != "/canonical/chroot" {
		t.Fatalf("expected canonical BOWL_FIRECRACKER_CHROOT_BASE_DIR, got %q", aliasRes.Config.Firecracker.ChrootBaseDir)
	}
	if !aliasRes.Config.Egress.Disabled {
		t.Fatalf("expected canonical BOWL_EGRESS_DISABLED when BOWL_DISABLE_EGRESS is whitespace")
	}
	if aliasRes.Config.Ingress.SandboxDomain != "canonical.example.com" {
		t.Fatalf("expected canonical BOWL_INGRESS_SANDBOX_DOMAIN, got %q", aliasRes.Config.Ingress.SandboxDomain)
	}
	if aliasRes.Config.Firecracker.DefaultNetRxRate.Bandwidth.Size != 9999 {
		t.Fatalf("expected leaf rate env var to apply, got %+v", aliasRes.Config.Firecracker.DefaultNetRxRate)
	}
	if aliasRes.Config.Client.Host != "http://canonical:8080" {
		t.Fatalf("expected BOWL_CLIENT_HOST, got %q", aliasRes.Config.Client.Host)
	}
	if aliasRes.Config.Task.Concurrency != DefaultTaskConcurrency {
		t.Fatalf("whitespace BOWL_TASK_CONCURRENCY should fall back to default, got %d", aliasRes.Config.Task.Concurrency)
	}

	invalidEnvCases := []map[string]string{
		{"BOWL_DISABLE_EGRESS": "notabool"},
		{"BOWL_TASK_CONCURRENCY": "abc"},
		{"BOWL_OBJECTSTORE_MAX_OBJECT_SIZE": "nope"},
		{"BOWL_SERVER_SHUTDOWN_TIMEOUT": "15xx"},
	}
	for _, envCase := range invalidEnvCases {
		if _, err := Load(LoadOptions{LookupEnv: mapLookup(envCase)}); err == nil {
			t.Fatalf("expected error for invalid env %v", envCase)
		}
	}
}

func TestPFlagValuesAdapter(t *testing.T) {
	fs := pflag.NewFlagSet("bowl", pflag.ContinueOnError)
	var jsonOut, quiet bool
	fs.BoolVar(&jsonOut, "json", false, "")
	fs.BoolVarP(&quiet, "quiet", "q", false, "")
	if err := fs.Parse([]string{"--json=false"}); err != nil {
		t.Fatalf("pflag parse: %v", err)
	}

	res, err := Load(LoadOptions{
		LookupEnv: mapLookup(map[string]string{
			"BOWL_JSON":  "true",
			"BOWL_QUIET": "true",
		}),
		FlagValues: NewPFlagValues(fs, map[string]string{
			"json":  "client.json",
			"quiet": "client.quiet",
		}),
	})
	if err != nil {
		t.Fatalf("Load with pflag: %v", err)
	}
	if res.Config.Client.JSON {
		t.Fatalf("explicit --json=false should override BOWL_JSON=true")
	}
	if !res.Config.Client.Quiet {
		t.Fatalf("unset --quiet should preserve BOWL_QUIET=true")
	}
}

func TestVolumeBlockDirectIOPrecedence(t *testing.T) {
	dir := t.TempDir()
	yamlPath := writeYAML(t, dir, "bowl.yaml", "volume:\n  block_direct_io: true\n")

	resYAML, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil || !resYAML.Config.Volume.BlockDirectIO {
		t.Fatalf("YAML volume.block_direct_io=true failed: cfg=%+v err=%v", resYAML.Config.Volume, err)
	}

	resEnv, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     mapLookup(map[string]string{"BOWL_VOLUME_BLOCK_DIRECT_IO": "false"}),
	})
	if err != nil || resEnv.Config.Volume.BlockDirectIO {
		t.Fatalf("BOWL_VOLUME_BLOCK_DIRECT_IO=false should override YAML: cfg=%+v err=%v", resEnv.Config.Volume, err)
	}

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	var directIO bool
	fs.BoolVar(&directIO, "volume-block-direct-io", false, "")
	if err := fs.Parse([]string{"--volume-block-direct-io"}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}
	resFlag, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     mapLookup(map[string]string{"BOWL_VOLUME_BLOCK_DIRECT_IO": "false"}),
		FlagValues:    NewStdlibFlagValues(fs, map[string]string{"volume-block-direct-io": "volume.block_direct_io"}),
	})
	if err != nil || !resFlag.Config.Volume.BlockDirectIO {
		t.Fatalf("--volume-block-direct-io should override env=false: cfg=%+v err=%v", resFlag.Config.Volume, err)
	}
}

func TestLoggingAndObservabilityConfig(t *testing.T) {
	def := Default()
	if def.Logging.Level != DefaultLogLevel || def.Logging.Format != DefaultLogFormat {
		t.Fatalf("unexpected logging defaults: %+v", def.Logging)
	}
	if def.Observability.AdminAddr != "" ||
		def.Observability.SlowFUSEThreshold != DefaultSlowFUSEThreshold ||
		def.Observability.SlowBlockThreshold != DefaultSlowBlockThreshold ||
		def.Observability.FlightRecorderEnabled ||
		def.Observability.FlightRecorderMinAge != DefaultFlightRecorderMinAge ||
		def.Observability.FlightRecorderMaxBytes != DefaultFlightRecorderMaxBytes {
		t.Fatalf("unexpected observability defaults: %+v", def.Observability)
	}

	dir := t.TempDir()
	yamlPath := writeYAML(t, dir, "bowl.yaml", `
logging:
  level: "WARN"
  format: "TEXT"
observability:
  admin_addr: "127.0.0.1:9090"
  slow_fuse_threshold: "250ms"
  slow_block_threshold: "150ms"
  flight_recorder_enabled: true
  flight_recorder_min_age: "20s"
  flight_recorder_max_bytes: 20971520
`)

	resYAML, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv:     emptyLookup,
	})
	if err != nil {
		t.Fatalf("Load YAML: %v", err)
	}
	if resYAML.Config.Logging.Level != "warn" || resYAML.Config.Logging.Format != "text" {
		t.Fatalf("unexpected YAML logging config: %+v", resYAML.Config.Logging)
	}
	if resYAML.Config.Observability.AdminAddr != "127.0.0.1:9090" ||
		resYAML.Config.Observability.SlowFUSEThreshold != 250*time.Millisecond ||
		resYAML.Config.Observability.SlowBlockThreshold != 150*time.Millisecond ||
		!resYAML.Config.Observability.FlightRecorderEnabled ||
		resYAML.Config.Observability.FlightRecorderMinAge != 20*time.Second ||
		resYAML.Config.Observability.FlightRecorderMaxBytes != 20971520 {
		t.Fatalf("unexpected YAML observability config: %+v", resYAML.Config.Observability)
	}

	resEnvCanonical, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_LOGGING_LEVEL":                       "debug",
			"BOWL_LOGGING_FORMAT":                      "json",
			"BOWL_OBSERVABILITY_ADMIN_ADDR":            "unix:///tmp/obs-admin.sock",
			"BOWL_OBSERVABILITY_SLOW_FUSE_THRESHOLD":   "50ms",
			"BOWL_OBSERVABILITY_SLOW_BLOCK_THRESHOLD":  "75ms",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED": "false",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MIN_AGE": "30s",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MAX_BYTES": "4194304",
		}),
	})
	if err != nil {
		t.Fatalf("Load canonical env: %v", err)
	}
	if resEnvCanonical.Config.Logging.Level != "debug" || resEnvCanonical.Config.Logging.Format != "json" {
		t.Fatalf("unexpected canonical env logging: %+v", resEnvCanonical.Config.Logging)
	}
	if resEnvCanonical.Config.Observability.AdminAddr != "unix:///tmp/obs-admin.sock" ||
		resEnvCanonical.Config.Observability.SlowFUSEThreshold != 50*time.Millisecond ||
		resEnvCanonical.Config.Observability.SlowBlockThreshold != 75*time.Millisecond ||
		resEnvCanonical.Config.Observability.FlightRecorderEnabled ||
		resEnvCanonical.Config.Observability.FlightRecorderMinAge != 30*time.Second ||
		resEnvCanonical.Config.Observability.FlightRecorderMaxBytes != 4194304 {
		t.Fatalf("unexpected canonical env observability: %+v", resEnvCanonical.Config.Observability)
	}

	resEnvShort, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_LOG_LEVEL":               "error",
			"BOWL_LOGGING_LEVEL":           "debug",
			"BOWL_LOG_FORMAT":              "json",
			"BOWL_LOGGING_FORMAT":          "text",
			"BOWL_ADMIN_ADDR":              "127.0.0.1:9191",
			"BOWL_OBSERVABILITY_ADMIN_ADDR": "127.0.0.1:9292",
		}),
	})
	if err != nil {
		t.Fatalf("Load short env aliases: %v", err)
	}
	if resEnvShort.Config.Logging.Level != "error" ||
		resEnvShort.Config.Logging.Format != "json" ||
		resEnvShort.Config.Observability.AdminAddr != "127.0.0.1:9191" {
		t.Fatalf("expected short env aliases to take priority: log=%+v obs=%+v", resEnvShort.Config.Logging, resEnvShort.Config.Observability)
	}

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	var (
		logLevel       string
		logFormat      string
		adminAddr      string
		slowFuse       time.Duration
		slowBlock      time.Duration
		frEnabled      bool
		frMinAge       time.Duration
		frMaxBytes     int64
	)
	fs.StringVar(&logLevel, "log-level", DefaultLogLevel, "")
	fs.StringVar(&logFormat, "log-format", DefaultLogFormat, "")
	fs.StringVar(&adminAddr, "observability-admin-addr", "", "")
	fs.DurationVar(&slowFuse, "observability-slow-fuse-threshold", DefaultSlowFUSEThreshold, "")
	fs.DurationVar(&slowBlock, "observability-slow-block-threshold", DefaultSlowBlockThreshold, "")
	fs.BoolVar(&frEnabled, "observability-flight-recorder-enabled", false, "")
	fs.DurationVar(&frMinAge, "observability-flight-recorder-min-age", DefaultFlightRecorderMinAge, "")
	fs.Int64Var(&frMaxBytes, "observability-flight-recorder-max-bytes", DefaultFlightRecorderMaxBytes, "")
	if err := fs.Parse([]string{
		"--log-level", "info",
		"--observability-admin-addr", "127.0.0.1:9999",
		"--observability-flight-recorder-enabled=true",
	}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}

	resFlag, err := Load(LoadOptions{
		ConfigPath:    yamlPath,
		ConfigPathSet: true,
		LookupEnv: mapLookup(map[string]string{
			"BOWL_LOG_LEVEL":                             "error",
			"BOWL_LOG_FORMAT":                            "json",
			"BOWL_ADMIN_ADDR":                            "127.0.0.1:9191",
			"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED": "false",
		}),
		FlagValues: NewStdlibFlagValues(fs, map[string]string{
			"log-level":                               "logging.level",
			"log-format":                              "logging.format",
			"observability-admin-addr":                "observability.admin_addr",
			"observability-slow-fuse-threshold":       "observability.slow_fuse_threshold",
			"observability-slow-block-threshold":      "observability.slow_block_threshold",
			"observability-flight-recorder-enabled":   "observability.flight_recorder_enabled",
			"observability-flight-recorder-min-age":   "observability.flight_recorder_min_age",
			"observability-flight-recorder-max-bytes": "observability.flight_recorder_max_bytes",
		}),
	})
	if err != nil {
		t.Fatalf("Load flag>env>yaml: %v", err)
	}
	if resFlag.Config.Logging.Level != "info" ||
		resFlag.Config.Logging.Format != "json" ||
		resFlag.Config.Observability.AdminAddr != "127.0.0.1:9999" ||
		resFlag.Config.Observability.SlowFUSEThreshold != 250*time.Millisecond ||
		!resFlag.Config.Observability.FlightRecorderEnabled {
		t.Fatalf("unexpected flag>env>yaml precedence: log=%+v obs=%+v", resFlag.Config.Logging, resFlag.Config.Observability)
	}

	invalidEnvCases := []map[string]string{
		{"BOWL_OBSERVABILITY_SLOW_FUSE_THRESHOLD": "notaduration"},
		{"BOWL_OBSERVABILITY_SLOW_BLOCK_THRESHOLD": "bad"},
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_ENABLED": "notabool"},
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MIN_AGE": "10zz"},
		{"BOWL_OBSERVABILITY_FLIGHT_RECORDER_MAX_BYTES": "notanint"},
	}
	for _, envCase := range invalidEnvCases {
		if _, err := Load(LoadOptions{LookupEnv: mapLookup(envCase)}); err == nil {
			t.Fatalf("expected error for invalid env %v", envCase)
		}
	}
}
