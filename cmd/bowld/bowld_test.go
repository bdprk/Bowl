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
	if cfg.DatabaseURL != "postgres://env/db" ||
		cfg.DataDir != "/var/lib/bowl" ||
		cfg.UnixSocket != "/tmp/env.sock" ||
		cfg.ListenAddr != "127.0.0.1:9090" ||
		cfg.Driver != "mock" ||
		!cfg.DisableEgress ||
		cfg.IngressAddr != "127.0.0.1:8443" ||
		cfg.SandboxDomain != "sandbox.example.com" ||
		!cfg.IngressAllowInsecure ||
		cfg.TaskConcurrency != 8 ||
		cfg.FirecrackerBin != "/usr/bin/firecracker" ||
		cfg.JailerBin != "/usr/bin/jailer" ||
		cfg.KernelImage != "/boot/vmlinux" ||
		cfg.JailerUID != 1000 ||
		cfg.JailerGID != 1000 ||
		cfg.TAPCIDR != "10.210.0.0/16" ||
		cfg.TAPPrefix != "bt" {
		t.Fatalf("unexpected config from env: %+v", cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	cfgOverride, err := parseConfig([]string{
		"--database-url", "postgres://flag/db",
		"--unix-socket", "",
		"--task-concurrency", "2",
	}, lookup)
	if err != nil {
		t.Fatalf("parseConfig override: %v", err)
	}
	if cfgOverride.DatabaseURL != "postgres://flag/db" || cfgOverride.UnixSocket != "" || cfgOverride.TaskConcurrency != 2 {
		t.Fatalf("unexpected override config: %+v", cfgOverride)
	}
	if err := cfgOverride.Validate(); err != nil {
		t.Fatalf("Validate override: %v", err)
	}
}

func TestParseConfigDefaultsAndValidationErrors(t *testing.T) {
	emptyEnv := func(string) (string, bool) { return "", false }

	cfg, err := parseConfig(nil, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig defaults: %v", err)
	}
	if cfg.DataDir != "./data" || cfg.UnixSocket != client.DefaultSocketPath || cfg.Driver != "auto" || cfg.TaskConcurrency != 4 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected error when database-url missing")
	}

	if _, err := parseConfig([]string{"--driver", "invalid"}, emptyEnv); err == nil {
		t.Fatalf("expected error for invalid driver")
	}
	if _, err := parseConfig([]string{"--ingress-addr", ":8443"}, emptyEnv); err == nil {
		t.Fatalf("expected error when ingress-addr set without sandbox-domain")
	}
	if _, err := parseConfig([]string{"--ingress-addr", ":8443", "--sandbox-domain", "sb.local"}, emptyEnv); err == nil {
		t.Fatalf("expected error when ingress-addr set without TLS or allow-insecure")
	}
	if _, err := parseConfig([]string{"--ingress-tls-cert", "/tmp/c.pem"}, emptyEnv); err == nil {
		t.Fatalf("expected error when only one of cert/key is set")
	}
	cfgNoListeners, err := parseConfig([]string{"--database-url", "postgres://x", "--unix-socket", ""}, emptyEnv)
	if err != nil {
		t.Fatalf("parseConfig no listeners: %v", err)
	}
	if err := cfgNoListeners.Validate(); err == nil {
		t.Fatalf("expected error when neither unix-socket nor listen-addr is set")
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

	bundleNoEgress, err := resolveDrivers(Config{Driver: "mock", DisableEgress: true})
	if err != nil {
		t.Fatalf("resolveDrivers(mock, disable-egress): %v", err)
	}
	if bundleNoEgress.Isolator != nil {
		t.Fatalf("expected nil isolator when DisableEgress=true")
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
	key3, err := resolveEgressMasterKey(Config{DataDir: tmpDir, EgressMasterKey: explicitHex}, "firecracker")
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
	}
	sg, err := StartServers(cfg, control.NewHTTPHandler(svc), nil, nil)
	if err != nil {
		t.Fatalf("StartServers: %v", err)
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
	emptyEnv := func(string) (string, bool) { return "", false }
	noopRun := func(context.Context, Config) error {
		t.Fatalf("Run should not be called on help or flag error")
		return nil
	}

	for _, helpArg := range []string{"-h", "--help"} {
		t.Run(helpArg, func(t *testing.T) {
			var stdout bytes.Buffer
			var stderr bytes.Buffer
			code := runMain([]string{helpArg}, emptyEnv, &stdout, &stderr, noopRun)
			if code != 0 {
				t.Fatalf("runMain(%q) = %d, want 0 (stderr=%q)", helpArg, code, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("expected empty stderr for %s, got %q", helpArg, stderr.String())
			}
			if !strings.Contains(stdout.String(), "Usage of bowld:") || !strings.Contains(stdout.String(), "-database-url") {
				t.Fatalf("expected usage text on stdout for %s, got %q", helpArg, stdout.String())
			}
		})
	}

	if _, err := parseConfig([]string{"-h"}, emptyEnv); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("parseConfig(-h) = %v, want flag.ErrHelp", err)
	}

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runMain([]string{"--no-such-flag"}, emptyEnv, &stdout, &stderr, noopRun)
	if code != 2 {
		t.Fatalf("runMain(--no-such-flag) = %d, want 2", code)
	}
	if stdout.Len() != 0 || !strings.Contains(stderr.String(), "no-such-flag") {
		t.Fatalf("unexpected invalid flag output: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}
