package main

import (
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
)

const (
	defaultDataDir         = "./data"
	defaultDriver          = "auto"
	defaultTaskConcurrency = 4
)

type Config struct {
	DatabaseURL          string
	DataDir              string
	UnixSocket           string
	ListenAddr           string
	Driver               string
	EgressMasterKey      string
	DisableEgress        bool
	IngressAddr          string
	SandboxDomain        string
	IngressTLSCert       string
	IngressTLSKey        string
	IngressAllowInsecure bool
	TaskConcurrency      int

	FirecrackerBin string
	JailerBin      string
	KernelImage    string
	KernelBootArgs string
	ChrootBaseDir  string
	JailerUID      int
	JailerGID      int
	TAPCIDR        string
	TAPPrefix      string
}

type DriverBundle struct {
	Name        string
	VMM         vmm.Driver
	BlockServer vhostblk.Driver
	Isolator    egress.NetIsolator
}

func envString(lookup func(string) (string, bool), key, fallback string) string {
	if lookup == nil {
		return fallback
	}
	if v, ok := lookup(key); ok {
		return v
	}
	return fallback
}

func envBool(lookup func(string) (string, bool), key string, fallback bool) (bool, error) {
	if lookup == nil {
		return fallback, nil
	}
	v, ok := lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return false, fmt.Errorf("bowld: invalid %s=%q: %w", key, v, err)
	}
	return parsed, nil
}

func envInt(lookup func(string) (string, bool), key string, fallback int) (int, error) {
	if lookup == nil {
		return fallback, nil
	}
	v, ok := lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return 0, fmt.Errorf("bowld: invalid %s=%q: %w", key, v, err)
	}
	return parsed, nil
}

func parseConfig(args []string, lookupEnv func(string) (string, bool)) (Config, error) {
	return parseConfigWithUsage(args, lookupEnv, io.Discard)
}

func parseConfigWithUsage(args []string, lookupEnv func(string) (string, bool), usageOut io.Writer) (Config, error) {
	disableEgressDefault, err := envBool(lookupEnv, "BOWL_DISABLE_EGRESS", false)
	if err != nil {
		return Config{}, err
	}
	ingressAllowInsecureDefault, err := envBool(lookupEnv, "BOWL_INGRESS_ALLOW_INSECURE", false)
	if err != nil {
		return Config{}, err
	}
	taskConcurrencyDefault, err := envInt(lookupEnv, "BOWL_TASK_CONCURRENCY", defaultTaskConcurrency)
	if err != nil {
		return Config{}, err
	}
	jailerUIDDefault, err := envInt(lookupEnv, "BOWL_JAILER_UID", 0)
	if err != nil {
		return Config{}, err
	}
	jailerGIDDefault, err := envInt(lookupEnv, "BOWL_JAILER_GID", 0)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		DatabaseURL:          envString(lookupEnv, "BOWL_DATABASE_URL", ""),
		DataDir:              envString(lookupEnv, "BOWL_DATA_DIR", defaultDataDir),
		UnixSocket:           envString(lookupEnv, "BOWL_UNIX_SOCKET", client.DefaultSocketPath),
		ListenAddr:           envString(lookupEnv, "BOWL_LISTEN_ADDR", ""),
		Driver:               envString(lookupEnv, "BOWL_DRIVER", defaultDriver),
		EgressMasterKey:      envString(lookupEnv, "BOWL_EGRESS_MASTER_KEY", ""),
		DisableEgress:        disableEgressDefault,
		IngressAddr:          envString(lookupEnv, "BOWL_INGRESS_ADDR", ""),
		SandboxDomain:        envString(lookupEnv, "BOWL_SANDBOX_DOMAIN", ""),
		IngressTLSCert:       envString(lookupEnv, "BOWL_INGRESS_TLS_CERT", ""),
		IngressTLSKey:        envString(lookupEnv, "BOWL_INGRESS_TLS_KEY", ""),
		IngressAllowInsecure: ingressAllowInsecureDefault,
		TaskConcurrency:      taskConcurrencyDefault,
		FirecrackerBin:       envString(lookupEnv, "BOWL_FIRECRACKER_BIN", ""),
		JailerBin:            envString(lookupEnv, "BOWL_JAILER_BIN", ""),
		KernelImage:          envString(lookupEnv, "BOWL_KERNEL_IMAGE", ""),
		KernelBootArgs:       envString(lookupEnv, "BOWL_KERNEL_BOOT_ARGS", ""),
		ChrootBaseDir:        envString(lookupEnv, "BOWL_CHROOT_BASE_DIR", ""),
		JailerUID:            jailerUIDDefault,
		JailerGID:            jailerGIDDefault,
		TAPCIDR:              envString(lookupEnv, "BOWL_TAP_CIDR", ""),
		TAPPrefix:            envString(lookupEnv, "BOWL_TAP_PREFIX", ""),
	}

	fs := flag.NewFlagSet("bowld", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.StringVar(&cfg.DatabaseURL, "database-url", cfg.DatabaseURL, "Postgres connection URL")
	fs.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "Data directory")
	fs.StringVar(&cfg.UnixSocket, "unix-socket", cfg.UnixSocket, "Unix socket path (empty disables UDS)")
	fs.StringVar(&cfg.ListenAddr, "listen-addr", cfg.ListenAddr, "Optional TCP listen address")
	fs.StringVar(&cfg.Driver, "driver", cfg.Driver, "Sandbox driver: auto, firecracker, or mock")
	fs.StringVar(&cfg.EgressMasterKey, "egress-master-key", cfg.EgressMasterKey, "64-char hex egress master key")
	fs.BoolVar(&cfg.DisableEgress, "disable-egress", cfg.DisableEgress, "Disable egress manager")
	fs.StringVar(&cfg.IngressAddr, "ingress-addr", cfg.IngressAddr, "Optional ingress proxy listen address")
	fs.StringVar(&cfg.SandboxDomain, "sandbox-domain", cfg.SandboxDomain, "Base domain for sandbox ingress")
	fs.StringVar(&cfg.IngressTLSCert, "ingress-tls-cert", cfg.IngressTLSCert, "TLS certificate file for ingress")
	fs.StringVar(&cfg.IngressTLSKey, "ingress-tls-key", cfg.IngressTLSKey, "TLS private key file for ingress")
	fs.BoolVar(&cfg.IngressAllowInsecure, "ingress-allow-insecure", cfg.IngressAllowInsecure, "Allow insecure HTTP on ingress proxy")
	fs.IntVar(&cfg.TaskConcurrency, "task-concurrency", cfg.TaskConcurrency, "Background task runner concurrency")
	fs.StringVar(&cfg.FirecrackerBin, "firecracker-bin", cfg.FirecrackerBin, "Path to firecracker binary")
	fs.StringVar(&cfg.JailerBin, "jailer-bin", cfg.JailerBin, "Path to jailer binary")
	fs.StringVar(&cfg.KernelImage, "kernel-image", cfg.KernelImage, "Path to guest kernel image")
	fs.StringVar(&cfg.KernelBootArgs, "kernel-boot-args", cfg.KernelBootArgs, "Default guest kernel boot arguments")
	fs.StringVar(&cfg.ChrootBaseDir, "chroot-base-dir", cfg.ChrootBaseDir, "Jailer chroot base directory")
	fs.IntVar(&cfg.JailerUID, "jailer-uid", cfg.JailerUID, "Jailer UID")
	fs.IntVar(&cfg.JailerGID, "jailer-gid", cfg.JailerGID, "Jailer GID")
	fs.StringVar(&cfg.TAPCIDR, "tap-cidr", cfg.TAPCIDR, "Base IPv4 CIDR for TAP subnets")
	fs.StringVar(&cfg.TAPPrefix, "tap-prefix", cfg.TAPPrefix, "TAP interface name prefix")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) && usageOut != nil {
			fs.SetOutput(usageOut)
			fs.Usage()
		}
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("bowld: unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	cfg.DatabaseURL = strings.TrimSpace(cfg.DatabaseURL)
	cfg.DataDir = strings.TrimSpace(cfg.DataDir)
	cfg.UnixSocket = strings.TrimSpace(cfg.UnixSocket)
	cfg.ListenAddr = strings.TrimSpace(cfg.ListenAddr)
	cfg.Driver = strings.ToLower(strings.TrimSpace(cfg.Driver))
	if cfg.Driver == "" {
		cfg.Driver = defaultDriver
	}
	cfg.EgressMasterKey = strings.TrimSpace(cfg.EgressMasterKey)
	cfg.IngressAddr = strings.TrimSpace(cfg.IngressAddr)
	cfg.SandboxDomain = strings.TrimSpace(cfg.SandboxDomain)
	cfg.IngressTLSCert = strings.TrimSpace(cfg.IngressTLSCert)
	cfg.IngressTLSKey = strings.TrimSpace(cfg.IngressTLSKey)
	cfg.FirecrackerBin = strings.TrimSpace(cfg.FirecrackerBin)
	cfg.JailerBin = strings.TrimSpace(cfg.JailerBin)
	cfg.KernelImage = strings.TrimSpace(cfg.KernelImage)
	cfg.KernelBootArgs = strings.TrimSpace(cfg.KernelBootArgs)
	cfg.ChrootBaseDir = strings.TrimSpace(cfg.ChrootBaseDir)
	cfg.TAPCIDR = strings.TrimSpace(cfg.TAPCIDR)
	cfg.TAPPrefix = strings.TrimSpace(cfg.TAPPrefix)

	if err := cfg.validateCommon(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validateCommon() error {
	switch c.Driver {
	case "auto", "firecracker", "mock":
	default:
		return fmt.Errorf("bowld: invalid --driver %q (expected auto, firecracker, or mock)", c.Driver)
	}
	if c.DataDir == "" {
		return errors.New("bowld: --data-dir must not be empty")
	}
	if c.TaskConcurrency < 1 {
		return fmt.Errorf("bowld: --task-concurrency must be >= 1, got %d", c.TaskConcurrency)
	}
	if c.JailerUID < 0 || c.JailerGID < 0 {
		return errors.New("bowld: --jailer-uid and --jailer-gid must be >= 0")
	}
	if (c.IngressTLSCert == "") != (c.IngressTLSKey == "") {
		return errors.New("bowld: --ingress-tls-cert and --ingress-tls-key must be set together")
	}
	if c.IngressAddr != "" && c.SandboxDomain == "" {
		return errors.New("bowld: --sandbox-domain is required when --ingress-addr is set")
	}
	if c.IngressAddr != "" && !c.IngressAllowInsecure && c.IngressTLSCert == "" {
		return errors.New("bowld: --ingress-tls-cert and --ingress-tls-key are required unless --ingress-allow-insecure is set")
	}
	return nil
}

func (c Config) Validate() error {
	if err := c.validateCommon(); err != nil {
		return err
	}
	if c.DatabaseURL == "" {
		return errors.New("bowld: --database-url or BOWL_DATABASE_URL is required")
	}
	if c.UnixSocket == "" && c.ListenAddr == "" {
		return errors.New("bowld: at least one of --unix-socket or --listen-addr must be set")
	}
	return nil
}

func (c Config) ingressScheme() string {
	if c.IngressTLSCert != "" && c.IngressTLSKey != "" {
		return "https"
	}
	if c.IngressAllowInsecure {
		return "http"
	}
	return "https"
}

func (c Config) loadIngressTLSConfig() (*tls.Config, error) {
	if c.IngressTLSCert == "" && c.IngressTLSKey == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(c.IngressTLSCert, c.IngressTLSKey)
	if err != nil {
		return nil, fmt.Errorf("bowld: load ingress TLS keypair: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}, nil
}

func resolveEgressMasterKey(cfg Config, driverName string) ([]byte, error) {
	if cfg.DisableEgress {
		return nil, nil
	}
	if cfg.EgressMasterKey != "" {
		key, err := decodeMasterKeyHex(cfg.EgressMasterKey)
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
