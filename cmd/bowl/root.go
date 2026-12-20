package main

import (
	"context"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/mount"
)

type Deps struct {
	Stdin       io.Reader
	Stdout      io.Writer
	Stderr      io.Writer
	Getenv      func(string) string
	SearchPaths []string
	IsTerminal  func(io.Reader) bool
	NewClient   func(client.Options) (*client.Client, error)
	MountVolume func(context.Context, *client.Client, mount.Options) error
}

type app struct {
	deps       Deps
	configPath string
	host       string
	socket     string
	jsonOut    bool
	quiet      bool
	enteredRun bool
}

func NewRootCmd(deps Deps) *cobra.Command {
	a, cmd := newRoot(deps)
	_ = a
	return cmd
}

func newRoot(deps Deps) (*app, *cobra.Command) {
	if deps.Stdin == nil {
		deps.Stdin = os.Stdin
	}
	if deps.Stdout == nil {
		deps.Stdout = os.Stdout
	}
	if deps.Stderr == nil {
		deps.Stderr = os.Stderr
	}
	customEnv := deps.Getenv != nil
	if deps.Getenv == nil {
		deps.Getenv = os.Getenv
	}
	if deps.SearchPaths == nil && !customEnv {
		deps.SearchPaths = config.DefaultSearchPaths(os.LookupEnv)
	}
	if deps.IsTerminal == nil {
		deps.IsTerminal = defaultIsTerminal
	}
	if deps.NewClient == nil {
		deps.NewClient = client.New
	}
	if deps.MountVolume == nil {
		deps.MountVolume = mount.Run
	}

	a := &app{deps: deps}

	cmd := &cobra.Command{
		Use:           "bowl",
		Short:         "CLI for the Bowl sandbox control plane",
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	cmd.SetIn(deps.Stdin)
	cmd.SetOut(deps.Stdout)
	cmd.SetErr(deps.Stderr)
	cmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return usageError("%v", err)
	})

	pf := cmd.PersistentFlags()
	pf.StringVarP(&a.configPath, "config", "c", "", "Path to YAML config file (env: BOWL_CONFIG)")
	pf.StringVar(&a.host, "host", "", "Control plane HTTP/HTTPS base URL (env: BOWL_HOST)")
	pf.StringVar(&a.socket, "socket", "", "Control plane Unix domain socket path (env: BOWL_SOCKET, default: "+client.DefaultSocketPath+")")
	pf.BoolVar(&a.jsonOut, "json", false, "Output raw JSON (env: BOWL_JSON)")
	pf.BoolVarP(&a.quiet, "quiet", "q", false, "Output primary IDs/names only (env: BOWL_QUIET)")

	cmd.AddCommand(
		a.newHealthCmd(),
		a.newGCCmd(),
		a.newImageCmd(),
		a.newVolumeCmd(),
		a.newSandboxCmd(),
		a.newEgressCmd(),
		a.newTaskCmd(),
	)

	return a, cmd
}

func Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return RunWithDeps(ctx, args, Deps{
		Stdin:       stdin,
		Stdout:      stdout,
		Stderr:      stderr,
		SearchPaths: config.DefaultSearchPaths(os.LookupEnv),
	})
}

func RunWithDeps(ctx context.Context, args []string, deps Deps) int {
	a, cmd := newRoot(deps)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(ctx)
	return handleError(a.deps.Stderr, err, a.enteredRun)
}

func (a *app) run(fn func(cmd *cobra.Command, args []string, c *client.Client) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		a.enteredRun = true
		res, err := a.loadConfig(cmd)
		if err != nil {
			return err
		}
		a.jsonOut = res.Config.Client.JSON
		a.quiet = res.Config.Client.Quiet
		if cmd.Flags().Changed("quiet") && a.quiet && !cmd.Flags().Changed("json") {
			a.jsonOut = false
		}
		c, err := a.buildClient(cmd, res)
		if err != nil {
			return err
		}
		return fn(cmd, args, c)
	}
}

func (a *app) loadConfig(cmd *cobra.Command) (config.LoadResult, error) {
	lookup := func(key string) (string, bool) {
		val := a.deps.Getenv(key)
		if strings.TrimSpace(val) == "" {
			return "", false
		}
		return val, true
	}

	flagValues := config.NewPFlagValues(cmd.Flags(), map[string]string{
		"host":   "client.host",
		"socket": "client.socket",
		"json":   "client.json",
		"quiet":  "client.quiet",
	})

	res, err := config.Load(config.LoadOptions{
		ConfigPath:    a.configPath,
		ConfigPathSet: cmd.Flags().Changed("config"),
		LookupEnv:     lookup,
		SearchPaths:   a.deps.SearchPaths,
		FlagValues:    flagValues,
	})
	if err != nil {
		return config.LoadResult{}, usageError("%v", err)
	}
	return res, nil
}

func firstNonEmptyEnv(getenv func(string) string, keys ...string) string {
	for _, key := range keys {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
	}
	return ""
}

func (a *app) buildClient(cmd *cobra.Command, res config.LoadResult) (*client.Client, error) {
	hostChanged := cmd.Flags().Changed("host")
	socketChanged := cmd.Flags().Changed("socket")

	var opts client.Options
	switch {
	case hostChanged && strings.TrimSpace(a.host) != "":
		opts.BaseURL = normalizeHost(a.host)
	case socketChanged && strings.TrimSpace(a.socket) != "":
		opts.SocketPath = strings.TrimSpace(a.socket)
	case firstNonEmptyEnv(a.deps.Getenv, "BOWL_HOST", "BOWL_CLIENT_HOST") != "":
		opts.BaseURL = normalizeHost(firstNonEmptyEnv(a.deps.Getenv, "BOWL_HOST", "BOWL_CLIENT_HOST"))
	case firstNonEmptyEnv(a.deps.Getenv, "BOWL_SOCKET", "BOWL_CLIENT_SOCKET") != "":
		opts.SocketPath = firstNonEmptyEnv(a.deps.Getenv, "BOWL_SOCKET", "BOWL_CLIENT_SOCKET")
	case strings.TrimSpace(res.YAMLConfig.Client.Host) != "":
		opts.BaseURL = normalizeHost(res.YAMLConfig.Client.Host)
	case strings.TrimSpace(res.YAMLConfig.Client.Socket) != "":
		opts.SocketPath = strings.TrimSpace(res.YAMLConfig.Client.Socket)
	case strings.TrimSpace(res.YAMLConfig.UnixSocket) != "":
		opts.SocketPath = strings.TrimSpace(res.YAMLConfig.UnixSocket)
	default:
		opts.SocketPath = client.DefaultSocketPath
	}

	c, err := a.deps.NewClient(opts)
	if err != nil {
		return nil, usageError("%v", err)
	}
	return c, nil
}

func normalizeHost(raw string) string {
	h := strings.TrimSpace(raw)
	if h == "" {
		return ""
	}
	if !strings.Contains(h, "://") {
		return "http://" + h
	}
	return h
}

func defaultIsTerminal(r io.Reader) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}
