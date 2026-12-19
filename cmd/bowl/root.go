package main

import (
	"context"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/client"
)

type Deps struct {
	Stdin      io.Reader
	Stdout     io.Writer
	Stderr     io.Writer
	Getenv     func(string) string
	IsTerminal func(io.Reader) bool
	NewClient  func(client.Options) (*client.Client, error)
}

type app struct {
	deps       Deps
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
	if deps.Getenv == nil {
		deps.Getenv = os.Getenv
	}
	if deps.IsTerminal == nil {
		deps.IsTerminal = defaultIsTerminal
	}
	if deps.NewClient == nil {
		deps.NewClient = client.New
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
	pf.StringVar(&a.host, "host", "", "Control plane HTTP/HTTPS base URL (env: BOWL_HOST)")
	pf.StringVar(&a.socket, "socket", "", "Control plane Unix domain socket path (env: BOWL_SOCKET, default: "+client.DefaultSocketPath+")")
	pf.BoolVar(&a.jsonOut, "json", false, "Output raw JSON")
	pf.BoolVarP(&a.quiet, "quiet", "q", false, "Output primary IDs/names only")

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
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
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
		c, err := a.buildClient(cmd)
		if err != nil {
			return err
		}
		return fn(cmd, args, c)
	}
}

func (a *app) buildClient(cmd *cobra.Command) (*client.Client, error) {
	hostChanged := cmd.Flags().Changed("host")
	socketChanged := cmd.Flags().Changed("socket")

	var opts client.Options
	switch {
	case hostChanged && strings.TrimSpace(a.host) != "":
		opts.BaseURL = normalizeHost(a.host)
	case socketChanged && strings.TrimSpace(a.socket) != "":
		opts.SocketPath = strings.TrimSpace(a.socket)
	case strings.TrimSpace(a.deps.Getenv("BOWL_HOST")) != "":
		opts.BaseURL = normalizeHost(a.deps.Getenv("BOWL_HOST"))
	case strings.TrimSpace(a.deps.Getenv("BOWL_SOCKET")) != "":
		opts.SocketPath = strings.TrimSpace(a.deps.Getenv("BOWL_SOCKET"))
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
