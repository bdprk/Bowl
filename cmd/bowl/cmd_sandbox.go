package main

import (
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newSandboxCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "sandbox",
		Aliases: []string{"sb"},
		Short:   "Manage sandboxes",
	}

	cmd.AddCommand(
		a.newSandboxCreateCmd(),
		a.newSandboxLsCmd(),
		a.newSandboxInspectCmd(),
		a.newSandboxRmCmd(),
		a.newSandboxExecCmd(),
		a.newSandboxCommitCmd(),
		a.newSandboxForkCmd(),
		a.newSandboxIngressTokenCmd(),
	)

	return cmd
}

func (a *app) newSandboxCreateCmd() *cobra.Command {
	var id string
	var volumeID string
	var branch string
	var readOnly bool
	var imageRef string
	var volumeName string
	var maxBytes int64
	var maxFiles int64
	var vcpu int
	var mem int
	var egressPolicy string
	var exposeStrs []string
	var ingressPublic bool
	var ingressMaxConns int
	var ingressMaxBytesPerSec int64
	var envItems []string

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create and start a sandbox",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			if volumeID != "" && imageRef != "" {
				return usageError("cannot specify both --volume and --image")
			}
			if volumeID == "" && imageRef == "" {
				return usageError("either --volume or --image is required")
			}

			ports, err := parsePorts(exposeStrs)
			if err != nil {
				return err
			}
			envMap, err := parseEnvMap(envItems)
			if err != nil {
				return err
			}

			req := api.CreateSandboxRequest{
				ID:             id,
				EgressPolicyID: egressPolicy,
				VCPUCount:      vcpu,
				MemSizeMiB:     mem,
				ExposedPorts:   ports,
				Env:            envMap,
			}

			if volumeID != "" {
				req.Existing = &api.ExistingVolumeSpec{
					VolumeID: volumeID,
					Branch:   branch,
					ReadOnly: readOnly,
				}
			} else {
				req.NewVolume = &api.NewRootfsVolumeSpec{
					ImageRef:      imageRef,
					VolumeName:    volumeName,
					DefaultBranch: branch,
					Quota: api.QuotaInfo{
						MaxBytes: maxBytes,
						MaxFiles: maxFiles,
					},
				}
			}

			if len(ports) > 0 || cmd.Flags().Changed("ingress-public") || cmd.Flags().Changed("ingress-max-conns") || cmd.Flags().Changed("ingress-max-bytes-per-sec") {
				req.Ingress = &api.IngressConfig{
					Public:         ingressPublic,
					MaxConns:       ingressMaxConns,
					MaxBytesPerSec: ingressMaxBytesPerSec,
				}
			}

			sb, err := c.CreateSandbox(cmd.Context(), req)
			if err != nil {
				return err
			}
			return a.printSandbox(sb)
		}),
	}

	cmd.Flags().StringVar(&id, "id", "", "Optional sandbox ID")
	cmd.Flags().StringVar(&volumeID, "volume", "", "Existing volume ID")
	cmd.Flags().StringVar(&branch, "branch", "", "Volume branch")
	cmd.Flags().BoolVar(&readOnly, "ro", false, "Mount existing volume read-only")
	cmd.Flags().StringVar(&imageRef, "image", "", "OCI image reference for a new rootfs volume")
	cmd.Flags().StringVar(&volumeName, "volume-name", "", "Name for new rootfs volume")
	cmd.Flags().Int64Var(&maxBytes, "max-bytes", 0, "Quota max bytes for new rootfs volume")
	cmd.Flags().Int64Var(&maxFiles, "max-files", 0, "Quota max files for new rootfs volume")
	cmd.Flags().IntVar(&vcpu, "vcpu", 0, "Number of vCPUs")
	cmd.Flags().IntVar(&mem, "mem", 0, "Memory size in MiB")
	cmd.Flags().StringVar(&egressPolicy, "egress-policy", "", "Egress policy ID")
	cmd.Flags().StringSliceVar(&exposeStrs, "expose", nil, "Exposed guest port (repeatable)")
	cmd.Flags().BoolVar(&ingressPublic, "ingress-public", false, "Allow unauthenticated public ingress")
	cmd.Flags().IntVar(&ingressMaxConns, "ingress-max-conns", 0, "Maximum concurrent ingress connections")
	cmd.Flags().Int64Var(&ingressMaxBytesPerSec, "ingress-max-bytes-per-sec", 0, "Maximum ingress bandwidth in bytes/sec")
	cmd.Flags().StringArrayVarP(&envItems, "env", "e", nil, "Environment variable K=V (repeatable)")
	return cmd
}

func (a *app) newSandboxLsCmd() *cobra.Command {
	var all bool

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List sandboxes",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			sbs, err := c.ListSandboxes(cmd.Context(), all)
			if err != nil {
				return err
			}
			if sbs == nil {
				sbs = []api.SandboxInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, sbs)
			}
			if a.quiet {
				ids := make([]string, len(sbs))
				for i, s := range sbs {
					ids[i] = s.ID
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(sbs))
			for i, s := range sbs {
				rows[i] = []string{
					s.ID,
					dash(s.Status),
					dash(s.VolumeID),
					dash(s.Branch),
					strconv.Itoa(s.VCPUCount),
					strconv.Itoa(s.MemSizeMiB),
					formatTime(s.CreatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "STATUS", "VOLUME_ID", "BRANCH", "VCPU", "MEM_MIB", "CREATED_AT"}, rows)
		}),
	}
	cmd.Flags().BoolVarP(&all, "all", "a", false, "Include stopped sandboxes")
	return cmd
}

func (a *app) newSandboxInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <id>",
		Short: "Inspect a sandbox",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			sb, err := c.GetSandbox(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printSandbox(sb)
		}),
	}
}

func (a *app) newSandboxRmCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rm <id>",
		Aliases: []string{"remove", "delete"},
		Short:   "Destroy a sandbox",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DestroySandbox(cmd.Context(), args[0]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{"deleted": true, "id": args[0]})
			}
			return writeQuiet(a.deps.Stdout, args[0])
		}),
	}
}

func (a *app) newSandboxExecCmd() *cobra.Command {
	var workdir string
	var envItems []string
	var timeout time.Duration
	var useStdin bool

	cmd := &cobra.Command{
		Use:   "exec <id> -- <cmd> [args...]",
		Short: "Execute a command inside a running sandbox",
		Args:  cobra.MinimumNArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if timeout < 0 {
				return usageError("timeout must not be negative")
			}
			envSlice, err := validateEnvSlice(envItems)
			if err != nil {
				return err
			}

			var stdinBytes []byte
			if useStdin || !a.deps.IsTerminal(a.deps.Stdin) {
				stdinBytes, err = io.ReadAll(a.deps.Stdin)
				if err != nil {
					return err
				}
			}

			req := api.ExecRequest{
				Command:   args[1],
				Args:      args[2:],
				Env:       envSlice,
				WorkDir:   workdir,
				Stdin:     stdinBytes,
				TimeoutMs: timeout.Milliseconds(),
			}

			resp, err := c.ExecSandbox(cmd.Context(), args[0], req)
			if err != nil {
				return err
			}

			if a.jsonOut {
				if err := writeJSON(a.deps.Stdout, resp); err != nil {
					return err
				}
			} else {
				if len(resp.Stdout) > 0 {
					if _, err := a.deps.Stdout.Write(resp.Stdout); err != nil {
						return err
					}
				}
				if len(resp.Stderr) > 0 {
					if _, err := a.deps.Stderr.Write(resp.Stderr); err != nil {
						return err
					}
				}
			}

			if resp.TimedOut {
				return &exitError{code: ExitTimeout, silent: true}
			}
			if resp.ExitCode != 0 {
				return &exitError{code: resp.ExitCode, silent: true}
			}
			return nil
		}),
	}
	cmd.Flags().StringVar(&workdir, "workdir", "", "Working directory inside sandbox")
	cmd.Flags().StringArrayVarP(&envItems, "env", "e", nil, "Environment variable K=V (repeatable)")
	cmd.Flags().DurationVar(&timeout, "timeout", 30*time.Second, "Execution timeout")
	cmd.Flags().BoolVarP(&useStdin, "stdin", "i", false, "Pass stdin to command")
	return cmd
}

func (a *app) newSandboxCommitCmd() *cobra.Command {
	var message string
	var author string
	var wait bool

	cmd := &cobra.Command{
		Use:   "commit <id>",
		Short: "Commit a running sandbox's filesystem changes",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ci, err := c.CommitSandbox(cmd.Context(), args[0], api.SandboxCommitRequest{
				Message: message,
				Author:  author,
			}, wait)
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
	cmd.Flags().StringVarP(&message, "message", "m", "", "Commit message")
	cmd.Flags().StringVar(&author, "author", "", "Commit author")
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until commit cache is ready")
	return cmd
}

func (a *app) newSandboxForkCmd() *cobra.Command {
	var newBranch string
	var commitBeforeFork bool
	var message string
	var author string
	var readOnly bool
	var vcpu int
	var mem int
	var egressPolicy string
	var exposeStrs []string
	var ingressPublic bool
	var ingressMaxConns int
	var ingressMaxBytesPerSec int64
	var envItems []string
	var sandboxID string

	cmd := &cobra.Command{
		Use:   "fork <id>",
		Short: "Fork a sandbox onto a new branch",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if strings.TrimSpace(newBranch) == "" {
				return usageError("--branch is required")
			}
			ports, err := parsePorts(exposeStrs)
			if err != nil {
				return err
			}
			envMap, err := parseEnvMap(envItems)
			if err != nil {
				return err
			}

			req := api.ForkSandboxRequest{
				NewBranch:        newBranch,
				SandboxID:        sandboxID,
				CommitBeforeFork: commitBeforeFork,
				CommitMessage:    message,
				CommitAuthor:     author,
				ReadOnly:         readOnly,
				EgressPolicyID:   egressPolicy,
				VCPUCount:        vcpu,
				MemSizeMiB:       mem,
				ExposedPorts:     ports,
				Env:              envMap,
			}

			if len(ports) > 0 || cmd.Flags().Changed("ingress-public") || cmd.Flags().Changed("ingress-max-conns") || cmd.Flags().Changed("ingress-max-bytes-per-sec") {
				req.Ingress = &api.IngressConfig{
					Public:         ingressPublic,
					MaxConns:       ingressMaxConns,
					MaxBytesPerSec: ingressMaxBytesPerSec,
				}
			}

			sb, err := c.ForkSandbox(cmd.Context(), args[0], req)
			if err != nil {
				return err
			}
			return a.printSandbox(sb)
		}),
	}
	cmd.Flags().StringVar(&newBranch, "branch", "", "New branch name (required)")
	cmd.Flags().BoolVar(&commitBeforeFork, "commit", false, "Commit source sandbox before forking")
	cmd.Flags().StringVarP(&message, "message", "m", "", "Commit message when --commit is set")
	cmd.Flags().StringVar(&author, "author", "", "Commit author when --commit is set")
	cmd.Flags().BoolVar(&readOnly, "ro", false, "Mount forked volume read-only")
	cmd.Flags().IntVar(&vcpu, "vcpu", 0, "Number of vCPUs")
	cmd.Flags().IntVar(&mem, "mem", 0, "Memory size in MiB")
	cmd.Flags().StringVar(&egressPolicy, "egress-policy", "", "Egress policy ID")
	cmd.Flags().StringSliceVar(&exposeStrs, "expose", nil, "Exposed guest port (repeatable)")
	cmd.Flags().BoolVar(&ingressPublic, "ingress-public", false, "Allow unauthenticated public ingress")
	cmd.Flags().IntVar(&ingressMaxConns, "ingress-max-conns", 0, "Maximum concurrent ingress connections")
	cmd.Flags().Int64Var(&ingressMaxBytesPerSec, "ingress-max-bytes-per-sec", 0, "Maximum ingress bandwidth in bytes/sec")
	cmd.Flags().StringArrayVarP(&envItems, "env", "e", nil, "Environment variable K=V (repeatable)")
	cmd.Flags().StringVar(&sandboxID, "id", "", "Optional new sandbox ID")
	return cmd
}

func (a *app) newSandboxIngressTokenCmd() *cobra.Command {
	var ttl time.Duration

	cmd := &cobra.Command{
		Use:   "ingress-token <id>",
		Short: "Mint a short-lived ingress authentication token",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if ttl < 0 {
				return usageError("ttl must not be negative")
			}
			var ttlSec int64
			if ttl > 0 {
				ttlSec = int64(ttl / time.Second)
				if ttlSec == 0 {
					ttlSec = 1
				}
			}
			resp, err := c.MintIngressToken(cmd.Context(), args[0], api.IngressTokenRequest{
				TTLSeconds: ttlSec,
			})
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Token)
			}
			pairs := [][2]string{
				{"SANDBOX_ID", resp.SandboxID},
				{"TOKEN", resp.Token},
				{"EXPIRES_AT", formatTime(resp.ExpiresAt)},
				{"EXPOSED_PORTS", joinPortsOrDash(resp.ExposedPorts)},
			}
			if len(resp.URLs) > 0 {
				ports := make([]uint16, 0, len(resp.URLs))
				for p := range resp.URLs {
					ports = append(ports, p)
				}
				slices.Sort(ports)
				for _, p := range ports {
					pairs = append(pairs, [2]string{fmt.Sprintf("URL_%d", p), resp.URLs[p]})
				}
			}
			return writeKV(a.deps.Stdout, pairs)
		}),
	}
	cmd.Flags().DurationVar(&ttl, "ttl", 15*time.Minute, "Token time-to-live")
	return cmd
}

func (a *app) printSandbox(sb api.SandboxInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, sb)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, sb.ID)
	}
	ingressPublic := "-"
	if sb.Ingress != nil {
		ingressPublic = strconv.FormatBool(sb.Ingress.Public)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", sb.ID},
		{"STATUS", dash(sb.Status)},
		{"VOLUME_ID", dash(sb.VolumeID)},
		{"BRANCH", dash(sb.Branch)},
		{"BASE_COMMIT_ID", dash(sb.BaseCommitID)},
		{"READ_ONLY", strconv.FormatBool(sb.ReadOnly)},
		{"VCPU", strconv.Itoa(sb.VCPUCount)},
		{"MEM_MIB", strconv.Itoa(sb.MemSizeMiB)},
		{"EGRESS_POLICY", dash(sb.EgressPolicyID)},
		{"EXPOSED_PORTS", joinPortsOrDash(sb.ExposedPorts)},
		{"INGRESS_PUBLIC", ingressPublic},
		{"CREATED_AT", formatTime(sb.CreatedAt)},
		{"STOPPED_AT", formatTime(sb.StoppedAt)},
	})
}

func parsePorts(items []string) ([]uint16, error) {
	if len(items) == 0 {
		return nil, nil
	}
	ports := make([]uint16, 0, len(items))
	for _, raw := range items {
		s := strings.TrimSpace(raw)
		v, err := strconv.ParseUint(s, 10, 16)
		if err != nil || v == 0 {
			return nil, usageError("invalid port %q: must be 1..65535", raw)
		}
		ports = append(ports, uint16(v))
	}
	return ports, nil
}

func parseEnvMap(items []string) (map[string]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(items))
	for _, item := range items {
		k, v, ok := strings.Cut(item, "=")
		if !ok || k == "" {
			return nil, usageError("invalid env %q: expected K=V", item)
		}
		out[k] = v
	}
	return out, nil
}

func validateEnvSlice(items []string) ([]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	for _, item := range items {
		k, _, ok := strings.Cut(item, "=")
		if !ok || k == "" {
			return nil, usageError("invalid env %q: expected K=V", item)
		}
	}
	return items, nil
}
