package main

import (
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/mount"
)

func (a *app) newVolumeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "volume",
		Aliases: []string{"vol"},
		Short:   "Manage versioned volumes",
	}

	cmd.AddCommand(
		a.newVolumeCreateCmd(),
		a.newVolumeLsCmd(),
		a.newVolumeInspectCmd(),
		a.newVolumeQuotaCmd(),
		a.newVolumeRmCmd(),
		a.newVolumeBranchCmd(),
		a.newVolumeCommitCmd(),
		a.newVolumeLogCmd(),
		a.newVolumeResolveCmd(),
		a.newVolumeWaitCmd(),
		a.newVolumeRetryCacheCmd(),
		a.newVolumeTagCmd(),
		a.newVolumeDiffCmd(),
		a.newVolumeMergeCmd(),
		a.newVolumeFSCmd(),
		a.newVolumeMountCmd(),
		a.newVolumeMountsCmd(),
	)

	return cmd
}

func (a *app) newVolumeCreateCmd() *cobra.Command {
	var req api.CreateVolumeRequest
	var wait bool

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a volume",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.CreateVolume(cmd.Context(), req, wait)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Volume.ID)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"ID", resp.Volume.ID},
				{"NAME", dash(resp.Volume.Name)},
				{"KIND", dash(resp.Volume.Kind)},
				{"DEFAULT_BRANCH", dash(resp.Volume.DefaultBranch)},
				{"COMMIT_ID", dash(resp.Commit.ID)},
				{"COMMIT_STATUS", dash(resp.Commit.Status)},
				{"CACHE_TASK_ID", dash(resp.Commit.CacheTaskID)},
			})
		}),
	}
	cmd.Flags().StringVar(&req.ID, "id", "", "Optional volume ID")
	cmd.Flags().StringVar(&req.Name, "name", "", "Volume name")
	cmd.Flags().StringVar(&req.Kind, "kind", "", "Volume kind (data|rootfs)")
	cmd.Flags().StringVar(&req.ImageRef, "image", "", "Base OCI image reference for rootfs volume")
	cmd.Flags().StringVar(&req.Platform, "platform", "", "Target platform for base image")
	cmd.Flags().StringVar(&req.PullPolicy, "pull-policy", "", "Image pull policy")
	cmd.Flags().StringVar(&req.DefaultBranch, "branch", "", "Default branch name")
	cmd.Flags().Int64Var(&req.Quota.MaxBytes, "max-bytes", 0, "Quota max bytes")
	cmd.Flags().Int64Var(&req.Quota.MaxFiles, "max-files", 0, "Quota max files")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Initial commit message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Initial commit author")
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until initial commit cache is ready")
	return cmd
}

func (a *app) newVolumeLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List volumes",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			vols, err := c.ListVolumes(cmd.Context())
			if err != nil {
				return err
			}
			if vols == nil {
				vols = []api.VolumeInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, vols)
			}
			if a.quiet {
				ids := make([]string, len(vols))
				for i, v := range vols {
					ids[i] = v.ID
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(vols))
			for i, v := range vols {
				rows[i] = []string{
					v.ID,
					dash(v.Name),
					dash(v.Kind),
					dash(v.DefaultBranch),
					dash(v.ImageRef),
					formatTime(v.CreatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "NAME", "KIND", "DEFAULT_BRANCH", "IMAGE", "CREATED_AT"}, rows)
		}),
	}
}

func (a *app) newVolumeInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <vol-id>",
		Short: "Inspect a volume",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			v, err := c.GetVolume(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printVolume(v)
		}),
	}
}

func (a *app) newVolumeQuotaCmd() *cobra.Command {
	var maxBytes int64
	var maxFiles int64

	cmd := &cobra.Command{
		Use:   "quota <vol-id>",
		Short: "Update volume quota",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			v, err := c.UpdateVolumeQuota(cmd.Context(), args[0], api.UpdateQuotaRequest{
				MaxBytes: maxBytes,
				MaxFiles: maxFiles,
			})
			if err != nil {
				return err
			}
			return a.printVolume(v)
		}),
	}
	cmd.Flags().Int64Var(&maxBytes, "max-bytes", 0, "Quota max bytes")
	cmd.Flags().Int64Var(&maxFiles, "max-files", 0, "Quota max files")
	return cmd
}

func (a *app) newVolumeRmCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rm <vol-id>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove a volume",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DeleteVolume(cmd.Context(), args[0]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{"deleted": true, "id": args[0]})
			}
			return writeQuiet(a.deps.Stdout, args[0])
		}),
	}
}

func (a *app) newVolumeBranchCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "branch",
		Aliases: []string{"br"},
		Short:   "Manage volume branches",
	}

	cmd.AddCommand(
		a.newVolumeBranchCreateCmd(),
		a.newVolumeBranchLsCmd(),
		a.newVolumeBranchInspectCmd(),
		a.newVolumeBranchResetCmd(),
		a.newVolumeBranchDiscardCmd(),
		a.newVolumeBranchRmCmd(),
	)

	return cmd
}

func (a *app) newVolumeBranchCreateCmd() *cobra.Command {
	var fromRef string

	cmd := &cobra.Command{
		Use:   "create <vol-id> <name> [from-ref]",
		Short: "Create a branch",
		Args:  cobra.RangeArgs(2, 3),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ref := fromRef
			if len(args) == 3 {
				ref = args[2]
			}
			br, err := c.CreateBranch(cmd.Context(), args[0], api.CreateBranchRequest{
				Name:    args[1],
				FromRef: ref,
			})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().StringVar(&fromRef, "from", "", "Source branch, tag, or commit ref")
	return cmd
}

func (a *app) newVolumeBranchLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls <vol-id>",
		Aliases: []string{"list"},
		Short:   "List volume branches",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			brs, err := c.ListBranches(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if brs == nil {
				brs = []api.BranchInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, brs)
			}
			if a.quiet {
				names := make([]string, len(brs))
				for i, b := range brs {
					names[i] = b.Name
				}
				return writeQuiet(a.deps.Stdout, names...)
			}
			rows := make([][]string, len(brs))
			for i, b := range brs {
				rows[i] = []string{
					b.Name,
					dash(b.CommitID),
					strconv.FormatBool(b.UpperDirty),
					strconv.FormatInt(b.UpperUsage.Bytes, 10),
					formatTime(b.UpdatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"NAME", "COMMIT_ID", "UPPER_DIRTY", "UPPER_BYTES", "UPDATED_AT"}, rows)
		}),
	}
}

func (a *app) newVolumeBranchInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <vol-id> <name>",
		Short: "Inspect a branch",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.GetBranch(cmd.Context(), args[0], args[1])
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
}

func (a *app) newVolumeBranchResetCmd() *cobra.Command {
	var prune bool

	cmd := &cobra.Command{
		Use:   "reset <vol-id> <name> <target-ref>",
		Short: "Reset a branch to a target ref",
		Args:  cobra.ExactArgs(3),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.ResetBranch(cmd.Context(), args[0], api.ResetBranchRequest{
				Name:      args[1],
				TargetRef: args[2],
				Prune:     prune,
			})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
	cmd.Flags().BoolVar(&prune, "prune", false, "Prune unreachable commits")
	return cmd
}

func (a *app) newVolumeBranchDiscardCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "discard <vol-id> <name>",
		Short: "Discard uncommitted upper layer changes on a branch",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			br, err := c.DiscardUpper(cmd.Context(), args[0], api.DiscardUpperRequest{
				Name: args[1],
			})
			if err != nil {
				return err
			}
			return a.printBranch(br)
		}),
	}
}

func (a *app) newVolumeBranchRmCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rm <vol-id> <name>",
		Aliases: []string{"remove", "delete"},
		Short:   "Delete a branch",
		Args:    cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DeleteBranch(cmd.Context(), args[0], args[1]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{
					"deleted":   true,
					"volume_id": args[0],
					"branch":    args[1],
				})
			}
			return writeQuiet(a.deps.Stdout, args[1])
		}),
	}
}

func (a *app) newVolumeCommitCmd() *cobra.Command {
	var req api.CommitRequest
	var wait bool

	cmd := &cobra.Command{
		Use:   "commit <vol-id>",
		Short: "Commit uncommitted branch changes",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ci, err := c.CommitVolume(cmd.Context(), args[0], req, wait)
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
	cmd.Flags().StringVar(&req.Branch, "branch", "", "Branch name")
	cmd.Flags().StringVar(&req.ExpectedParent, "expected-parent", "", "Expected parent commit ID")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Commit message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Commit author")
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until commit cache is ready")
	return cmd
}

func (a *app) newVolumeLogCmd() *cobra.Command {
	var ref string
	var limit int
	var offset int

	cmd := &cobra.Command{
		Use:   "log <vol-id>",
		Short: "Show commit history",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			commits, err := c.LogCommits(cmd.Context(), args[0], ref, limit, offset)
			if err != nil {
				return err
			}
			if commits == nil {
				commits = []api.CommitInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, commits)
			}
			if a.quiet {
				ids := make([]string, len(commits))
				for i, ci := range commits {
					ids[i] = ci.ID
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(commits))
			for i, ci := range commits {
				rows[i] = []string{
					ci.ID,
					dash(ci.Status),
					dash(ci.Author),
					dash(ci.Message),
					formatTime(ci.CreatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "STATUS", "AUTHOR", "MESSAGE", "CREATED_AT"}, rows)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Starting branch, tag, or commit ref")
	cmd.Flags().IntVar(&limit, "limit", 0, "Maximum number of commits")
	cmd.Flags().IntVar(&offset, "offset", 0, "Result offset")
	return cmd
}

func (a *app) newVolumeResolveCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:   "resolve <vol-id> [ref]",
		Short: "Resolve a ref to a commit",
		Args:  cobra.RangeArgs(1, 2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			targetRef := ref
			if len(args) == 2 && targetRef == "" {
				targetRef = args[1]
			}
			ci, err := c.ResolveRef(cmd.Context(), args[0], targetRef)
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch, tag, or commit ref")
	return cmd
}

func (a *app) newVolumeWaitCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "wait <vol-id> <commit-id>",
		Short: "Wait for a commit cache to become ready",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ci, err := c.WaitCommitReady(cmd.Context(), args[0], args[1])
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
}

func (a *app) newVolumeRetryCacheCmd() *cobra.Command {
	var req api.RetryCommitCacheRequest

	cmd := &cobra.Command{
		Use:   "retry-cache <vol-id> <commit-id>",
		Short: "Retry a failed commit cache task",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			ci, err := c.RetryCommitCache(cmd.Context(), args[0], args[1], req)
			if err != nil {
				return err
			}
			return a.printCommit(ci)
		}),
	}
	cmd.Flags().BoolVar(&req.BypassDependency, "bypass-dependency", false, "Bypass dependency check")
	cmd.Flags().BoolVar(&req.ResetAttempts, "reset-attempts", false, "Reset attempt counter")
	return cmd
}

func (a *app) newVolumeTagCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tag",
		Short: "Manage volume tags",
	}

	cmd.AddCommand(
		a.newVolumeTagCreateCmd(),
		a.newVolumeTagLsCmd(),
		a.newVolumeTagInspectCmd(),
		a.newVolumeTagRmCmd(),
	)

	return cmd
}

func (a *app) newVolumeTagCreateCmd() *cobra.Command {
	var message string

	cmd := &cobra.Command{
		Use:   "create <vol-id> <name> <target-ref>",
		Short: "Create a tag",
		Args:  cobra.ExactArgs(3),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			t, err := c.CreateTag(cmd.Context(), args[0], api.CreateTagRequest{
				Name:      args[1],
				TargetRef: args[2],
				Message:   message,
			})
			if err != nil {
				return err
			}
			return a.printTag(t)
		}),
	}
	cmd.Flags().StringVarP(&message, "message", "m", "", "Tag message")
	return cmd
}

func (a *app) newVolumeTagLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls <vol-id>",
		Aliases: []string{"list"},
		Short:   "List volume tags",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			tags, err := c.ListTags(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if tags == nil {
				tags = []api.TagInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, tags)
			}
			if a.quiet {
				names := make([]string, len(tags))
				for i, t := range tags {
					names[i] = t.Name
				}
				return writeQuiet(a.deps.Stdout, names...)
			}
			rows := make([][]string, len(tags))
			for i, t := range tags {
				rows[i] = []string{
					t.Name,
					dash(t.CommitID),
					dash(t.Message),
					formatTime(t.CreatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"NAME", "COMMIT_ID", "MESSAGE", "CREATED_AT"}, rows)
		}),
	}
}

func (a *app) newVolumeTagInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <vol-id> <name>",
		Short: "Inspect a tag",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			t, err := c.GetTag(cmd.Context(), args[0], args[1])
			if err != nil {
				return err
			}
			return a.printTag(t)
		}),
	}
}

func (a *app) newVolumeTagRmCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rm <vol-id> <name>",
		Aliases: []string{"remove", "delete"},
		Short:   "Delete a tag",
		Args:    cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DeleteTag(cmd.Context(), args[0], args[1]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{
					"deleted":   true,
					"volume_id": args[0],
					"tag":       args[1],
				})
			}
			return writeQuiet(a.deps.Stdout, args[1])
		}),
	}
}

func (a *app) newVolumeDiffCmd() *cobra.Command {
	var subpath string

	cmd := &cobra.Command{
		Use:   "diff <vol-id> <base-ref> <target-ref>",
		Short: "Diff two volume refs",
		Args:  cobra.ExactArgs(3),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			entries, err := c.DiffVolume(cmd.Context(), args[0], args[1], args[2], subpath)
			if err != nil {
				return err
			}
			if entries == nil {
				entries = []api.DiffEntryInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, entries)
			}
			if a.quiet {
				paths := make([]string, len(entries))
				for i, e := range entries {
					paths[i] = e.Path
				}
				return writeQuiet(a.deps.Stdout, paths...)
			}
			rows := make([][]string, len(entries))
			for i, e := range entries {
				rows[i] = []string{
					dash(e.Kind),
					e.Path,
					dash(e.OldKind),
					dash(e.NewKind),
				}
			}
			return writeTable(a.deps.Stdout, []string{"KIND", "PATH", "OLD_KIND", "NEW_KIND"}, rows)
		}),
	}
	cmd.Flags().StringVar(&subpath, "subpath", "", "Limit diff to subpath")
	return cmd
}

func (a *app) newVolumeMergeCmd() *cobra.Command {
	var req api.MergeRequest
	var wait bool

	cmd := &cobra.Command{
		Use:   "merge <vol-id>",
		Short: "Merge a source ref into a target branch",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			resp, err := c.MergeVolume(cmd.Context(), args[0], req, wait)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Commit.ID)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"COMMIT_ID", dash(resp.Commit.ID)},
				{"STATUS", dash(resp.Commit.Status)},
				{"FAST_FORWARD", strconv.FormatBool(resp.FastForward)},
				{"ALREADY_UP_TO_DATE", strconv.FormatBool(resp.AlreadyUpToDate)},
				{"CACHE_TASK_ID", dash(resp.Commit.CacheTaskID)},
			})
		}),
	}
	cmd.Flags().StringVar(&req.TargetBranch, "target", "", "Target branch")
	cmd.Flags().StringVar(&req.SourceRef, "source", "", "Source branch, tag, or commit ref")
	cmd.Flags().StringVar(&req.Subpath, "subpath", "", "Optional subpath to merge")
	cmd.Flags().StringVar(&req.Strategy, "strategy", "", "Conflict strategy (fail|ours|theirs)")
	cmd.Flags().BoolVar(&req.NoFastForward, "no-ff", false, "Disable fast-forward merge")
	cmd.Flags().StringVarP(&req.Message, "message", "m", "", "Merge commit message")
	cmd.Flags().StringVar(&req.Author, "author", "", "Merge commit author")
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until merge commit cache is ready")
	return cmd
}

func (a *app) newVolumeFSCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "fs",
		Short: "Read and write files inside a volume",
	}

	cmd.AddCommand(
		a.newVolumeFSLsCmd(),
		a.newVolumeFSStatCmd(),
		a.newVolumeFSCatCmd(),
		a.newVolumeFSWriteCmd(),
		a.newVolumeFSRmCmd(),
	)

	return cmd
}

func (a *app) newVolumeFSLsCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:     "ls <vol-id> [path]",
		Aliases: []string{"list"},
		Short:   "List directory entries in a volume",
		Args:    cobra.RangeArgs(1, 2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			path := "/"
			if len(args) == 2 {
				path = args[1]
			}
			entries, err := c.ReadDir(cmd.Context(), args[0], ref, path)
			if err != nil {
				return err
			}
			if entries == nil {
				entries = []api.DirEntryInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, entries)
			}
			if a.quiet {
				names := make([]string, len(entries))
				for i, e := range entries {
					names[i] = e.Name
				}
				return writeQuiet(a.deps.Stdout, names...)
			}
			rows := make([][]string, len(entries))
			for i, e := range entries {
				rows[i] = []string{
					e.Name,
					dash(e.Kind),
					strconv.FormatUint(e.Ino, 10),
				}
			}
			return writeTable(a.deps.Stdout, []string{"NAME", "KIND", "INO"}, rows)
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch, tag, or commit ref")
	return cmd
}

func (a *app) newVolumeFSStatCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:   "stat <vol-id> <path>",
		Short: "Stat a path in a volume",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			attr, err := c.StatPath(cmd.Context(), args[0], ref, args[1])
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, attr)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, strconv.FormatUint(attr.Ino, 10))
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"INO", strconv.FormatUint(attr.Ino, 10)},
				{"KIND", dash(attr.Kind)},
				{"MODE", fmt.Sprintf("0%o", attr.Mode)},
				{"UID", strconv.FormatUint(uint64(attr.UID), 10)},
				{"GID", strconv.FormatUint(uint64(attr.GID), 10)},
				{"NLINK", strconv.FormatUint(uint64(attr.Nlink), 10)},
				{"SIZE", strconv.FormatInt(attr.Size, 10)},
				{"MTIME", formatTime(attr.Mtime)},
			})
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch, tag, or commit ref")
	return cmd
}

func (a *app) newVolumeFSCatCmd() *cobra.Command {
	var ref string

	cmd := &cobra.Command{
		Use:   "cat <vol-id> <path>",
		Short: "Stream raw file bytes to stdout",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			rc, err := c.ReadFile(cmd.Context(), args[0], ref, args[1])
			if err != nil {
				return err
			}
			defer rc.Close()
			_, err = io.Copy(a.deps.Stdout, rc)
			return err
		}),
	}
	cmd.Flags().StringVar(&ref, "ref", "", "Branch, tag, or commit ref")
	return cmd
}

func (a *app) newVolumeFSWriteCmd() *cobra.Command {
	var branch string
	var modeStr string
	var filePath string

	cmd := &cobra.Command{
		Use:   "write <vol-id> <path>",
		Short: "Write file bytes from stdin or local file",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			modeVal, err := strconv.ParseUint(modeStr, 8, 32)
			if err != nil || modeVal > 0o7777 {
				return usageError("invalid octal file mode %q", modeStr)
			}
			body := a.deps.Stdin
			if filePath != "" {
				f, err := os.Open(filePath)
				if err != nil {
					return err
				}
				defer f.Close()
				body = f
			}
			if err := c.WriteFile(cmd.Context(), args[0], branch, args[1], uint32(modeVal), body); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{
					"written":   true,
					"volume_id": args[0],
					"branch":    branch,
					"path":      args[1],
				})
			}
			return nil
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "", "Target branch")
	cmd.Flags().StringVar(&modeStr, "mode", "0644", "Octal file mode")
	cmd.Flags().StringVarP(&filePath, "file", "f", "", "Read content from local file instead of stdin")
	return cmd
}

func (a *app) newVolumeFSRmCmd() *cobra.Command {
	var branch string

	cmd := &cobra.Command{
		Use:     "rm <vol-id> <path>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove a file or directory in a volume",
		Args:    cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DeletePath(cmd.Context(), args[0], branch, args[1]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{
					"deleted":   true,
					"volume_id": args[0],
					"branch":    branch,
					"path":      args[1],
				})
			}
			return nil
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "", "Target branch")
	return cmd
}

func (a *app) newVolumeMountCmd() *cobra.Command {
	var branch string
	var subpath string
	var readOnly bool
	var wait bool

	cmd := &cobra.Command{
		Use:   "mount <vol-id> <mountpoint>",
		Short: "Mount a volume branch locally via FUSE",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			fi, err := os.Stat(args[1])
			if err != nil {
				return usageError("invalid mountpoint %q: %v", args[1], err)
			}
			if !fi.IsDir() {
				return usageError("mountpoint %q is not a directory", args[1])
			}
			return a.deps.MountVolume(cmd.Context(), c, mount.Options{
				VolumeID:   args[0],
				Branch:     branch,
				Subpath:    subpath,
				Mountpoint: args[1],
				ReadOnly:   readOnly,
				WaitReady:  wait,
				OnMounted: func(info api.MountInfo) {
					if a.jsonOut {
						_ = writeJSON(a.deps.Stdout, info)
						return
					}
					if a.quiet {
						_ = writeQuiet(a.deps.Stdout, info.ID)
						return
					}
					_ = writeKV(a.deps.Stdout, [][2]string{
						{"MOUNT_ID", info.ID},
						{"VOLUME_ID", dash(info.VolumeID)},
						{"BRANCH", dash(info.Branch)},
						{"SUBPATH", dash(info.Subpath)},
						{"MODE", dash(info.Mode)},
						{"MOUNTPOINT", args[1]},
					})
				},
			})
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "main", "Branch to mount")
	cmd.Flags().StringVar(&subpath, "subpath", "/", "Subpath within branch to mount")
	cmd.Flags().BoolVar(&readOnly, "ro", false, "Mount read-only")
	cmd.Flags().BoolVar(&wait, "wait", false, "Wait until branch commit cache is ready")
	return cmd
}

func (a *app) newVolumeMountsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "mounts <vol-id>",
		Short: "List active volume mounts",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			mounts, err := c.ListMounts(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if mounts == nil {
				mounts = []api.MountInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, mounts)
			}
			if a.quiet {
				ids := make([]string, len(mounts))
				for i, m := range mounts {
					ids[i] = m.ID
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(mounts))
			for i, m := range mounts {
				rows[i] = []string{
					m.ID,
					dash(m.Branch),
					dash(m.Subpath),
					dash(m.Mode),
					dash(m.HolderKind),
					dash(m.HolderID),
					strconv.FormatBool(m.UpperDirty),
					formatTime(m.ExpiresAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "BRANCH", "SUBPATH", "MODE", "HOLDER_KIND", "HOLDER_ID", "UPPER_DIRTY", "EXPIRES_AT"}, rows)
		}),
	}
}

func (a *app) printVolume(v api.VolumeInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, v)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, v.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", v.ID},
		{"NAME", dash(v.Name)},
		{"KIND", dash(v.Kind)},
		{"IMAGE", dash(v.ImageRef)},
		{"DEFAULT_BRANCH", dash(v.DefaultBranch)},
		{"MAX_BYTES", strconv.FormatInt(v.Quota.MaxBytes, 10)},
		{"MAX_FILES", strconv.FormatInt(v.Quota.MaxFiles, 10)},
		{"CREATED_AT", formatTime(v.CreatedAt)},
		{"UPDATED_AT", formatTime(v.UpdatedAt)},
	})
}

func (a *app) printBranch(br api.BranchInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, br)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, br.Name)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"VOLUME_ID", br.VolumeID},
		{"NAME", br.Name},
		{"COMMIT_ID", dash(br.CommitID)},
		{"UPPER_LAYER_ID", dash(br.UpperLayerID)},
		{"UPPER_DIRTY", strconv.FormatBool(br.UpperDirty)},
		{"UPPER_BYTES", strconv.FormatInt(br.UpperUsage.Bytes, 10)},
		{"UPPER_FILES", strconv.FormatInt(br.UpperUsage.Files, 10)},
		{"CREATED_AT", formatTime(br.CreatedAt)},
		{"UPDATED_AT", formatTime(br.UpdatedAt)},
	})
}

func (a *app) printCommit(ci api.CommitInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, ci)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, ci.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", ci.ID},
		{"VOLUME_ID", dash(ci.VolumeID)},
		{"LAYER_ID", dash(ci.LayerID)},
		{"PARENTS", joinOrDash(ci.ParentIDs)},
		{"STATUS", dash(ci.Status)},
		{"CACHE_TASK_ID", dash(ci.CacheTaskID)},
		{"STATUS_ERROR", dash(ci.StatusError)},
		{"MESSAGE", dash(ci.Message)},
		{"AUTHOR", dash(ci.Author)},
		{"BYTES", strconv.FormatInt(ci.Usage.Bytes, 10)},
		{"FILES", strconv.FormatInt(ci.Usage.Files, 10)},
		{"CREATED_AT", formatTime(ci.CreatedAt)},
	})
}

func (a *app) printTag(t api.TagInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, t)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, t.Name)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"VOLUME_ID", t.VolumeID},
		{"NAME", t.Name},
		{"COMMIT_ID", dash(t.CommitID)},
		{"MESSAGE", dash(t.Message)},
		{"CREATED_AT", formatTime(t.CreatedAt)},
	})
}
