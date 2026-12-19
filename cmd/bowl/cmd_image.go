package main

import (
	"strconv"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newImageCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "image",
		Aliases: []string{"img"},
		Short:   "Manage OCI images",
	}

	cmd.AddCommand(
		a.newImagePullCmd(),
		a.newImageLsCmd(),
		a.newImageInspectCmd(),
		a.newImageTagCmd(),
		a.newImageTagsCmd(),
		a.newImageRmCmd(),
		a.newImagePruneCmd(),
	)

	return cmd
}

func (a *app) newImagePullCmd() *cobra.Command {
	var platform string
	var policy string

	cmd := &cobra.Command{
		Use:   "pull <ref>",
		Short: "Pull an OCI image",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			img, err := c.PullImage(cmd.Context(), api.PullImageRequest{
				Ref:      args[0],
				Platform: platform,
				Policy:   policy,
			})
			if err != nil {
				return err
			}
			return a.printImageSummary(img)
		}),
	}
	cmd.Flags().StringVar(&platform, "platform", "", "Target platform (e.g. linux/amd64)")
	cmd.Flags().StringVar(&policy, "policy", "", "Pull policy (always, if-not-present, never)")
	return cmd
}

func (a *app) newImageLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List cached images",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			imgs, err := c.ListImages(cmd.Context())
			if err != nil {
				return err
			}
			if imgs == nil {
				imgs = []api.ImageInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, imgs)
			}
			if a.quiet {
				ids := make([]string, len(imgs))
				for i, img := range imgs {
					ids[i] = img.Digest
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(imgs))
			for i, img := range imgs {
				rows[i] = []string{
					img.Digest,
					dash(img.Platform),
					dash(img.LayerID),
					strconv.FormatInt(img.Usage.Bytes, 10),
					strconv.FormatInt(img.Usage.Files, 10),
					formatTime(img.PulledAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"DIGEST", "PLATFORM", "LAYER_ID", "BYTES", "FILES", "PULLED_AT"}, rows)
		}),
	}
}

func (a *app) newImageInspectCmd() *cobra.Command {
	var platform string

	cmd := &cobra.Command{
		Use:   "inspect <ref>",
		Short: "Inspect an image",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			img, err := c.InspectImage(cmd.Context(), args[0], platform)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, img)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, img.Digest)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"DIGEST", img.Digest},
				{"CONFIG_DIGEST", dash(img.ConfigDigest)},
				{"MEDIA_TYPE", dash(img.MediaType)},
				{"PLATFORM", dash(img.Platform)},
				{"LAYER_ID", dash(img.LayerID)},
				{"MANIFEST_SIZE", strconv.FormatInt(img.ManifestSize, 10)},
				{"BYTES", strconv.FormatInt(img.Usage.Bytes, 10)},
				{"FILES", strconv.FormatInt(img.Usage.Files, 10)},
				{"WORKING_DIR", dash(img.Config.WorkingDir)},
				{"USER", dash(img.Config.User)},
				{"ENTRYPOINT", joinOrDash(img.Config.Entrypoint)},
				{"CMD", joinOrDash(img.Config.Cmd)},
				{"CREATED_AT", formatTime(img.CreatedAt)},
				{"PULLED_AT", formatTime(img.PulledAt)},
			})
		}),
	}
	cmd.Flags().StringVar(&platform, "platform", "", "Target platform")
	return cmd
}

func (a *app) newImageTagCmd() *cobra.Command {
	var platform string

	cmd := &cobra.Command{
		Use:   "tag <digest> <ref>",
		Short: "Tag an image digest with a reference",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			tag, err := c.TagImage(cmd.Context(), api.TagImageRequest{
				Digest:   args[0],
				Ref:      args[1],
				Platform: platform,
			})
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, tag)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, tag.Ref)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"REF", tag.Ref},
				{"PLATFORM", dash(tag.Platform)},
				{"IMAGE_DIGEST", tag.ImageDigest},
				{"UPDATED_AT", formatTime(tag.UpdatedAt)},
			})
		}),
	}
	cmd.Flags().StringVar(&platform, "platform", "", "Target platform")
	return cmd
}

func (a *app) newImageTagsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "tags",
		Short: "List image tags",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			tags, err := c.ListImageTags(cmd.Context())
			if err != nil {
				return err
			}
			if tags == nil {
				tags = []api.ImageTagInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, tags)
			}
			if a.quiet {
				refs := make([]string, len(tags))
				for i, t := range tags {
					refs[i] = t.Ref
				}
				return writeQuiet(a.deps.Stdout, refs...)
			}
			rows := make([][]string, len(tags))
			for i, t := range tags {
				rows[i] = []string{
					t.Ref,
					dash(t.Platform),
					t.ImageDigest,
					formatTime(t.UpdatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"REF", "PLATFORM", "IMAGE_DIGEST", "UPDATED_AT"}, rows)
		}),
	}
}

func (a *app) newImageRmCmd() *cobra.Command {
	var platform string
	var force bool

	cmd := &cobra.Command{
		Use:     "rm <ref>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove an image or tag",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			resp, err := c.RemoveImage(cmd.Context(), args[0], platform, force)
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Digest)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"DIGEST", dash(resp.Digest)},
				{"DELETED", strconv.FormatBool(resp.Deleted)},
				{"UNTAGGED", joinOrDash(resp.Untagged)},
				{"DELETED_LAYERS", joinOrDash(resp.DeletedLayerIDs)},
			})
		}),
	}
	cmd.Flags().StringVar(&platform, "platform", "", "Target platform")
	cmd.Flags().BoolVarP(&force, "force", "f", false, "Force removal")
	return cmd
}

func (a *app) newImagePruneCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "prune",
		Short: "Prune unreferenced images",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.PruneImages(cmd.Context())
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.DeletedLayerIDs...)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"DELETED_IMAGES", strconv.FormatInt(resp.DeletedImages, 10)},
				{"DELETED_LAYERS", joinOrDash(resp.DeletedLayerIDs)},
			})
		}),
	}
}

func (a *app) printImageSummary(img api.ImageInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, img)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, img.Digest)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"DIGEST", img.Digest},
		{"PLATFORM", dash(img.Platform)},
		{"LAYER_ID", dash(img.LayerID)},
		{"BYTES", strconv.FormatInt(img.Usage.Bytes, 10)},
		{"FILES", strconv.FormatInt(img.Usage.Files, 10)},
		{"PULLED_AT", formatTime(img.PulledAt)},
	})
}
