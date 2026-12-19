package main

import (
	"strconv"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newHealthCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "health",
		Short: "Check control plane health",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.Health(cmd.Context())
			if err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, resp)
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, resp.Status)
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"STATUS", dash(resp.Status)},
				{"DRIVER", dash(resp.Driver)},
				{"DATABASE", dash(resp.Database)},
				{"EGRESS", strconv.FormatBool(resp.EgressEnabled)},
				{"INGRESS", strconv.FormatBool(resp.IngressEnabled)},
				{"SANDBOX_DOMAIN", dash(resp.SandboxDomain)},
			})
		}),
	}
}

func (a *app) newGCCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "gc",
		Short: "Run coordinated garbage collection",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			resp, err := c.GC(cmd.Context())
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
