package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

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
			rows := [][2]string{
				{"STATUS", dash(resp.Status)},
				{"DRIVER", dash(resp.Driver)},
				{"DATABASE", dash(resp.Database)},
				{"EGRESS", strconv.FormatBool(resp.EgressEnabled)},
				{"INGRESS", strconv.FormatBool(resp.IngressEnabled)},
				{"SANDBOX_DOMAIN", dash(resp.SandboxDomain)},
			}
			if resp.DBPool != nil {
				rows = append(rows, [2]string{
					"DB_POOL",
					fmt.Sprintf("acquired=%d idle=%d total=%d max=%d empty_acquire=%d",
						resp.DBPool.AcquiredConns,
						resp.DBPool.IdleConns,
						resp.DBPool.TotalConns,
						resp.DBPool.MaxConns,
						resp.DBPool.EmptyAcquire,
					),
				})
			}
			if len(resp.TasksByStatus) > 0 {
				keys := make([]string, 0, len(resp.TasksByStatus))
				for k := range resp.TasksByStatus {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				parts := make([]string, len(keys))
				for i, k := range keys {
					parts[i] = fmt.Sprintf("%s=%d", k, resp.TasksByStatus[k])
				}
				rows = append(rows, [2]string{"TASKS", strings.Join(parts, " ")})
			}
			if resp.ActiveSandboxes > 0 {
				rows = append(rows, [2]string{"ACTIVE_SANDBOXES", strconv.Itoa(resp.ActiveSandboxes)})
			}
			if resp.ActiveMounts > 0 {
				rows = append(rows, [2]string{"ACTIVE_MOUNTS", strconv.Itoa(resp.ActiveMounts)})
			}
			if resp.ImageCacheTotal > 0 || resp.ImageCacheIdle > 0 {
				rows = append(rows, [2]string{
					"IMAGE_CACHE",
					fmt.Sprintf("total=%d idle=%d", resp.ImageCacheTotal, resp.ImageCacheIdle),
				})
			}
			return writeKV(a.deps.Stdout, rows)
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
