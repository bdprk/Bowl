package main

import (
	"fmt"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newTaskCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "task",
		Short: "Inspect and retry background tasks",
	}

	cmd.AddCommand(
		a.newTaskLsCmd(),
		a.newTaskInspectCmd(),
		a.newTaskLogsCmd(),
		a.newTaskRetryCmd(),
	)

	return cmd
}

func (a *app) newTaskLsCmd() *cobra.Command {
	var filter client.TaskListFilter

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List background tasks",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			tasks, err := c.ListTasks(cmd.Context(), filter)
			if err != nil {
				return err
			}
			if tasks == nil {
				tasks = []api.TaskInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, tasks)
			}
			if a.quiet {
				ids := make([]string, len(tasks))
				for i, t := range tasks {
					ids[i] = t.ID
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(tasks))
			for i, t := range tasks {
				rows[i] = []string{
					t.ID,
					dash(t.Module),
					dash(t.Kind),
					dash(t.Status),
					fmt.Sprintf("%d/%d", t.Attempt, t.MaxAttempts),
					formatTime(t.CreatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "MODULE", "KIND", "STATUS", "ATTEMPT", "CREATED_AT"}, rows)
		}),
	}
	cmd.Flags().StringVar(&filter.Module, "module", "", "Filter by module")
	cmd.Flags().StringVar(&filter.Kind, "kind", "", "Filter by kind")
	cmd.Flags().StringVar(&filter.Status, "status", "", "Filter by status")
	cmd.Flags().IntVar(&filter.Limit, "limit", 0, "Maximum number of tasks")
	cmd.Flags().IntVar(&filter.Offset, "offset", 0, "Result offset")
	return cmd
}

func (a *app) newTaskInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <id>",
		Short: "Inspect a task",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			task, err := c.GetTask(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printTask(task)
		}),
	}
}

func (a *app) newTaskLogsCmd() *cobra.Command {
	var limit int

	cmd := &cobra.Command{
		Use:   "logs <id>",
		Short: "Show task execution logs",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			logs, err := c.ListTaskLogs(cmd.Context(), args[0], limit)
			if err != nil {
				return err
			}
			if logs == nil {
				logs = []api.TaskLogInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, logs)
			}
			if a.quiet {
				ids := make([]string, len(logs))
				for i, l := range logs {
					ids[i] = strconv.FormatInt(l.ID, 10)
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(logs))
			for i, l := range logs {
				rows[i] = []string{
					strconv.FormatInt(l.ID, 10),
					strconv.Itoa(l.Attempt),
					dash(l.Status),
					dash(l.WorkerID),
					strconv.FormatInt(l.DurationMs, 10),
					dash(l.Message),
					formatTime(l.CreatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "ATTEMPT", "STATUS", "WORKER_ID", "DURATION_MS", "MESSAGE", "CREATED_AT"}, rows)
		}),
	}
	cmd.Flags().IntVar(&limit, "limit", 0, "Maximum number of log entries")
	return cmd
}

func (a *app) newTaskRetryCmd() *cobra.Command {
	var bypassDependency bool
	var resetAttempts bool

	cmd := &cobra.Command{
		Use:   "retry <id>",
		Short: "Retry a failed task",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			task, err := c.RetryTask(cmd.Context(), args[0], api.RetryTaskRequest{
				BypassDependency: bypassDependency,
				ResetAttempts:    resetAttempts,
			})
			if err != nil {
				return err
			}
			return a.printTask(task)
		}),
	}
	cmd.Flags().BoolVar(&bypassDependency, "bypass-dependency", false, "Bypass dependency check")
	cmd.Flags().BoolVar(&resetAttempts, "reset-attempts", false, "Reset attempt counter")
	return cmd
}

func (a *app) printTask(t api.TaskInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, t)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, t.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", t.ID},
		{"MODULE", dash(t.Module)},
		{"KIND", dash(t.Kind)},
		{"STATUS", dash(t.Status)},
		{"ATTEMPT", fmt.Sprintf("%d/%d", t.Attempt, t.MaxAttempts)},
		{"DEDUPE_KEY", dash(t.DedupeKey)},
		{"DEPENDS_ON", dash(t.DependsOnTaskID)},
		{"WORKER_ID", dash(t.WorkerID)},
		{"LAST_ERROR", dash(t.LastError)},
		{"CREATED_AT", formatTime(t.CreatedAt)},
		{"STARTED_AT", formatTime(t.StartedAt)},
		{"FINISHED_AT", formatTime(t.FinishedAt)},
	})
}
