package main

import (
	"io"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func (a *app) newEgressCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "egress",
		Short: "Manage egress policies, secrets, and audit logs",
	}

	cmd.AddCommand(
		a.newEgressPolicyCmd(),
		a.newEgressSecretCmd(),
		a.newEgressAuditCmd(),
	)

	return cmd
}

func (a *app) newEgressPolicyCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "policy",
		Aliases: []string{"pol"},
		Short:   "Manage egress policies",
	}

	cmd.AddCommand(
		a.newEgressPolicyCreateCmd(),
		a.newEgressPolicyLsCmd(),
		a.newEgressPolicyInspectCmd(),
		a.newEgressPolicyUpdateCmd(),
		a.newEgressPolicyRmCmd(),
		a.newEgressPolicyBindCmd(),
		a.newEgressPolicyUnbindCmd(),
	)

	return cmd
}

func (a *app) newEgressPolicyCreateCmd() *cobra.Command {
	var req api.CreateEgressPolicyRequest

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create an egress policy",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			pol, err := c.CreateEgressPolicy(cmd.Context(), req)
			if err != nil {
				return err
			}
			return a.printEgressPolicy(pol)
		}),
	}
	cmd.Flags().StringVar(&req.ID, "id", "", "Optional policy ID")
	cmd.Flags().StringVar(&req.Name, "name", "", "Policy name")
	cmd.Flags().StringVar(&req.DefaultAction, "default-action", "", "Default action (allow|deny)")
	cmd.Flags().StringSliceVar(&req.AllowDomains, "allow-domain", nil, "Allowed domains")
	cmd.Flags().StringSliceVar(&req.DenyDomains, "deny-domain", nil, "Denied domains")
	cmd.Flags().StringSliceVar(&req.AllowCIDRs, "allow-cidr", nil, "Allowed CIDRs")
	cmd.Flags().StringSliceVar(&req.DenyCIDRs, "deny-cidr", nil, "Denied CIDRs")
	cmd.Flags().IntSliceVar(&req.AllowedPorts, "allowed-port", nil, "Allowed destination ports")
	cmd.Flags().BoolVar(&req.AllowPrivateIPs, "allow-private-ips", false, "Allow private IP destinations")
	cmd.Flags().StringSliceVar(&req.SecretIDs, "secret", nil, "Secret IDs to bind")
	return cmd
}

func (a *app) newEgressPolicyLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List egress policies",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			pols, err := c.ListEgressPolicies(cmd.Context())
			if err != nil {
				return err
			}
			if pols == nil {
				pols = []api.EgressPolicyInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, pols)
			}
			if a.quiet {
				ids := make([]string, len(pols))
				for i, p := range pols {
					ids[i] = p.ID
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(pols))
			for i, p := range pols {
				rows[i] = []string{
					p.ID,
					dash(p.Name),
					dash(p.DefaultAction),
					joinOrDash(p.SecretIDs),
					formatTime(p.UpdatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "NAME", "DEFAULT_ACTION", "SECRETS", "UPDATED_AT"}, rows)
		}),
	}
}

func (a *app) newEgressPolicyInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <id>",
		Short: "Inspect an egress policy",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			pol, err := c.GetEgressPolicy(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printEgressPolicy(pol)
		}),
	}
}

func (a *app) newEgressPolicyUpdateCmd() *cobra.Command {
	var req api.UpdateEgressPolicyRequest

	cmd := &cobra.Command{
		Use:   "update <id>",
		Short: "Update an egress policy",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			pol, err := c.UpdateEgressPolicy(cmd.Context(), args[0], req)
			if err != nil {
				return err
			}
			return a.printEgressPolicy(pol)
		}),
	}
	cmd.Flags().StringVar(&req.Name, "name", "", "Policy name")
	cmd.Flags().StringVar(&req.DefaultAction, "default-action", "", "Default action (allow|deny)")
	cmd.Flags().StringSliceVar(&req.AllowDomains, "allow-domain", nil, "Allowed domains")
	cmd.Flags().StringSliceVar(&req.DenyDomains, "deny-domain", nil, "Denied domains")
	cmd.Flags().StringSliceVar(&req.AllowCIDRs, "allow-cidr", nil, "Allowed CIDRs")
	cmd.Flags().StringSliceVar(&req.DenyCIDRs, "deny-cidr", nil, "Denied CIDRs")
	cmd.Flags().IntSliceVar(&req.AllowedPorts, "allowed-port", nil, "Allowed destination ports")
	cmd.Flags().BoolVar(&req.AllowPrivateIPs, "allow-private-ips", false, "Allow private IP destinations")
	return cmd
}

func (a *app) newEgressPolicyRmCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rm <id>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove an egress policy",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DeleteEgressPolicy(cmd.Context(), args[0]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{"deleted": true, "id": args[0]})
			}
			return writeQuiet(a.deps.Stdout, args[0])
		}),
	}
}

func (a *app) newEgressPolicyBindCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "bind <policy-id> <secret-id>",
		Short: "Bind a secret to an egress policy",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.BindEgressSecret(cmd.Context(), args[0], args[1]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{
					"bound":     true,
					"policy_id": args[0],
					"secret_id": args[1],
				})
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, args[1])
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"POLICY_ID", args[0]},
				{"SECRET_ID", args[1]},
				{"STATUS", "bound"},
			})
		}),
	}
}

func (a *app) newEgressPolicyUnbindCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "unbind <policy-id> <secret-id>",
		Short: "Unbind a secret from an egress policy",
		Args:  cobra.ExactArgs(2),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.UnbindEgressSecret(cmd.Context(), args[0], args[1]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{
					"unbound":   true,
					"policy_id": args[0],
					"secret_id": args[1],
				})
			}
			if a.quiet {
				return writeQuiet(a.deps.Stdout, args[1])
			}
			return writeKV(a.deps.Stdout, [][2]string{
				{"POLICY_ID", args[0]},
				{"SECRET_ID", args[1]},
				{"STATUS", "unbound"},
			})
		}),
	}
}

func (a *app) newEgressSecretCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "secret",
		Aliases: []string{"sec"},
		Short:   "Manage egress secrets",
	}

	cmd.AddCommand(
		a.newEgressSecretCreateCmd(),
		a.newEgressSecretLsCmd(),
		a.newEgressSecretInspectCmd(),
		a.newEgressSecretUpdateCmd(),
		a.newEgressSecretRmCmd(),
	)

	return cmd
}

func (a *app) newEgressSecretCreateCmd() *cobra.Command {
	var req api.CreateEgressSecretRequest
	var valueStdin bool

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create an egress secret",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			valueChanged := cmd.Flags().Changed("value")
			if valueChanged && valueStdin {
				return usageError("cannot specify both --value and --value-stdin")
			}
			if valueStdin {
				raw, err := io.ReadAll(a.deps.Stdin)
				if err != nil {
					return err
				}
				req.Value = string(raw)
			}
			if req.Value == "" {
				return usageError("either --value or --value-stdin must provide a non-empty secret value")
			}
			sec, err := c.CreateEgressSecret(cmd.Context(), req)
			if err != nil {
				return err
			}
			return a.printEgressSecret(sec)
		}),
	}
	cmd.Flags().StringVar(&req.ID, "id", "", "Optional secret ID")
	cmd.Flags().StringVar(&req.Name, "name", "", "Secret name")
	cmd.Flags().StringVar(&req.Placeholder, "placeholder", "", "Placeholder token injected into guest")
	cmd.Flags().StringVar(&req.Value, "value", "", "Secret value")
	cmd.Flags().BoolVar(&valueStdin, "value-stdin", false, "Read secret value from stdin")
	cmd.Flags().StringSliceVar(&req.AllowedHosts, "allowed-host", nil, "Allowed destination hosts")
	cmd.Flags().StringSliceVar(&req.HeaderNames, "header", nil, "Allowed header names")
	return cmd
}

func (a *app) newEgressSecretLsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List egress secrets",
		Args:    cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			secs, err := c.ListEgressSecrets(cmd.Context())
			if err != nil {
				return err
			}
			if secs == nil {
				secs = []api.EgressSecretInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, secs)
			}
			if a.quiet {
				ids := make([]string, len(secs))
				for i, s := range secs {
					ids[i] = s.ID
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(secs))
			for i, s := range secs {
				rows[i] = []string{
					s.ID,
					dash(s.Name),
					dash(s.Placeholder),
					joinOrDash(s.AllowedHosts),
					formatTime(s.UpdatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "NAME", "PLACEHOLDER", "ALLOWED_HOSTS", "UPDATED_AT"}, rows)
		}),
	}
}

func (a *app) newEgressSecretInspectCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "inspect <id>",
		Short: "Inspect an egress secret",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			sec, err := c.GetEgressSecret(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return a.printEgressSecret(sec)
		}),
	}
}

func (a *app) newEgressSecretUpdateCmd() *cobra.Command {
	var req api.UpdateEgressSecretRequest
	var value string
	var valueStdin bool

	cmd := &cobra.Command{
		Use:   "update <id>",
		Short: "Update an egress secret",
		Args:  cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			valueChanged := cmd.Flags().Changed("value")
			if valueChanged && valueStdin {
				return usageError("cannot specify both --value and --value-stdin")
			}
			if valueStdin {
				raw, err := io.ReadAll(a.deps.Stdin)
				if err != nil {
					return err
				}
				v := string(raw)
				req.Value = &v
			} else if valueChanged {
				v := value
				req.Value = &v
			}
			sec, err := c.UpdateEgressSecret(cmd.Context(), args[0], req)
			if err != nil {
				return err
			}
			return a.printEgressSecret(sec)
		}),
	}
	cmd.Flags().StringVar(&req.Name, "name", "", "Secret name")
	cmd.Flags().StringVar(&req.Placeholder, "placeholder", "", "Placeholder token")
	cmd.Flags().StringVar(&value, "value", "", "New secret value")
	cmd.Flags().BoolVar(&valueStdin, "value-stdin", false, "Read new secret value from stdin")
	cmd.Flags().StringSliceVar(&req.AllowedHosts, "allowed-host", nil, "Allowed destination hosts")
	cmd.Flags().StringSliceVar(&req.HeaderNames, "header", nil, "Allowed header names")
	return cmd
}

func (a *app) newEgressSecretRmCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rm <id>",
		Aliases: []string{"remove", "delete"},
		Short:   "Remove an egress secret",
		Args:    cobra.ExactArgs(1),
		RunE: a.run(func(cmd *cobra.Command, args []string, c *client.Client) error {
			if err := c.DeleteEgressSecret(cmd.Context(), args[0]); err != nil {
				return err
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, map[string]any{"deleted": true, "id": args[0]})
			}
			return writeQuiet(a.deps.Stdout, args[0])
		}),
	}
}

func (a *app) newEgressAuditCmd() *cobra.Command {
	var filter client.EgressAuditFilter

	cmd := &cobra.Command{
		Use:   "audit",
		Short: "Query egress audit events",
		Args:  cobra.NoArgs,
		RunE: a.run(func(cmd *cobra.Command, _ []string, c *client.Client) error {
			events, err := c.ListEgressAudit(cmd.Context(), filter)
			if err != nil {
				return err
			}
			if events == nil {
				events = []api.EgressAuditEventInfo{}
			}
			if a.jsonOut {
				return writeJSON(a.deps.Stdout, events)
			}
			if a.quiet {
				ids := make([]string, len(events))
				for i, e := range events {
					ids[i] = strconv.FormatInt(e.ID, 10)
				}
				return writeQuiet(a.deps.Stdout, ids...)
			}
			rows := make([][]string, len(events))
			for i, e := range events {
				rows[i] = []string{
					strconv.FormatInt(e.ID, 10),
					dash(e.SandboxID),
					dash(e.Decision),
					dash(e.Protocol),
					dash(e.Host),
					strconv.Itoa(e.Port),
					strconv.Itoa(e.StatusCode),
					strconv.FormatInt(e.DurationMs, 10),
					formatTime(e.CreatedAt),
				}
			}
			return writeTable(a.deps.Stdout, []string{"ID", "SANDBOX_ID", "DECISION", "PROTOCOL", "HOST", "PORT", "STATUS", "DURATION_MS", "CREATED_AT"}, rows)
		}),
	}
	cmd.Flags().StringVar(&filter.SandboxID, "sandbox", "", "Filter by sandbox ID")
	cmd.Flags().StringVar(&filter.Decision, "decision", "", "Filter by decision")
	cmd.Flags().IntVar(&filter.Limit, "limit", 0, "Maximum number of events")
	cmd.Flags().IntVar(&filter.Offset, "offset", 0, "Result offset")
	return cmd
}

func (a *app) printEgressPolicy(p api.EgressPolicyInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, p)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, p.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", p.ID},
		{"NAME", dash(p.Name)},
		{"DEFAULT_ACTION", dash(p.DefaultAction)},
		{"ALLOW_DOMAINS", joinOrDash(p.AllowDomains)},
		{"DENY_DOMAINS", joinOrDash(p.DenyDomains)},
		{"ALLOW_CIDRS", joinOrDash(p.AllowCIDRs)},
		{"DENY_CIDRS", joinOrDash(p.DenyCIDRs)},
		{"ALLOWED_PORTS", joinIntsOrDash(p.AllowedPorts)},
		{"ALLOW_PRIVATE_IPS", strconv.FormatBool(p.AllowPrivateIPs)},
		{"SECRETS", joinOrDash(p.SecretIDs)},
		{"CREATED_AT", formatTime(p.CreatedAt)},
		{"UPDATED_AT", formatTime(p.UpdatedAt)},
	})
}

func (a *app) printEgressSecret(s api.EgressSecretInfo) error {
	if a.jsonOut {
		return writeJSON(a.deps.Stdout, s)
	}
	if a.quiet {
		return writeQuiet(a.deps.Stdout, s.ID)
	}
	return writeKV(a.deps.Stdout, [][2]string{
		{"ID", s.ID},
		{"NAME", dash(s.Name)},
		{"PLACEHOLDER", dash(s.Placeholder)},
		{"ALLOWED_HOSTS", joinOrDash(s.AllowedHosts)},
		{"HEADERS", joinOrDash(s.HeaderNames)},
		{"CREATED_AT", formatTime(s.CreatedAt)},
		{"UPDATED_AT", formatTime(s.UpdatedAt)},
	})
}
