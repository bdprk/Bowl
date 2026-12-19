package egress

import (
	"context"
	"fmt"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

func (s *pgStore) CreatePolicy(ctx context.Context, opts CreatePolicyOptions) (Policy, error) {
	if ctx == nil {
		return Policy{}, ErrNilContext
	}
	id := opts.ID
	if id == "" {
		generated, err := GeneratePolicyID()
		if err != nil {
			return Policy{}, err
		}
		id = generated
	} else if err := ValidatePolicyID(id); err != nil {
		return Policy{}, err
	}

	defaultAction := opts.DefaultAction
	if defaultAction == "" {
		defaultAction = ActionDeny
	}

	candidate := Policy{
		ID:             id,
		Name:           opts.Name,
		DefaultAction:  defaultAction,
		AllowDomains:   opts.AllowDomains,
		DenyDomains:    opts.DenyDomains,
		AllowCIDRs:     opts.AllowCIDRs,
		DenyCIDRs:      opts.DenyCIDRs,
		AllowedPorts:    opts.AllowedPorts,
		AllowPrivateIPs: opts.AllowPrivateIPs,
	}
	if err := ValidatePolicy(candidate); err != nil {
		return Policy{}, err
	}
	for _, sid := range opts.SecretIDs {
		if err := ValidateSecretID(sid); err != nil {
			return Policy{}, err
		}
	}

	now := s.nowNS()
	var created Policy
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.InsertPolicy(ctx, sqlcgen.InsertPolicyParams{
			ID:             string(id),
			Name:           opts.Name,
			DefaultAction:  string(defaultAction),
			AllowDomains:   nonNilStrings(opts.AllowDomains),
			DenyDomains:    nonNilStrings(opts.DenyDomains),
			AllowCidrs:     nonNilStrings(opts.AllowCIDRs),
			DenyCidrs:      nonNilStrings(opts.DenyCIDRs),
			AllowedPorts:   intsToInt32s(opts.AllowedPorts),
			DenyPrivateIps: !opts.AllowPrivateIPs,
			CreatedAtNs:    now,
			UpdatedAtNs:    now,
		})
		if err != nil {
			if isUniqueViolation(err) {
				return fmt.Errorf("%w: policy %s", ErrAlreadyExists, id)
			}
			return err
		}
		for _, sid := range opts.SecretIDs {
			if err := q.BindPolicySecret(ctx, sqlcgen.BindPolicySecretParams{
				PolicyID:    string(id),
				SecretID:    string(sid),
				CreatedAtNs: now,
			}); err != nil {
				if isForeignKeyViolation(err) {
					return fmt.Errorf("%w: secret %s", ErrNotFound, sid)
				}
				return err
			}
		}
		secretIDs, err := q.ListPolicySecretIDs(ctx, string(id))
		if err != nil {
			return err
		}
		created = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, err
	}
	return created, nil
}

func (s *pgStore) GetPolicy(ctx context.Context, id PolicyID) (Policy, error) {
	if ctx == nil {
		return Policy{}, ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return Policy{}, err
	}
	var result Policy
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetPolicy(ctx, string(id))
		if err != nil {
			return mapPGNotFound(err)
		}
		secretIDs, err := q.ListPolicySecretIDs(ctx, string(id))
		if err != nil {
			return err
		}
		result = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, err
	}
	return result, nil
}

func (s *pgStore) ListPolicies(ctx context.Context) ([]Policy, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	var out []Policy
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		rows, err := q.ListPolicies(ctx)
		if err != nil {
			return err
		}
		out = make([]Policy, 0, len(rows))
		for _, row := range rows {
			secretIDs, err := q.ListPolicySecretIDs(ctx, row.ID)
			if err != nil {
				return err
			}
			out = append(out, policyRowToPolicy(row, secretIDs))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *pgStore) UpdatePolicy(ctx context.Context, id PolicyID, opts UpdatePolicyOptions) (Policy, error) {
	if ctx == nil {
		return Policy{}, ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return Policy{}, err
	}
	defaultAction := opts.DefaultAction
	if defaultAction == "" {
		defaultAction = ActionDeny
	}
	candidate := Policy{
		ID:             id,
		Name:           opts.Name,
		DefaultAction:  defaultAction,
		AllowDomains:   opts.AllowDomains,
		DenyDomains:    opts.DenyDomains,
		AllowCIDRs:     opts.AllowCIDRs,
		DenyCIDRs:      opts.DenyCIDRs,
		AllowedPorts:    opts.AllowedPorts,
		AllowPrivateIPs: opts.AllowPrivateIPs,
	}
	if err := ValidatePolicy(candidate); err != nil {
		return Policy{}, err
	}

	now := s.nowNS()
	var updated Policy
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.UpdatePolicy(ctx, sqlcgen.UpdatePolicyParams{
			ID:             string(id),
			Name:           opts.Name,
			DefaultAction:  string(defaultAction),
			AllowDomains:   nonNilStrings(opts.AllowDomains),
			DenyDomains:    nonNilStrings(opts.DenyDomains),
			AllowCidrs:     nonNilStrings(opts.AllowCIDRs),
			DenyCidrs:      nonNilStrings(opts.DenyCIDRs),
			AllowedPorts:   intsToInt32s(opts.AllowedPorts),
			DenyPrivateIps: !opts.AllowPrivateIPs,
			UpdatedAtNs:    now,
		})
		if err != nil {
			return mapPGNotFound(err)
		}
		secretIDs, err := q.ListPolicySecretIDs(ctx, string(id))
		if err != nil {
			return err
		}
		updated = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, err
	}
	return updated, nil
}

func (s *pgStore) DeletePolicy(ctx context.Context, id PolicyID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return err
	}
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		n, err := q.DeletePolicy(ctx, string(id))
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *pgStore) BindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidatePolicyID(policyID); err != nil {
		return err
	}
	if err := ValidateSecretID(secretID); err != nil {
		return err
	}
	now := s.nowNS()
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if err := q.BindPolicySecret(ctx, sqlcgen.BindPolicySecretParams{
			PolicyID:    string(policyID),
			SecretID:    string(secretID),
			CreatedAtNs: now,
		}); err != nil {
			if isForeignKeyViolation(err) {
				return ErrNotFound
			}
			return err
		}
		return nil
	})
}

func (s *pgStore) UnbindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidatePolicyID(policyID); err != nil {
		return err
	}
	if err := ValidateSecretID(secretID); err != nil {
		return err
	}
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		n, err := q.UnbindPolicySecret(ctx, sqlcgen.UnbindPolicySecretParams{
			PolicyID: string(policyID),
			SecretID: string(secretID),
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *pgStore) resolvePolicyAndSecrets(ctx context.Context, id PolicyID) (Policy, []runtimeSecret, error) {
	if ctx == nil {
		return Policy{}, nil, ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return Policy{}, nil, err
	}
	var pol Policy
	var secrets []runtimeSecret
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetPolicy(ctx, string(id))
		if err != nil {
			return mapPGNotFound(err)
		}
		secretRows, err := q.ListPolicySecrets(ctx, string(id))
		if err != nil {
			return err
		}
		secretIDs := make([]string, len(secretRows))
		secrets = make([]runtimeSecret, len(secretRows))
		for i, sr := range secretRows {
			secretIDs[i] = sr.ID
			plaintext, err := s.decryptSecret(SecretID(sr.ID), sr.Nonce, sr.Ciphertext)
			if err != nil {
				return err
			}
			secrets[i] = runtimeSecret{
				ID:           SecretID(sr.ID),
				Name:         sr.Name,
				Placeholder:  sr.Placeholder,
				Value:        plaintext,
				AllowedHosts: cloneStrings(sr.AllowedHosts),
				HeaderNames:  cloneStrings(sr.HeaderNames),
			}
		}
		pol = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, nil, err
	}
	return pol, secrets, nil
}

func policyRowToPolicy(row sqlcgen.EgressPolicy, secretIDs []string) Policy {
	sids := make([]SecretID, len(secretIDs))
	for i, sid := range secretIDs {
		sids[i] = SecretID(sid)
	}
	return Policy{
		ID:             PolicyID(row.ID),
		Name:           row.Name,
		DefaultAction:  Action(row.DefaultAction),
		AllowDomains:   cloneStrings(row.AllowDomains),
		DenyDomains:    cloneStrings(row.DenyDomains),
		AllowCIDRs:     cloneStrings(row.AllowCidrs),
		DenyCIDRs:      cloneStrings(row.DenyCidrs),
		AllowedPorts:    int32sToInts(row.AllowedPorts),
		AllowPrivateIPs: !row.DenyPrivateIps,
		SecretIDs:       sids,
		CreatedAt:      time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt:      time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}

func nonNilStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func intsToInt32s(in []int) []int32 {
	if len(in) == 0 {
		return []int32{}
	}
	out := make([]int32, len(in))
	for i, v := range in {
		out[i] = int32(v)
	}
	return out
}

func int32sToInts(in []int32) []int {
	if len(in) == 0 {
		return nil
	}
	out := make([]int, len(in))
	for i, v := range in {
		out[i] = int(v)
	}
	return out
}
