package egress

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/textproto"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

func (s *pgStore) CreateSecret(ctx context.Context, opts CreateSecretOptions) (Secret, error) {
	if ctx == nil {
		return Secret{}, ErrNilContext
	}
	id := opts.ID
	if id == "" {
		generated, err := GenerateSecretID()
		if err != nil {
			return Secret{}, err
		}
		id = generated
	} else if err := ValidateSecretID(id); err != nil {
		return Secret{}, err
	}

	if opts.Value == "" {
		return Secret{}, fmt.Errorf("%w: secret value must not be empty", ErrInvalidInput)
	}
	allowedHosts, headerNames, err := validateSecretFields(opts.Placeholder, opts.AllowedHosts, opts.HeaderNames)
	if err != nil {
		return Secret{}, err
	}

	nonce, ciphertext, err := s.encryptSecret(id, opts.Value)
	if err != nil {
		return Secret{}, err
	}

	now := s.nowNS()
	var created Secret
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.InsertSecret(ctx, sqlcgen.InsertSecretParams{
			ID:           string(id),
			Name:         opts.Name,
			Placeholder:  opts.Placeholder,
			Ciphertext:   ciphertext,
			Nonce:        nonce,
			AllowedHosts: allowedHosts,
			HeaderNames:  headerNames,
			CreatedAtNs:  now,
			UpdatedAtNs:  now,
		})
		if err != nil {
			if isUniqueViolation(err) {
				return fmt.Errorf("%w: secret %s", ErrAlreadyExists, id)
			}
			return err
		}
		created = secretRowToSecret(row)
		return nil
	})
	if err != nil {
		return Secret{}, err
	}
	return created, nil
}

func (s *pgStore) GetSecret(ctx context.Context, id SecretID) (Secret, error) {
	if ctx == nil {
		return Secret{}, ErrNilContext
	}
	if err := ValidateSecretID(id); err != nil {
		return Secret{}, err
	}
	var out Secret
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetSecret(ctx, string(id))
		if err != nil {
			return mapPGNotFound(err)
		}
		out = secretRowToSecret(row)
		return nil
	})
	if err != nil {
		return Secret{}, err
	}
	return out, nil
}

func (s *pgStore) ListSecrets(ctx context.Context) ([]Secret, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	var out []Secret
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		rows, err := q.ListSecrets(ctx)
		if err != nil {
			return err
		}
		out = make([]Secret, len(rows))
		for i, row := range rows {
			out[i] = secretRowToSecret(row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *pgStore) UpdateSecret(ctx context.Context, id SecretID, opts UpdateSecretOptions) (Secret, error) {
	if ctx == nil {
		return Secret{}, ErrNilContext
	}
	if err := ValidateSecretID(id); err != nil {
		return Secret{}, err
	}
	allowedHosts, headerNames, err := validateSecretFields(opts.Placeholder, opts.AllowedHosts, opts.HeaderNames)
	if err != nil {
		return Secret{}, err
	}
	if opts.Value != nil && *opts.Value == "" {
		return Secret{}, fmt.Errorf("%w: secret value must not be empty", ErrInvalidInput)
	}

	now := s.nowNS()
	var updated Secret
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		existing, err := q.GetSecretForUpdate(ctx, string(id))
		if err != nil {
			return mapPGNotFound(err)
		}
		nonce := existing.Nonce
		ciphertext := existing.Ciphertext
		if opts.Value != nil {
			nonce, ciphertext, err = s.encryptSecret(id, *opts.Value)
			if err != nil {
				return err
			}
		}
		row, err := q.UpdateSecret(ctx, sqlcgen.UpdateSecretParams{
			ID:           string(id),
			Name:         opts.Name,
			Placeholder:  opts.Placeholder,
			Ciphertext:   ciphertext,
			Nonce:        nonce,
			AllowedHosts: allowedHosts,
			HeaderNames:  headerNames,
			UpdatedAtNs:  now,
		})
		if err != nil {
			return mapPGNotFound(err)
		}
		updated = secretRowToSecret(row)
		return nil
	})
	if err != nil {
		return Secret{}, err
	}
	return updated, nil
}

func (s *pgStore) DeleteSecret(ctx context.Context, id SecretID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateSecretID(id); err != nil {
		return err
	}
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		n, err := q.DeleteSecret(ctx, string(id))
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *pgStore) encryptSecret(id SecretID, plaintext string) ([]byte, []byte, error) {
	nonce := make([]byte, s.gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, fmt.Errorf("egress: generate nonce: %w", err)
	}
	ciphertext := s.gcm.Seal(nil, nonce, []byte(plaintext), []byte(id))
	return nonce, ciphertext, nil
}

func (s *pgStore) decryptSecret(id SecretID, nonce, ciphertext []byte) (string, error) {
	if len(nonce) != s.gcm.NonceSize() {
		return "", fmt.Errorf("%w: invalid nonce length", ErrDecryptFailed)
	}
	plaintext, err := s.gcm.Open(nil, nonce, ciphertext, []byte(id))
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrDecryptFailed, err)
	}
	return string(plaintext), nil
}

func validateSecretFields(placeholder string, allowedHosts, headerNames []string) ([]string, []string, error) {
	trimmedPlaceholder := strings.TrimSpace(placeholder)
	if trimmedPlaceholder == "" {
		return nil, nil, fmt.Errorf("%w: placeholder must not be empty", ErrInvalidInput)
	}
	if len(trimmedPlaceholder) < 8 {
		return nil, nil, fmt.Errorf("%w: placeholder must be at least 8 characters", ErrInvalidInput)
	}
	if len(allowedHosts) == 0 {
		return nil, nil, fmt.Errorf("%w: allowed_hosts must not be empty", ErrInvalidInput)
	}
	hosts := make([]string, 0, len(allowedHosts))
	for _, raw := range allowedHosts {
		pattern := normalizePattern(raw)
		if err := validateDomainPattern(pattern); err != nil {
			return nil, nil, err
		}
		hosts = append(hosts, pattern)
	}
	if len(headerNames) == 0 {
		return nil, nil, fmt.Errorf("%w: header_names must not be empty", ErrInvalidInput)
	}
	headers := make([]string, 0, len(headerNames))
	for _, raw := range headerNames {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return nil, nil, fmt.Errorf("%w: header name must not be empty", ErrInvalidInput)
		}
		headers = append(headers, textproto.CanonicalMIMEHeaderKey(trimmed))
	}
	return hosts, headers, nil
}

func secretRowToSecret(row sqlcgen.EgressSecret) Secret {
	return Secret{
		ID:           SecretID(row.ID),
		Name:         row.Name,
		Placeholder:  row.Placeholder,
		AllowedHosts: cloneStrings(row.AllowedHosts),
		HeaderNames:  cloneStrings(row.HeaderNames),
		CreatedAt:    time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt:    time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}
