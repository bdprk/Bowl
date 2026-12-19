package egress

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/sandbox/egress/metadata"
	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

var (
	ErrNilContext       = errors.New("egress: nil context")
	ErrInvalidInput     = errors.New("egress: invalid input")
	ErrNotFound         = errors.New("egress: not found")
	ErrAlreadyExists    = errors.New("egress: already exists")
	ErrPolicyDenied     = errors.New("egress: policy denied")
	ErrPrivateIPBlocked = errors.New("egress: private IP blocked")
	ErrInvalidMasterKey = errors.New("egress: invalid master key")
	ErrDecryptFailed    = errors.New("egress: decrypt secret failed")
	ErrAlreadyAttached  = errors.New("egress: sandbox already attached")
	ErrNotAttached      = errors.New("egress: sandbox not attached")
	ErrUnsupported      = errors.New("egress: unsupported on this platform")
	ErrClosed           = errors.New("egress: manager closed")
)

const (
	MasterKeySize     = 32
	MaxIDLength       = 128
	defaultAuditLimit = 100
)

type PolicyID string

type SecretID string

type Action string

const (
	ActionAllow Action = "allow"
	ActionDeny  Action = "deny"
)

type Policy struct {
	ID             PolicyID
	Name           string
	DefaultAction  Action
	AllowDomains   []string
	DenyDomains    []string
	AllowCIDRs     []string
	DenyCIDRs      []string
	AllowedPorts    []int
	AllowPrivateIPs bool
	SecretIDs       []SecretID
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

func DefaultPolicy() Policy {
	return Policy{
		DefaultAction: ActionDeny,
	}
}

type Secret struct {
	ID           SecretID
	Name         string
	Placeholder  string
	AllowedHosts []string
	HeaderNames  []string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type InlineSecret struct {
	ID           SecretID
	Name         string
	Placeholder  string
	Value        string
	AllowedHosts []string
	HeaderNames  []string
}

type runtimeSecret struct {
	ID           SecretID
	Name         string
	Placeholder  string
	Value        string
	AllowedHosts []string
	HeaderNames  []string
}

type CreatePolicyOptions struct {
	ID             PolicyID
	Name           string
	DefaultAction  Action
	AllowDomains   []string
	DenyDomains    []string
	AllowCIDRs     []string
	DenyCIDRs      []string
	AllowedPorts    []int
	AllowPrivateIPs bool
	SecretIDs       []SecretID
}

type UpdatePolicyOptions struct {
	Name            string
	DefaultAction   Action
	AllowDomains    []string
	DenyDomains     []string
	AllowCIDRs      []string
	DenyCIDRs       []string
	AllowedPorts    []int
	AllowPrivateIPs bool
}

type CreateSecretOptions struct {
	ID           SecretID
	Name         string
	Placeholder  string
	Value        string
	AllowedHosts []string
	HeaderNames  []string
}

type UpdateSecretOptions struct {
	Name         string
	Placeholder  string
	Value        *string
	AllowedHosts []string
	HeaderNames  []string
}

type AuditEvent struct {
	ID             int64
	SandboxID      string
	PolicyID       PolicyID
	Protocol       string
	Method         string
	Host           string
	Port           int
	ResolvedIP     string
	Path           string
	Decision       Action
	Reason         string
	StatusCode     int
	SecretInjected bool
	SecretIDs      []SecretID
	BytesSent      int64
	BytesReceived  int64
	DurationMs     int64
	CreatedAt      time.Time
}

type AuditFilter struct {
	SandboxID string
	Decision  Action
	Limit     int
	Offset    int
}

type StoreOptions struct {
	DB          *pgxpool.Pool
	MasterKey   []byte
	SkipMigrate bool
}

type Store interface {
	CreatePolicy(ctx context.Context, opts CreatePolicyOptions) (Policy, error)
	GetPolicy(ctx context.Context, id PolicyID) (Policy, error)
	ListPolicies(ctx context.Context) ([]Policy, error)
	UpdatePolicy(ctx context.Context, id PolicyID, opts UpdatePolicyOptions) (Policy, error)
	DeletePolicy(ctx context.Context, id PolicyID) error
	BindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error
	UnbindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error

	CreateSecret(ctx context.Context, opts CreateSecretOptions) (Secret, error)
	GetSecret(ctx context.Context, id SecretID) (Secret, error)
	ListSecrets(ctx context.Context) ([]Secret, error)
	UpdateSecret(ctx context.Context, id SecretID, opts UpdateSecretOptions) (Secret, error)
	DeleteSecret(ctx context.Context, id SecretID) error

	ListAuditEvents(ctx context.Context, filter AuditFilter) ([]AuditEvent, error)
	Close() error
}

type pgStore struct {
	db      *pgxpool.Pool
	queries *sqlcgen.Queries
	gcm     cipher.AEAD
	now     func() time.Time
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func NewStore(ctx context.Context, opts StoreOptions) (Store, error) {
	return newPGStore(ctx, opts)
}

func newPGStore(ctx context.Context, opts StoreOptions) (*pgStore, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if len(opts.MasterKey) != MasterKeySize {
		return nil, fmt.Errorf("%w: master key must be %d bytes", ErrInvalidMasterKey, MasterKeySize)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keyCopy := make([]byte, MasterKeySize)
	copy(keyCopy, opts.MasterKey)
	block, err := aes.NewCipher(keyCopy)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidMasterKey, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidMasterKey, err)
	}
	if !opts.SkipMigrate {
		if err := Migrate(ctx, opts.DB); err != nil {
			return nil, err
		}
	}
	return &pgStore{
		db:      opts.DB,
		queries: sqlcgen.New(opts.DB),
		gcm:     gcm,
		now:     time.Now,
	}, nil
}

func (s *pgStore) Close() error {
	return nil
}

func (s *pgStore) nowNS() int64 {
	return s.now().UTC().UnixNano()
}

func (s *pgStore) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	return fn(sqlcgen.New(tx))
}

func (s *pgStore) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(sqlcgen.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func GeneratePolicyID() (PolicyID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("egress: generate policy id: %w", err)
	}
	return PolicyID(id.String()), nil
}

func GenerateSecretID() (SecretID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("egress: generate secret id: %w", err)
	}
	return SecretID(id.String()), nil
}

func ValidatePolicyID(id PolicyID) error {
	return validateID("policy id", string(id))
}

func ValidateSecretID(id SecretID) error {
	return validateID("secret id", string(id))
}

func validateID(label, raw string) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidInput, label)
	}
	if len(raw) > MaxIDLength {
		return fmt.Errorf("%w: %s length %d exceeds max %d", ErrInvalidInput, label, len(raw), MaxIDLength)
	}
	if raw == "." || raw == ".." {
		return fmt.Errorf("%w: %s must not be %q", ErrInvalidInput, label, raw)
	}
	for i := 0; i < len(raw); i++ {
		if !isValidIDByte(raw[i]) {
			return fmt.Errorf("%w: %s contains invalid byte 0x%02x at index %d", ErrInvalidInput, label, raw[i], i)
		}
	}
	return nil
}

func isValidIDByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}

func mapPGNotFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
