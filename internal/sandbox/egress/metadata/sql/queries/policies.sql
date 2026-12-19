-- name: InsertPolicy :one
INSERT INTO egress.policies (
    id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
)
RETURNING id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns;

-- name: GetPolicy :one
SELECT id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns
FROM egress.policies
WHERE id = $1;

-- name: GetPolicyForUpdate :one
SELECT id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns
FROM egress.policies
WHERE id = $1
FOR UPDATE;

-- name: ListPolicies :many
SELECT id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns
FROM egress.policies
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdatePolicy :one
UPDATE egress.policies
SET name = $2,
    default_action = $3,
    allow_domains = $4,
    deny_domains = $5,
    allow_cidrs = $6,
    deny_cidrs = $7,
    allowed_ports = $8,
    deny_private_ips = $9,
    updated_at_ns = $10
WHERE id = $1
RETURNING id, name, default_action, allow_domains, deny_domains,
    allow_cidrs, deny_cidrs, allowed_ports, deny_private_ips,
    created_at_ns, updated_at_ns;

-- name: DeletePolicy :execrows
DELETE FROM egress.policies
WHERE id = $1;

-- name: BindPolicySecret :exec
INSERT INTO egress.policy_secrets (policy_id, secret_id, created_at_ns)
VALUES ($1, $2, $3)
ON CONFLICT (policy_id, secret_id) DO NOTHING;

-- name: UnbindPolicySecret :execrows
DELETE FROM egress.policy_secrets
WHERE policy_id = $1 AND secret_id = $2;

-- name: DeletePolicySecretsByPolicy :exec
DELETE FROM egress.policy_secrets
WHERE policy_id = $1;

-- name: ListPolicySecretIDs :many
SELECT secret_id
FROM egress.policy_secrets
WHERE policy_id = $1
ORDER BY secret_id ASC;

-- name: ListPolicySecrets :many
SELECT s.id, s.name, s.placeholder, s.ciphertext, s.nonce,
    s.allowed_hosts, s.header_names, s.created_at_ns, s.updated_at_ns
FROM egress.secrets s
JOIN egress.policy_secrets ps ON ps.secret_id = s.id
WHERE ps.policy_id = $1
ORDER BY s.created_at_ns ASC, s.id ASC;
