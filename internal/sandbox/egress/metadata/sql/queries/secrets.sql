-- name: InsertSecret :one
INSERT INTO egress.secrets (
    id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9
)
RETURNING id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns;

-- name: GetSecret :one
SELECT id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns
FROM egress.secrets
WHERE id = $1;

-- name: GetSecretForUpdate :one
SELECT id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns
FROM egress.secrets
WHERE id = $1
FOR UPDATE;

-- name: ListSecrets :many
SELECT id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns
FROM egress.secrets
ORDER BY created_at_ns ASC, id ASC;

-- name: UpdateSecret :one
UPDATE egress.secrets
SET name = $2,
    placeholder = $3,
    ciphertext = $4,
    nonce = $5,
    allowed_hosts = $6,
    header_names = $7,
    updated_at_ns = $8
WHERE id = $1
RETURNING id, name, placeholder, ciphertext, nonce,
    allowed_hosts, header_names, created_at_ns, updated_at_ns;

-- name: DeleteSecret :execrows
DELETE FROM egress.secrets
WHERE id = $1;
