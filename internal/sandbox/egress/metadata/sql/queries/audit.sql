-- name: InsertAuditEvent :one
INSERT INTO egress.audit_events (
    sandbox_id, policy_id, protocol, method, host, port,
    resolved_ip, path, decision, reason, status_code,
    secret_injected, secret_ids, bytes_sent, bytes_received,
    duration_ms, created_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10, $11,
    $12, $13, $14, $15,
    $16, $17
)
RETURNING id, sandbox_id, policy_id, protocol, method, host, port,
    resolved_ip, path, decision, reason, status_code,
    secret_injected, secret_ids, bytes_sent, bytes_received,
    duration_ms, created_at_ns;

-- name: ListAuditEvents :many
SELECT id, sandbox_id, policy_id, protocol, method, host, port,
    resolved_ip, path, decision, reason, status_code,
    secret_injected, secret_ids, bytes_sent, bytes_received,
    duration_ms, created_at_ns
FROM egress.audit_events
WHERE (sqlc.arg(sandbox_id)::text = '' OR sandbox_id = sqlc.arg(sandbox_id)::text)
  AND (sqlc.arg(decision)::text = '' OR decision = sqlc.arg(decision)::text)
ORDER BY id DESC
LIMIT sqlc.arg(row_limit)::int OFFSET sqlc.arg(row_offset)::int;
