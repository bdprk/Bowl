-- name: InsertSandbox :one
INSERT INTO sandbox.sandboxes (
    id, status, volume_id, branch, base_commit_id, base_layer_id,
    mount_id, read_only, vcpu_count, mem_size_mib, egress_policy_id,
    exposed_ports, ingress_public, ingress_max_conns, ingress_max_bytes_per_sec,
    work_dir, vhost_socket, created_at_ns, stopped_at_ns
) VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10, $11,
    $12, $13, $14, $15,
    $16, $17, $18, $19
)
RETURNING id, status, volume_id, branch, base_commit_id, base_layer_id,
    mount_id, read_only, vcpu_count, mem_size_mib, egress_policy_id,
    exposed_ports, ingress_public, ingress_max_conns, ingress_max_bytes_per_sec,
    work_dir, vhost_socket, created_at_ns, stopped_at_ns;

-- name: GetSandbox :one
SELECT id, status, volume_id, branch, base_commit_id, base_layer_id,
    mount_id, read_only, vcpu_count, mem_size_mib, egress_policy_id,
    exposed_ports, ingress_public, ingress_max_conns, ingress_max_bytes_per_sec,
    work_dir, vhost_socket, created_at_ns, stopped_at_ns
FROM sandbox.sandboxes
WHERE id = $1;

-- name: ListSandboxes :many
SELECT id, status, volume_id, branch, base_commit_id, base_layer_id,
    mount_id, read_only, vcpu_count, mem_size_mib, egress_policy_id,
    exposed_ports, ingress_public, ingress_max_conns, ingress_max_bytes_per_sec,
    work_dir, vhost_socket, created_at_ns, stopped_at_ns
FROM sandbox.sandboxes
WHERE (sqlc.arg(include_stopped)::boolean OR status = 'running')
ORDER BY created_at_ns DESC, id ASC;

-- name: MarkSandboxStopped :execrows
UPDATE sandbox.sandboxes
SET status = 'stopped',
    stopped_at_ns = $2
WHERE id = $1 AND status = 'running';

-- name: ReconcileRunningSandboxes :execrows
UPDATE sandbox.sandboxes
SET status = 'stopped',
    stopped_at_ns = $1
WHERE status = 'running';

-- name: DeleteSandbox :execrows
DELETE FROM sandbox.sandboxes
WHERE id = $1;
