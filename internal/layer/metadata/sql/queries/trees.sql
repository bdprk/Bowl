-- name: LookupInodeID :one
WITH RECURSIVE walk AS (
    SELECT
        n.level,
        n.children[(((sqlc.arg(ino)::BIGINT >> (n.level::INT * 6)) & 63) + 1)::INT] AS next_id
    FROM layer.inode_tree_nodes n
    WHERE n.id = sqlc.arg(root_id)::BIGINT
      AND sqlc.arg(ino)::BIGINT > 0
      AND (n.level = 10 OR (sqlc.arg(ino)::BIGINT >> ((n.level::INT + 1) * 6)) = 0)
    UNION ALL
    SELECT
        n.level,
        n.children[(((sqlc.arg(ino)::BIGINT >> (n.level::INT * 6)) & 63) + 1)::INT] AS next_id
    FROM walk w
    JOIN layer.inode_tree_nodes n ON n.id = w.next_id
    WHERE w.level > 0 AND w.next_id > 0
)
SELECT COALESCE((SELECT w.next_id FROM walk w WHERE w.level = 0), 0)::BIGINT AS inode_id;

-- name: GetInodeTreeNode :one
SELECT id, ref_count, level, children
FROM layer.inode_tree_nodes
WHERE id = $1;

-- name: GetInodeTreeNodeForUpdate :one
SELECT id, ref_count, level, children
FROM layer.inode_tree_nodes
WHERE id = $1
FOR UPDATE;

-- name: InsertInodeTreeNode :one
INSERT INTO layer.inode_tree_nodes (
    ref_count, level, children
) VALUES (
    $1, $2, $3
)
RETURNING id, ref_count, level, children;

-- name: UpdateInodeTreeNodeChildren :exec
UPDATE layer.inode_tree_nodes
SET children = $2
WHERE id = $1;

-- name: IncInodeTreeNodeRefs :exec
WITH input AS (
    SELECT k.id, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(ids)::BIGINT[]) WITH ORDINALITY AS k(id, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.id
),
locked AS MATERIALIZED (
    SELECT n.id, i.delta
    FROM layer.inode_tree_nodes n
    JOIN input i ON i.id = n.id
    ORDER BY n.id ASC
    FOR UPDATE OF n
)
UPDATE layer.inode_tree_nodes n
SET ref_count = n.ref_count + l.delta
FROM locked l
WHERE n.id = l.id;

-- name: DecInodeTreeNodeRefs :many
WITH input AS (
    SELECT k.id, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(ids)::BIGINT[]) WITH ORDINALITY AS k(id, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.id
),
locked AS MATERIALIZED (
    SELECT n.id, n.ref_count, i.delta
    FROM layer.inode_tree_nodes n
    JOIN input i ON i.id = n.id
    ORDER BY n.id ASC
    FOR UPDATE OF n
),
updated AS (
    UPDATE layer.inode_tree_nodes n
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE n.id = l.id AND l.ref_count > l.delta
    RETURNING n.id
),
deleted AS (
    DELETE FROM layer.inode_tree_nodes n
    USING locked l
    WHERE n.id = l.id AND l.ref_count <= l.delta
    RETURNING n.id, n.level, n.children
)
SELECT id, level, children
FROM deleted
ORDER BY id ASC;

-- name: GetDirNode :one
SELECT id, ref_count, level, children, entries
FROM layer.dir_nodes
WHERE id = $1;

-- name: GetDirNodeForUpdate :one
SELECT id, ref_count, level, children, entries
FROM layer.dir_nodes
WHERE id = $1
FOR UPDATE;

-- name: InsertDirNode :one
INSERT INTO layer.dir_nodes (
    ref_count, level, children, entries
) VALUES (
    $1, $2, $3, $4
)
RETURNING id, ref_count, level, children, entries;

-- name: UpdateDirNodeLeaf :exec
UPDATE layer.dir_nodes
SET level = 0, children = NULL, entries = $2
WHERE id = $1;

-- name: UpdateDirNodeInternal :exec
UPDATE layer.dir_nodes
SET level = $2, children = $3, entries = NULL
WHERE id = $1;

-- name: IncDirNodeRefs :exec
WITH input AS (
    SELECT k.id, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(ids)::BIGINT[]) WITH ORDINALITY AS k(id, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.id
),
locked AS MATERIALIZED (
    SELECT n.id, i.delta
    FROM layer.dir_nodes n
    JOIN input i ON i.id = n.id
    ORDER BY n.id ASC
    FOR UPDATE OF n
)
UPDATE layer.dir_nodes n
SET ref_count = n.ref_count + l.delta
FROM locked l
WHERE n.id = l.id;

-- name: DecDirNodeRefs :many
WITH input AS (
    SELECT k.id, SUM(d.delta)::BIGINT AS delta
    FROM unnest(sqlc.arg(ids)::BIGINT[]) WITH ORDINALITY AS k(id, ord)
    JOIN unnest(sqlc.arg(deltas)::BIGINT[]) WITH ORDINALITY AS d(delta, ord)
      ON k.ord = d.ord
    WHERE d.delta > 0
    GROUP BY k.id
),
locked AS MATERIALIZED (
    SELECT n.id, n.ref_count, i.delta
    FROM layer.dir_nodes n
    JOIN input i ON i.id = n.id
    ORDER BY n.id ASC
    FOR UPDATE OF n
),
updated AS (
    UPDATE layer.dir_nodes n
    SET ref_count = l.ref_count - l.delta
    FROM locked l
    WHERE n.id = l.id AND l.ref_count > l.delta
    RETURNING n.id
),
deleted AS (
    DELETE FROM layer.dir_nodes n
    USING locked l
    WHERE n.id = l.id AND l.ref_count <= l.delta
    RETURNING n.id, n.level, n.children
)
SELECT id, level, children
FROM deleted
ORDER BY id ASC;

-- name: CollectDirLeafEntries :many
WITH RECURSIVE walk AS (
    SELECT id, level, children, entries
    FROM layer.dir_nodes
    WHERE id = sqlc.arg(root_id)::BIGINT
    UNION ALL
    SELECT child.id, child.level, child.children, child.entries
    FROM walk w
    CROSS JOIN LATERAL unnest(w.children) AS cid(child_id)
    JOIN layer.dir_nodes child ON child.id = cid.child_id
    WHERE w.level > 0 AND cid.child_id > 0
)
SELECT entries
FROM walk
WHERE level = 0 AND entries IS NOT NULL;

-- name: ListInodeTreeInodeIDs :many
WITH RECURSIVE walk AS (
    SELECT id, level, children
    FROM layer.inode_tree_nodes
    WHERE id = sqlc.arg(root_id)::BIGINT
    UNION ALL
    SELECT child.id, child.level, child.children
    FROM walk w
    CROSS JOIN LATERAL unnest(w.children) AS cid(child_id)
    JOIN layer.inode_tree_nodes child ON child.id = cid.child_id
    WHERE w.level > 0 AND cid.child_id > 0
)
SELECT leaf.inode_id::BIGINT AS inode_id
FROM walk w
CROSS JOIN LATERAL unnest(w.children) AS leaf(inode_id)
WHERE w.level = 0 AND leaf.inode_id > 0
ORDER BY inode_id ASC;

-- name: CollectDirLeafEntriesBatch :many
WITH RECURSIVE walk AS (
    SELECT n.id AS origin_root_id, n.id, n.level, n.children, n.entries
    FROM layer.dir_nodes n
    JOIN (
        SELECT DISTINCT r.root_id
        FROM unnest(sqlc.arg(root_ids)::BIGINT[]) AS r(root_id)
        WHERE r.root_id > 0
    ) roots ON roots.root_id = n.id
    UNION ALL
    SELECT w.origin_root_id, child.id, child.level, child.children, child.entries
    FROM walk w
    CROSS JOIN LATERAL unnest(w.children) AS cid(child_id)
    JOIN layer.dir_nodes child ON child.id = cid.child_id
    WHERE w.level > 0 AND cid.child_id > 0
)
SELECT origin_root_id::BIGINT AS origin_root_id, entries
FROM walk
WHERE level = 0 AND entries IS NOT NULL;
