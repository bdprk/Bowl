-- name: InsertTask :one
INSERT INTO task.tasks (
    id, module, kind, dedupe_key, depends_on_task_id, depends_on_mode,
    status, payload, last_error, attempt, max_attempts, worker_id,
    lease_expires_at_ns, next_run_at_ns, created_at_ns, updated_at_ns,
    started_at_ns, finished_at_ns
) VALUES (
    sqlc.arg(id),
    sqlc.arg(module),
    sqlc.arg(kind),
    NULLIF(sqlc.arg(dedupe_key)::text, ''),
    NULLIF(sqlc.arg(depends_on_task_id)::text, ''),
    sqlc.arg(depends_on_mode),
    'pending',
    sqlc.arg(payload),
    '',
    0,
    sqlc.arg(max_attempts),
    '',
    0,
    sqlc.arg(next_run_at_ns),
    sqlc.arg(created_at_ns),
    sqlc.arg(updated_at_ns),
    0,
    0
)
ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND status IN ('pending', 'processing') DO NOTHING
RETURNING
    id, module, kind, dedupe_key, depends_on_task_id, depends_on_mode,
    status, payload, result, last_error, attempt, max_attempts, worker_id,
    lease_expires_at_ns, next_run_at_ns, created_at_ns, updated_at_ns,
    started_at_ns, finished_at_ns;

-- name: GetTaskByActiveDedupeKey :one
SELECT
    id, module, kind, dedupe_key, depends_on_task_id, depends_on_mode,
    status, payload, result, last_error, attempt, max_attempts, worker_id,
    lease_expires_at_ns, next_run_at_ns, created_at_ns, updated_at_ns,
    started_at_ns, finished_at_ns
FROM task.tasks
WHERE dedupe_key = $1
  AND status IN ('pending', 'processing');

-- name: GetTask :one
SELECT
    id, module, kind, dedupe_key, depends_on_task_id, depends_on_mode,
    status, payload, result, last_error, attempt, max_attempts, worker_id,
    lease_expires_at_ns, next_run_at_ns, created_at_ns, updated_at_ns,
    started_at_ns, finished_at_ns
FROM task.tasks
WHERE id = $1;

-- name: GetTaskForUpdate :one
SELECT
    id, module, kind, dedupe_key, depends_on_task_id, depends_on_mode,
    status, payload, result, last_error, attempt, max_attempts, worker_id,
    lease_expires_at_ns, next_run_at_ns, created_at_ns, updated_at_ns,
    started_at_ns, finished_at_ns
FROM task.tasks
WHERE id = $1
FOR UPDATE;

-- name: ListTasks :many
SELECT
    id, module, kind, dedupe_key, depends_on_task_id, depends_on_mode,
    status, payload, result, last_error, attempt, max_attempts, worker_id,
    lease_expires_at_ns, next_run_at_ns, created_at_ns, updated_at_ns,
    started_at_ns, finished_at_ns
FROM task.tasks
WHERE (sqlc.arg(module)::text = '' OR module = sqlc.arg(module)::text)
  AND (sqlc.arg(kind)::text = '' OR kind = sqlc.arg(kind)::text)
  AND (sqlc.arg(status)::text = '' OR status = sqlc.arg(status)::text)
ORDER BY created_at_ns DESC, id DESC
LIMIT sqlc.arg(limit_count)::int
OFFSET sqlc.arg(offset_count)::int;

-- name: CancelPendingTasks :many
WITH target AS (
    SELECT id, status
    FROM task.tasks
    WHERE id = ANY(sqlc.arg(ids)::text[])
    ORDER BY id ASC
    FOR UPDATE
),
updated AS (
    UPDATE task.tasks t
    SET
        status = 'success',
        result = sqlc.arg(result),
        next_run_at_ns = 0,
        updated_at_ns = sqlc.arg(now_ns),
        finished_at_ns = sqlc.arg(now_ns)
    FROM target tgt
    WHERE t.id = tgt.id
      AND tgt.status = 'pending'
    RETURNING t.id, t.attempt, t.status
)
SELECT
    tgt.id,
    COALESCE(u.status, tgt.status)::text AS status,
    (u.id IS NOT NULL)::boolean AS canceled,
    COALESCE(u.attempt, 0)::int AS attempt
FROM target tgt
LEFT JOIN updated u ON u.id = tgt.id
ORDER BY tgt.id ASC;

-- name: ClaimNextTask :one
WITH handlers AS (
    SELECT m.module, k.kind
    FROM unnest(sqlc.arg(modules)::text[]) WITH ORDINALITY AS m(module, ord)
    JOIN unnest(sqlc.arg(kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
      ON m.ord = k.ord
),
candidate AS (
    SELECT t.id
    FROM task.tasks t
    WHERE t.status = 'pending'
      AND t.next_run_at_ns <= sqlc.arg(now_ns)
      AND EXISTS (
          SELECT 1
          FROM handlers h
          WHERE h.module = t.module
            AND h.kind = t.kind
      )
      AND (
          t.depends_on_task_id IS NULL
          OR (
              t.depends_on_mode = 'success'
              AND EXISTS (
                  SELECT 1
                  FROM task.tasks p
                  WHERE p.id = t.depends_on_task_id
                    AND p.status = 'success'
              )
          )
          OR (
              t.depends_on_mode = 'terminal'
              AND EXISTS (
                  SELECT 1
                  FROM task.tasks p
                  WHERE p.id = t.depends_on_task_id
                    AND p.status IN ('success', 'failed')
              )
          )
      )
    ORDER BY t.next_run_at_ns ASC, t.created_at_ns ASC, t.id ASC
    LIMIT 1
    FOR UPDATE OF t SKIP LOCKED
)
UPDATE task.tasks t
SET
    status = 'processing',
    attempt = t.attempt + 1,
    worker_id = sqlc.arg(worker_id),
    lease_expires_at_ns = sqlc.arg(lease_expires_at_ns),
    updated_at_ns = sqlc.arg(now_ns),
    started_at_ns = CASE WHEN t.started_at_ns = 0 THEN sqlc.arg(now_ns) ELSE t.started_at_ns END
FROM candidate c
WHERE t.id = c.id
RETURNING
    t.id, t.module, t.kind, t.dedupe_key, t.depends_on_task_id, t.depends_on_mode,
    t.status, t.payload, t.result, t.last_error, t.attempt, t.max_attempts, t.worker_id,
    t.lease_expires_at_ns, t.next_run_at_ns, t.created_at_ns, t.updated_at_ns,
    t.started_at_ns, t.finished_at_ns;

-- name: ExtendTaskLease :execrows
UPDATE task.tasks
SET
    lease_expires_at_ns = sqlc.arg(lease_expires_at_ns),
    updated_at_ns = sqlc.arg(now_ns)
WHERE id = sqlc.arg(id)
  AND status = 'processing'
  AND worker_id = sqlc.arg(worker_id)
  AND attempt = sqlc.arg(attempt);

-- name: MarkTaskSuccess :execrows
UPDATE task.tasks
SET
    status = 'success',
    result = sqlc.arg(result),
    last_error = '',
    worker_id = '',
    lease_expires_at_ns = 0,
    next_run_at_ns = 0,
    updated_at_ns = sqlc.arg(now_ns),
    finished_at_ns = sqlc.arg(now_ns)
WHERE id = sqlc.arg(id)
  AND status = 'processing'
  AND worker_id = sqlc.arg(worker_id)
  AND attempt = sqlc.arg(attempt);

-- name: MarkTaskRetryPending :execrows
UPDATE task.tasks
SET
    status = 'pending',
    last_error = sqlc.arg(last_error),
    worker_id = '',
    lease_expires_at_ns = 0,
    next_run_at_ns = sqlc.arg(next_run_at_ns),
    updated_at_ns = sqlc.arg(now_ns)
WHERE id = sqlc.arg(id)
  AND status = 'processing'
  AND worker_id = sqlc.arg(worker_id)
  AND attempt = sqlc.arg(attempt);

-- name: MarkTaskFailed :execrows
UPDATE task.tasks
SET
    status = 'failed',
    last_error = sqlc.arg(last_error),
    worker_id = '',
    lease_expires_at_ns = 0,
    next_run_at_ns = 0,
    updated_at_ns = sqlc.arg(now_ns),
    finished_at_ns = sqlc.arg(now_ns)
WHERE id = sqlc.arg(id)
  AND status = 'processing'
  AND worker_id = sqlc.arg(worker_id)
  AND attempt = sqlc.arg(attempt);

-- name: ReclaimExpiredRetryableTasks :many
WITH handlers AS (
    SELECT m.module, k.kind
    FROM unnest(sqlc.arg(modules)::text[]) WITH ORDINALITY AS m(module, ord)
    JOIN unnest(sqlc.arg(kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
      ON m.ord = k.ord
),
expired AS (
    SELECT t.id, t.worker_id AS prev_worker_id
    FROM task.tasks t
    WHERE t.status = 'processing'
      AND t.lease_expires_at_ns <= sqlc.arg(now_ns)
      AND t.attempt < t.max_attempts
      AND EXISTS (
          SELECT 1
          FROM handlers h
          WHERE h.module = t.module
            AND h.kind = t.kind
      )
    ORDER BY t.lease_expires_at_ns ASC, t.id ASC
    LIMIT sqlc.arg(max_count)::int
    FOR UPDATE OF t SKIP LOCKED
)
UPDATE task.tasks t
SET
    status = 'pending',
    last_error = CASE
        WHEN t.last_error = '' THEN 'lease expired'
        ELSE t.last_error
    END,
    worker_id = '',
    lease_expires_at_ns = 0,
    next_run_at_ns = sqlc.arg(now_ns),
    updated_at_ns = sqlc.arg(now_ns)
FROM expired e
WHERE t.id = e.id
RETURNING t.id, t.attempt, e.prev_worker_id;

-- name: ClaimExpiredTerminalTasks :many
WITH handlers AS (
    SELECT m.module, k.kind
    FROM unnest(sqlc.arg(modules)::text[]) WITH ORDINALITY AS m(module, ord)
    JOIN unnest(sqlc.arg(kinds)::text[]) WITH ORDINALITY AS k(kind, ord)
      ON m.ord = k.ord
),
expired AS (
    SELECT t.id
    FROM task.tasks t
    WHERE t.status = 'processing'
      AND t.lease_expires_at_ns <= sqlc.arg(now_ns)
      AND t.attempt >= t.max_attempts
      AND EXISTS (
          SELECT 1
          FROM handlers h
          WHERE h.module = t.module
            AND h.kind = t.kind
      )
    ORDER BY t.lease_expires_at_ns ASC, t.id ASC
    LIMIT sqlc.arg(max_count)::int
    FOR UPDATE OF t SKIP LOCKED
)
UPDATE task.tasks t
SET
    worker_id = sqlc.arg(reclaimer_id),
    lease_expires_at_ns = sqlc.arg(lease_expires_at_ns),
    last_error = CASE
        WHEN t.last_error = '' THEN 'lease expired after max attempts'
        ELSE t.last_error
    END,
    updated_at_ns = sqlc.arg(now_ns)
FROM expired e
WHERE t.id = e.id
RETURNING
    t.id, t.module, t.kind, t.dedupe_key, t.depends_on_task_id, t.depends_on_mode,
    t.status, t.payload, t.result, t.last_error, t.attempt, t.max_attempts, t.worker_id,
    t.lease_expires_at_ns, t.next_run_at_ns, t.created_at_ns, t.updated_at_ns,
    t.started_at_ns, t.finished_at_ns;

-- name: ResetTaskForRetry :one
UPDATE task.tasks
SET
    status = 'pending',
    depends_on_task_id = CASE
        WHEN sqlc.arg(bypass_dependency)::boolean THEN NULL
        ELSE depends_on_task_id
    END,
    result = CASE
        WHEN status = 'failed' THEN NULL
        ELSE result
    END,
    last_error = CASE
        WHEN status = 'failed' THEN ''
        ELSE last_error
    END,
    attempt = CASE
        WHEN sqlc.arg(reset_attempts)::boolean THEN 0
        ELSE attempt
    END,
    max_attempts = CASE
        WHEN sqlc.arg(reset_attempts)::boolean THEN max_attempts
        WHEN status = 'failed' THEN GREATEST(max_attempts, attempt + 1)
        ELSE max_attempts
    END,
    worker_id = '',
    lease_expires_at_ns = 0,
    next_run_at_ns = 0,
    updated_at_ns = sqlc.arg(now_ns),
    started_at_ns = CASE
        WHEN status = 'failed' THEN 0
        ELSE started_at_ns
    END,
    finished_at_ns = CASE
        WHEN status = 'failed' THEN 0
        ELSE finished_at_ns
    END
WHERE id = sqlc.arg(id)
  AND (
      status = 'failed'
      OR (
          sqlc.arg(bypass_dependency)::boolean
          AND status = 'pending'
          AND depends_on_task_id IS NOT NULL
      )
  )
RETURNING
    id, module, kind, dedupe_key, depends_on_task_id, depends_on_mode,
    status, payload, result, last_error, attempt, max_attempts, worker_id,
    lease_expires_at_ns, next_run_at_ns, created_at_ns, updated_at_ns,
    started_at_ns, finished_at_ns;

-- name: InsertTaskLog :one
INSERT INTO task.task_logs (
    task_id, attempt, status, worker_id, message, detail, duration_ms, created_at_ns
) VALUES (
    sqlc.arg(task_id),
    sqlc.arg(attempt),
    sqlc.arg(status),
    sqlc.arg(worker_id),
    sqlc.arg(message),
    sqlc.arg(detail),
    sqlc.arg(duration_ms),
    sqlc.arg(created_at_ns)
)
RETURNING
    id, task_id, attempt, status, worker_id, message, detail, duration_ms, created_at_ns;

-- name: ListTaskLogs :many
SELECT
    id, task_id, attempt, status, worker_id, message, detail, duration_ms, created_at_ns
FROM task.task_logs
WHERE task_id = sqlc.arg(task_id)
ORDER BY id DESC
LIMIT sqlc.arg(limit_count)::int;

-- name: NotifyTaskReady :exec
SELECT pg_notify('bowl_task_ready', sqlc.arg(payload)::text);
