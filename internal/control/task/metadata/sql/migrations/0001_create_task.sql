CREATE SCHEMA IF NOT EXISTS task;

CREATE TABLE task.tasks (
    id TEXT PRIMARY KEY,
    module TEXT NOT NULL,
    kind TEXT NOT NULL,
    dedupe_key TEXT,
    depends_on_task_id TEXT REFERENCES task.tasks(id) ON DELETE SET NULL,
    depends_on_mode TEXT NOT NULL DEFAULT 'success'
        CHECK (depends_on_mode IN ('success', 'terminal')),
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'failed', 'success')),
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    result JSONB,
    last_error TEXT NOT NULL DEFAULT '',
    attempt INT NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts INT NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    worker_id TEXT NOT NULL DEFAULT '',
    lease_expires_at_ns BIGINT NOT NULL DEFAULT 0,
    next_run_at_ns BIGINT NOT NULL DEFAULT 0,
    created_at_ns BIGINT NOT NULL,
    updated_at_ns BIGINT NOT NULL,
    started_at_ns BIGINT NOT NULL DEFAULT 0,
    finished_at_ns BIGINT NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX task_tasks_active_dedupe_idx
    ON task.tasks (dedupe_key)
    WHERE dedupe_key IS NOT NULL AND status IN ('pending', 'processing');

CREATE INDEX task_tasks_claim_idx
    ON task.tasks (status, next_run_at_ns, created_at_ns)
    WHERE status = 'pending';

CREATE INDEX task_tasks_lease_idx
    ON task.tasks (lease_expires_at_ns)
    WHERE status = 'processing';

CREATE INDEX task_tasks_module_status_idx
    ON task.tasks (module, status, created_at_ns DESC);

CREATE TABLE task.task_logs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES task.tasks(id) ON DELETE CASCADE,
    attempt INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'failed', 'success')),
    worker_id TEXT NOT NULL DEFAULT '',
    message TEXT NOT NULL DEFAULT '',
    detail JSONB,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    created_at_ns BIGINT NOT NULL
);

CREATE INDEX task_task_logs_task_id_idx
    ON task.task_logs (task_id, id DESC);
