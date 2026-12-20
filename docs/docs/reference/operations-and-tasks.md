---
title: 运维与后台任务
---

# 运维与后台任务

本文说明 `bowld` 在生产与日常运维中的关键行为、存储布局、垃圾回收范围以及 `bowl task` 的真实职责边界。部署参数与前置依赖请参阅 [部署与配置](../deployment.md)。

## 后台任务（`task`）

:::info 区分 `task` 与 `sandbox exec`

`bowl task` 查看的是控制面调度器（`control.Scheduler`，内部 `control/task`）管理的**内部异步作业队列**（存储在 PostgreSQL 中，由 `bowld` 内的 worker 执行），例如由控制面注册并执行的卷提交缓存构建（`build_layer_cache`）与层回收（`reclaim_layer`）任务。`volume` 与任务队列保持解耦，仅通过事务 Outbox 发出任务请求。它**不是**沙箱内的命令执行器，不包含 `stdout`/`stderr`、Shell 退出码或任务级超时参数。

:::

### 任务状态机

每个任务处于以下 4 种状态之一：

```text
pending --> processing --> success
                |
                +--> failed  (可手动 retry)
```

默认最大尝试次数为 `3`（`DefaultMaxAttempts`），重试采用指数退避；部分不可重试错误会直接进入 `failed`。调度器的并发数、轮询间隔、租约 TTL、回收周期与退避上下界均可通过 `bowl.yaml` 的 `task.*` 字段（或对应 `BOWL_TASK_*` 环境变量与 CLI flag）调整，详见 [部署与配置](../deployment.md)。

### 常用运维命令

```bash
# 查看失败任务
bowl task ls --status failed

# 查看任务详情（包含 module、kind、attempt、last_error 与依赖关系）
bowl task inspect <task-id>

# 查看任务生命周期日志（记录 enqueued、claimed、succeeded/retry/failed 与耗时）
bowl task logs <task-id> --limit 50

# 重试失败任务，并重置尝试计数
bowl task retry <task-id> --reset-attempts
```

若卷提交长期停留在 `processing` 或变为 `failed`，也可直接对提交执行：

```bash
bowl volume wait <vol-id> <commit-id>
bowl volume retry-cache <vol-id> <commit-id> --reset-attempts
```

`--bypass-dependency` 仅在明确确认上游依赖可跳过时使用。

---

## 健康检查与垃圾回收

### 健康检查

```bash
bowl health
```

返回当前驱动（`firecracker` 或 `mock`）、数据库连通性、`egress`/`ingress` 是否启用以及 `sandbox_domain`。数据库探活失败时，`GET /v1/health` 返回 HTTP `503`。

### 垃圾回收（`bowl gc`）

```bash
bowl gc
```

:::warning 当前实现范围说明

尽管命令描述为 “coordinated garbage collection”，当前版本中 `POST /v1/gc`（`bowl gc`）**仅调用镜像存储的 `Prune`**（清理未被引用的镜像及其层），返回 `deleted_images` 与 `deleted_layer_ids`。它不会额外触发其他模块的全量孤儿对象扫描；卷与提交的层回收由删除/重置操作自动调度。

:::

---

## 进程重启与挂载租约行为

重启 `bowld` 或运维活跃挂载时需要了解以下持久化与并发边界：

1. **运行中沙箱不跨重启存活**：`bowld` 启动时会将数据库中所有遗留的 `running` 沙箱记录标记为 `stopped`，不会重新接管已有 microVM。
2. **未过期的 FUSE 挂载租约支持按需恢复**：与沙箱不同，PostgreSQL 中仍处于 TTL 有效期内的 `holder_kind = fuse` 挂载租约不会在 `bowld` 重启时被强行清空；后续 FUSE 文件操作到达时，`bowld` 会自动从 PostgreSQL 重建 `FuseMount` 会话（重新解析 `--subpath`、为 `rw` 挂载重开共享 `*Upper` 并恢复子树边界允许表）。已过期的租约则会被自动驱逐并关闭。
3. **挂载租约与提交/缓存任务交互**：活跃的 `rw` 挂载（`sandbox` 或 `fuse`）会阻止在线 `bowl volume commit`、`merge`、`fs write`/`rm`（返回 `409 mount_active`）。FUSE `rw` 挂载释放租约后，未提交写入保留在分支 `Upper` 层中；显式执行 `bowl volume commit` 后才会生成新提交并投递异步 `volume/build_layer_cache` 后台任务。
4. **入站路由表仅驻留内存**：当前 `bowld` 使用内存路由存储（`MemoryRouteStore`），重启后原有入站路由不会从数据库恢复。
5. **后台任务可续跑**：PostgreSQL 中的 `pending` 任务与到期租约会在 `bowld` 启动后由任务执行器继续认领处理。
6. **未提交的沙箱写入不会在 `rm` 时自动提交**：销毁沙箱前若需保留状态，请先执行 `bowl sandbox commit <id>`。

---

## 存储与数据目录运维

Bowl 仅依赖两类存储，没有外部对象存储或缓存中间件：

- **PostgreSQL**：保存镜像目录、卷/分支/提交/标签元数据、活跃挂载租约（含 `holder_kind` 与 `subpath`）、沙箱状态、加密后的出站密钥、出站审计事件、后台任务及任务日志。
- **本地 `--data-dir`**（可通过 `volume.block_data_dir` 与 `sandbox.work_dir` 单独指定子目录路径）：
  - `objects/`：内容寻址的不可变对象分片（本地文件系统）。
  - `blocks/`：卷块设备缓存与未提交分支 `.delta` 文件（包括 `image-cache/` 与 `branch-deltas/`）。
  - `egress.key`：仅在 `mock` 驱动且未指定 `--egress-master-key` 时自动生成（权限 `0600`）。

:::note 备份与迁移提示

备份或迁移实例时，需**同时**保留 PostgreSQL 数据库与本地 `--data-dir` 目录；仅备份其中之一会导致元数据与对象数据不一致。

:::

## 日志保留与容量管理

:::warning 无自动过期清理

当前版本对以下表**没有**内置的自动保留/清理任务：

- 出站审计事件（`egress audit` 查询的数据）
- 后台任务记录与任务日志（`task ls` / `task logs` 查询的数据）

长期高负载运行时，请结合 PostgreSQL 运维策略定期归档或清理历史记录，并关注 `--data-dir` 的磁盘使用率。

:::
