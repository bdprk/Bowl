---
solution_key: mount-stale-split-brain-and-recovery-deadlock__opt2
insight_key: mount-stale-split-brain-and-recovery-deadlock
title: 放行 STALE 覆盖与本机探针合并展示，收窄多硬链解链写回边界
option_rank: 2
value: Medium
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Mount-POSIX.md
---

# 放行 STALE 覆盖与本机探针合并展示，收窄多硬链解链写回边界

## Summary & Tradeoffs

备选低风险方案：不向 layer/git/volume/control 四层扩张 Inode 寻址 API，也不改动 control.ForceCloseSession -> CLOSED 状态机；改为在重挂时自动覆盖同路径旧 STALE、由无状态本机探针合并展示被强踢后滞留的本地 STALE 挂点，并将 HP-MNT-7 多硬链解链写回收窄至客户端已追踪的同挂载硬链路径（历史预置/跨 subpath 硬链延至 v2）。改动小且零存储引擎扩张，但放弃了历史镜像硬链在解链后的完整 POSIX 写回兼容，故排第二。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，零下层存储引擎接口扩张，不新增模块依赖边）

### 目标 Architecture 文档（附当前快照 revision_id）
- `Happy-Paths/Mount-POSIX.md` (Architecture/Happy-Paths/Mount-POSIX.md, rev 24)
- `Client/mount.md` (Architecture/Modules/Client/mount.md, rev 23)
- `Client/Bowl-CLI.md` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)
- `Server/control.md` (Architecture/Modules/Server/control.md, rev 46)

## 逐文档精确修订清单

### 1. `Server/control.md` (rev 46) — 仅调整重挂覆盖与幂等性，保持 `ForceCloseSession -> CLOSED` 与纯路径 API
- **Intention 1 (`OpenWriteSession` / `OpenReadSession`)**：将 `ErrMountPathInUse` 收窄为仅拦截同 `(ClientID, MountPath)` 的未过期 `ACTIVE` 挂点，自动归档同路径遗留 `STALE` 会话为 `CLOSED`，打通崩溃/`ENOTCONN` 后的重挂恢复。
- **Intention 1 (`ForceCloseSession` / `CloseSession`)**：维持 `ForceCloseSession` 将 `Kind=="mount"` 会话置为 `CLOSED`（`LastErr="force closed"`）的现有语义，补充明确 `CloseSession` 与 `ForceCloseSession` 对已 `CLOSED` 会话均幂等返回 `nil`。
- **Intention 2 (`GuardedVolumeOps`)**：保持纯 `path string` 窄接口不变，不引入 Inode 寻址原语。

### 2. `Client/mount.md` (rev 23) — 新增无状态本机挂点探针并收窄 `open-unlinked` 边界
- **Intention 1 (`MountLifecycle`)**：新增无状态只读接口 `ProbeLocalMounts() ([]MountAttachment, error)`（遍历本机每挂点独立控制端点探测当前存活的本地挂点进程与状态，不引入全局常驻守护进程或缓存文件），供 `bowl mounts` 与 `control.ListSessions` 结果合并去重，确保被 `session kick` 置为 `CLOSED` 后仍滞留本机 Fail-Closed `STALE` 的挂点持续可见并可经 `bowl umount -` 清理。
- **Shared Core Types & `Detach`**：移除 `MountAttachment.MountID`，补齐 `MountSpec` 默认分支（`DefaultBranch`）与默认 `LeaseTTL`（`60s`）；`Detach` 在无本地挂点时同样经 `ResolveClientMount` 归档服务端同路径 `STALE` 幽灵记录，并从 `Detach` 错误集移除 `ErrSandboxRunning`。
- **Intention 3 (`Native OS POSIX Surface`)**：
  - `open-unlinked`：明确 v1 客户端仅对“本挂载会话内已知的剩余硬链路径（如本挂载内 `ln` 创建或曾 `stat`/`readdir` 发现的同挂载路径）”重定向路径写回 `control`；若已打开文件的其他硬链从未被本挂载访问或位于 `--subpath` 之外，解链原路径后写入明确返回 `ESTALE`（完整 Inode 句柄写回延至 v2）。
  - `stat / lstat`：将越界软链 `EACCES`/`ELOOP` 拦截收口至 `readlink` 与路径解析，`lstat` 保持返回 `S_IFLNK` 元数据。

### 3. `Client/Bowl-CLI.md` (rev 42) — 消除 `umount -f` 矛盾、补齐 `session kick` 与 `mount` 默认值
- **Global Surface**：`-q/--quiet` 将 `mount` 输出改为规范化 `mountPath`；变参批量清单补入 `session kick`。
- **Intention 4**：补齐 `bowl mount` 省略 `-b`（默认 `DefaultBranch`）与 `--ttl`（默认 `60s`）默认规则；删除 `bowl umount -f` 回退 `ForceCloseSession` 的矛盾条款；补齐 `bowl session kick` 独立规则段；明确 `bowl mounts` 合并展示 `control.ListSessions` 与 `mount.ProbeLocalMounts` 发现的本机滞留 `STALE` 挂点。

### 4. `Happy-Paths/Mount-POSIX.md` (rev 24) — 对齐修订契约
- `HP-MNT-1, 2, 3`：更新 `-q` 为规范化 `spec.mountPath`、移除 `mountID` 并补齐默认参数与 `STALE` 覆盖恢复说明。
- `HP-MNT-7`：明确 `nlink >= 1` 写回边界限定于本挂载会话内已知的同挂载剩余硬链路径（跨 `--subpath` 或未观测历史预置硬链返 `ESTALE`，延至 v2）。
- `HP-MNT-8`：在 `Top-Down Call` 与 `Expected Outcome` 体现合并本机 `ProbeLocalMounts` 的已强踢滞留 `STALE` 挂点。
- `HP-MNT-9`：修正 `lstat` 不拦截越界软链（拦截仅作用于 `readlink` 与路径解析）。

## Delivery Notes

Superseded by human-approved Option 1 (reczz28kyTWjVzDs) merged via /canon.
