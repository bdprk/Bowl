---
solution_key: sandbox-parallelism-root-lock-and-mount-ergonomics__opt1
insight_key: sandbox-parallelism-root-lock-and-mount-ergonomics
title: 支持瞬态/只读根卷并行模式、独立 /tmp 预算、结构化 --mount 与 status/diff --sandbox
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 支持瞬态/只读根卷并行模式、独立 /tmp 预算、结构化 --mount 与 status/diff --sandbox

## Summary & Tradeoffs

推荐方案：原生解锁 AI Agent 多沙箱并行核心场景——引入 --root-mode rw|ephemeral|ro 与每沙箱独立 --ephemeral-bytes /tmp 配额，将歧义冒号 --mount 升级为结构化键值对语法并允许非冲突嵌套挂载，同时把 --sandbox 上下文对称推广至 status/diff/log 并提供一步启动 bowl sandbox run。极高产品价值且风险可控。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md)
- `Versioning (Git)` (Architecture/Happy-Paths/Versioning-Git.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `sandbox` (Architecture/Modules/Server/sandbox.md)
- `control` (Architecture/Modules/Server/control.md)

## 具体契约修订清单
1. **原生多沙箱并行与独立 `/tmp` 瞬态配额（HP-SBX-1, 2, 4）**：
   - 在 `SandboxSpec` 与 `bowl sandbox create` 新增 `--root-mode rw|ephemeral|ro`（默认 `rw` 保持向后兼容，或推荐多沙箱使用 `ephemeral`）：`ephemeral` 与 `ro` 模式仅对 `RootVolumeID` 申请并发只读会话（绑定启动时的不可变提交快照），其中 `ephemeral` 为根卷叠加每沙箱隔离的非持久可写覆盖层（停机自动丢弃，不污染 `rootfs`），实现同一 `rootfs:main` 零分叉启动无限并行沙箱。
   - 在 `ResourceLimits` 新增独立沙箱瞬态预算 `EphemeralBytes` / `EphemeralEntries`（CLI `--ephemeral-bytes` 默认 `1Gi`、`--ephemeral-entries` 默认 `100000`，仅覆盖 `/tmp`、`/var/tmp` 及 `ephemeral` 根卷覆写），与共享 `RootVolume.Quota` 解耦，彻底消除小根卷 `ENOSPC` 与跨沙箱配额饥饿。
2. **无歧义挂载语法、嵌套挂载与预检（HP-SBX-1, 16）**：
   - 将 `bowl sandbox create --mount` 与 `bowl sandbox mount` 升级为结构化键值语法 `--mount vol=<id>[,branch=<b|commit=<c>>][,subpath=<p>],target=<path>[,ro]`（同时保留无歧义简写 `vol=<path>[:ro]` 挂载默认分支根路径；传 `commit=` 时自动隐含 `ro`）。
   - 允许按路径段边界合法嵌套的附加挂载（如 `/workspace` 与 `/workspace/data:ro`，仅禁止相同 `MountPath` 重复与系统禁区），并在 `create` 期即静态预检同一沙箱内重复挂载同一 `(volumeID, branch)` 可写卷（提前返回 `ErrInvalidInput` 而非延迟到 `start` 报 `ErrWriteSessionHeld`）；明确附加只读分支挂载遵循与根卷一致的启动期不可变提交快照固定策略（记录于 `VolumeMount.ResolvedCommit`）。
3. **版本命令 `--sandbox` 对称闭环与 `sandbox run` 一步启动（HP-SBX-1, 6）**：
   - 将 `--sandbox <id> [--target </path>]` 对称扩展至 `bowl status`、`bowl diff` 与 `bowl log`（并允许 `bowl commit --sandbox <id> --all-mounts` 一次热提交该沙箱全部脏挂载）；新增 `bowl sandbox run`（省略 `<id>` 自动生成唯一 ID，一步完成 `create + start` 并支持 `--wait`/`--rm`）。

## Delivery Notes

Merged via /canon (incorporating human architectural decisions: replaced sandbox-internal ephemeral overlayfs with zero-copy sandbox-owned derived root volumes via --image / --from-volume [volume.CreateFromImage / volume.CloneFromRef + VolumeInfo.OwnerSandboxID, hidden in default volume ls unless --all, preserved across Stop/Start, auto-deleted on Destroy] while keeping direct --volume persistent root mounts; removed cross-layer volume.UpdateEphemeralUsage/ReleaseEphemeralUsage and moved /tmp & /var/tmp metering into sandbox ResourceLimits.EphemeralBytes=1Gi / EphemeralEntries=100000; adopted Style-A structured key-value --mount and bowl sandbox mount with <vol>=<path>[:ro] shorthand, path-segment nested mounts, Create/AttachMount duplicate-RW static check, and RO branch convergence 100% aligned with mount HP-MNT-2/3 via control-driven sandbox.RefreshReadMount + AckBranchHead; extended --sandbox [--target] to status/diff/log, added commit --sandbox --all-mounts, and added Keep-Alive-aligned bowl sandbox run [<id>] [--rm] [-- <cmd...>] / HP-SBX-22). Updated revisions: Root@rev46, Happy-Paths@rev11, Multi-Volume-Sandbox@rev24, Versioning(Git)@rev21, Bowl-CLI@rev42, control@rev46, sandbox@rev20, volume@rev25, git@rev15, Tech-Stack@rev42.
