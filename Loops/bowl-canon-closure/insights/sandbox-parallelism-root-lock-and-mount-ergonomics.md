---
insight_key: sandbox-parallelism-root-lock-and-mount-ergonomics
title: 沙箱根卷强占互斥与共享 /tmp 配额阻塞多沙箱并行及挂载语法歧义
priority: P1
altitude: Medium
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# 沙箱根卷强占互斥与共享 /tmp 配额阻塞多沙箱并行及挂载语法歧义

## Summary

每个沙箱启动时强制抢占 RootBranch 的独占写会话，使多个并行沙箱无法共享基础 rootfs:main（create 成功却在 start 报 ErrWriteSessionHeld），且 /tmp 瞬态写入计入 RootFS 卷级配额引发小根卷 ENOSPC 与跨沙箱配额饥饿；同时 --mount 冒号语法存在分支/提交/子路径解析歧义、禁止常见嵌套挂载，且 Intention 1 仅 commit 支持 --sandbox 而缺失 status/diff --sandbox。

## Evidence & Citations

Happy-Paths/Multi-Volume-Sandbox.md (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 8): HP-SBX-1, HP-SBX-2, HP-SBX-4, HP-SBX-6, HP-SBX-16;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 16): Intention 1, Intention 5;
Server/sandbox.md (Architecture/Modules/Server/sandbox.md, rev 6): SandboxSpec, SandboxLifecycle;
Server/control.md (Architecture/Modules/Server/control.md, rev 24): SandboxControl.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **多沙箱并行被 RootFS 独占写锁与共享 `/tmp` 配额阻断（HP-SBX-1, 2, 4）**：编排 Agent 基于同一基础 OS 卷 `rootfs` 启动并行沙箱 `sbx-1`（挂 `ws-1`）与 `sbx-2`（挂 `ws-2`），两条 `sandbox create` 均成功，随后 `sandbox start sbx-2` 因 `rootfs:main` 写锁被 `sbx-1` 占用报 `ErrWriteSessionHeld`（退出码 3），被迫为每个临时沙箱手工 `fork` 并事后清理根分支。即便分叉了根分支，`/tmp` 与 `/var/tmp` 仍统一计入 `rootfs` 卷级 `Volume.Quota`（无独立沙箱瞬态预算），编译/包管理临时文件极易打满小根卷配额并饿死同卷其他沙箱。
2. **`--mount` 冒号语法歧义与嵌套挂载受限（HP-SBX-1, 16）**：`<vol>[:<ref>][:<subpath>]=<path>[:ro]` 未区分分支名与提交 ID（与 `bowl mount -b/--commit` 不一致）、省略 `<ref>` 直接传 `<subpath>` 产生位置歧义、未说明省略 `<ref>` 默认值及提交引用是否自动隐含 `:ro`；同时“严格互不重叠”规则直接拒绝 `/workspace` + `/workspace/data:ro` 这类高频嵌套挂载，且 `create` 期未预检同一沙箱内重复挂载同 `(vol, branch)` 可写卷导致延迟到 `start` 才失败。
3. **热提交前盲审与临时任务仪式冗长（HP-SBX-1, 6）**：`bowl commit --sandbox sbx-1 --target /workspace` 支持按沙箱上下文热提交，但 `bowl status`、`bowl diff`、`bowl log` 均不支持 `--sandbox`，Agent 提交前被迫 `sandbox inspect` 手工翻译 `(volumeID, branch)`，且无法一次提交沙箱全部脏挂载；同时缺少一步启动并自动生成 ID 的临时沙箱入口（`create` + `start` 两步仪式）。

## 根因
`SandboxSpec` 仅支持独占可写 `RootBranch` 且将瞬态 `/tmp` 计量耦合至 `RootVolume.Quota`；附加挂载采用无类型冒号位置语法，且沙箱上下文旗标未在版本命令组内对称推广。

## Dismiss / Resolution Note

Merged via /canon (incorporating human architectural decisions: replaced sandbox-internal ephemeral overlayfs with zero-copy sandbox-owned derived root volumes via --image / --from-volume [volume.CreateFromImage / volume.CloneFromRef + VolumeInfo.OwnerSandboxID, hidden in default volume ls unless --all, preserved across Stop/Start, auto-deleted on Destroy] while keeping direct --volume persistent root mounts; removed cross-layer volume.UpdateEphemeralUsage/ReleaseEphemeralUsage and moved /tmp & /var/tmp metering into sandbox ResourceLimits.EphemeralBytes=1Gi / EphemeralEntries=100000; adopted Style-A structured key-value --mount and bowl sandbox mount with <vol>=<path>[:ro] shorthand, path-segment nested mounts, Create/AttachMount duplicate-RW static check, and RO branch convergence 100% aligned with mount HP-MNT-2/3 via control-driven sandbox.RefreshReadMount + AckBranchHead; extended --sandbox [--target] to status/diff/log, added commit --sandbox --all-mounts, and added Keep-Alive-aligned bowl sandbox run [<id>] [--rm] [-- <cmd...>] / HP-SBX-22). Updated revisions: Root@rev46, Happy-Paths@rev11, Multi-Volume-Sandbox@rev24, Versioning(Git)@rev21, Bowl-CLI@rev42, control@rev46, sandbox@rev20, volume@rev25, git@rev15, Tech-Stack@rev42.
