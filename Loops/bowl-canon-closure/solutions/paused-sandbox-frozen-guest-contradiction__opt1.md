---
solution_key: paused-sandbox-frozen-guest-contradiction__opt1
insight_key: paused-sandbox-frozen-guest-contradiction
title: Pause 冻结前预刷脏保提交 + 收敛 PAUSED 禁挂载与延迟刷新
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Modules/Server/sandbox.md
---

# Pause 冻结前预刷脏保提交 + 收敛 PAUSED 禁挂载与延迟刷新

## Summary & Tradeoffs

推荐方案：在 Pause 冻结客体前增加一次可写挂载脏页刷清边界，使 PAUSED 态天然处于洁净落盘状态从而无矛盾地保留 pause -> commit --sandbox 检查点与安全停机能力；同时将 AttachMount/DetachMount 与 RefreshReadMount 统一对齐冻结态约束（PAUSED 禁热挂载，只读刷新延迟至 Resume），并禁止强拆仍含子嵌套挂点的父挂点。相比方案 2 完整保留了冻结态热提交体验且 0 实现栈泄漏。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path + Tech-Stack（0 [LEAK]，不新增模块依赖边）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24)
- `sandbox` (Architecture/Modules/Server/sandbox.md, rev 20)
- `control` (Architecture/Modules/Server/control.md, rev 46)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)
- `Tech Stack` (Architecture/Tech-Stack.md, rev 42)

## 具体契约修订清单
1. **`Pause` 冻结前预刷脏与 `PAUSED` 态 `Commit` / `Stop` 一致性（`sandbox.md`、`Multi-Volume-Sandbox.md` HP-SBX-6/7/11、`Tech-Stack.md`）**：
   - 修订 `sandbox.md` Intention 1 (`Pause`) 与 `SBX-INV-3`：`Pause` 在冻结沙箱全部计算进程前，先将客体内所有可写挂载点缓存脏页刷达持久化工作区并停顿新写，再冻结进入 `PAUSED` 态。
   - 修订 `sandbox.md` Intention 3 (`Commit`) 与 `HP-SBX-6/7`：明确 `RUNNING` 态先刷清客体脏页并短暂写停顿再封存；`PAUSED` 态因 `Pause` 已完成全可写挂载预刷脏且客体已停止写入，直接基于已落盘持久化工作区委托 `volume.Commit` 封存（无需唤醒冻结客体，严格满足 `SBX-INV-3`）。
   - 修订 `sandbox.md` Intention 1 (`Stop`) 与 `HP-SBX-11`：明确 `PAUSED` 态调用优雅 `Stop(timeout > 0, force=false)` 时，先解除冻结触发有序关机（到期自动升级强杀）或因 `Pause` 已完成预刷脏直接安全收尾，绝不因冻结态卡死至超时强杀或丢失未刷脏页（具体 VMM 唤醒/停机实现细节仅写于 `Tech-Stack.md` TD-7，模块文档保持 0 栈泄漏）。
2. **收敛 `PAUSED` 态动态热挂载与明确嵌套父挂点卸载红线（`sandbox.md`、`control.md`、`Bowl-CLI.md`、`Multi-Volume-Sandbox.md` HP-SBX-16/17）**：
   - 修订 `sandbox.md` `AttachMount`/`DetachMount`、`control.md` `AttachSandboxMount`/`DetachSandboxMount`、`Bowl-CLI.md` 与 `HP-SBX-16/17`：与 `cp`/`exec` 统一，明确 `PAUSED` 态禁止动态热挂载与热卸载（返回 `ErrInvalidState`，须先 `Resume` 或 `Stop`）；仅 `RUNNING` 态在线热挂/热摘，`CREATED`/`STOPPED`/`ERROR` 态修改持久化 `Mounts`。
   - 修订 `sandbox.md` `DetachMount`：当目标挂载路径下仍存在活跃子嵌套挂点时，无论 `force` 为 `false` 或 `true` 均原子拒绝并返回 `ErrMountBusy`（要求调用方先由深到浅卸载子嵌套挂点），彻底杜绝父挂点脱离后子挂点悬空与状态割裂。
3. **补齐 `RefreshReadMount` 契约并将 `PAUSED` 态只读刷新延迟至 `Resume`（`sandbox.md`、`control.md`）**：
   - 在 `sandbox.md` Intention 1 增补 `RefreshReadMount(sandboxID, mountPath, commitID string) error` 行为与错误条款：仅在 `RUNNING` 态生效（`PAUSED` 或其他非运行态返回 `ErrInvalidState`），失效客体目标只读分支挂载缓存并将 `VolumeMount.ResolvedCommit` 原子更新为 `commitID`；Errors: `ErrSandboxNotFound, ErrMountNotFound, ErrInvalidState, ErrInvalidInput`。
   - 修订 `control.md` Intention 4 (`StartSandbox` / `ResumeSandbox`)：`PAUSED` 态期间继续自动续期全部会话但不调用 `RefreshReadMount`（避免阻塞续期循环）；在 `ResumeSandbox` 恢复至 `RUNNING` 后立即扫描全部只读分支挂载会话，对 `LatestCommitID != ResolvedCommit` 项顺序执行 `sandbox.RefreshReadMount` + `AckBranchHead` 完成快照收敛。

## Delivery Notes

_None_
