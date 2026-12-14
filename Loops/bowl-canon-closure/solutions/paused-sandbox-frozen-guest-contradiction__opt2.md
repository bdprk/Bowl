---
solution_key: paused-sandbox-frozen-guest-contradiction__opt2
insight_key: paused-sandbox-frozen-guest-contradiction
title: PAUSED 态全面只保留冻结恢复与强停，统一禁提交/挂载/刷新
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Modules/Server/sandbox.md
---

# PAUSED 态全面只保留冻结恢复与强停，统一禁提交/挂载/刷新

## Summary & Tradeoffs

极简低风险方案：保持 Pause 为零刷脏即时冻结，将 PAUSED 态收口为严格冻结态——全面禁止 Commit、AttachMount、DetachMount、RefreshReadMount、cp 与 exec（均返回 ErrInvalidState），仅允许 Resume 与强停（或停机后离线提交），同时禁止强拆含子嵌套挂点的父挂点。实现面最小、Pause 零额外延迟，但放弃了 PAUSED 态直接热提交的检查点体验。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24)
- `sandbox` (Architecture/Modules/Server/sandbox.md, rev 20)
- `control` (Architecture/Modules/Server/control.md, rev 46)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)

## 具体契约修订清单
1. **统一 `PAUSED` 严格冻结边界（`sandbox.md`、`Multi-Volume-Sandbox.md` HP-SBX-6/7/16/17、`Bowl-CLI.md`）**：
   - `Pause` 保持即时冻结全部计算进程（零预刷脏开销）。
   - 修订 `Commit`、`AttachMount`、`DetachMount`、`RefreshReadMount` 与 `HP-SBX-6/7/16`：在 `PAUSED` 态与 `cp`/`exec` 一致返回 `ErrInvalidState`（提示先 `resume` 或 `stop` 后操作）；在 `sandbox.md` 补齐 `RefreshReadMount` 行为与错误条款，在 `control.md` 规定 `PAUSED` 态跳过 `RefreshReadMount` 并于 `ResumeSandbox` 后统一对齐只读分支快照。
   - 修订 `HP-SBX-11` 与 `sandbox.md` `Stop`：明确对 `PAUSED` 态调用优雅 `Stop(force=false)` 须先内部恢复再刷脏停机，或明确要求 `PAUSED` 态使用 `--force` 强停（不宣称直接对冻结客体刷脏）。
2. **嵌套父挂点防悬空（`sandbox.md`、`HP-SBX-17`）**：
   - 明确存在活跃子嵌套挂点时 `DetachMount` 即使 `force=true` 亦返回 `ErrMountBusy`，须先卸载子挂点。

## Delivery Notes

_None_
