---
solution_key: subpath-and-sandbox-commit-observe-copy-asymmetries__opt2
insight_key: subpath-and-sandbox-commit-observe-copy-asymmetries
title: 收缩子路径原地变更与离线单挂点拷贝边界，统一 CommitResult 契约
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 收缩子路径原地变更与离线单挂点拷贝边界，统一 CommitResult 契约

## Summary & Tradeoffs

保守低成本替代方案：通过收紧能力边界来消除不对称与风险——禁止在活跃 --subpath 挂载上执行原地 reset/merge（限定整卷挂载），禁止离线 sandbox cp 跨越嵌套子挂载边界（限定单挂点作用域，要求按精确子挂载路径分次拷贝），同时统一 CommitResult 类型、HP-SBX-6/21 JSON 断言与 --all-mounts 默认跳过干净挂载。实现复杂度更低，但牺牲了 --subpath 挂载原地操作与离线嵌套整目录拷贝体验，故排第二。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，不改变模块 DAG 依赖边）

### 目标 Architecture 文档（附当前快照 revision_id）
- `Server/control.md` (Architecture/Modules/Server/control.md, rev 46)
- `Server/sandbox.md` (Architecture/Modules/Server/sandbox.md, rev 20)
- `Client/Bowl-CLI.md` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)
- `Happy-Paths/Versioning-Git.md` (Architecture/Happy-Paths/Versioning-Git.md, rev 21)
- `Happy-Paths/Multi-Volume-Sandbox.md` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24)

## 逐文档精确修订清单

### 1. `Server/control.md` (rev 46) — 收紧 `--subpath` 原地演进边界并定义 `CommitResult`
- **Intention 2 (`Reset` / `Merge`)**：明确持锁 `Kind=="mount"` 写会话的原地放行仅适用于整卷挂载（`session.Subpath == "/"`）；若命中 `--subpath` 挂载直接原子拒绝并返回 `ErrInvalidInput`（提示先卸载或显式指定 `--volume -b` 操作），避免在后端增加子路径脏区与合并后目录存活预检逻辑。
- **Intention 4 (`SandboxControl`)**：在 `control.md` 正式定义 `CommitResult`，统一 `CommitSandboxAllMounts` 签名；对 `mount.Subpath != "/"` 的沙箱挂载执行 `CommitSandbox` 时返回 `ErrDirtyOutsideSubpath` 或要求整卷挂载提交；`--all-mounts` 默认跳过干净挂载（`Skipped=true`）。

### 2. `Server/sandbox.md` (rev 20) — 明确离线拷贝单挂点边界
- **Intention 2 (`CopyTo` / `CopyFrom`)**：在 `STOPPED`/`ERROR` 态离线拷贝契约中明确声明“按 `srcPath`/`dstPath` 最长前缀匹配单一目标挂载，不合成跨卷嵌套子挂载视图”：若 `CopyFrom` 遍历或 `CopyTo` 解包路径命中更深层嵌套子挂载点，离线模式直接跳过子挂载边界（或在 `CopyTo` 触及嵌套子挂载路径时拒绝并返回 `ErrInvalidInput` 提示改以精确子挂载路径拷贝），避免离线态与在线态发生静默写穿或语义黑盒。

### 3. `Client/Bowl-CLI.md` (rev 42) — 统一信封与观测边界
- **Intention 1**：补齐 `bowl commit --sandbox <id> --all-mounts`（默认跳过干净卷）说明，并明确 `bowl status/diff/log --sandbox` 在不可变 `commit` 挂载（`status` 返 `ErrReadOnly`）、`mount.Subpath` 组合及 `RUNNING` 态直通视图下的精确边界。

### 4. `Happy-Paths/Versioning-Git.md` (rev 21) & `Happy-Paths/Multi-Volume-Sandbox.md` (rev 24) — 对齐断言
- `HP-GIT-8, 10`：注明活跃挂载原地 `merge`/`reset` 仅支持整卷挂载（`Subpath == "/"`）。
- `HP-SBX-6, 21`：将 `bowl commit --sandbox --json` 统一修订为单元素 `[]CommitResult` 数组；在 `HP-SBX-21` 明示离线 `cp` 仅作用于单一最长前缀挂载，涉及嵌套子挂载时需按目标子挂载路径单独拷贝。

## Delivery Notes

_None_
