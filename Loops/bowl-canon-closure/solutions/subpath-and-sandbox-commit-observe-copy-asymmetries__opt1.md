---
solution_key: subpath-and-sandbox-commit-observe-copy-asymmetries__opt1
insight_key: subpath-and-sandbox-commit-observe-copy-asymmetries
title: 补齐子路径原地演进护栏、统一 CommitResult 与离线嵌套拷贝路由
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 补齐子路径原地演进护栏、统一 CommitResult 与离线嵌套拷贝路由

## Summary & Tradeoffs

推荐方案：全链路拉齐宿主机与沙箱在子路径围栏、提交信封、观测边界与嵌套挂载拷贝上的对称性——为活跃 --subpath 挂载原地 Reset/Merge 与 CommitSandbox 补齐 ErrDirtyOutsideSubpath 与 Subpath 存活校验；在 control.md 正式定义 CommitResult 并统一 HP-SBX-6/21 与 --all-mounts 默认跳过干净挂载；在 sandbox.md 补齐 STOPPED/ERROR 态离线 CopyFrom/CopyTo 逐条目最长前缀嵌套路由与 --sandbox 观测边界。改动紧凑、零新依赖边且完整保留所有用户高频便利性。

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

### 1. `Server/control.md` (rev 46) — 子路径护栏、定义 `CommitResult` 与对称提交语义
- **Intention 2 (`Reset` / `Merge`)**：当 `sessionID` 指向本客户端持锁的 `Kind=="mount"` 写会话且 `session.Subpath != "/"` 时，新增两项前置原子校验：
  1. `Reset`（`force=true`）预检分支全部未提交脏改动是否落在 `session.Subpath` 内，若存在范围外脏改动则原子拒绝并返回 `ErrDirtyOutsideSubpath`（与 `Commit` 保持一致，避免静默销毁不可见脏区）；
  2. `Reset` 与 `Merge` 预检目标提交或合并产出树中 `session.Subpath` 仍存在且为目录，缺失返回 `ErrSubpathNotFound`、非目录返回 `ErrNotDirectory`（与 `SwitchSessionBranch` 保持一致，防止破坏在用挂载）。
- **Intention 4 (`Shared Core Types` & `SandboxControl`)**：
  - 在 `control.md` 正式定义 `CommitResult`（`VolumeID`, `Branch`, `SandboxID`, `MountPath`, `CommitID`, `Skipped`, `Err`），消除 `CommitSandboxAllMounts` 的未定义类型引用；
  - `CommitSandbox` 与 `CommitSandboxAllMounts` 对 `mount.Subpath != "/"` 的附加可写挂载同步施加 `ErrDirtyOutsideSubpath` 预检；
  - `CommitSandboxAllMounts` 明确当 `skipEmpty` 由 CLI `--all-mounts` 调用时默认跳过干净挂载（`Skipped=true`，不报 `ErrEmptyUpper`），与 `bowl commit --all` 保持 100% 对称。

### 2. `Server/sandbox.md` (rev 20) — 补齐离线嵌套挂载最长前缀路由与子路径提交校验
- **Intention 2 (`CopyTo` / `CopyFrom`)**：在 `STOPPED`/`ERROR` 态离线拷贝规则中明确要求按沙箱内规范化路径段边界执行**最长前缀匹配持久化 `Mounts` 表**（与 `RUNNING` 态 Guest 视图对齐）：
  - `CopyFrom` 遍历目录树时，遇子目录命中更深层嵌套挂载点（如 `/workspace/data`）自动切换至该子挂载对应的 `(VolumeID, Ref, Subpath)` 打包，确保在线与离线拉取目录内容一致；
  - `CopyTo` 逐条目按最长前缀路由至对应挂载的底层 `volume`，写入命中只读子挂载（如 `/workspace/data:ro`）时原子拒绝并返回 `ErrReadOnly`，严禁静默落盘至父挂载被遮蔽的同名目录。
- **Intention 3 (`Commit`)**：明确若匹配到的目标挂载存在 `mount.Subpath != "/"`，在提交前校验目标分支脏改动未越出 `mount.Subpath`（否则透传 `ErrDirtyOutsideSubpath`）。

### 3. `Client/Bowl-CLI.md` (rev 42) — 拉齐 `commit --sandbox` 与 `--sandbox` 观测边界
- **Intention 1 (`统一提交契约`)**：
  - 在模式 (2) 沙箱定向提交中补齐 `--all-mounts` 委托 `control.CommitSandboxAllMounts(id, annotations, true)` 的说明：自动跳过只读挂载与干净可写挂载（`skipped=true`，退出码 0），与模式 (4) `bowl commit --all` 保持一致；单目标 `--sandbox <id> [--target </path>]` 返回单元素 `[]CommitResult`（遇空工作区默认退出码 3 `ErrEmptyUpper`，传 `--skip-empty` 返 `skipped=true` 退出码 0）。
  - 补充 `bowl status / diff / log --sandbox <id> [--target </path>]` 边界规则：（a）目标挂载带 `mount.Subpath != "/"` 时，`diff --sandbox` 自动将用户 `--subpath` 拼接钳位在 `mount.Subpath` 之下；（b）目标挂载为不可变 `Ref.Kind == "commit"` 只读挂载时，`log --sandbox` 直接回溯该 `commitID`，`diff --sandbox` 以该提交为基准对比（0 参返回空集），`status --sandbox` 返回退出码 2 `ErrReadOnly` 并提示改用 `log`/`inspect`；（c）`RUNNING` 态 `diff --sandbox` 明确说明读取已直通落达 `volume` 的工作区（不含尚未 `fsync`/`commit` 的 Guest 页缓存脏页）。

### 4. `Happy-Paths/Versioning-Git.md` (rev 21) & `Happy-Paths/Multi-Volume-Sandbox.md` (rev 24) — 消除跨文档 E2E 断言冲突
- **`Versioning-Git.md` (`HP-GIT-8, 10`)**：在 `Then` 补充说明活跃 `--subpath` 挂载下原地 `reset`/`merge` 强制校验 `Subpath` 仍为有效目录且 `reset --force` 受 `ErrDirtyOutsideSubpath` 保护。
- **`Multi-Volume-Sandbox.md` (`HP-SBX-6, 21`)**：
  - 将 `HP-SBX-6` 与 `HP-SBX-21` 的 `bowl commit --sandbox ... --json` 输出断言统一修订为单元素 `[]CommitResult` 数组（`[{volumeID, branch, sandboxID, mountPath, commitID, skipped: false}]`），与 `Versioning-Git.md` 导语及 `Bowl-CLI.md` 100% 对齐；`HP-SBX-6` 补充 `--all-mounts` 默认跳过干净挂载（`skipped=true`）语义；
  - 在 `HP-SBX-21` 补充 `STOPPED`/`ERROR` 态嵌套挂载（如 `/workspace` + `/workspace/data:ro`）的最长前缀路由与只读子挂载写拦截断言。

## Delivery Notes

_None_
