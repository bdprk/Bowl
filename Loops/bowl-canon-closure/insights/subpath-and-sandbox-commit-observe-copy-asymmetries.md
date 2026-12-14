---
insight_key: subpath-and-sandbox-commit-observe-copy-asymmetries
title: 子路径原地演进护栏缺失与沙箱提交/观测/离线拷贝契约分裂
priority: P1
altitude: Medium
state: Active
substantive_update: true
last_run_id: run-20261213-163800
---

# 子路径原地演进护栏缺失与沙箱提交/观测/离线拷贝契约分裂

## Summary

活跃挂载原地版本演进与沙箱定向提交/观测/离线拷贝在多文档间存在显著不对称与直接冲突：control.Reset 与 control.Merge 放行活跃 --subpath 写挂载时缺少 ErrDirtyOutsideSubpath 守卫与变更后 Subpath 目录存活校验，可能静默销毁子路径外脏改动或使活跃挂点瞬间报废；同时 bowl commit --sandbox 的 JSON 返回形态在 Versioning-Git/Bowl-CLI（[]CommitResult）与 HP-SBX-6/21（CommitInfo）间直接冲突、control.CommitSandboxAllMounts 引用了未定义类型且默认 skipEmpty=false 与 commit --all 矛盾、CommitSandbox 忽略 mount.Subpath 存在跨界盲提交、--sandbox 观测未定义 commit 只读挂载与 subpath 组合语义，且 STOPPED/ERROR 态离线 sandbox cp 缺失嵌套挂载最长前缀路由。

## Evidence & Citations

Happy-Paths/Versioning-Git.md (Architecture/Happy-Paths/Versioning-Git.md, revision_id: 21): Callout, HP-GIT-1, HP-GIT-6, HP-GIT-8, HP-GIT-10, HP-GIT-11, HP-GIT-13, HP-GIT-14;
Happy-Paths/Multi-Volume-Sandbox.md (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, revision_id: 24): HP-SBX-6, HP-SBX-21;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, revision_id: 42): Global Surface (CommitResult), Intention 1 (统一提交契约);
Server/control.md (Architecture/Modules/Server/control.md, revision_id: 46): Intention 1 (SwitchSessionBranch), Intention 2 (Commit, Reset, Merge), Intention 4 (CommitSandbox, CommitSandboxAllMounts);
Server/sandbox.md (Architecture/Modules/Server/sandbox.md, revision_id: 20): Intention 2 (CopyTo/CopyFrom), Intention 3 (Commit).

## Investigation Report

## 问题陈述与真实用户/Agent 失败场景

1. **活跃 `--subpath` 挂载原地 `Reset`/`Merge` 缺少越界脏区守卫与目录存活校验（HP-GIT-8, 10）**：
   - `control.Commit`（`HP-GIT-1`）已为 `--subpath` 挂载补齐 `ErrDirtyOutsideSubpath` 守卫，`control.SwitchSessionBranch`（`HP-GIT-14`）已校验目标分支下 `Subpath` 存在且为目录；但 `control.Reset` 与 `control.Merge` 接受持锁 `mount` 写会话 `sessionID` 时两项护栏全缺。
   - 开发者在 `--subpath /src` 挂载目录 `/mnt/ws-src` 内执行 `bowl -C /mnt/ws-src reset commit-1 --force`，会静默清空 `/src` 之外（对本挂点完全不可见）的未提交脏改动；更严重的是，若 `commit-1` 早于 `/src` 创建或 `merge feat-a` 删除/以普通文件覆盖了 `/src`，`Reset`/`Merge` 均返回退出码 0 并调用 `mount.Invalidate`，而活跃挂点 `/mnt/ws-src` 仍保持 `ACTIVE` 却因钳位根 `/src` 消失而对后续全部 POSIX 操作报错。

2. **`bowl commit --sandbox` JSON 信封跨文档直接冲突、`control.CommitResult` 未定义及 `--all-mounts` 语义不对称（HP-SBX-6, 21）**：
   - `Versioning-Git.md` 导语与 `Bowl-CLI.md` Intention 1 规定全部 4 种 `bowl commit --json` 模式（含 `--sandbox <id> [--target </path>]`）一律返回 `[]CommitResult` 数组；而 `Multi-Volume-Sandbox.md` `HP-SBX-6` 与 `HP-SBX-21` 断言 `--json` 返回单个 `CommitInfo` 对象，调用方按不同文档实现必然反序列化失败。
   - `control.md` `SandboxControl` 声明 `CommitSandboxAllMounts(sandboxID, annotations, skipEmpty) ([]CommitResult, error)`，但 `control.md` 及全部服务端模块从未定义 `CommitResult` 类型，且 `Bowl-CLI.md` Intention 1 规则 (2) 遗漏 `--all-mounts` 说明；同时宿主机 `bowl commit --all` 默认跳过干净挂载（`skipped=true` 退出码 0），而 `CommitSandboxAllMounts` 默认 `skipEmpty=false`，在常见的“RootFS `/` 干净、`/workspace` 脏”场景下反直觉地以 `ErrEmptyUpper`（退出码 3）失败。

3. **`CommitSandbox` 忽略 `mount.Subpath` 盲提交与 `--sandbox` 观测边界缺口（HP-SBX-6, 21; HP-GIT-6, 11, 13）**：
   - 沙箱支持以 `vol=ws,branch=main,subpath=/src,target=/workspace` 挂载子路径，但 `control.CommitSandbox` 与 `sandbox.Commit` 均未检查 `mount.Subpath` 之外是否存在同分支脏改动，违背宿主机 `ErrDirtyOutsideSubpath` 守卫。
   - `bowl status / diff / log --sandbox <id> [--target </path>]` 缺少对三类常见边界的契约定义：（a）目标挂载带 `mount.Subpath != "/"` 时如何与用户 `--subpath` 组合钳位；（b）目标挂载为不可变 `Ref.Kind == "commit"` 只读挂载时，`status --sandbox`（`HP-GIT-11` 仅调用 `control.GetBranch`）如何处理；（c）`RUNNING` 态 `diff --sandbox` 是否刷清 Guest 页缓存脏页。

4. **停机/异常态离线 `CopyFrom`/`CopyTo` 缺失嵌套挂载最长前缀路由（HP-SBX-21）**：
   - `HP-SBX-1` 与 `HP-SBX-16` 允许路径段嵌套挂载（如 `/workspace` 可写 + `/workspace/data` 只读）。`RUNNING` 态 `CopyTo`/`CopyFrom` 经 Guest 视图自然遵守嵌套挂载并阻断写入只读子挂点；但 `STOPPED`/`ERROR` 态（`HP-SBX-21`）按持久化 `Mounts` 直连底层 `volume`，未定义跨嵌套挂载的逐条目最长前缀路由规则，导致离线 `cp sbx-1:/workspace` 可能静默漏拷 `/workspace/data`，离线 `cp ./dir sbx-1:/workspace` 可能把文件错误写入被 `/workspace/data` 遮蔽的底层 `ws:main` 目录而绕过只读保护。

## 根因

活跃挂载原地演进、`bowl commit --sandbox --all-mounts`、`--sandbox` 观测标志、嵌套挂载与停机态离线 `cp` 分多轮增量合入，未将 `scopeSubpath` 围栏、统一 `CommitResult` 类型与嵌套挂载最长前缀语义在 `control`、`sandbox`、`Bowl CLI` 与两份 Happy Path 文档间做端到端拉齐。

## 关键原文引证

- `control` (rev 46, Intention 1, 2 & 4): `SwitchSessionBranch ... 并校验原 Subpath 在 targetBranch 下存在且为目录（ErrSubpathNotFound / ErrNotDirectory）`；`Commit ... 若存在范围外脏改动则原子拒绝并返回 ErrDirtyOutsideSubpath`；`Reset(volumeID, branch, targetCommitID, sessionID string, force bool)` 与 `Merge(...)` 均无 `Subpath` 护栏；`CommitSandboxAllMounts(sandboxID string, annotations map[string]string, skipEmpty bool) ([]CommitResult, error)`（全服务端文档未定义 `CommitResult`）。
- `Versioning (Git)` (rev 21, Callout) vs `Multi-Volume Sandbox` (rev 24, `HP-SBX-6` & `HP-SBX-21`): `bowl commit 统一返回 []CommitResult` vs `stdout 输出包含新 commitID、branch="main"、annotations["message"]="checkpoint after build" 的 CommitInfo JSON`。
- `sandbox` (rev 20, Intention 2 & 3): `STOPPED/ERROR 态按持久化 Mounts 路由至底层 volume 持久化工作区执行离线打包/解包（不含已清空 /tmp，访问 /tmp 返回 ErrPathNotFound）`（未定义嵌套挂载路由）；`Commit` 未校验 `mount.Subpath`。

## Dismiss / Resolution Note

_None_
