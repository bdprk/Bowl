---
solution_key: git-cwd-merge-reset-paradox-and-conflict-dead-end__opt1
insight_key: git-cwd-merge-reset-paradox-and-conflict-dead-end
title: 支持持锁写挂载原地 merge/reset、内容级 diff/show、增量 subpath 合并与安全守卫
option_rank: 1
value: High
scope: Large
risk: Medium
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Versioning-Git.md
---

# 支持持锁写挂载原地 merge/reset、内容级 diff/show、增量 subpath 合并与安全守卫

## Summary & Tradeoffs

推荐方案：彻底消除日常工作流中的 5 步卸载仪式与合并冲突死胡同——允许持锁写会话本人原地执行 merge/reset、补齐内容级 diff -p 与 bowl show 读文件、修复重复 merge --subpath 的 LCA 缺陷，并为 reset/branch rm 加上 -f 脏数据保护与 reflog 找回机制。变动涉及 control/git/mount/CLI，体验跃升最显著。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Versioning (Git)` (Architecture/Happy-Paths/Versioning-Git.md)
- `Mount & POSIX` (Architecture/Happy-Paths/Mount-POSIX.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `control` (Architecture/Modules/Server/control.md)
- `git` (Architecture/Modules/Server/git.md)

## 具体契约修订清单
1. **打通持锁活跃挂载的原地 `merge` / `reset`（消除 `-C/--cwd` 自锁）**：
   - 修订 `control.Reset(volumeID, branch, targetCommitID, sessionID, force)` 与 `control.Merge`/`MergeSubpath(..., sessionID, annotations)`：当分支存在活跃写会话 `S` 时，若调用方传入匹配 `sessionID == S`（由 CLI 经 `mount.ResolveMount` 或 `mount.ListAttachments` 自动拾取）且目标分支干净（或 `reset --force`），放行变更并在成功后自动调用 `mount.Invalidate` 刷新该写挂载及本机同分支只读挂载缓存；非持锁第三方仍报 `ErrWriteSessionHeld`。
   - 新增 `bowl switch <branch>`（或 `bowl mount --switch`）支持活跃挂载原地切分支（要求当前分支干净），闭环 `bowl fork` 后的切换旅程；修正 `bowl fork -q` 输出新分支名、`--json` 返回 `{volumeID, branch, headCommitID}`，并明确脏源分支 `fork` 在 stderr 输出提示。
2. **内容级 `diff -p`、`bowl show` 与可闭环冲突解决 + 修复重复 `merge --subpath` LCA**：
   - 新增 `bowl show <ref>:<path> [--volume V]`（委托只读文件查询）与 `bowl diff -p/--patch`（支持文本行级 diff 与字节/属性变化摘要）；`bowl merge` 新增 `-m/--message`、`--resolve <path>=ours|theirs`（支持按路径精确裁决并产出合法双父合并提交）并明确 `--strategy` 默认值为 `fail`。
   - 修订 `git.MergeSubpath` 与 `HP-GIT-9`：在合并提交元数据中持久化记录子路径来源血缘（如 `SubpathMergeSource{Subpath, SourceCommitID}`），第二轮及以上重复 `merge --subpath` 自动取最近一次同子路径合入点作为基准 LCA，根治误冲突与静默覆盖。
3. **脏数据 `-f` 保护、`reflog` 找回、提交空退出码与 RO 挂载一致刷新**：
   - `bowl reset` 与 `bowl branch rm` 遇未提交脏 Upper 且未传 `-f/--force` 时返回 `ErrDirtyUpper`（退出码 3）；新增 `bowl reflog` / `bowl log --all`（展示含不可达提交的近期分支头变更历史）用于误 `reset` 后恢复。
   - 精简 `bowl log [<ref>]`（移除与位置参数冲突的 `--from` 标志，统一 `<branch|commit>` 消歧规则：优先精确匹配分支名，无匹配再按提交 ID，或支持 `branch:`/`commit:` 显式前缀）。
   - `bowl commit` 增加 `--skip-empty`（单目标无变更返回 `skipped: true` 退出码 0；默认 `ErrEmptyUpper` 归入状态类退出码 3 而非语法码 2），禁止在 `--subpath` 挂载下静默提交子路径外的分支脏改动（检测到范围外脏改动时拒绝并提示改用整卷提交），并在 `HP-GIT-1/2` 成功后与 `merge`/`reset` 一致主动刷新本机同分支只读挂载；为只读分支挂载新增 `--refresh-mode auto|manual` 与 `bowl mount refresh <target>`，自动模式仅在无打开句柄时收敛以防撕裂读。

## Delivery Notes

Merged via /canon (incorporating user architectural decisions: in-place merge/reset for holding Kind==mount write session via control.ResolveClientMount + mount.BeginCommitFlush/Invalidate/EndCommitFlush while rejecting third-party & sandbox write locks; atomic in-place bowl switch via mount.Switch + control.SwitchSessionBranch; Style-A bowl fork zero-copy without switching mount, empty new Upper, stderr warning on dirty source + JSON {volumeID,branch,headCommitID}; bowl show <ref>:<path> via control.StatRef/ReadRefFile + bowl diff -p/--patch unified diff; file-level atomic merge with --resolve <path>=ours|theirs, -m/--message & default --strategy fail; MergeSubpath persists CommitInfo.SubpathSource{Subpath,SourceCommitID} for incremental LCA; ErrDirtyUpper + -f/--force on reset & branch rm + structured reset --json; Git-aligned bowl reflog only without log --all; commit --skip-empty, ErrEmptyUpper exit 3, ErrDirtyOutsideSubpath guard on --subpath mount, and local RO mount Invalidate; log [<ref>] drops --from with branch-first/commitID disambiguation; keep P0 #1 RO mount refresh unchanged without --refresh-mode/mount refresh/open-fd deferral). Updated revisions: Root@rev40, Happy-Paths@rev6, Versioning(Git)@rev16, Bowl-CLI@rev25, mount@rev23, control@rev32, volume@rev11, git@rev10, Tech-Stack@rev35.
