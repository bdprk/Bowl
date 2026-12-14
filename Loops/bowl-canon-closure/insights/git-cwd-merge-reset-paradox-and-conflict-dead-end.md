---
insight_key: git-cwd-merge-reset-paradox-and-conflict-dead-end
title: 活跃挂载下 merge/reset 自锁、冲突无解与误删脏数据风险
priority: P1
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# 活跃挂载下 merge/reset 自锁、冲突无解与误删脏数据风险

## Summary

bowl merge 与 bowl reset 宣称支持 -C/--cwd 就近推断却在活跃可写挂载下恒报 ErrSessionActive（即使工作区干净），强迫用户反复卸载重挂；发生 ErrMergeConflict 时 bowl diff 仅输出路径元数据且无文件内容查看或逐文件裁决机制，而重复 bowl merge --subpath 因单父提交丢失源祖先导致二次合并误报冲突或静默覆盖；同时 reset 与 branch rm 无 -f 守卫直接销毁未提交 Upper 且无 reflog 恢复路径。

## Evidence & Citations

Happy-Paths/Versioning-Git.md (Architecture/Happy-Paths/Versioning-Git.md, rev 8): HP-GIT-1, HP-GIT-2, HP-GIT-4, HP-GIT-5, HP-GIT-6, HP-GIT-7, HP-GIT-8, HP-GIT-9, HP-GIT-10, HP-GIT-13;
Happy-Paths/Mount-POSIX.md (Architecture/Happy-Paths/Mount-POSIX.md, rev 16): HP-MNT-2;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 16): Intention 1;
Server/control.md (Architecture/Modules/Server/control.md, rev 24): GuardedVolumeOps;
Server/git.md (Architecture/Modules/Server/git.md, rev 6): Merge, MergeSubpath, Reset, DeleteBranch.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **`-C/--cwd` 自相矛盾锁死日常合并与回滚（HP-GIT-8, 9, 10, 4）**：用户在 `/mnt/ws` 提交完毕（`dirty=false`）后就近执行 `bowl merge feat-a` 或 `bowl reset commit-1`，因 `control.Merge`/`Reset` 不接收 `sessionID` 并拒绝一切活跃写会话，命令必然以 `ErrSessionActive`（退出码 3）失败，迫使用户执行 5 步 `cd / -> umount -> merge --volume --branch -> mount -> cd` 仪式；同样，`bowl fork` 后缺少切换分支入口，且从脏分支 `fork` 会静默丢弃未提交改动。
2. **差异盲区、合并冲突死胡同与二次 `--subpath` 合并 LCA 缺陷（HP-GIT-6, 7, 8, 9）**：`bowl diff` 仅输出 `{path, kind, oldType, newType}` 且全 CLI 无 `show`/`cat` 文件读取命令，对比两历史提交或排查 `ErrMergeConflict` 需临时挂载多次再用宿主 `diff`；发生冲突后无逐文件策略或续合机制，手动编辑提交仅产单父提交并破坏 DAG 血缘。更严重的是，Agent 迭代调用 `bowl merge agent-exp --subpath /workspace` 时，首轮产生单父提交未记录源分支已合入提交，第二轮合并重算 LCA 回到最初分叉点，导致 `--strategy fail` 误报冲突或 `--strategy theirs` 静默覆盖 `main` 期间改动。
3. **静默丢弃脏工作区、误回滚不可找回与只读挂载一致性分裂（HP-GIT-1, 2, 5, 10, 13, HP-MNT-2）**：`bowl reset` 与 `bowl branch rm` 对未挂载脏分支直接调用 `layer.DiscardUpper`，无 `-f/--force` 或 `ErrDirtyUpper` 保护；回滚后保留的历史提交因无 `reflog`/`bowl log --all` 成为黑洞不可发现；`bowl commit` 对干净工作区返回退出码 2（与语法错误同码），在 `--subpath` 挂载下静默提交子路径之外的分支脏改动，且不像 `merge`/`reset` 那样失效本机 RO 挂载；而 RO 分支挂载在读取/遍历中途自动 `AckBranchHead` 又会引发跨提交撕裂读。

## 根因
`control` 版本变更接口未向持锁写会话本人开放安全栅栏；`git`/`Bowl CLI` 缺少内容级差异/文件读取、子路径合并祖先记录、脏 Upper 保护与 reflog 索引；RO 挂载刷新策略在自动推进与显式失效间缺乏统一边界。

## Dismiss / Resolution Note

Merged via /canon (incorporating user architectural decisions: in-place merge/reset for holding Kind==mount write session via control.ResolveClientMount + mount.BeginCommitFlush/Invalidate/EndCommitFlush while rejecting third-party & sandbox write locks; atomic in-place bowl switch via mount.Switch + control.SwitchSessionBranch; Style-A bowl fork zero-copy without switching mount, empty new Upper, stderr warning on dirty source + JSON {volumeID,branch,headCommitID}; bowl show <ref>:<path> via control.StatRef/ReadRefFile + bowl diff -p/--patch unified diff; file-level atomic merge with --resolve <path>=ours|theirs, -m/--message & default --strategy fail; MergeSubpath persists CommitInfo.SubpathSource{Subpath,SourceCommitID} for incremental LCA; ErrDirtyUpper + -f/--force on reset & branch rm + structured reset --json; Git-aligned bowl reflog only without log --all; commit --skip-empty, ErrEmptyUpper exit 3, ErrDirtyOutsideSubpath guard on --subpath mount, and local RO mount Invalidate; log [<ref>] drops --from with branch-first/commitID disambiguation; keep P0 #1 RO mount refresh unchanged without --refresh-mode/mount refresh/open-fd deferral). Updated revisions: Root@rev40, Happy-Paths@rev6, Versioning(Git)@rev16, Bowl-CLI@rev25, mount@rev23, control@rev32, volume@rev11, git@rev10, Tech-Stack@rev35.
