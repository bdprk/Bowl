---
solution_key: git-cwd-merge-reset-paradox-and-conflict-dead-end__opt2
insight_key: git-cwd-merge-reset-paradox-and-conflict-dead-end
title: 保持离线 merge/reset 栅栏，聚焦修复冲突检查、subpath LCA 与脏数据保护
option_rank: 2
value: Medium
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Versioning-Git.md
---

# 保持离线 merge/reset 栅栏，聚焦修复冲突检查、subpath LCA 与脏数据保护

## Summary & Tradeoffs

低耦合稳健方案：保持 control.Merge/Reset 严格离线（不引入持锁写挂载缓存失效复杂度），将 -C/--cwd 推断明确限定于只读与提交命令并在 ErrSessionActive 错误信息中直接列出阻塞挂载路径；同时修复重复 merge --subpath LCA 缺陷、新增 bowl show、加上 reset/branch rm 的 -f 脏数据保护与 bowl log --all。代价是日常合并仍需先卸载挂载。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Versioning (Git)` (Architecture/Happy-Paths/Versioning-Git.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `git` (Architecture/Modules/Server/git.md)

## 具体契约修订清单
1. 在 `Bowl-CLI.md` 明确 `bowl merge`/`bowl reset` 不支持活跃写挂载内执行，并在 `ErrSessionActive` 结构化错误中附带占用 `sessionID` 与本机 `mountPath` 提示。
2. 新增 `bowl show <ref>:<path>` 解决历史对比与冲突盲区；在 `git.MergeSubpath` 记录已合并子路径源提交修复二次合并 LCA 缺陷。
3. 为 `bowl reset` 与 `bowl branch rm` 补齐 `ErrDirtyUpper` + `-f/--force` 守卫，新增 `bowl log --all`（含孤立提交），统一 `bowl commit` 调用 `mount.Invalidate` 刷新本机 RO 挂载。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1 refined with in-place mount merge/reset/switch, Style-A fork, bowl show/diff -p, --resolve, SubpathMergeSource LCA, bowl reflog, and P0 #1 RO mount kept unchanged) merged via /canon.
