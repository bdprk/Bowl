---
solution_key: sandbox-parallelism-root-lock-and-mount-ergonomics__opt2
insight_key: sandbox-parallelism-root-lock-and-mount-ergonomics
title: "轻量增强：--auto-fork-root 自动分叉 + @commit 挂载消歧 + status/diff --sandbox"
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 轻量增强：--auto-fork-root 自动分叉 + @commit 挂载消歧 + status/diff --sandbox

## Summary & Tradeoffs

不改变底层沙箱仅支持可写 RootBranch 的运行模型，通过 CLI 编排层新增 --auto-fork-root（自动创建并在 rm 时清理沙箱专属根分支）缓解并行冲突，用 vol@commit 与 vol:branch 最小化消歧现有冒号语法，并补齐 status/diff --sandbox 与独立 --tmp-bytes 限额。实现轻，但会在卷内产生大量临时分支。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `sandbox` (Architecture/Modules/Server/sandbox.md)

## 具体契约修订清单
1. 在 `bowl sandbox create` 新增 `--auto-fork-root`（自动从指定根分支 `fork` 沙箱专属分支并在 `sandbox rm` 时自动清理），并在 `ResourceLimits` 新增独立 `/tmp` 字节上限 `--tmp-bytes`。
2. 沿用简短挂载语法但明确分隔符消歧：`vol:branch=/path` 表示分支、`vol@commit=/path` 表示提交（自动隐含 `:ro`）、子路径以 `#/subpath` 后缀表达（零位置歧义）。
3. 将 `--sandbox <id> [--target </path>]` 对称补齐至 `bowl status` 与 `bowl diff`。

## Delivery Notes

Superseded by human-approved Canon revision (zero-copy derived managed root volumes, sandbox-owned /tmp ResourceLimits, Style-A --mount + nested mounts + mount-aligned RO RefreshReadMount, --sandbox symmetry & sandbox run) merged via /canon.
