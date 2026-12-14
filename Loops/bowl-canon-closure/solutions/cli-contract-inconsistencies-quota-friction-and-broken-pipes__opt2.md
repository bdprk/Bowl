---
solution_key: cli-contract-inconsistencies-quota-friction-and-broken-pipes__opt2
insight_key: cli-contract-inconsistencies-quota-friction-and-broken-pipes
title: 最小契约校准：仅修复断裂管道、JSON 漂移、原子调额与 extract 警告
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Modules/Client/Bowl-CLI.md
---

# 最小契约校准：仅修复断裂管道、JSON 漂移、原子调额与 extract 警告

## Summary & Tradeoffs

纯契约对齐方案：不新增 session kick、volume du 或默认配额，仅修复直接破坏脚本和文档自洽的缺陷（session ls 补 --kind、reset/tag/evict 补合法 JSON 输出、对齐 HP-NET-7 与 HP-MNT-1/8 Schema、服务端原子 QuotaPatch 与 extract 脏分支显式警告）。改动极小，但保留了必填双配额与缺少用量预估的交互摩擦。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `Mount & POSIX` (Architecture/Happy-Paths/Mount-POSIX.md)
- `Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md)
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md)

## 具体契约修订清单
1. 在 `bowl session ls` 补齐 `--kind mount|sandbox` 过滤并更新 `HP-MNT-4/13` 管道示例（暂不新增 `session kick`）。
2. 为 `reset`/`image tag`/`volume evict`/`image evict` 补齐合法 `--json` 输出对象或数组，并对齐 `HP-NET-7`、`HP-MNT-1/8` 与 `mount.md` 字段定义。
3. 将 `UpdateVolumeQuota` 改为服务端原子 `QuotaPatch`，并在 `bowl volume extract --from <branch>` 遇脏分支时向 stderr 明确警告仅提取已提交快照（保持 `--max-bytes`/`--max-entries` 显式必填）。

## Delivery Notes

Superseded by human-approved Canon revision (session ls --kind/--branch + bowl session kick, image tag JSON + sandbox ls pagination + HP-NET-7 alignment, default quotas + atomic QuotaPatch + VolumeInfo breakdown + volume clone/du without leaking layer inspect) merged via /canon.
