---
solution_key: cold-tier-eviction-blast-radius-sync-and-gc-hazards__opt2
insight_key: cold-tier-eviction-blast-radius-sync-and-gc-hazards
title: 安全底线方案：修复 liveUpperIDs 与热层驱逐保护 + --wait 同步与过滤标志
option_rank: 2
value: Medium
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Volumes-Storage.md
---

# 安全底线方案：修复 liveUpperIDs 与热层驱逐保护 + --wait 同步与过滤标志

## Summary & Tradeoffs

轻量化方案：优先修复 layer.GC 缺失 liveUpperIDs 安全缺口、为 evict 加上活跃热层保护及 image ls --sync-status/--local 过滤、为 sync 增加 --wait 并修正 sync-status -q 与 SYNC_ERROR 重试，保持 syncBatchID 易失（重启后幂等重跑 sync）且不新增持久化 pin/sync ls 子命令。范围更紧凑，但重启后丢失历史批次诊断。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md)
- `OCI Images` (Architecture/Happy-Paths/OCI-Images.md)
- `layer` (Architecture/Modules/Server/layer.md)
- `object-store` (Architecture/Modules/Server/object-store.md)

## 具体契约修订清单
1. `layer.GC` 补齐 `liveUpperIDs` 根集保护；`bowl gc` 与 `bowl volume gc` 新增 `--dry-run` 并支持相对时长 `--before 24h`，明确文档区分顶层孤儿清扫与单卷提交回收。
2. `layer.EvictLayerLocal` 增加共享热层保护，返回 `freedBytes` 并在 `CommitInfo`/`VolumeInfo` 补齐 `HasLocal`；`bowl image ls` 新增 `--sync-status` 与 `--local` 修复 `HP-IMG-5` 管道。
3. `volume/image sync` 新增 `--wait`，修正 `sync-status -q` 输出 `STATUS`，明确 `SYNC_ERROR -> SYNCING` 重试迁移（保持批次内存态，不引入 `sync ls` 与持久化 `pin`）。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1 refined with strict hot-layer protection, persisted sync_batches + bowl sync ls, layer-encapsulated Failures, liveUpperIDs root set, gentle default bowl gc with --include-volumes [1A], and Git-aligned single-run --pin without persistent pin/unpin or log --all [2A]) merged via /canon.
