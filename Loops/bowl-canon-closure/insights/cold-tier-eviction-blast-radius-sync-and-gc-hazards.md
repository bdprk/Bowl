---
insight_key: cold-tier-eviction-blast-radius-sync-and-gc-hazards
title: 冷热清缓存误伤热卷、异步同步断点与全仓 GC 语义错位
priority: P1
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# 冷热清缓存误伤热卷、异步同步断点与全仓 GC 语义错位

## Summary

volume/image evict 会无差别驱逐被活跃分支头与运行中沙箱共享的 SYNCED 底层对象，且 HP-IMG-5 推荐管道因缺少过滤与原子失败而崩溃、卷与提交缺少本地缓存可观测性；异步 sync 缺 --wait、sync-status -q 错回显 batchID 且重启丢失批次与细粒度失败原因；顶层 bowl gc 从不回收孤立提交且 layer.GC 缺少 liveUpperIDs 根集存在误扫长活分支 Upper 的安全隐患。

## Evidence & Citations

Happy-Paths/Volumes-Storage.md (Architecture/Happy-Paths/Volumes-Storage.md, rev 3): HP-VOL-6, HP-VOL-7, HP-VOL-8, HP-VOL-9, HP-VOL-12, HP-VOL-13;
Happy-Paths/OCI-Images.md (Architecture/Happy-Paths/OCI-Images.md, rev 3): HP-IMG-4, HP-IMG-5, HP-IMG-7, HP-IMG-9;
Server/layer.md (Architecture/Modules/Server/layer.md, rev 13): EvictLayerLocal, GC;
Server/object-store.md (Architecture/Modules/Server/object-store.md, rev 28): Sync, BatchState, EvictLocal;
Server/control.md (Architecture/Modules/Server/control.md, rev 24): GCStorage, GCVolume, GCImages.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **共享层清缓存爆炸半径与管道断裂（HP-VOL-7, 12, HP-IMG-5, 7）**：用户执行 `bowl volume evict ws commit-1` 或 `bowl image evict alpine:3.20` 清理历史缓存时，`layer.EvictLayerLocal` 直接驱逐目标基底关联的全部 `SYNCED` 底层对象——包括正被其他卷最新分支头与运行中沙箱热读的共享基础层，使在线工作负载突发冷读延迟或 `ErrRemoteUnavailable` 故障。同时 HP-IMG-5 文档示例 `bowl image ls -q | bowl image evict -` 只要存在任一未同步镜像即整体报 `ErrNotSynced`（0 清理且不指明哪项未同步），且 `image ls` 无 `--sync-status`/`--local` 过滤；`CommitInfo`/`VolumeInfo` 无 `hasLocal`/`localCachedBytes`，清缓存前后完全黑盒。
2. **异步同步轮询断点与重启/失败黑盒（HP-VOL-6, 13, HP-IMG-4, 9）**：`volume/image sync` 缺少 `--wait`，且 `sync-status -q` 输出调用方自己传入的 `syncBatchID` 而非状态字符串导致脚本无法轮询；`volume sync` 仅支持单 `<commitID>` 且 `-q` 无法管道给要求冗余 `<volumeID>` 的 `volume sync-status`；`syncBatchID` 仅存内存重启即报 `ErrBatchNotFound` 且无批次列举命令；`object-store` 细粒度 `Failed []KeyFailure` 在上层坍缩为不透明 `Err`，且 `SYNC_ERROR` 重试状态迁移未定义。
3. **全仓 `bowl gc` 心智错位与 `layer.GC` 缺 `liveUpperIDs` 安全缺口（HP-VOL-8, 9）**：用户磁盘吃紧执行顶层 `bowl gc` 却从未触发 `volume.GC`（`reset`/`branch rm` 产生的孤立提交零回收），反而忽略 `--before` 立刻删除无标签镜像；`--before` 仅接受绝对 RFC3339 且省略时默认宽限窗不透明；更关键的是 `layer.GC(liveLayerIDs, createdBefore)` 未接收 `volume`/`git` 的 `liveUpperIDs` 存活根集，长活分支早于 `createdBefore` 创建的开放 Upper 面临被误判为崩溃孤儿 Upper 清理的风险；`volume gc --pin` 仅单次有效且无 `--dry-run` 或孤立提交发现入口。

## 根因
驱逐契约未考虑共享层活跃热度保护与状态观测；异步批次状态为易失内存且上层吞掉逐对象失败详情；协调 GC 的根集传递遗漏了活跃 Upper 且顶层 `bowl gc` 与单卷 `volume gc` 职责割裂。

## Dismiss / Resolution Note

Merged via /canon (incorporating human architectural decisions: strict hot-layer protection set covering active mounts + RUNNING/PAUSED sandboxes + volume.ListHeadLayers() active branch heads with per-target []EvictResult{freedBytes, skippedSharedBytes, error} and -f/--force override; HasLocal + LocalCachedBytes observability on ObjectMeta/LayerMeta/RepoInfo/CommitInfo/VolumeInfo/ImageRecord and bowl image ls --sync-status/--local/--dangling filters; volume/image sync --wait [--timeout], batch volume sync [<branch|commitID>...|-], remove redundant <volumeID> from volume sync-status & support stdin '-', fix sync-status -q to output STATUS, SYNC_ERROR->SYNCING idempotent retry, layer-encapsulated Failures []LayerSyncFailure hiding ObjectKey, and persisted sync_batches in ControlStore + bowl sync ls / HP-VOL-14; layer.GC(liveLayerIDs, liveUpperIDs, createdBefore, dryRun) root-set fix via git/volume.ListLiveLayers -> LiveLayerSet{LayerIDs, UpperIDs}, relative/RFC3339 --before with 1h default grace window & --dry-run across gc/volume gc/image gc, gentle default bowl gc protecting reflog with opt-in --include-volumes [1A], and Git-aligned single-run --pin + bowl fork/reflog without persistent pin/unpin or log --all [2A]). Updated revisions: Root@rev43, Happy-Paths@rev9, Volumes&Storage@rev8, OCI-Images@rev5, Bowl-CLI@rev31, control@rev38, volume@rev14, oci@rev8, git@rev12, layer@rev16, object-store@rev30, Tech-Stack@rev40.
