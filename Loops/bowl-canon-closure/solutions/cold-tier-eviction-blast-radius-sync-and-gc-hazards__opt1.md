---
solution_key: cold-tier-eviction-blast-radius-sync-and-gc-hazards__opt1
insight_key: cold-tier-eviction-blast-radius-sync-and-gc-hazards
title: 热层保护驱逐 + 同步 --wait 与持久化批次 + 统一协调 GC 与 liveUpperIDs 根集
option_rank: 1
value: High
scope: Large
risk: Medium
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Volumes-Storage.md
---

# 热层保护驱逐 + 同步 --wait 与持久化批次 + 统一协调 GC 与 liveUpperIDs 根集

## Summary & Tradeoffs

推荐方案：系统性加固 Bowl 冷热分层与垃圾回收生命周期——驱逐默认保护活跃分支头/运行沙箱共享热层并开放缓存可观测性；异步同步支持 --wait、批量与重启后批次可查及 SYNC_ERROR 重试；全仓 bowl gc 补齐 liveUpperIDs 防误扫根集、支持相对宽限时长与 --dry-run，并理清与单卷 GC 的协作关系。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，不引入新模块依赖边）

### 目标 Architecture 文档
- `Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md)
- `OCI Images` (Architecture/Happy-Paths/OCI-Images.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `control` (Architecture/Modules/Server/control.md)
- `layer` (Architecture/Modules/Server/layer.md)
- `object-store` (Architecture/Modules/Server/object-store.md)
- `volume` (Architecture/Modules/Server/volume.md)

## 具体契约修订清单
1. **热层保护驱逐、缓存可观测性与管道修复（HP-VOL-7, 12, HP-IMG-5, 7）**：
   - 修订 `control.EvictVolumeCommitLocal`/`EvictImageLocal` 与 `layer.EvictLayerLocal`：新增热层保护根集 `protectedLayerIDs`（汇总全部活跃分支头、活跃挂载与 RUNNING/PAUSED 沙箱正在使用的底层），默认跳过共享热对象（仅传 `-f/--force` 强制驱逐），按目标逐项执行并返回结构化 `[]EvictResult`（含 `target`、`ok`、`freedBytes`、`skippedSharedBytes`、`error`），既修复 `HP-IMG-5` 推荐管道的原子炸毁问题又统一 `--json` 输出。
   - 在 `CommitInfo` 与 `VolumeInfo` 补齐 `HasLocal bool` 与 `LocalCachedBytes uint64`；为 `bowl image ls` 新增 `--sync-status <state>`、`--local` 与 `--dangling` 过滤标志。
2. **闭环异步同步体验与故障恢复（HP-VOL-6, 13, HP-IMG-4, 9）**：
   - 为 `bowl volume sync` 与 `bowl image sync` 新增 `--wait`（阻塞至收敛或超时并返回最终状态）；`volume sync` 支持 `<branch|commitID>...` 与 stdin `-` 批量同步（省略目标默认同步默认分支头）。
   - 修订 `bowl volume sync-status <syncBatchID>` 移除冗余 `<volumeID>` 参数（与 `image sync-status` 对齐，可直接接 `volume sync -q` 管道）；将两类 `sync-status -q` 输出由回显 `syncBatchID` 修正为输出 `STATUS`（`LOCAL|SYNCING|SYNCED|SYNC_ERROR`）。
   - 持久化最近同步批次元数据并新增 `bowl sync ls` 查询接口，在上层 `CommitSyncState`/`ImageSyncState` 透出 `Failed []KeyFailure` 详情并在 `object-store.Sync` 明确定义 `SYNC_ERROR -> SYNCING` 幂等重试状态迁移。
3. **修复 `layer.GC` 存活 Upper 根集与理顺全仓 `bowl gc`（HP-VOL-8, 9）**：
   - **安全修复**：将 `layer.GC` 签名扩展为 `layer.GC(liveLayerIDs, liveUpperIDs, createdBefore)`，由 `git.ListLiveLayers` 同步返回全部存活分支的 `liveUpperIDs`，根除长活分支未提交 Upper 超龄被误清扫的安全漏洞。
   - 修订 `HP-VOL-8/9` 与 `control.GCStorage`：`bowl gc` 新增 `--include-volumes`（默认或显式联动执行全部卷的不可达提交清理，文档明示职责边界）与 `--dry-run`，`--before` 同时支持 RFC3339 与相对时长（如 `24h`、`7d`，并明示默认宽限窗口如 `1h`），并让 `oci.GC` 遵循同一宽限窗口；为 `bowl volume gc` 增加 `--dry-run`，将孤立提交保护升级为持久化钉住 `bowl volume pin / unpin`（兼容单次 `--pin`）并配合 `bowl log --all` 可发现不可达提交。

## Delivery Notes

Merged via /canon (incorporating human architectural decisions: strict hot-layer protection set covering active mounts + RUNNING/PAUSED sandboxes + volume.ListHeadLayers() active branch heads with per-target []EvictResult{freedBytes, skippedSharedBytes, error} and -f/--force override; HasLocal + LocalCachedBytes observability on ObjectMeta/LayerMeta/RepoInfo/CommitInfo/VolumeInfo/ImageRecord and bowl image ls --sync-status/--local/--dangling filters; volume/image sync --wait [--timeout], batch volume sync [<branch|commitID>...|-], remove redundant <volumeID> from volume sync-status & support stdin '-', fix sync-status -q to output STATUS, SYNC_ERROR->SYNCING idempotent retry, layer-encapsulated Failures []LayerSyncFailure hiding ObjectKey, and persisted sync_batches in ControlStore + bowl sync ls / HP-VOL-14; layer.GC(liveLayerIDs, liveUpperIDs, createdBefore, dryRun) root-set fix via git/volume.ListLiveLayers -> LiveLayerSet{LayerIDs, UpperIDs}, relative/RFC3339 --before with 1h default grace window & --dry-run across gc/volume gc/image gc, gentle default bowl gc protecting reflog with opt-in --include-volumes [1A], and Git-aligned single-run --pin + bowl fork/reflog without persistent pin/unpin or log --all [2A]). Updated revisions: Root@rev43, Happy-Paths@rev9, Volumes&Storage@rev8, OCI-Images@rev5, Bowl-CLI@rev31, control@rev38, volume@rev14, oci@rev8, git@rev12, layer@rev16, object-store@rev30, Tech-Stack@rev40.
