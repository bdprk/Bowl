---
solution_key: storage-haslocal-volume-du-clone-and-stale-contract-drift__opt2
insight_key: storage-haslocal-volume-du-clone-and-stale-contract-drift
title: 最小契约收敛：保留全量 HasLocal、删 MeasureLayers 改叠后回滚并收紧 du/sync -
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Happy-Paths/Volumes-Storage.md
---

# 最小契约收敛：保留全量 HasLocal、删 MeasureLayers 改叠后回滚并收紧 du/sync -

## Summary & Tradeoffs

保守替代方案：不在 layer 新增任何公开接口——保留 layer.md 既有 HasLocal 全量语义而调整展示列区分局部缓存，移除 git.MeasureLayers 改为叠层后校验超额即回滚，将 volume du 锁定为仅统计已提交头（与 extract/clone 配额预估对齐）并对 volume sync - 的 0 行输入快速报错。改动面最小，但牺牲了 du 对实时脏工作区的直觉及空流管道的宽容度。

## Spec / Revision Proposal

## Change Scope
Module-only + Happy-Path（不引入新模块依赖边，零新增 `layer` 接口，严格遵守 0 [LEAK]）

### 目标 Architecture 文档
- `Server/git` (Architecture/Modules/Server/git.md, current rev 15)
- `Server/volume` (Architecture/Modules/Server/volume.md, current rev 25)
- `Client/Bowl-CLI` (Architecture/Modules/Client/Bowl-CLI.md, current rev 42)
- `Happy-Paths/Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md, current rev 14)
- `Happy-Paths/OCI Images` (Architecture/Happy-Paths/OCI-Images.md, current rev 7)

## 具体契约修订清单
1. **保留 `layer.md` 全量 `HasLocal` 并消除 CLI/HP 冲突**：
   - 保持 `layer.md` `HasLocal`（全部底层对象 `FULL`）不变；修订 `HP-VOL-7` 与 `HP-IMG-5` 断言，明确「存在任一非 `FULL` 对象即 `hasLocal=false`，部分/共享缓存由 `localCachedBytes > 0` 观测」；在 `Bowl-CLI.md` 将 `image ls` TSV 列由 `LOCAL` 改为 `LOCAL_CACHED_BYTES`（或 `FULL_LOCAL`），避免 `--local`（`LocalCachedBytes > 0`）筛选结果展示 `LOCAL=false` 的表观矛盾。
2. **清除 `VolumeInfo.ephemeralBytes` / `ephemeralEntries` 残留幽灵断言**：
   - 同方案 1，从 `HP-VOL-1, 2, 11`、`HP-VOL-10` 与 `volume.md` Intention 1 导语清除过期瞬态用量字段与注释。
3. **将 `volume du` 锁定为已提交头口径并补齐 `clone` 警告**：
   - 规定 `git.MeasureSubpath` / `bowl volume du` 对 `Ref{Kind: "branch"}` 仅统计该分支已提交 `HeadCommitID`（与 `volume extract` / `volume clone` 100% 同口径，遇脏分支向 `stderr` 输出忽略未提交变更警告），补齐 `--from` 默认 `defaultBranch`、`--subpath` 默认 `/` 及 `-q -> sizeBytes`；同步为 `bowl volume clone` 补齐脏分支 `stderr` 警告。
4. **移除 `git.MeasureLayers` 并收紧 `volume sync -` 空输入校验**：
   - 从 `Server/git`（rev 15）移除 `MeasureLayers`；修订 `Server/volume`（rev 25，`CreateFromLayers`）与 `HP-VOL-3`：先经 `git.CreateRepoFromLayers` 完成零拷贝 `StackLayers` 并读取精确去重 `UsedBytes`/`UsedEntries`，若超过显式配额则原子调用 `git.DeleteRepo` 回滚并返回 `ErrQuotaExceeded`。
   - 修订 `Client/Bowl-CLI`（rev 42）：将 `volume sync` 移出 0 行空操作列表，规定 `bowl volume sync <id> -` 读到 0 条非空输入时直接返回退出码 2 `ErrInvalidInput`（与 `git.SyncCommits` 要求非空 `commitIDs` 及 `volume sync-status -` 管道严格对齐）。

## Delivery Notes

_None_
