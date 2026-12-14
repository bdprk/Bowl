---
solution_key: cross-module-layerid-ownership-paradox__opt2
insight_key: cross-module-layerid-ownership-paradox
title: 允许跨仓与镜像直接共享 LayerID 并补齐跨模块保护集删层
option_rank: 2
value: Medium
scope: Medium
risk: Medium
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Modules/Server/git.md
---

# 允许跨仓与镜像直接共享 LayerID 并补齐跨模块保护集删层

## Summary & Tradeoffs

替代方案：放弃单主 LayerID 约束，改为在单层建卷与整卷克隆时直接复用同一 LayerID（使 oci 仅凭 LayerID 即可匹配存活卷），同时改造 git.DeleteRepo 与 git.GC 在删层前排除其他存活仓库与外部 oci 存活层保护集并跳过 ErrLayerInUse。无需新增镜像摘要保护集，但将 control.DeleteVolume/GCVolume 与 oci.ListLiveLayers 强耦合且增加了并发删卷的跨仓锁复杂度。

## Spec / Revision Proposal

## Change Scope
Module-only + Happy-Path（不引入新模块依赖边，严格遵守 0 [LEAK]）

### 目标 Architecture 文档
- `Server/git` (Architecture/Modules/Server/git.md, current rev 15)
- `Server/volume` (Architecture/Modules/Server/volume.md, current rev 25)
- `Server/control` (Architecture/Modules/Server/control.md, current rev 46)
- `Happy-Paths/Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md, current rev 14)

## 具体契约修订清单
1. **单层建卷直接复用 `RootLayerID`（对齐 `oci.Remove`/`oci.GC`）**：
   - 修订 `Server/git`（rev 15，Intention 1 `CreateRepoFromLayers`）与 `Happy-Paths/Volumes & Storage`（rev 14，`HP-VOL-1`）：当 `len(baseLayerIDs) == 1` 时不再调用 `layer.StackLayers` 铸造新层，而是直接将 `baseLayerIDs[0]`（即 `imageRecord.RootLayerID`）绑定为根提交 `BaseLayerID`，使 `volume.ListLiveLayers` 天然包含 `imageRecord.RootLayerID`。
2. **为 `git.DeleteRepo` 与 `git.GC` 补齐跨仓与外部保护集**：
   - 修订 `Server/git`（rev 15，Intention 1 & Intention 5）：
     - 将 `DeleteRepo(repoID string, externalPinnedLayerIDs []LayerID) error` 与 `GCOptions`（新增 `ExternalPinnedLayerIDs []LayerID`）扩展为接收外部保护层集。
     - 规定 `DeleteRepo` 与 `GC` 在调用 `layer.DeleteLayers` 前，必须排除「仍被任意其他存活 `git` 仓库提交或活跃 `Upper` 引用」以及「位于 `externalPinnedLayerIDs` 中」的 `LayerID`，并在底层返回 `ErrLayerInUse` 时安全跳过而不阻断删卷或 GC。
   - 修订 `Server/volume`（rev 25，Intention 1 & Intention 4）：在 `DeleteVolume(volumeID string, externalPinnedLayerIDs []LayerID)` 与 `GC`（复用 `git.GCOptions.ExternalPinnedLayerIDs`）透传外部保护层集。
   - 修订 `Server/control`（rev 46，Intention 3 `DeleteVolume` / `GCVolume` / `GCStorage`）：调用 `volume.DeleteVolume` 与 `volume.GC` 前先经 `oci.ListLiveLayers()` 拉取全部镜像存活层作为 `externalPinnedLayerIDs` 传入，防止删卷或单卷 GC 误毁被本地镜像目录引用的 `RootLayerID`。
   - 同步更新 `Happy-Paths/Volumes & Storage`（rev 14）`HP-VOL-1`、`HP-VOL-8`、`HP-VOL-10` Top-Down Flow。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1: strict single-owner LayerID isolation + explicit ImagePinSet/LiveRefs) merged via /canon.
