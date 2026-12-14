---
solution_key: cross-module-layerid-ownership-paradox__opt1
insight_key: cross-module-layerid-ownership-paradox
title: 确立单主 LayerID 隔离并引入显式镜像摘要保护集
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Modules/Server/git.md
---

# 确立单主 LayerID 隔离并引入显式镜像摘要保护集

## Summary & Tradeoffs

推荐方案：将「层对象零拷贝复用」与「跨模块镜像目录在用保护」彻底解耦——保持每个 git 仓库与 oci 镜像独占互不重叠的 LayerID（克隆与整卷提取经单元素零拷贝 StackLayers 铸造独立 LayerID，根治删卷/GC 误毁兄弟卷层），同时通过显式 pinnedImageDigests 保护所有存活卷（含克隆卷与派生根卷）引用的 OCI 镜像目录项。改动干净、0 跨仓 LayerID 引用计数复杂度且完全契合 LAYER-INV-1。

## Spec / Revision Proposal

## Change Scope
Module-only + Happy-Path（不引入新模块依赖边，严格遵守 0 [LEAK]）

### 目标 Architecture 文档
- `Server/git` (Architecture/Modules/Server/git.md, current rev 15)
- `Server/volume` (Architecture/Modules/Server/volume.md, current rev 25)
- `Server/oci` (Architecture/Modules/Server/oci.md, current rev 10)
- `Server/control` (Architecture/Modules/Server/control.md, current rev 46)
- `Happy-Paths/Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md, current rev 14)
- `Happy-Paths/OCI Images` (Architecture/Happy-Paths/OCI-Images.md, current rev 7)

## 具体契约修订清单
1. **严格单主 `LayerID` 隔离（根治 `CloneFromRef` / `ExtractSubpath("/")` 删卷与 GC 毁层）**：
   - 修订 `Server/git`（rev 15，Intention 1 `CreateRepoFromSubpath` 与 `GIT-INV-1`）：明确当 `subpath == "/"` 时，必须通过 `layer.StackLayers([srcBaseLayerID])` 以纯元数据零拷贝方式为 `targetRepoID` 根提交铸造全新唯一 `LayerID`（底层 `ObjectKey` 零拷贝共享，但仓库间绝不共享同一 `LayerID`）；`DeleteRepo` 与 `GC` 因此天然只销毁本仓独享 `LayerID`，绝不触碰或因 `ErrLayerInUse` 阻塞源卷、克隆卷或 OCI 镜像的 `LayerID`。
   - 同步更新 `Happy-Paths/Volumes & Storage`（rev 14）`HP-VOL-15` Top-Down Call，明确 `git.CreateRepoFromSubpath(..., "/") -> layer.StackLayers([srcBaseLayerID])`（零数据块拷贝、独立 `LayerID` 归属）。
2. **显式镜像摘要保护集 `ImagePinSet`（修复 `ErrImageInUse` 与 `image gc --all` 保护）**：
   - 修订 `Server/volume`（rev 25，Intention 4 `VolumeSync`）：在 `ListLiveLayers(extraPinnedCommits []string)` 返回值或并列新增 `ListLiveImageDigests() ([]string, error)`（推荐直接在 `volume.LiveLayerSet` 或新增 `volume.LiveRefs{LayerIDs []LayerID, UpperIDs []string, ImageDigests []string}` 中返回），汇总全部存活卷（含由 `CloneFromRef` 与沙箱 `--from-volume`/`--image` 派生的托管根卷）非空 `VolumeInfo.ImageDigest` 的去重集合。
   - 修订 `Server/oci`（rev 10，Intention 3 `ImageLifecycle`）：新增轻量值类型 `type ImagePinSet struct { ImageDigests []string; LayerIDs []LayerID }`，将 `Remove(refOrDigest string, opts RemoveImageOptions, pins ImagePinSet)` 与 `GC(pins ImagePinSet, opts GCOptions)` 升级为同时校验 `record.ManifestDigest ∈ pins.ImageDigests || record.RootLayerID ∈ pins.LayerIDs`：
     - `Remove` 在 `opts.Force == false` 时若命中 `pins.ImageDigests` 或 `pins.LayerIDs` 立即原子返回 `ErrImageInUse`；在 `opts.Force == true` 时解绑并移出镜像目录记录，仅对不在 `pins.LayerIDs` 且不被剩余镜像引用的层调用 `layer.DeleteLayers`（存活卷自身持有独立 `LayerID`，其底层 `ObjectKey` 由 `layer` 共享安全保护，彻底不受 `image rm -f` 破坏）。
     - `GC` 在 `opts.All == true` 时严格保留全部命中 `pins.ImageDigests` 或 `pins.LayerIDs` 的本地 `ImageRecord`（保障 `HP-VOL-12` 的 `bowl image inspect <imageDigest>` 离线反查在卷存活期间恒可用）。
   - 修订 `Server/control`（rev 46，Intention 3 `RemoveImage` / `GCImages` / `GCStorage`）：汇总 `volume` 的 `liveLayerIDs` 与 `liveImageDigests` 构造 `oci.ImagePinSet` 传入 `oci.Remove` 与 `oci.GC`。
   - 同步更新 `Happy-Paths/OCI Images`（rev 7）`HP-IMG-6`、`HP-IMG-10` 与 `Happy-Paths/Volumes & Storage`（rev 14）`HP-VOL-9` Top-Down Flow 中的 `ImagePinSet` 传递描述。

## Delivery Notes

Merged via /canon (human-approved Option 1: strict single-owner LayerID isolation via single-element layer.StackLayers([srcBaseLayerID]) on CreateRepoFromSubpath("/") + volume.LiveRefs{LayerIDs, UpperIDs, ImageDigests} + oci.ImagePinSet in Remove/GC). Updated revisions: Volumes&Storage@rev18, OCI-Images@rev9, git@rev18, volume@rev32, oci@rev14, control@rev50.
