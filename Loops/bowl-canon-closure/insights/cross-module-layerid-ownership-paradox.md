---
insight_key: cross-module-layerid-ownership-paradox
title: 跨模块 LayerID 归属分裂致删卷毁层与镜像在用保护失效
priority: P0
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261213-163800
---

# 跨模块 LayerID 归属分裂致删卷毁层与镜像在用保护失效

## Summary

跨模块不可变层 LayerID 存在双向归属矛盾：volume clone、extract("/") 与沙箱 --from-volume 经 git.CreateRepoFromSubpath(..., "/") 在独立仓库间直接复用源提交 BaseLayerID，而 git.DeleteRepo 与 git.GC 调用 layer.DeleteLayers 时零跨仓保护，删除或回收任一卷会触发意外 ErrLayerInUse 或永久毁坏兄弟卷根层；反过来，volume create --image 经 StackLayers 铸造新 LayerID，导致 volume.ListLiveLayers 永不含 ImageRecord.RootLayerID，使 oci.Remove 的 ErrImageInUse 与 image gc --all 在用保护全面失效。

## Evidence & Citations

Happy-Paths/Volumes-Storage.md (Architecture/Happy-Paths/Volumes-Storage.md, rev 14): HP-VOL-1, HP-VOL-5, HP-VOL-8, HP-VOL-9, HP-VOL-10, HP-VOL-12, HP-VOL-15;
Happy-Paths/OCI-Images.md (Architecture/Happy-Paths/OCI-Images.md, rev 7): HP-IMG-6, HP-IMG-10;
Happy-Paths/Multi-Volume-Sandbox.md (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24): HP-SBX-1, HP-SBX-13, HP-SBX-22;
Server/git.md (Architecture/Modules/Server/git.md, rev 15): CreateRepoFromSubpath, DeleteRepo, GC;
Server/layer.md (Architecture/Modules/Server/layer.md, rev 16): StackLayers, DeleteLayers, LAYER-INV-1;
Server/oci.md (Architecture/Modules/Server/oci.md, rev 10): Remove, GC;
Server/control.md (Architecture/Modules/Server/control.md, rev 46): RemoveImage, GCImages, GCStorage, DeleteVolume, GCVolume;
Server/volume.md (Architecture/Modules/Server/volume.md, rev 25): CreateFromImage, CloneFromRef, ExtractSubpath, ListLiveLayers.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **克隆卷与 `--from-volume` 沙箱删卷/GC 触发静默毁层或意外 `ErrLayerInUse`（HP-VOL-5, 8, 9, 10, 15；HP-SBX-1, 13, 22）**：
   - 开发者或编排 Agent 执行 `bowl volume clone base-rootfs my-rootfs`（`HP-VOL-15`）、`bowl volume extract base-rootfs / my-rootfs`（`HP-VOL-5`）或 `bowl sandbox run --from-volume base-rootfs --rm -- pytest`（`HP-SBX-1/22`），底层均经 `git.CreateRepoFromSubpath(..., "/")` 直接复用源提交的不可变 `BaseLayerID`。
   - 随后删除任一卷（`bowl volume rm`、`HP-VOL-10`，或 `--rm` 触发 `DestroySandbox -> volume.DeleteVolume`）或对其执行回收（`bowl volume gc`、`HP-VOL-8` 或 `bowl gc --include-volumes`、`HP-VOL-9`）时，`git.DeleteRepo` / `git.GC` 直接调用 `layer.DeleteLayers(repoLayerIDs)` 且既无跨仓保护集也未处理 `ErrLayerInUse`。
   - 若兄弟卷的活跃 `Upper` 仍挂在该共享层上，`layer.DeleteLayers` 返回 `ErrLayerInUse` 导致删卷或沙箱销毁异常失败；若兄弟卷已发生新提交（`Upper` 已迁至新层，而根提交仍引用该共享 `BaseLayerID`），`layer.DeleteLayers` 将直接成功并永久销毁该 `LayerID`，静默损坏存活卷的历史提交图谱（后续 `log`/`diff`/`reset`/`mount --commit` 报 `ErrLayerNotFound`），直接违背 `HP-VOL-10` 与 `HP-VOL-15` 的独立隔离承诺。
2. **`volume create --image` 铸造新 `LayerID` 导致镜像在用保护全面失效（HP-VOL-1, 12；HP-IMG-6, 10）**：
   - `HP-VOL-1` 经 `git.CreateRepoFromLayers("ws", [imageRecord.RootLayerID]) -> layer.StackLayers([imageRecord.RootLayerID])` 初始化卷，按 `LAYER-INV-1`（`LayerID 每次创建全局唯一且严格不可变`）必然产出全新 `baseLayerID != imageRecord.RootLayerID`。
   - `control.RemoveImage` 与 `control.GCImages` 仅将 `volume.ListLiveLayers(extraPinnedCommits).LayerIDs` 作为 `pinnedLayerIDs` 传入 `oci.Remove` / `oci.GC`，而 `oci` 严格以 `ImageRecord.RootLayerID ∈ pinnedLayerIDs` 判断镜像是否被存活卷或沙箱引用。
   - 结果：即使存在存活卷 `ws` 或运行中沙箱，`bowl image rm alpine:3.20`（不带 `-f`）永不触发 `ErrImageInUse`，`bowl image gc --all` 也会静默删除该镜像目录记录，破坏 `HP-VOL-12`「`imageDigest` 可直接传入 `bowl image inspect <imageDigest>` 离线反查镜像详情」的端到端承诺并丢失 ChainID 缓存去重。

## 根因
`layer` 仅对不同 `LayerID` 间的底层 `ObjectKey` 做共享安全引用计数，而将 `LayerID` 本身视为单主记录（`DeleteLayers` 仅校验是否被打开中 `Upper` 绑定）。上层 `git` 与 `oci` 对 `LayerID` 是否跨实体共享存在完全相反的隐含假设：`HP-VOL-15`/`CreateRepoFromSubpath(..., "/")` 假定可直接共享 `LayerID` 却未在 `git.DeleteRepo`/`git.GC` 建立跨仓保护；`oci.Remove`/`oci.GC` 假定 `volume` 直接持有 `ImageRecord.RootLayerID` 而 `HP-VOL-1` 实际通过 `StackLayers` 铸造了新 `LayerID`。

## 关键契约摘录
- `layer` (rev 16): `LAYER-INV-1：LayerID 每次创建全局唯一且严格不可变`；`DeleteLayers 幂等销毁目标层记录（若正被打开中 Upper 绑定为 BaseLayer 返回 ErrLayerInUse），仅对不再被任何存活层或打开中 Upper 引用的底层对象调用 object-store.Delete。`
- `git` (rev 15): `CreateRepoFromSubpath 从 (srcRepoID, source) 提取已存在目录 subpath（允许 "/" 表示零拷贝复用目标提交不可变根层进行整仓克隆）`；`DeleteRepo 删除仓库元信息并经 layer.DiscardUpper 与 layer.DeleteLayers 释放全部关联工作区与层。`
- `Volumes & Storage` (rev 14): `HP-VOL-1：git.CreateRepoFromLayers("ws", [imageRecord.RootLayerID]) -> layer.StackLayers([imageRecord.RootLayerID]) -> baseLayerID`；`HP-VOL-10：与被删卷共享同一基础镜像或不可变层的其他存活逻辑卷及本地镜像目录均保持完整可用、零数据损坏。`
- `oci` (rev 10): `若...目标镜像 RootLayerID 位于 pinnedLayerIDs 保护集内且 opts.Force==false，原子拒绝并返回 ErrImageInUse`；`在 opts.All==true 时额外回收全部 RootLayerID 不在 pinnedLayerIDs 保护集中的本地 ImageRecord`

## Dismiss / Resolution Note

Merged via /canon (human-approved Option 1: strict single-owner LayerID isolation via single-element layer.StackLayers([srcBaseLayerID]) on CreateRepoFromSubpath("/") + volume.LiveRefs{LayerIDs, UpperIDs, ImageDigests} + oci.ImagePinSet in Remove/GC). Updated revisions: Volumes&Storage@rev18, OCI-Images@rev9, git@rev18, volume@rev32, oci@rev14, control@rev50.
