---
insight_key: storage-haslocal-volume-du-clone-and-stale-contract-drift
title: 存储观测、du/clone 语义与卷契约多处漂移冲突
priority: P1
altitude: Medium
state: Active
substantive_update: true
last_run_id: run-20261213-163800
---

# 存储观测、du/clone 语义与卷契约多处漂移冲突

## Summary

存储与卷能力域存在四处直接契约冲突与缺口：hasLocal 在 layer.md（100% FULL）、HP-VOL-7/image ls --local（LocalCachedBytes > 0）与 HP-IMG-5（独享对象清空）间三向自相矛盾；Volumes-Storage.md 仍断言已被 volume.md 移除的 VolumeInfo.ephemeralBytes/ephemeralEntries；新增的 volume du 未定义脏分支度量口径与默认值/-q 且 volume clone 缺失脏分支 stderr 警告；volume sync - 的 0 行返回 [] 与对象 JSON 冲突，且 HP-VOL-3 经 StatLayer 无法做跨层去重计量。

## Evidence & Citations

Happy-Paths/Volumes-Storage.md (Architecture/Happy-Paths/Volumes-Storage.md, rev 14): HP-VOL-1, HP-VOL-2, HP-VOL-3, HP-VOL-6, HP-VOL-7, HP-VOL-10, HP-VOL-11, HP-VOL-12, HP-VOL-15, HP-VOL-16;
Happy-Paths/OCI-Images.md (Architecture/Happy-Paths/OCI-Images.md, rev 7): HP-IMG-5, HP-IMG-7;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 42): Global Surface, Intention 2, Intention 3;
Server/volume.md (Architecture/Modules/Server/volume.md, rev 25): VolumeInfo, Intention 1, VOL-INV-2;
Server/git.md (Architecture/Modules/Server/git.md, rev 15): MeasureLayers, MeasureSubpath;
Server/layer.md (Architecture/Modules/Server/layer.md, rev 16): LayerMeta, StatLayer;
Server/oci.md (Architecture/Modules/Server/oci.md, rev 10): ImageFilter.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **`hasLocal` 与 `--local` 三向语义矛盾（HP-VOL-7, 11, 12；HP-IMG-5, 7）**：
   - `layer.md` 定义 `HasLocal` 为「当且仅当该层全部底层对象 `CacheState` 为 `FULL` 时为 `true`」（100% 完整本地缓存）；
   - `HP-VOL-7` 定义 `hasLocal=false` 仅在「全部关联层均无本地副本」时成立（即 `localCachedBytes == 0`）；`oci.md` 与 `Bowl-CLI.md` 也将 `--local`（`LocalOnly`）定义为 `LocalCachedBytes > 0`；
   - `HP-IMG-5` 又断言「独享对象全部清空时 `hasLocal` 变为 `false`」。
   - 结果：非强制 `evict` 跳过热共享层后（或按区间懒读产生 `PARTIAL` 后），`0 < localCachedBytes < sizeBytes`，`bowl image ls --local` 会输出 `LOCAL=false` 的自相矛盾行，`bowl image ls --sync-status SYNCED --local -q | bowl image evict -` 反复重复选中已清缓存镜像，且 `HP-VOL-7` 的黑盒断言直接失败。
2. **`VolumeInfo.ephemeralBytes` / `ephemeralEntries` 残留幽灵字段冲突（HP-VOL-1, 2, 11；HP-VOL-10）**：
   - `volume.md`（rev 25）已将 `/tmp` 瞬态配额彻底迁入 `sandbox` 并从 `VolumeInfo` 移除 `EphemeralBytes` 与 `EphemeralEntries`（`VOL-INV-2`），但 `HP-VOL-1`、`HP-VOL-2` 与 `HP-VOL-11` 的 `Then` / `Expected Outcome` 仍明确断言 `bowl volume inspect` / `volume ls --json` 返回 `ephemeralBytes=0` 与 `ephemeralEntries=0`（且 `HP-VOL-10` 与 `volume.md` Intention 1 导语仍残留「外部瞬态用量计量 / 清除瞬态用量登记」表述），导致按 `volume.md` 实现的 JSON 无法通过 E2E 断言。
3. **`bowl volume du` 脏分支口径/CLI 契约缺失与 `volume clone` 静默忽略脏工作区（HP-VOL-15, 16）**：
   - `git.md` 中 `Ref{Kind: "branch"}` 在 `TreeReader`/`Diff` 指向含未提交 `Upper` 的实时工作区，而在 `Fork`/`Merge`/`CreateRepoFromSubpath` 仅指向已提交 `HeadCommitID`。`git.MeasureSubpath` / `HP-VOL-16` 从未明确脏分支究竟统计哪一种视图——无论怎么实现，要么与 `extract`/`clone` 预估配额脱节，要么静默漏算活跃工作区未提交文件；同时 `Bowl-CLI.md` 遗漏了 `volume du` 省略 `--from`/`--subpath` 的默认值及 `-q`/非 TTY 输出规范。
   - `bowl volume clone`（`HP-VOL-15`）克隆脏分支时仅取已提交头，却未像 `bowl fork`（`HP-GIT-4`）与 `bowl volume extract`（`HP-VOL-5`）那样向 `stderr` 输出忽略未提交变更的明确警告。
4. **`volume sync -` 0 行多态 JSON 断裂与 `HP-VOL-3` `MeasureLayers -> StatLayer` 无法去重（HP-VOL-3, 6）**：
   - `Bowl-CLI.md` 将 `volume sync` 列入变参 stdin `-` 契约，规定 0 行输入退出码 0 且 `--json` 返回数组 `[]`；但 `bowl volume sync --json` 正常返回对象 `{"syncBatchID"}` 或 `CommitSyncState`（绝非数组），且 0 行 `-q` 输出空流会导致 `HP-VOL-6` 推荐管道 `bowl volume sync ws - -q | bowl volume sync-status -` 在下游报退出码 2 `ErrInvalidInput`。
   - `HP-VOL-3` 将 `git.MeasureLayers(["l1", "l2"])` 的去重逻辑用量预估绑定到逐层调用 `layer.StatLayer(layerID)`；但 `LayerMeta` 仅含标量 `{SizeBytes, EntryCount}`，`layer.md` 并无多层去重计量接口，跨层覆写或 `.wh.` 遮蔽时按标量相加会高估用量并误报 `ErrQuotaExceeded`。

## 根因
近期多轮 `/canon` 修订（迁移 `/tmp` 计量、新增 `HasLocal`/`volume clone`/`volume du`/`volume sync` 批量）在跨文档同步时存在局部口径未对齐与底层能力缺口。

## 关键契约摘录
- `layer` (rev 16): `本地完整缓存标记 HasLocal（当且仅当该层全部底层对象 CacheState 为 FULL 时为 true）与本地实际驻留缓存字节汇总 LocalCachedBytes。`
- `Volumes & Storage` (rev 14): `HP-VOL-1/2/11：显示 ... ephemeralBytes=0、ephemeralEntries=0`；`HP-VOL-7：若全部关联层均无本地副本则 hasLocal=false`；`HP-VOL-3：git.MeasureLayers(["l1", "l2"]) -> layer.StatLayer(layerID)`；`HP-VOL-15/16` 未定义脏分支警告与 `MeasureSubpath` 脏分支口径。
- `Bowl CLI` (rev 42): `变参批量与 stdin - 契约（适用于 ... / volume sync / ...）：0 条非空行视为纯净空操作：退出码 0、--json 返回 []`；`bowl volume sync ... # -> {syncBatchID} | CommitSyncState(--wait)`。

## Dismiss / Resolution Note

_None_
