---
solution_key: storage-haslocal-volume-du-clone-and-stale-contract-drift__opt1
insight_key: storage-haslocal-volume-du-clone-and-stale-contract-drift
title: 统一 HasLocal 存在语义并补齐 du/clone/sync - 与多层预估契约
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Happy-Paths/Volumes-Storage.md
---

# 统一 HasLocal 存在语义并补齐 du/clone/sync - 与多层预估契约

## Summary & Tradeoffs

推荐方案：将 HasLocal 统一收敛为「存在本地缓存字节（LocalCachedBytes > 0）」以彻底消除与 --local 和 HP-VOL-7 的矛盾；清除 Volumes-Storage.md 残留的 ephemeralBytes 幽灵断言；明确 volume du 按分支实时工作区（含 Upper）计量并补齐默认值/-q，为 volume clone 补齐脏分支 stderr 警告；统一 volume sync - 0 行返回兼容对象并在 layer 新增只读 MeasureStackedLayers 支撑精确去重预估。

## Spec / Revision Proposal

## Change Scope
Module-only + Happy-Path（不引入新模块依赖边，严格遵守 0 [LEAK]）

### 目标 Architecture 文档
- `Server/layer` (Architecture/Modules/Server/layer.md, current rev 16)
- `Server/git` (Architecture/Modules/Server/git.md, current rev 15)
- `Server/volume` (Architecture/Modules/Server/volume.md, current rev 25)
- `Client/Bowl-CLI` (Architecture/Modules/Client/Bowl-CLI.md, current rev 42)
- `Happy-Paths/Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md, current rev 14)
- `Happy-Paths/OCI Images` (Architecture/Happy-Paths/OCI-Images.md, current rev 7)

## 具体契约修订清单
1. **统一 `HasLocal` 与 `--local` 语义（消除三向矛盾）**：
   - 修订 `Server/layer`（rev 16，Intention 1 `StatLayer`）：将 `LayerMeta.HasLocal` 统一定义为 `LocalCachedBytes > 0`（即本地存在任意 `FULL` 或 `PARTIAL` 缓存字节时为 `true`，全部底层对象均为 `NONE` 时为 `false`），与 `oci.ImageFilter.LocalOnly`（`LocalCachedBytes > 0`）及 `HP-VOL-7` 保持 100% 一致；同步更新 `Server/git`（rev 15）与 `Server/volume`（rev 25）关于 `HasLocal` 的文字说明为「本地存在缓存副本标记（`LocalCachedBytes > 0`）」。
   - 修订 `Happy-Paths/OCI Images`（rev 7，`HP-IMG-5` `Then`）：将「独享对象全部清空时 `hasLocal` 变为 `false`」修正为「`localCachedBytes` 随实际释放字节数下降；仅当全部关联层本地缓存归零（`localCachedBytes == 0`）时 `hasLocal` 变为 `false`（若仍保留共享热对象则 `hasLocal` 保持 `true` 且 `skippedSharedBytes > 0`）」。
2. **清除 `VolumeInfo.ephemeralBytes` / `ephemeralEntries` 残留幽灵断言**：
   - 修订 `Happy-Paths/Volumes & Storage`（rev 14）：移除 `HP-VOL-1`、`HP-VOL-2`、`HP-VOL-11` 中的 `ephemeralBytes` / `ephemeralEntries` 断言（改为校验 `baseBytes`/`historyBytes`/`upperBytes`/`usedBytes`）；移除 `HP-VOL-10` Top-Down Flow 中的「清除瞬态用量登记」注释；补齐 `HP-VOL-1` Top-Down Flow 中 `volume.CreateFromImage` 第 5 参数 `""`。
   - 修订 `Server/volume`（rev 25，Intention 1 导语）：移除残留的「外部瞬态用量计量」。
3. **补齐 `bowl volume du` 与 `bowl volume clone` 脏分支口径及 CLI 契约**：
   - 修订 `Server/git`（rev 15，`MeasureSubpath`）、`Server/volume`（rev 25，`MeasureSubpath`）、`Client/Bowl-CLI`（rev 42，Global Surface & Intention 2）与 `Happy-Paths/Volumes & Storage`（rev 14，`HP-VOL-16`）：
     - 明确 `MeasureSubpath` 对 `Ref{Kind: "branch"}` 统计**含未提交 `Upper` 的分支实时工作区**（与 `TreeReader`/`Diff` 及 POSIX `du` 心智一致），对 `Ref{Kind: "commit"}` 统计不可变提交快照（预估 `extract`/`clone` 已提交快照配额时可传 `--from <commitID>`）。
     - 明确 `bowl volume du` 省略 `--from` 默认取 `defaultBranch`、省略 `--subpath` 默认取 `/`；在 `Bowl-CLI.md` 补齐 `-q` 输出精确整数字节 `sizeBytes` 及非 TTY 单行 TSV（`SIZE_BYTES\tENTRY_COUNT\tVOLUME_ID\tREF\tSUBPATH`）。
   - 修订 `Client/Bowl-CLI`（rev 42，Intention 2）与 `Happy-Paths/Volumes & Storage`（rev 14，`HP-VOL-15`）：`bowl volume clone` 当 `--from` 指向脏分支时，与 `bowl fork`（`HP-GIT-4`）及 `bowl volume extract`（`HP-VOL-5`）一致向 `stderr` 输出明确警告「仅克隆已提交快照，已忽略未提交变更」（绝不污染 `stdout`）。
4. **修复 `volume sync -` 0 行多态 JSON 与 `HP-VOL-3` 多层去重计量**：
   - 修订 `Client/Bowl-CLI`（rev 42，Global Surface & Intention 2）与 `Happy-Paths/Volumes & Storage`（rev 14，`HP-VOL-6`）：将 `volume sync` 移出返回数组 `[]` 的 0 行批量列表，明确 `bowl volume sync <id> -` 读到 0 条非空输入时以退出码 0 返回同构对象 JSON（无 `--wait` 返回 `{"syncBatchID": "", "skipped": true}`；有 `--wait` 返回 `CommitSyncState{status: "SYNCED", commitIDs: [], pendingBytes: 0}`），并在文档中标注经 `-q` 串联 `volume sync-status -` 时空输入须判断非空或直接改用 `--wait`。
   - 修订 `Server/layer`（rev 16，Intention 1 `LayerComposer`）：新增纯只读元数据接口 `MeasureStackedLayers(layerIDs []LayerID) (sizeBytes, entryCount uint64, err error)`（零层写入，精确扣减跨层覆写与 `.wh.` 遮蔽）；更新 `Happy-Paths/Volumes & Storage`（rev 14，`HP-VOL-3`）Top-Down Flow 将 `git.MeasureLayers` 委托至 `layer.MeasureStackedLayers`，并在 `Bowl-CLI.md` 明确 `--layer` 同样适用 `max(10Gi, baseBytes+2Gi)` 默认配额规则。

## Delivery Notes

_None_
