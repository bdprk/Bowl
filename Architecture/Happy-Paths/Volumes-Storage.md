# Volumes & Storage

> **Canon Happy Paths — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../README.md) · 能力域：**Volumes & Storage**（覆盖 Bowl CLI Intention 2 全部 12 类逻辑卷、同步批次与存储回收命令，含顶层 `bowl gc` 与 `bowl sync ls`，编号 HP-VOL-1..16，新增 volume clone 与 volume du）。严格线性成功路径与黑盒 E2E 验收断言；完整语义错误请查阅各模块第 2 节。仅通过 **/canon** 编辑。

## 1. 核心原子操作（Core Atomic Operations）

### HP-VOL-1 · 基于本地 OCI 镜像创建逻辑卷（bowl volume create --image）

- **Given**: 本地镜像目录已拉取 alpine:3.20（linux/amd64），镜像展开逻辑字节与条目数均不超过目标配额，且尚无名为 ws 的逻辑卷。

**When**:

```bash
$ bowl volume create ws --image alpine:3.20 --platform linux/amd64 --json
# --max-bytes / --max-entries 均为可选（省略时服务端自动应用默认配额 max(10Gi, baseBytes+2Gi) / max(1000000, baseEntries+100000)，亦可显式覆盖）
# --image 同时接受标签引用（省略 --platform 时本地单平台自动命中，多平台回退 linux/<hostArch>）或裸 manifestDigest（可直接承接 bowl image pull -q / bowl image ls -q 输出）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume create ws --image alpine:3.20 --platform linux/amd64 --max-bytes 10Gi --max-entries 100000 --json   # --image 接受 <ref|digest>；--max-bytes 支持 IEC/SI 单位或整数字节
└─ control.CreateVolumeFromImage("ws", "alpine:3.20", Platform{OS: "linux", Arch: "amd64"}, Quota{MaxBytes: 10737418240, MaxEntries: 100000}) -> VolumeInfo
   └─ volume.CreateFromImage("ws", "alpine:3.20", platform, quota)                  -> VolumeInfo             # 校验基底不超配额并固化 ImageConfig 快照
      ├─ oci.Resolve("alpine:3.20", platform)                                       -> ImageRecord            # 严格离线按 <ref|digest> 解析本地镜像（0 远端拉取）
      └─ git.CreateRepoFromLayers("ws", [imageRecord.RootLayerID])                  -> ("main", rootCommitID)
         ├─ layer.StackLayers([imageRecord.RootLayerID])                            -> baseLayerID            # 零拷贝铸造独立卷根层 LayerID（底层共享数据块）
         └─ layer.OpenUpper(baseLayerID)                                            -> upperID                # 为默认分支打开空 Upper
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 VolumeInfo，包含 volumeID="ws"、defaultBranch="main"、非空 rootCommitID、imageDigest 匹配本地 alpine:3.20 的 manifestDigest、非空 imageConfig 快照，以及 quota={maxBytes: 10737418240, maxEntries: 100000}（-q 仅输出 volumeID）。
- 随后执行 bowl volume inspect ws --json 显示 usedBytes 等于镜像展开逻辑字节数、ephemeralBytes=0；bowl branch ls --volume ws --json 仅包含干净默认分支 main（headCommitID=rootCommitID、dirty=false）。
- 全程零远端镜像仓库请求；本地镜像目录与其他既有卷状态保持不变，且后续执行 bowl image gc 不影响本卷已固化的 imageConfig。

### HP-VOL-2 · 创建空白逻辑卷（bowl volume create [--empty]）

- **Given**: 尚无名为 scratch-vol 的逻辑卷，且目标配额 MaxBytes 与 MaxEntries 均为正值。

**When**:

```bash
$ bowl volume create scratch-vol --max-bytes 512Mi --max-entries 10000 --json
# 省略 --max-bytes / --max-entries 时服务端默认赋予 10Gi / 1000000 条目配额
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume create scratch-vol --max-bytes 512Mi --max-entries 10000 --json   # 未指定 --image/--layer 时默认创建空卷（--empty 为可选显式标志），支持 IEC/SI 容量单位
└─ control.CreateEmptyVolume("scratch-vol", Quota{MaxBytes: 536870912, MaxEntries: 10000}) -> VolumeInfo
   └─ volume.CreateEmpty("scratch-vol", quota)                                             -> VolumeInfo
      └─ git.CreateRepo("scratch-vol")                                                     -> ("main", rootCommitID)
         ├─ layer.CreateEmptyLayer()                                                       -> emptyLayerID           # 创建仅含根目录 / 的不可变空层
         └─ layer.OpenUpper(emptyLayerID)                                                  -> upperID
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 VolumeInfo，包含 volumeID="scratch-vol"、imageDigest=""、imageConfig=null、defaultBranch="main"、非空 rootCommitID 及 quota={maxBytes: 536870912, maxEntries: 10000}（显式传入 --empty 与省略行为完全一致）。
- 随后执行 bowl volume inspect scratch-vol --json 显示 usedBytes=0、ephemeralBytes=0、ephemeralEntries=0；bowl status --volume scratch-vol --branch main --json 显示 dirty=false 且 headCommitID=rootCommitID。
- 本地既有其他逻辑卷与镜像目录均保持原状不受影响。

### HP-VOL-3 · 基于不可变层栈创建逻辑卷（bowl volume create --layer）

- **Given**: 不可变层 l1 与 l2 均已存在于本地层存储，且叠加后的逻辑字节与条目数不超过目标配额，尚无名为 layered-vol 的逻辑卷。

**When**:

```bash
$ bowl volume create layered-vol --layer l1 --layer l2 --max-bytes 5Gi --max-entries 50000 --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume create layered-vol --layer l1 --layer l2 --max-bytes 5Gi --max-entries 50000 --json   # 支持可重复 --layer（按传入顺序叠加）及 IEC/SI 容量单位
└─ control.CreateVolumeFromLayers("layered-vol", ["l1", "l2"], Quota{MaxBytes: 5368709120, MaxEntries: 50000}) -> VolumeInfo
   └─ volume.CreateFromLayers("layered-vol", ["l1", "l2"], quota) -> VolumeInfo                 # 预检叠加基底不超配额
      ├─ git.MeasureLayers(["l1", "l2"])                          -> (sizeBytes, entryCount)    # 纯元数据预估层栈去重逻辑用量
      │  └─ layer.StatLayer(layerID)                              -> LayerMeta
      └─ git.CreateRepoFromLayers("layered-vol", ["l1", "l2"])    -> ("main", rootCommitID)
         ├─ layer.StackLayers(["l1", "l2"])                       -> baseLayerID                # 按序零拷贝结合律叠加
         └─ layer.OpenUpper(baseLayerID)                          -> upperID
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 VolumeInfo，包含 volumeID="layered-vol"、imageDigest=""、imageConfig=null、defaultBranch="main"、非空 rootCommitID、quota={maxBytes: 5368709120, maxEntries: 50000}，且 usedBytes 等于 l1 与 l2 叠加后的去重逻辑字节数。
- 随后执行 bowl volume inspect layered-vol --json 返回一致的配额与用量，且 bowl log --volume layered-vol --branch main --json 中根提交的 deltaLayerID=""。
- 原始不可变层 l1、l2 及共享它们的其他逻辑卷保持严格不可变不受修改。

### HP-VOL-4 · 原地动态调整逻辑卷配额（bowl volume quota）

- **Given**: 逻辑卷 ws 已存在（原配额 10Gi / 100000 条目），无论当前是否存在活跃挂载或运行中沙箱。

**When**:

```bash
$ bowl volume quota ws --max-bytes 20Gi --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume quota ws --max-bytes 20Gi --json   # 直接下发服务端原子 QuotaPatch（支持单改 --max-bytes 或 --max-entries，支持 IEC/SI 单位）
└─ control.UpdateVolumeQuota("ws", QuotaPatch{MaxBytes: &21474836480, MaxEntries: nil}) -> VolumeInfo   # 服务端原子保留未改动项，零客户端读改写并发覆盖
   └─ volume.UpdateQuota("ws", QuotaPatch{MaxBytes: &21474836480, MaxEntries: nil})     -> VolumeInfo   # 原子更新配额上限并立即生效于后续持久写入
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回更新后的 VolumeInfo，quota 等于 {maxBytes: 21474836480, maxEntries: 100000}（仅更新 --max-bytes 时原 maxEntries 自动保留；同理可仅传 --max-entries 或同时传入两项）。
- 随后执行 bowl volume inspect ws --json 持久化返回新配额上限；若有已挂载目录对 ws 执行 statfs，反映最新总容量与条目配额。
- 卷内全部既有文件、分支头、活跃挂载会话与运行中沙箱均不中断且不截断任何既有数据，usedBytes 与 usedEntries 保持不变。

### HP-VOL-5 · 从已有卷子路径独立提取新卷（bowl volume extract）

- **Given**: 源卷 mono-ws 的 main 分支包含目录 /packages/api（逻辑字节与条目数不超过目标配额），且尚无名为 api-vol 的逻辑卷。

**When**:

```bash
$ bowl volume extract mono-ws /packages/api api-vol --from main --max-bytes 4Gi --max-entries 50000 --json
# --from 省略时默认取源卷 defaultBranch 已提交头；--max-bytes/--max-entries 可选（零值应用默认配额）；允许 subpath="/" 做整卷压平提取；若 --from 指向脏分支则向 stderr 输出警告「仅提取已提交快照，已忽略未提交变更」
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume extract mono-ws /packages/api api-vol --from main --max-bytes 4Gi --max-entries 50000 --json
└─ control.ExtractSubpath("mono-ws", Ref{Kind: "branch", Value: "main"}, "/packages/api", "api-vol", Quota{MaxBytes: 4294967296, MaxEntries: 50000}) -> VolumeInfo
   └─ volume.ExtractSubpath("mono-ws", Ref{Kind: "branch", Value: "main"}, "/packages/api", "api-vol", quota) -> VolumeInfo  # 校验目标配额并注册独立卷
      └─ git.CreateRepoFromSubpath("api-vol", "mono-ws", Ref{Kind: "branch", Value: "main"}, "/packages/api") -> ("main", rootCommitID)
         ├─ layer.CreateEmptyLayer()                                                                          -> emptyLayerID
         ├─ layer.OpenUpper(emptyLayerID)                                                                     -> extractUpperID
         ├─ layer.ImportEntry(extractUpperID, srcBaseLayerID, "/packages/api", "/")                           -> nil         # 递归零拷贝压平至 / 并解耦外部硬链接
         ├─ layer.SealUpper(extractUpperID)                                                                   -> rootLayerID
         │  └─ object-store.PutLocal(key, size, payload)                                                      -> nil
         └─ layer.OpenUpper(rootLayerID)                                                                      -> branchUpperID
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回新卷 VolumeInfo，包含 volumeID="api-vol"、defaultBranch="main"、非空 rootCommitID 及 quota={maxBytes: 4294967296, maxEntries: 50000}。
- 随后执行 bowl log --volume api-vol --branch main --json 仅包含 1 条单次压平根提交（parentIDs 为空），且原 /packages/api 目录子树完整映射至新卷根目录 /（指向子树外部的硬链接已解耦为独立副本）。
- 源卷 mono-ws 的分支头、历史提交与未提交工作区完全不受修改，后续修改新卷或删除源卷互不影响。

### HP-VOL-6 · 幂等异步上传已封口提交至远端冷层（bowl volume sync）

- **Given**: 服务端已配置远端冷层存储，逻辑卷 ws 存在本地已封口不可变提交 commit-2（SyncStatus="LOCAL" 或失败后待重试的 "SYNC_ERROR"）。

**When**:

```bash
$ bowl volume sync ws commit-2 --wait --json
# 支持传入多个 <branch|commitID> 或 stdin '-' 批量同步（省略目标默认同步默认分支头）；省略 --wait 时立即返回 {"syncBatchID"}，可配合管道 bowl volume sync ws -q | bowl volume sync-status -
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume sync ws commit-2 --wait --json                # 支持 [<branch|commitID>... | -]、--wait 与 --timeout
├─ control.SyncVolumeCommits("ws", ["commit-2"])    -> syncBatchID
│  └─ volume.SyncCommits("ws", ["commit-2"])        -> syncBatchID
│     └─ git.SyncCommits("ws", ["commit-2"])        -> syncBatchID  # 仅解析已封口提交及未同步/SYNC_ERROR 祖先关联层，绝不触碰 Upper
│        └─ layer.SyncLayers(layerIDs)              -> syncBatchID  # 映射层关联底层对象并持久化批次关联
│           └─ object-store.Sync(keys)              -> batchID      # 幂等异步上传（支持 SYNC_ERROR -> SYNCING 幂等重传）并持久化批次元数据
└─ control.GetVolumeSyncState(syncBatchID)          -> CommitSyncState  # 仅 --wait 模式轮询收敛至 SYNCED/SYNC_ERROR
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；传入 --wait 时阻塞至收敛并返回 CommitSyncState JSON（含 syncBatchID、repoID="ws"、commitIDs=["commit-2"]、status="SYNCED"、pendingBytes=0、failedCount=0、failures=[]、err=null）；省略 --wait 时立即返回 {"syncBatchID": "<non-empty-id>"}（-q 始终仅输出 syncBatchID）。
- 随后执行 bowl volume sync-status <syncBatchID> --json（或经管道 bowl volume sync-status -）返回同一收敛 CommitSyncState（-q 仅输出 STATUS 如 "SYNCED"），且服务端重启后仍可经 bowl volume sync-status 与 bowl sync ls 追溯该批次；bowl log commit-2 --volume ws --json 显示 syncStatus="SYNCED"。
- 同步期间目标卷活跃分支的读写与新本地提交均不被阻塞，且未提交工作区 Upper 绝不上传至远端。

### HP-VOL-7 · 显式释放已同步提交的本地冷缓存（bowl volume evict）

- **Given**: 逻辑卷 ws 的历史不可变提交 commit-1 与 commit-2 均已达到 SyncStatus="SYNCED" 且当前本地保留缓存副本，另有活跃挂载/运行中沙箱或活跃分支头共享引用部分基础层对象。

**When**:

```bash
$ bowl volume evict ws commit-1 commit-2 --json
# 支持变参 <commitID>... 或 stdin '-' 逐项执行；默认跳过活跃挂载、RUNNING/PAUSED 沙箱与各卷活跃分支头共享的热对象，显式 -f/--force 强制驱逐共享热对象
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume evict ws commit-1 commit-2 --json                                          # 支持 <commitID>... | - 与 [-f|--force]
└─ control.EvictVolumeCommitLocal("ws", ["commit-1", "commit-2"], false) -> []CommitEvictResult  # 汇总活跃挂载、RUNNING/PAUSED 沙箱与 volume.ListHeadLayers() 保护集
   ├─ volume.ListHeadLayers()                                            -> headLayerIDs         # 枚举全部存活卷活跃分支头与活跃 Upper 基底
   └─ volume.EvictCommitLocal("ws", ["commit-1", "commit-2"], protectedLayerIDs, false) -> []CommitEvictResult
      └─ git.EvictCommitLocal("ws", ["commit-1", "commit-2"], protectedLayerIDs, false) -> []CommitEvictResult  # 逐提交独立执行，单项未同步不阻断其余项
         └─ layer.EvictLayerLocal(layerIDs, EvictOptions{ProtectedLayerIDs, Force: false}) -> LayerEvictReport  # 跳过共享热对象，仅驱逐独享 SYNCED 对象
            └─ object-store.EvictLocal(exclusiveKeys)                    -> freedBytes           # 本地缓存置 CacheState="NONE"，远端保留
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回长度与目标数一致的 []EvictResult（每项含 target、ok=true、freedBytes 与 skippedSharedBytes；经 stdin - 传入 0 行输入时作为无操作返回 [] 且退出码为 0），与活跃挂载/沙箱/活跃分支头共享的热层对象完整保留在本地缓存中（不触发在线冷读抖动）。
- 随后执行 bowl volume inspect ws --json 与 bowl log --volume ws --json，逻辑已用量 usedBytes 与 usedEntries 与清缓存前完全相等，同时可观测到 localCachedBytes 随实际释放字节数下降（若全部关联层均无本地副本则 hasLocal=false）。
- 再次通过挂载或只读视图读取 commit-1 与 commit-2 内文件时可从远端按区间透明懒加载并返回完全一致的文件字节，分支与历史提交零损坏。

### HP-VOL-8 · 单卷可达性垃圾回收与显式钉住保护（bowl volume gc）

- **Given**: 逻辑卷 ws 的 main 分支经 reset 产生了早于宽限时间的不可达孤立历史提交 commit-orphan（可经 bowl reflog 与 --dry-run 发现），另有历史提交 commit-keep 通过本次 --pin 显式钉住保护（长期保留应经 bowl fork 建立分支）。

**When**:

```bash
$ bowl volume gc ws --pin commit-keep --before 24h --json
# --before 同时支持 RFC3339 与相对时长（如 24h、7d）；可先加 --dry-run 预览拟回收统计（零状态变更）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume gc ws --pin commit-keep --before 24h --json
└─ control.GCVolume("ws", VolumeGCOptions{PinnedCommitIDs: ["commit-keep"], CreatedBefore: &cutoff, DryRun: false}) -> GCReport  # 合并活跃只读提交会话与沙箱基准至保护集
   └─ volume.GC("ws", VolumeGCOptions{PinnedCommitIDs: mergedPinned, CreatedBefore: &cutoff, DryRun: false})        -> GCReport  # 回收后同步下调卷逻辑已用量
      └─ git.GC("ws", GCOptions{PinnedCommitIDs: mergedPinned, CreatedBefore: &cutoff, DryRun: false})              -> GCReport  # 删除不可达且满足截止时间的提交（DryRun 仅估算）
         └─ layer.DeleteLayers(unreferencedLayerIDs)                                                                -> reclaimedBytes  # 共享安全销毁无引用层
            └─ object-store.Delete(unreferencedKeys)                                                                -> nil             # 清理仅被废弃层独占的本地/远端对象
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 GCReport，包含 reclaimedCommits >= 1、reclaimedLayers >= 1 与 reclaimedBytes > 0（传入 --dry-run 时返回同一预估报告且卷内提交与底层零删除）。
- 随后执行 bowl volume inspect ws --json，usedBytes 与 usedEntries 随孤立提交回收同步下降，释放配额额度。
- 存活分支可达提交、本次 --pin commit-keep 钉住的提交、晚于或等于截止时间的近期不可达提交、活跃提交读会话与沙箱启动基准所引用的提交及共享底层均完整保留不受影响。

### HP-VOL-9 · 跨模块全仓协调 Mark-and-Sweep 存储回收（bowl gc）

- **Given**: 单机存储中存在早于截止时间的崩溃孤儿不可变层、崩溃孤儿 Upper、孤儿底层对象及已解绑无引用悬空镜像记录，同时存在活跃逻辑卷 ws（含早于截止时间创建的存活长活分支持久化 Upper）、活跃提交读会话与运行中沙箱。

**When**:

```bash
$ bowl gc --before 24h --json
# --before 同时支持 RFC3339 与相对时长（如 24h、7d；省略时默认取当前时刻减去服务端安全宽限窗口 1h）；默认温和仅清崩溃孤儿与悬空镜像（保护各卷 reflog 后悔药），显式 --include-volumes 才联动清理全部卷的超龄孤立提交；支持 --dry-run 预览
```

**Top-Down Flow**:

```text
Bowl CLI: bowl gc --before 24h --json                                                                                # 可选 --include-volumes 与 --dry-run
└─ control.GCStorage(StorageGCOptions{CreatedBefore: cutoff, IncludeVolumes: false, DryRun: false}) -> StorageGCReport  # 汇总活跃提交会话与沙箱基准作为 extraPinnedCommits
   ├─ volume.ListLiveLayers(extraPinnedCommits)                                                     -> LiveRefs         # 枚举全部存活卷可达层、活跃分支持久化 UpperIDs 与非空 ImageDigests
   │  └─ git.ListLiveLayers("", pinnedCommitIDs)                                                    -> LiveLayerSet     # 返回 {LayerIDs, UpperIDs}
   ├─ oci.GC(ImagePinSet{ImageDigests: liveVolRefs.ImageDigests, LayerIDs: liveVolRefs.LayerIDs}, ImageGCOptions{All: false, CreatedBefore: &cutoff, DryRun: false}) -> GCReport  # 清理早于截止时间的非保护悬空镜像与悬空 ChainID 缓存
   ├─ oci.ListLiveLayers()                                                                          -> liveImgLayerIDs  # 枚举存活镜像引用的全部不可变层
   └─ layer.GC(liveLayerIDs, liveVolRefs.UpperIDs, cutoff, false)                                    -> LayerGCReport    # 同时保护 liveLayerIDs 与 liveUpperIDs，清扫超龄崩溃孤儿
      └─ object-store.GC(liveKeys, cutoff, false)                                                   -> ObjectGCReport   # 清扫超龄孤儿对象（对在途 SYNCING 严格栅栏；DryRun 零删除）
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 StorageGCReport，包含 reclaimedCommits（未传 --include-volumes 时为 0）、reclaimedImages、reclaimedLayers、reclaimedUppers、reclaimedObjects 与 reclaimedBytes 统计字段（传入 --dry-run 时返回同一预估报告且零删除）。
- 所有创建时间严格早于截止时间且不在存活根并集（liveLayerIDs 与 liveUpperIDs）中的崩溃孤儿层、孤儿 Upper、孤儿对象与超龄悬空镜像记录均被彻底回收。
- 全部存活逻辑卷、早于截止时间创建的长活分支持久化 Upper、各卷未显式 --include-volumes 时的 reflog 历史提交、活跃提交读会话、沙箱启动基准/挂载引用提交、带标签本地镜像，以及创建时间晚于或等于截止时间的在途新对象均完整保留零误删。

### HP-VOL-10 · 销毁无活跃引用的逻辑卷（bowl volume rm）

- **Given**: 逻辑卷 scratch-vol 与 tmp-vol 已存在，且当前均无任何活跃读写会话，也无任何未销毁沙箱通过 RootFS 或 Mounts 引用这些卷。

**When**:

```bash
$ bowl volume rm scratch-vol tmp-vol --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl volume rm scratch-vol tmp-vol --json      # 支持可变参 <id>...（单目标或批量）及 stdin '-' 逐行输入
└─ control.DeleteVolume(volID)         -> nil             # 逐项顺序执行；原子预检无活跃会话且无未销毁关联沙箱
   └─ volume.DeleteVolume(volID)       -> nil             # 销毁卷元数据、清除瞬态用量登记并释放底层保护
      └─ git.DeleteRepo(volID)         -> nil             # 丢弃所有分支 Upper 并销毁仓库关联层
         ├─ layer.DiscardUpper(upperID)        -> nil
         └─ layer.DeleteLayers(repoLayerIDs)   -> reclaimedBytes
            └─ object-store.Delete(exclusiveKeys) -> nil  # 仅删除不再被其他存活卷或镜像引用的独占对象
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回长度与目标数一致的 []BatchResult（[{"target": "scratch-vol", "ok": true}, {"target": "tmp-vol", "ok": true}]；单目标同样返回长度为 1 的数组，经 stdin - 传入 0 行输入时作为无操作返回 [] 且退出码为 0，失败项携带结构化 error={code, message}）。
- 随后执行 bowl volume ls --json，返回 items 中不再包含 scratch-vol 与 tmp-vol。
- 与被删卷共享同一基础镜像或不可变层的其他存活逻辑卷及本地镜像目录均保持完整可用、零数据损坏。

## 2. 快速路径表（Quick-Path Table — 轻量只读 / 列举 / 状态查询操作）

| **ID** | **Operation** | **When** | **Top-Down Call** | **Expected Outcome** |
| --- | --- | --- | --- | --- |
| **HP-VOL-11** | 分页列举全部逻辑卷 | bowl volume ls [--all] --limit 20 --json | Bowl CLI -> control.ListVolumes(false, "", 20) -> volume.ListVolumes(false, "", 20) -> git.ListRepos("", 20) -> ([]VolumeInfo, nextCursor) | 退出码 0；JSON 返回 {items: []VolumeInfo, nextCursor}（空列表序列化为 []），每项含 volumeID、quota、usedBytes、usedEntries、ephemeralBytes、hasLocal 与 localCachedBytes；非 TTY 管道输出无表头 TSV（Col 1 = VOLUME_ID，列序：VOLUME_ID、DEFAULT_BRANCH、USED_BYTES、MAX_BYTES、USED_ENTRIES、CREATED_AT），-q 仅逐行输出 VOLUME_ID 供管道组合；零状态变更。 |
| **HP-VOL-12** | 查看单个逻辑卷详情 | bowl volume inspect ws --json | Bowl CLI -> control.GetVolume("ws") -> volume.GetVolume("ws") -> git.GetRepo("ws") -> VolumeInfo | 退出码 0；JSON 返回 VolumeInfo（含 imageDigest、固化 imageConfig、defaultBranch、rootCommitID、quota、含 ownerSandboxID、baseBytes/historyBytes/upperBytes 构成拆分及 usedBytes/usedEntries，以及本地缓存可观测字段 hasLocal 与 localCachedBytes；imageDigest 可直接传入 bowl image inspect <imageDigest> 离线反查镜像详情）；-q 仅输出 volumeID；零状态变更。 |
| **HP-VOL-13** | 查询提交异步同步状态 | bowl volume sync-status batch-1 --json | Bowl CLI -> control.GetVolumeSyncState("batch-1") -> volume.GetSyncState("batch-1") -> git.GetSyncState("batch-1") -> layer.GetSyncState("batch-1") -> object-store.GetBatchState("batch-1") -> CommitSyncState | 退出码 0；无需冗余 volumeID，且支持经 stdin '-' 承接 volume sync -q 管道；JSON 返回 CommitSyncState（含 syncBatchID、repoID、commitIDs、status、pendingBytes、failedCount、failures、err、createdAt、updatedAt，重启后仍可查持久化历史/中断批次）；-q 仅输出 STATUS（LOCAL\|SYNCING\|SYNCED\|SYNC_ERROR）；零状态变更。 |
| **HP-VOL-14** | 分页列举持久化同步批次 | bowl sync ls --limit 20 --json | Bowl CLI -> control.ListSyncBatches(filter, "", 20) -> layer.ListSyncBatches(status, "", 20) -> object-store.ListBatches(filter, "", 20) -> ([]SyncBatchSummary, nextCursor) | 退出码 0；支持 --kind volume\|image 与 --status 过滤，按 updatedAt 倒序分页返回 {items: []SyncBatchSummary, nextCursor}（含 failedCount 与 failures，重启后仍可追溯历史/中断批次）；非 TTY 管道输出无表头 TSV（Col 1 = SYNC_BATCH_ID，列序：SYNC_BATCH_ID、KIND、TARGET_ID、STATUS、PENDING_BYTES、FAILED_COUNT、UPDATED_AT），-q 仅逐行输出 SYNC_BATCH_ID；零状态变更。 |
| **HP-VOL-15** | 从已有卷快照零拷贝克隆独立新卷 | bowl volume clone base-rootfs my-rootfs --from main --json | Bowl CLI -> control.CloneVolume("my-rootfs", "base-rootfs", Ref{Kind:"branch",Value:"main"}, Quota{}) -> volume.CloneFromRef(...) -> git.CreateRepoFromSubpath(..., "/") -> layer.StackLayers([srcBaseLayerID]) -> VolumeInfo | 退出码 0；以纯元数据零拷贝铸造独立新卷根层 LayerID（零数据块拷贝、独立层归属，删除任一卷或 GC 互不影响）并继承源卷 imageDigest 与 imageConfig 快照，自动应用默认配额（或显式 --max-bytes/--max-entries），JSON 返回新卷 VolumeInfo（-q 仅输出 my-rootfs），不占源卷写锁且不影响源卷任何状态。 |
| **HP-VOL-16** | 只读预估逻辑卷或子路径去重逻辑容量 | bowl volume du mono-ws --from main --subpath /packages/api --json | Bowl CLI -> control.MeasureVolumeSubpath("mono-ws", Ref{Kind:"branch",Value:"main"}, "/packages/api") -> volume.MeasureSubpath(...) -> git.MeasureSubpath(...) -> (sizeBytes, entryCount) | 退出码 0；JSON 返回 {"volumeID":"mono-ws","ref":"main","subpath":"/packages/api","sizeBytes":...,"entryCount":...}（绝不暴露底层 LayerID）；零状态变更。 |
