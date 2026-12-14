# OCI Images

> **Canon Happy Paths — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../README.md) · **OCI Images** 能力域自顶向下原子操作 Happy Path 与 E2E 验收契约（覆盖全部 9 个活跃镜像 CLI 命令，编号 HP-IMG-1..10，其中 HP-IMG-3 已废弃）。仅描述严格线性成功路径；语义错误与边界契约请查阅 **Bowl CLI**、**control**、**oci**、**layer** 与 **object-store** 模块文档第 2 节。仅通过 **/canon** 编辑。

## 1. Core Atomic Operations

### HP-IMG-1 · 拉取远端公开 OCI 镜像并物化结合律增量层

- **Given**: 远端公开 OCI Registry 可达（v1 仅匿名拉取公开镜像，无私有仓库鉴权）且包含 alpine:3.20 对应目标客体平台（如 linux/amd64；省略 --platform 时默认客体平台 linux/<hostArch>）的有效清单、配置与层归档（含普通文件、目录及 .wh. 遮蔽标记），本地尚未编目该镜像。

**When**:

```bash
$ bowl image pull alpine:3.20 --platform linux/amd64 --json
# 省略 --platform 时默认解析为沙箱客体平台 linux/<hostArch>（如 Apple Silicon 默认 linux/arm64）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl image pull alpine:3.20 --platform linux/amd64 --json
└─ control.PullImage(ctx, "alpine:3.20", PullOptions{Platform: {OS: "linux", Arch: "amd64"}}) -> ImageRecord
   └─ oci.Pull(ctx, "alpine:3.20", opts)                                                      -> ImageRecord
      ├─ layer.CreateEmptyLayer()                                                             -> emptyLayerID   # 独立空基座物化各增量层
      ├─ layer.OpenUpper(emptyLayerID)                                                        -> upperID
      ├─ layer.Mkdir(upperID, dirPath, mode)                                                  -> nil
      ├─ layer.WriteFile(upperID, path, offset, payload)                                      -> (written, newSize)
      ├─ layer.MarkWhiteout(upperID, whiteoutPath)                                            -> nil            # .wh.<name> 归约
      ├─ layer.MarkOpaque(upperID, opaqueDirPath)                                             -> nil            # .wh..wh..opq 归约
      ├─ layer.SealUpper(upperID)                                                             -> deltaLayerID   # 封口可结合律复用增量层
      │  └─ object-store.PutLocal(key, size, payload)                                         -> nil            # 仅落本地热层，0 远端写
      ├─ layer.StackLayers(deltaLayerIDs)                                                     -> RootLayerID    # 有序零拷贝叠加为根层
      └─ layer.StatLayer(RootLayerID)                                                         -> LayerMeta      # 记录逻辑字节与条目计量
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一 camelCase JSON（ImageRecord），包含非空 manifestDigest、configDigest、rootLayerID、layerDiffIDs、sizeBytes > 0、entryCount > 0，且 platform 为 linux/amd64、refs 包含 alpine:3.20、syncStatus 为 LOCAL、hasLocal 为 true（-q 仅输出 manifestDigest）。
- 后续离线执行 bowl image inspect alpine:3.20 --json（单平台自动命中）与 bowl image inspect <manifestDigest> --json（裸摘要直查，0 远端请求）均返回完全一致的 manifestDigest、rootLayerID 与 config，且 bowl image ls --json 包含该记录。
- 拉取过程仅落本地存储（0 远端冷存储写请求），且本地已有其他已编目镜像记录与标签绑定保持不变。

### HP-IMG-2 · 为本地镜像零拷贝绑定新标签

- **Given**: 本地已编目镜像 alpine:3.20（linux/amd64，manifestDigest 为 sha256:aaaa1111），目标非摘要标签 app/base:v1 尚未绑定至该平台镜像。

**When**:

```bash
$ bowl image tag alpine:3.20 app/base:v1 --platform linux/amd64 --json
# 同步支持直接传入裸摘要（如挽救悬空镜像）：bowl image tag sha256:aaaa1111 app/base:v1 --json；按标签省略 --platform 时本地单平台自动命中
```

**Top-Down Flow**:

```text
Bowl CLI: bowl image tag alpine:3.20 app/base:v1 --platform linux/amd64 --json               # 接受 <ref|digest> 与可选 --platform
└─ control.TagImage("alpine:3.20", Platform{OS: "linux", Arch: "amd64"}, "app/base:v1") -> ImageTagResult
   └─ oci.Tag("alpine:3.20", Platform{OS: "linux", Arch: "amd64"}, "app/base:v1")       -> ImageTagResult   # 严格离线原子绑定同一 ManifestDigest
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一合法 JSON `{"manifestDigest":"sha256:aaaa1111","targetRef":"app/base:v1","platform":{"os":"linux","arch":"amd64"}}`（遵守 `--json` 非空单一文档契约）；整个操作严格离线完成（0 远端网络请求，0 底层文件层数据块复制）。
- 后续执行 bowl image inspect app/base:v1 --json 返回与 alpine:3.20 完全一致的 manifestDigest、rootLayerID、sizeBytes 与 entryCount，且 refs 同时包含 alpine:3.20 与 app/base:v1。
- 源标签 alpine:3.20 的绑定关系以及同一标签在其他平台上的绑定均保持不变。

### HP-IMG-3 [Deprecated] · 解绑本地镜像标签（原 bowl image untag）

- **Deprecated**: Bowl 镜像移除语义已统一收敛至 bowl image rm（多标签按标签删除仅解绑该标签，末标签或按摘要删除则解绑并受保护回收独有层），完整契约由 HP-IMG-10 承接；保留原编号不重排以维持历史引用有效。

### HP-IMG-4 · 异步同步镜像层至远端冷存储

- **Given**: 已配置远端冷存储，本地已编目镜像 alpine:3.20（linux/amd64，manifestDigest 为 sha256:aaaa1111，syncStatus 为 LOCAL 或待重试的 SYNC_ERROR，hasLocal 为 true）。

**When**:

```bash
$ bowl image sync alpine:3.20 --platform linux/amd64 --wait --json
# 同步支持直接传入清单摘要（bowl image sync sha256:aaaa1111）；省略 --wait 立即返回 {"syncBatchID"}，可经管道 bowl image sync alpine:3.20 -q | bowl image sync-status - 查询
```

**Top-Down Flow**:

```text
Bowl CLI: bowl image sync alpine:3.20 --platform linux/amd64 --wait --json                  # 接受 <ref|digest>、可选 --platform、--wait 与 --timeout
├─ control.ResolveImage("alpine:3.20", Platform{OS: "linux", Arch: "amd64"}) -> ImageRecord   # 传入标签引用时先离线解析为 ManifestDigest（直接传摘要时跳过）
│  └─ oci.Resolve("alpine:3.20", Platform{OS: "linux", Arch: "amd64"})       -> ImageRecord
├─ control.SyncImage("sha256:aaaa1111")        -> syncBatchID
│  └─ oci.SyncImage("sha256:aaaa1111")         -> syncBatchID
│     └─ layer.SyncLayers(imageLayerIDs)       -> syncBatchID   # 映射镜像关联的不可变层集并持久化批次关联
│        └─ object-store.Sync(keys)            -> batchID       # 幂等后台异步落云（支持 SYNC_ERROR -> SYNCING 重试）并持久化批次元数据
└─ control.GetImageSyncState(syncBatchID)      -> ImageSyncState  # 仅 --wait 模式轮询收敛至 SYNCED/SYNC_ERROR
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；传入 --wait 时阻塞至收敛并返回 ImageSyncState JSON（含 syncBatchID、manifestDigest="sha256:aaaa1111"、status="SYNCED"、pendingBytes=0、failedCount=0、failures=[]、err=null）；省略 --wait 时立即返回 {"syncBatchID"} 且不阻塞并发查询、打标签或拉取（-q 始终仅输出 syncBatchID）。
- 随后执行 bowl image sync-status <syncBatchID> --json（或管道 bowl image sync-status -）返回同一收敛 ImageSyncState（-q 仅输出 STATUS 如 "SYNCED"），且服务端重启后仍可经 bowl image sync-status 与 bowl sync ls 追溯。
- 同步完成后 bowl image inspect sha256:aaaa1111 --json 显示 syncStatus="SYNCED"、hasLocal=true 且 localCachedBytes > 0（不自动清理本地缓存）。

### HP-IMG-5 · 清理已同步镜像的本地冷缓存

- **Given**: 本地已编目镜像 alpine:3.20（linux/amd64，manifestDigest 为 sha256:aaaa1111）已达 SYNCED 状态且 localCachedBytes > 0，可能存在其他未同步（LOCAL）镜像或正被活跃挂载/运行中沙箱/活跃分支头共享的热层对象。

**When**:

```bash
$ bowl image ls --sync-status SYNCED --local -q | bowl image evict - --json
# 同步支持直接传入单个或多个 <ref|digest>、可选 --platform 与 [-f|--force]；默认跳过活跃挂载、RUNNING/PAUSED 沙箱与各卷活跃分支头共享的热对象，单目标未同步仅该项报错不阻断其余已同步目标
```

**Top-Down Flow**:

```text
Bowl CLI: bowl image evict alpine:3.20 --platform linux/amd64 --json                             # 接受 <ref|digest>... | -、可选 --platform 与 [-f|--force]
├─ control.ResolveImage("alpine:3.20", Platform{OS: "linux", Arch: "amd64"}) -> ImageRecord      # 传入标签引用时先离线解析为 ManifestDigest（直接传摘要时跳过）
│  └─ oci.Resolve("alpine:3.20", Platform{OS: "linux", Arch: "amd64"})       -> ImageRecord
└─ control.EvictImageLocal(["sha256:aaaa1111"], false)                       -> []ImageEvictResult  # 汇总活跃挂载、RUNNING/PAUSED 沙箱与 volume.ListHeadLayers() 保护集
   ├─ volume.ListHeadLayers()                                                -> headLayerIDs
   └─ oci.EvictImageLocal(["sha256:aaaa1111"], protectedLayerIDs, false)     -> []ImageEvictResult  # 逐目标独立执行，返回 freedBytes 与 skippedSharedBytes
      └─ layer.EvictLayerLocal(imageLayerIDs, EvictOptions{ProtectedLayerIDs, Force: false}) -> LayerEvictReport
         └─ object-store.EvictLocal(exclusiveKeys)                           -> freedBytes          # 回收独享本地缓存副本（CacheState -> NONE）
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回长度与目标数一致的 []EvictResult（每项含 target、ok=true、freedBytes 与 skippedSharedBytes；经 stdin - 传入 0 行输入时作为纯净空操作返回 [] 且退出码为 0），与活跃挂载/沙箱/活跃分支头共享的热层对象完整保留在本地缓存中。
- 后续离线执行 bowl image inspect alpine:3.20 --json 仍成功返回同一 manifestDigest、rootLayerID 及不变的逻辑 sizeBytes 与 entryCount，其中 syncStatus 保持 SYNCED、localCachedBytes 随实际释放字节数下降（独享对象全部清空时 hasLocal 变为 false）。
- 远端冷存储副本与镜像标签绑定均保持完整；后续基于该镜像创建或挂载逻辑卷读取文件内容时仍可经 object-store.ReadRange 透明按需懒读。

### HP-IMG-6 · 回收悬空或未引用镜像并保护存活卷与活跃会话底层

- **Given**: 本地存在因可变标签重新拉取或覆写产生的无标签悬空镜像 img-dangling（Refs 为空，及其独有底层层），同时存在被存活逻辑卷 ws（或活跃只读提交会话/未销毁沙箱）引用的镜像层集合。

**When**:

```bash
$ bowl image gc --json
# 可选 --all（回收全部未被存活卷、活跃会话或未销毁沙箱引用的本地镜像）、--before <RFC3339|duration> 宽限窗与 --dry-run 预览
```

**Top-Down Flow**:

```text
Bowl CLI: bowl image gc --json                                                                       # 可选 --all、--before 与 --dry-run
└─ control.GCImages(ImageGCOptions{All: false, CreatedBefore: nil, DryRun: false}) -> ImageGCReport  # 汇总存活卷 ImageDigests、活跃提交会话与沙箱基准保护集
   ├─ volume.ListLiveLayers(extraPinnedCommits)                                    -> LiveRefs       # 返回 {LayerIDs, UpperIDs, ImageDigests}
   │  └─ git.ListLiveLayers("", pinnedCommitIDs)                                   -> LiveLayerSet
   └─ oci.GC(ImagePinSet{ImageDigests: liveVolRefs.ImageDigests, LayerIDs: liveVolRefs.LayerIDs}, GCOptions{All: false, CreatedBefore: nil, DryRun: false}) -> GCReport  # 保护命中 ImageDigests/LayerIDs 的镜像；All=true 扩至其余全部本地镜像
      └─ layer.DeleteLayers(unreferencedLayerIDs)                                  -> reclaimedBytes  # 仅销毁既无存活镜像又不在 pins.LayerIDs 中的层（DryRun 零删除）
         └─ object-store.Delete(orphanKeys)                                        -> nil             # 同步清理无引用底层对象（含 SYNCING 栅栏）
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一 camelCase JSON（ImageGCReport），包含 reclaimedImages >= 1、reclaimedLayers >= 1 与 reclaimedBytes > 0（传入 --dry-run 时返回同一预估报告且零删除）。
- 后续执行 bowl image ls --json 不再包含悬空无引用镜像 img-dangling（未传 --all 时仍保留所有带本地标签的镜像）。
- 所有被存活逻辑卷 ws、活跃提交读会话或未销毁沙箱引用的底层层以及受保护镜像均保持完整无损，卷 ws 的读写与历史提交访问不受任何影响。

### HP-IMG-10 · 删除本地镜像或解绑标签（bowl image rm）

- **Given**: 本地已编目多标签镜像 alpine:3.20（同时绑定标签 app/base:v1，linux/amd64），以及另一个未被任何存活卷、活跃会话或未销毁沙箱引用的单标签镜像 busybox:1.36（manifestDigest 为 sha256:bbbb2222）。

**When**:

```bash
$ bowl image rm app/base:v1 sha256:bbbb2222 --json
# 支持可变参 <ref|digest>...、stdin '-' 逐行管道输入、可选 --platform 与 -f/--force（多标签摘要强制全解绑或在用保护下移除目录项）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl image rm app/base:v1 sha256:bbbb2222 --json                                    # 支持 <ref|digest>... 与 stdin '-'
└─ control.RemoveImage(target, RemoveImageOptions{Platform: {}, Force: false}) -> RemoveImageResult   # 汇总存活卷 ImageDigests、活跃提交会话与未销毁沙箱保护集
   ├─ volume.ListLiveLayers(extraPinnedCommits)                                -> LiveRefs            # 返回 {LayerIDs, UpperIDs, ImageDigests}
   │  └─ git.ListLiveLayers("", pinnedCommitIDs)                               -> LiveLayerSet
   └─ oci.Remove(target, opts, ImagePinSet{ImageDigests: liveVolRefs.ImageDigests, LayerIDs: liveVolRefs.LayerIDs}) -> RemoveImageResult  # 多标签传标签仅解绑；命中 pins 且 Force=false 报 ErrImageInUse；否则删除记录并回收非保护独有层
      └─ layer.DeleteLayers(unreferencedLayerIDs)                              -> reclaimedBytes      # 仅销毁既无存活镜像又不在 pins.LayerIDs 中的独有层
         └─ object-store.Delete(orphanKeys)                                    -> nil                 # 同步清理无引用底层对象（含 SYNCING 栅栏）
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回长度与目标数一致的 []BatchResult：首项 app/base:v1 返回 ok=true 且 imageRemove={manifestDigest, untagged: ["app/base:v1"], deleted: false, reclaimedLayers: 0, reclaimedBytes: 0}；次项 sha256:bbbb2222 返回 ok=true 且 imageRemove={manifestDigest: "sha256:bbbb2222", untagged: ["busybox:1.36"], deleted: true, reclaimedLayers >= 1, reclaimedBytes > 0}（经 stdin - 传入 0 行输入时作为纯净空操作返回 [] 且退出码为 0）。
- 后续离线执行 bowl image inspect alpine:3.20 --json（省略 --platform 单平台自动命中）仍返回原 manifestDigest 与 rootLayerID，且 refs 仅剩 ["alpine:3.20"]，其底层层与相关逻辑卷完好无损。
- 后续执行 bowl image ls --json 不再包含 sha256:bbbb2222；所有被存活卷、活跃会话或未销毁沙箱引用的底层层保持完整无损。

## 2. Quick-Path Table (Trivial Read / List / Inspect Ops)

| **ID** | **Operation** | **When** | **Top-Down Call** | **Expected Outcome** |
| --- | --- | --- | --- | --- |
| **HP-IMG-7** | 列举本地镜像目录 | bowl image ls [--sync-status SYNCED] [--local] [--dangling] --limit 20 --json | Bowl CLI -> control.ListImages(filter, cursor, 20) -> oci.ListImages(filter, cursor, 20) -> (items, nextCursor) | 退出码 0；严格离线（0 远端请求）按过滤条件（--sync-status、--local、--dangling）与确定性分页返回含 items（[]ImageRecord，每项含 hasLocal 与 localCachedBytes，空列表序列化为 []）与 nextCursor 的 JSON；非 TTY 管道输出无表头 TSV（Col 1 = MANIFEST_DIGEST，列序：MANIFEST_DIGEST、REFS、PLATFORM、SIZE_BYTES、SYNC_STATUS、LOCAL、PULLED_AT），-q 仅逐行输出 MANIFEST_DIGEST 供管道组合；零状态变更。 |
| **HP-IMG-8** | 离线查询镜像详情 | bowl image inspect <ref\|digest> [--platform os/arch] --json | Bowl CLI -> control.GetImage(digest) -> oci.GetImage(digest) 或 control.ResolveImage(refOrDigest, platform) -> oci.Resolve(refOrDigest, platform) -> ImageRecord | 退出码 0；严格离线（0 远端请求）同时支持标签引用（省略 --platform 时本地单平台自动命中，多平台回退 linux/<hostArch>）与裸 manifestDigest（含悬空无标签镜像及 VolumeInfo.imageDigest 回溯），返回完整 ImageRecord（含 hasLocal 与 localCachedBytes）；-q 仅输出 manifestDigest；零状态变更。 |
| **HP-IMG-9** | 查询镜像同步批次状态 | bowl image sync-status <syncBatchID> --json | Bowl CLI -> control.GetImageSyncState(syncBatchID) -> oci.GetSyncState(syncBatchID) -> layer.GetSyncState(syncBatchID) -> object-store.GetBatchState(syncBatchID) -> ImageSyncState | 退出码 0；支持经 stdin '-' 承接 image sync -q 管道；返回含 syncBatchID、manifestDigest、status（LOCAL\|SYNCING\|SYNCED\|SYNC_ERROR）、pendingBytes、failedCount、failures、err、createdAt、updatedAt 的 ImageSyncState JSON（重启后仍可查持久化历史/中断批次）；-q 仅输出 STATUS（LOCAL\|SYNCING\|SYNCED\|SYNC_ERROR）；零状态变更。 |
