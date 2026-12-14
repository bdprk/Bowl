# oci

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 面向外部公开标准 OCI 镜像的远端匿名拉取校验、多架构解析、独立结合律层解包归约与本地镜像目录管理——遵循 OCI Image Spec v1、Docker Image Manifest v2 Schema 2 与 OCI Distribution Spec，按目标客体平台拉取清单、执行配置与层归档（支持未压缩/gzip/zstd），逐项校验压缩 Digest 与解压 DiffID，按递归 ChainID 对并发拉取自动合并去重（同一 ChainID 仅触发一次远端拉取与解包），借助 layer 的 MarkWhiteout 与 MarkOpaque 将各层物化为独立可结合律复用的增量层并叠加为 RootLayerID（安全跳过非 file|dir|symlink 特殊节点），交付含字节与条目计量的不可变 ImageRecord，并提供支持 <ref|digest> 与本地单平台自动回退的离线目录查询、标签管理、受保护镜像移除（Remove）、镜像级同步/清缓存、存活层枚举（ListLiveLayers）与受保护 GC（默认悬空清理及可选全量未引用清理）。
- **Does Not Own**: 私有镜像仓库鉴权与凭据托管（v1 仅支持匿名拉取公开 OCI 镜像仓库，不托管仓库账号、认证凭据或登录态）；不可变文件层存储、顺序层叠加算法与底层 object-store 交互（全部委托 layer，严禁绕过 layer 直接访问 object-store）；Dockerfile 解析、构建指令执行、本地归档导入导出与镜像推送（Import/Export/Push/CommitImage）；逻辑卷实例化、配额校验与操作系统挂载（由 volume 与 mount 负责）；将 ImageConfig 实际注入进程或编排沙箱生命周期（由 control 与 sandbox 负责）；跨节点镜像目录复制；独立于显式 GC 之外的黑盒后台定时回收循环。
- **Allowed Dependencies**: layer（层创建、可写 Upper 解包与显式遮蔽标记、有序叠加、异步同步、清缓存与共享安全销毁）。

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露底层归档/压缩库、网络客户端、并发原语或底层存储格式。*

### Shared Core Types

*ManifestDigest 与 ConfigDigest 为不可变内容摘要；已提交的 ImageRecord 及其 RootLayerID、SizeBytes、EntryCount 与 ImageConfig 严格不可变。零值 Platform 在远端拉取时默认解析为沙箱客体平台 linux/<hostArch>；本地按标签查询/操作在省略 Platform 时优先单平台唯一自动匹配，多平台并存时回退匹配 linux/<hostArch>。*

```go
type LayerID          = layer.LayerID
type LayerSyncFailure = layer.LayerSyncFailure

type Platform struct {
    OS      string // e.g. "linux"; empty defaults to "linux" (sandbox guest OS)
    Arch    string // e.g. "amd64" | "arm64"; empty defaults to host Arch
    Variant string // optional, e.g. "v8"
}

type ImageSyncStatus string // "LOCAL" | "SYNCING" | "SYNCED" | "SYNC_ERROR"

type ImageConfig struct {
    Env          []string
    Entrypoint   []string
    Cmd          []string
    WorkingDir   string
    User         string
    ExposedPorts []string
    Volumes      []string
    StopSignal   string
    Labels       map[string]string
}

type ImageRecord struct {
    ManifestDigest   string
    ConfigDigest     string
    Platform         Platform
    RootLayerID      LayerID
    LayerDiffIDs     []string
    Config           ImageConfig
    Refs             []string
    SizeBytes        uint64 // unpacked RootLayerID logical bytes
    EntryCount       uint64 // unpacked RootLayerID entry count
    SyncStatus       ImageSyncStatus
    HasLocal         bool
    LocalCachedBytes uint64
    PulledAt         time.Time
}
```

### Intention 1：远端拉取与独立层物化（Pull & Materialize）

*按目标客体平台从公开远端 OCI 仓库匿名拉取镜像、支持调用取消与并发 ChainID 去重，并物化为结合律增量层与合成 RootLayerID。*

```go
type PullOptions struct {
    Platform Platform
}

type ImagePuller interface {
    Pull(ctx context.Context, imageRef string, opts PullOptions) (ImageRecord, error)
}
```

- **规则**: 按 OCI Distribution Spec 匿名拉取公开仓库 imageRef（支持 tag 或 @sha256:... 摘要引用；v1 不支持私有仓库鉴权），opts.Platform 为零值时默认解析为沙箱客体平台 linux/<hostArch>（例如 arm64 宿主机默认 linux/arm64）；远端为多架构 Image Index 时严格匹配目标平台（不匹配返回 ErrPlatformNotFound）。逐项校验清单、配置、压缩层 Digest 与解压层 DiffID（支持 OCI v1 与 Docker Schema 2 及未压缩/gzip/zstd 归档；非法格式返回 ErrInvalidArchive，校验失败返回 ErrDigestMismatch）。对相同递归 ChainID 的并发拉取自动合并去重（同一 ChainID 仅触发一次远端下载与解包），命中已物化缓存直接复用其 LayerID（0 重复下载与解包）；未命中则在空基座上经 layer.CreateEmptyLayer 与 layer.OpenUpper 独立物化该增量层——保留 mode/UID/GID/mtime/硬链接/软链接/xattrs，拒绝逃逸根路径（ErrPathEscaped），跳过非 file|dir|symlink 特殊节点，将 .wh.<name> 归约为 layer.MarkWhiteout、将 .wh..wh..opq 归约为 layer.MarkOpaque，经 layer.SealUpper 封口后由 layer.StackLayers 叠加为 RootLayerID（空层镜像产出 CreateEmptyLayer）。调用方经 ctx 取消或超时中止拉取时立即停止并返回 ErrCanceled，不提交半成品 ImageRecord（中途已物化的 ChainID 缓存层由本地缓存表追踪，可复用或由后续 GC 清理）。全部校验通过后原子以 (imageRef, platform) 绑定 ImageRecord 并记录解包后的 SizeBytes 与 EntryCount；同名可变 tag 重指向新 ManifestDigest 时原子切换绑定而不破坏旧记录（旧记录若无剩余 Refs 则进入悬空态，可按摘要查询、重新打标或由 GC 回收）。**Errors**: ErrInvalidRef, ErrImageNotFound, ErrPlatformNotFound, ErrDigestMismatch, ErrInvalidArchive, ErrPathEscaped, ErrRegistryUnavailable, ErrLocalCapacityExhausted, ErrCanceled。

### Intention 2：本地镜像目录查询与标签管理（Image Catalog & Tagging）

*严格离线按标签引用或裸 manifestDigest 查询本地已编目镜像，支持状态/缓存/悬空过滤分页列举，并管理本地引用标签。*

```go
type ImageFilter struct {
    SyncStatus *ImageSyncStatus // optional: LOCAL | SYNCING | SYNCED | SYNC_ERROR
    LocalOnly  bool             // true: only images with LocalCachedBytes > 0
    Dangling   bool             // true: only untagged images (len(Refs) == 0)
}

type ImageTagResult struct {
    ManifestDigest string
    TargetRef      string
    Platform       Platform
}

type ImageCatalog interface {
    Resolve(refOrDigest string, platform Platform) (ImageRecord, error)
    GetImage(manifestDigest string) (ImageRecord, error)
    ListImages(filter ImageFilter, cursor string, limit uint32) (images []ImageRecord, nextCursor string, err error)
    Tag(sourceRefOrDigest string, platform Platform, targetRef string) (ImageTagResult, error)
}
```

- **规则**: Resolve、GetImage 与 ListImages 严格离线执行（0 远端网络请求），实时回填 HasLocal 与 LocalCachedBytes；ListImages 按 filter 过滤（支持 SyncStatus、LocalOnly 筛选本地存在缓存字节的镜像、Dangling 筛选无标签悬空镜像）并确定性分页返回本地已编目镜像。Resolve 与 Tag 同时接受标签引用或裸 manifestDigest（sha256:...）：传入裸 manifestDigest 时直接按主键精确命中（若调用方显式传入非零 platform 且与记录不匹配则返回 ErrPlatformNotFound）；传入标签引用且 platform 非零时严格按 (imageRef, platform) 匹配；传入标签引用且 platform 为零值时，若该标签在本地仅存在唯一平台镜像则自动命中，若存在多平台镜像则优先匹配默认客体平台 linux/<hostArch>，仍不命中则返回 ErrPlatformAmbiguous（提示显式指定平台或摘要）。Tag 零拷贝将合法非摘要标签 targetRef（拒绝摘要目标，返回 ErrInvalidRef）原子绑定至源镜像不可变 ManifestDigest（同步支持对悬空无标签镜像按摘要重新打标），并返回绑定后的 ImageTagResult（ManifestDigest、TargetRef 与实际命中的 Platform）。**Errors**: ErrInvalidRef, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrInvalidInput。

### Intention 3：镜像级移除、同步、热层保护清缓存、存活层枚举与可达性清理（Remove, Sync, Evict, Live Layers & GC）

*以镜像为粒度委托 layer 完成受保护移除、异步远端同步、热层保护逐项清缓存、全目录存活层上报与共享安全回收。*

```go
type RemoveImageOptions struct {
    Platform Platform
    Force    bool
}

type RemoveImageResult struct {
    ManifestDigest  string
    Untagged        []string
    Deleted         bool
    ReclaimedLayers uint64
    ReclaimedBytes  uint64
}

type ImagePinSet struct {
    ImageDigests []string  // manifest digests referenced by live volumes (including clones & sandbox-owned derived root volumes)
    LayerIDs     []LayerID // pinned layer IDs referenced by live volumes, active sessions, or sandboxes
}

type GCOptions struct {
    All           bool       // false: unpinned dangling (Refs==0) images + orphan ChainID cache; true: all images not pinned by pins
    CreatedBefore *time.Time // optional grace cutoff; when non-nil only reclaim eligible images/cache older than CreatedBefore
    DryRun        bool       // true: compute GCReport without mutating catalog or deleting layers
}

type ImageSyncState struct {
    SyncBatchID    string
    ManifestDigest string
    Status         ImageSyncStatus
    PendingBytes   uint64
    FailedCount    uint64
    Failures       []LayerSyncFailure
    Err            error // nil | ErrSyncFailed | ErrIntegrityMismatch | ErrRemoteUnavailable
    CreatedAt      time.Time
    UpdatedAt      time.Time
}

type ImageEvictResult struct {
    ManifestDigest     string
    OK                 bool
    FreedBytes         uint64
    SkippedSharedBytes uint64
    Err                error // nil | ErrImageNotFound | ErrNotSynced | ErrInvalidInput
}

type GCReport struct {
    ReclaimedImages uint64
    ReclaimedLayers uint64
    ReclaimedBytes  uint64
}

type ImageLifecycle interface {
    Remove(refOrDigest string, opts RemoveImageOptions, pins ImagePinSet) (RemoveImageResult, error)
    SyncImage(manifestDigest string) (syncBatchID string, err error)
    GetSyncState(syncBatchID string) (ImageSyncState, error)
    EvictImageLocal(manifestDigests []string, protectedLayerIDs []LayerID, force bool) ([]ImageEvictResult, error)
    ListLiveLayers() ([]LayerID, error)
    GC(pins ImagePinSet, opts GCOptions) (GCReport, error)
}
```

- **受保护镜像移除（Remove）**: Remove 按与 Resolve 一致的 <ref|digest> 与单平台回退规则定位目标镜像。传入标签且该镜像仍绑定多个本地标签时，仅解除该标签绑定并返回 Deleted=false（零层销毁）；传入最后一个标签或传入裸 manifestDigest 时，若镜像仍绑定多个标签（仅按摘要删除时）或目标镜像命中保护集（record.ManifestDigest ∈ pins.ImageDigests || record.RootLayerID ∈ pins.LayerIDs）且 opts.Force==false，原子拒绝并返回 ErrImageInUse；否则解除关联标签、移出本地 ImageRecord 并仅对既不被剩余存活镜像引用、又不在 pins.LayerIDs 中的独有层调用 layer.DeleteLayers（底层返回 ErrLayerInUse 时安全跳过；即便 Force==true 亦严禁销毁任何处于 pins.LayerIDs 中的受保护层，且存活卷各自持有独立 LayerID，其底层共享数据块由 layer 共享安全保护，彻底不受 image rm -f 破坏）。**Errors**: ErrInvalidRef, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrImageInUse, ErrRemoteUnavailable, ErrInvalidInput。
- **镜像异步同步与热层保护清缓存（SyncImage / GetSyncState / EvictImageLocal）**: SyncImage 将目标镜像关联的不可变层委托 layer.SyncLayers 异步上传（支持 SYNC_ERROR -> SYNCING 幂等重传）并持久化批次关联后立即返回 syncBatchID，不阻塞并发 Resolve、Tag 或其他 Pull；GetSyncState 返回持久化进度、FailedCount 与按层聚合 Failures（重启后仍可追溯）。EvictImageLocal 按输入顺序逐镜像独立执行（单项未同步仅该项返回 ErrNotSynced，不阻断其余已同步镜像），将 protectedLayerIDs 与 force 透传给 layer.EvictLayerLocal（默认跳过共享热对象，force==true 强制清冷）并返回逐项 ImageEvictResult；清缓存后镜像仍可离线 Resolve 且 RootLayerID 支持按需懒加载。**Errors**: ErrImageNotFound, ErrBatchNotFound, ErrNotSynced, ErrRemoteNotConfigured, ErrInvalidInput。
- **存活层枚举与可达性清理（ListLiveLayers / GC）**: ListLiveLayers 返回当前所有存活 ImageRecord 及其 ChainID 缓存表所持有层的去重 LayerID 清单，供上层跨模块协调 GC 传入 layer.GC。GC 将满足 record.ManifestDigest ∈ pins.ImageDigests || record.RootLayerID ∈ pins.LayerIDs 的本地 ImageRecord 视作受保护在用镜像：在 opts.All==false（默认）时回收未被保护且已无任何本地 Refs 指向的悬空 ImageRecord（例如可变标签覆写残留）与悬空 ChainID 缓存条目；在 opts.All==true 时额外回收全部未被保护的本地 ImageRecord（严格保留全部命中 pins.ImageDigests 或 pins.LayerIDs 的本地记录，保障存活卷、克隆卷、活跃会话与未销毁沙箱的离线镜像详情反查恒可用）；当 opts.CreatedBefore 非空时仅回收满足该截止时间条件的候选记录与缓存；两者均仅对既不被剩余存活镜像引用、又不在 pins.LayerIDs 中的不可变层调用 layer.DeleteLayers（底层返回 ErrLayerInUse 时安全跳过）；当 opts.DryRun == true 时仅计算并返回 GCReport，零状态变更。**Errors**: ErrRemoteUnavailable, ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 未拉取 ─Pull（去重物化）→ 本地已编目（ImageRecord → RootLayerID）─SyncImage/EvictImageLocal→ 冷热分层 ─Remove/GC→ 已清理

- **OCI-INV-1（摘要校验与崩溃原子可见）**: 清单、配置、压缩 Digest 与解压 DiffID 全部通过校验后才原子提交 ImageRecord；拉取中断、取消或可变标签重绑定均不破坏既有记录，也不暴露半成品镜像。
- **OCI-INV-2（解包根隔离与离线目录）**: 归档解包严格限制在目标根路径内并跳过非 file|dir|symlink 特殊节点，任何路径逃逸立即原子拒绝（ErrPathEscaped）；本地目录查询（Resolve、GetImage、ListImages）与 Tag 严格离线执行（0 远端网络请求）。
