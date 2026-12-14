# volume

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 以 oci 本地镜像（创建时固化快照 ImageConfig）、不可变层或空白目录为基底，委托 git 实例化并管理具备完整分支图谱与提交历史的统一逻辑卷（Volume，既可承载完整操作系统根文件系统，也可承载独立代码或数据目录）；独占负责卷级持久存储配额策略（含去重基底、增量历史层与活跃工作区，支持默认配额与服务端原子局部调额 QuotaPatch）及写前原子限额守卫，支持沙箱派生托管根卷归属标记（OwnerSandboxID）、零拷贝快照克隆（CloneFromRef）与只读子路径用量预估（MeasureSubpath）；提供面向整卷 / 或任意钳位子路径（无需前置声明独立 Workspace 实体）的按分支或按提交 POSIX 读写；支持 Commit、Fork、Reset、Diff、整卷与子路径三路合并（Merge / MergeSubpath）、子路径独立提取（ExtractSubpath）、提交级同步与清缓存，以及向跨模块协调回收上报全部存活底层清单（ListLiveLayers）。
- **Does Not Own**: 不可变对象存取、底层不可变层叠加与 Upper 内部实现（全部经 git 间接委托，严禁绕过 git 直接访问 layer 或 object-store）；远程镜像拉取、多架构解析与本地镜像目录管理（由 oci 负责）；跨节点冷重建与远端目录恢复（v1 仅单机冷热分层）；行级文本三方合并与操作系统包管理器语义修复；操作系统文件系统挂载、单写端独占会话锁、运行期已打开未链接句柄及瞬态特殊文件管理（由 control 与 mount 负责）；沙箱进程编排与资源隔离（由 sandbox 负责）。
- **Allowed Dependencies**: git（分支与提交图谱、客观用量计量、POSIX 读写、提交/分叉/回滚/差异/合并/子路径提取、存活层查询与同步回收）、oci（本地镜像离线解析获取 RootLayerID、ManifestDigest、ImageConfig 与镜像容量元数据）。

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露底层存储引擎、挂载协议、并发原语或运行期句柄细节。直接复用 oci 的 Platform、ImageConfig，以及 git 暴露的 LayerID、LayerSyncFailure、Ref、BranchInfo、SubpathMergeSource、CommitInfo、ReflogAction、ReflogEntry、MergePolicy、MergeConflict、CommitSyncState、CommitEvictResult、GCOptions、GCReport 与目录树类型（FileAttr、DirEntry、SetAttrPatch、PathChange）。*

### Shared Core Types

*Quota 与 QuotaPatch 定义归属 volume 独占管理的卷级持久空间与条目上限及原子局部更新（零值配额按默认规则填充：空卷默认 10GiB / 1000000 条目，镜像或克隆卷默认 max(10GiB, baseBytes+2GiB) / max(1000000, baseEntries+100000)）；VolumeInfo 固化 ImageConfig 快照并记录 OwnerSandboxID（非空表示由对应沙箱零拷贝派生的托管根卷，默认在普通列表折叠）与 BaseBytes / HistoryBytes / UpperBytes 构成拆分（UsedBytes 为三者之和，不因本地冷缓存清理而变化）；HasLocal 与 LocalCachedBytes 实时反映本地缓存完整性与占用字节。ReadScope 与 WriteScope 将整卷 / 或任意现存目录子路径统一钳位为逻辑根。*

```go
type Quota struct {
    MaxBytes   uint64 // 0 applies default quota rule
    MaxEntries uint64 // 0 applies default quota rule
}

type QuotaPatch struct {
    MaxBytes   *uint64 // nil keeps current MaxBytes
    MaxEntries *uint64 // nil keeps current MaxEntries
}

type VolumeInfo struct {
    VolumeID         string
    OwnerSandboxID   string       // non-empty for sandbox-owned derived root volumes (hidden unless includeManaged)
    ImageDigest      string       // empty if created from layers or empty
    ImageConfig      *ImageConfig // snapshotted from oci at CreateFromImage or inherited by CloneFromRef
    DefaultBranch    string
    RootCommitID     string
    Quota            Quota
    BaseBytes        uint64 // deduplicated base immutable layer bytes (counted once per volume)
    HistoryBytes     uint64 // unique surviving delta layer bytes across volume history
    UpperBytes       uint64 // net bytes across active branch uppers
    UsedBytes        uint64 // BaseBytes + HistoryBytes + UpperBytes
    UsedEntries      uint64
    HasLocal         bool
    LocalCachedBytes uint64
    CreatedAt        time.Time
}

type ReadScope struct {
    VolumeID string
    Ref      Ref    // branch or immutable commit
    Subpath  string // normalized absolute path; "/" means full volume root
}

type WriteScope struct {
    VolumeID string
    Branch   string // writable branch name
    Subpath  string // normalized absolute path; "/" means full volume root
}
```

### Intention 1: Volume 生命周期与配额管理（Volume Lifecycle & Quota）

*基于本地 OCI 镜像、不可变层或空白目录初始化逻辑卷，管理卷级配额绑定、动态调额、外部瞬态用量计量，以及卷查询与销毁。*

```go
type VolumeLifecycle interface {
    CreateFromImage(volumeID, imageRefOrDigest string, platform Platform, quota Quota, ownerSandboxID string) (VolumeInfo, error)
    CreateFromLayers(volumeID string, baseLayerIDs []LayerID, quota Quota) (VolumeInfo, error)
    CreateEmpty(volumeID string, quota Quota) (VolumeInfo, error)
    CloneFromRef(newVolumeID, srcVolumeID string, source Ref, quota Quota, ownerSandboxID string) (VolumeInfo, error)
    MeasureSubpath(volumeID string, source Ref, subpath string) (sizeBytes, entryCount uint64, err error)
    UpdateQuota(volumeID string, patch QuotaPatch) (VolumeInfo, error)
    GetVolume(volumeID string) (VolumeInfo, error)
    ListVolumes(includeManaged bool, cursor string, limit uint32) (items []VolumeInfo, nextCursor string, err error)
    DeleteVolume(volumeID string) error
}
```

- **CreateFromImage / CreateFromLayers / CreateEmpty / CloneFromRef**: CreateFromImage 接受本地镜像标签引用或裸 manifestDigest（sha256:...），严格离线委托 oci.Resolve 解析（0 远端拉取，继承本地单平台自动回退与 linux/<hostArch> 默认），按默认配额规则补齐零值 Quota 并校验镜像基底不超额后初始化默认分支与根提交，持久固化 ImageDigest、ImageConfig 与可选 OwnerSandboxID；CloneFromRef 经 git.CreateRepoFromSubpath(..., "/") 以纯元数据零拷贝为新卷铸造独立唯一根层 LayerID（底层数据块零拷贝共享、绝不与源卷共用同一 LayerID）并继承源卷 ImageDigest 与 ImageConfig 派生独立新卷（零锁冲突、零数据块复制，可选标记 OwnerSandboxID 供沙箱派生托管根卷复用）；CreateFromLayers 与 CreateEmpty 同样支持默认配额与原子校验。**Errors**: ErrAlreadyExists, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrInvalidRef, ErrLayerNotFound, ErrEmptyLayerList, ErrQuotaInvalid, ErrQuotaExceeded, ErrLocalCapacityExhausted, ErrInvalidInput。
- **UpdateQuota（原子局部动态调额）与 MeasureSubpath（用量预估）**: UpdateQuota 接受 QuotaPatch（至少指定 MaxBytes 或 MaxEntries 之一，nil 字段原子保留当前值，根除客户端读取-修改-回写并发覆盖竞争），不中断读写也不截断既有数据；若新上限低于当前已用量，既有数据保持完整可读且允许删除，但后续新增写入返回 ErrQuotaExceeded 直至用量回落。MeasureSubpath 委托 git.MeasureSubpath 以纯只读方式返回 (volumeID, source) 下指定 subpath（支持 "/"）的去重逻辑字节与条目数。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrQuotaInvalid, ErrInvalidInput。
- **GetVolume / ListVolumes / DeleteVolume**: GetVolume 返回 Volume 元数据、OwnerSandboxID、ImageConfig、Quota 及含 BaseBytes/HistoryBytes/UpperBytes 拆分的最新已用量；ListVolumes 确定性分页列举（includeManaged=false 默认隐藏 OwnerSandboxID 非空的沙箱托管根卷，includeManaged=true 返回全部）；DeleteVolume 销毁对应仓库与卷元数据并释放该卷对底层层的保护，不影响其他共享同一镜像或层的 Volume。**Errors**: ErrVolumeNotFound, ErrInvalidInput。

### Intention 2: 子路径钳位 POSIX 读写（Subpath-Scoped POSIX Tree I/O）

*在整卷 / 或任意子路径边界内执行标准 POSIX 读写，杜绝越界访问并由 volume 原子执行跨分支共享的卷级配额守卫。*

```go
type VolumeTree interface {
    Stat(scope ReadScope, path string) (FileAttr, error)
    ListDir(scope ReadScope, dirPath, cursor string, limit uint32) (entries []DirEntry, nextCursor string, err error)
    ReadFile(scope ReadScope, path string, offset, length uint64) (data []byte, eof bool, err error)
    StatInode(scope ReadScope, inode uint64) (FileAttr, error)
    ReadInode(scope ReadScope, inode, offset, length uint64) (data []byte, eof bool, err error)

    WriteFile(scope WriteScope, path string, offset uint64, payload []byte) (written, newSize uint64, err error)
    Truncate(scope WriteScope, path string, size uint64) error
    WriteInode(scope WriteScope, inode, offset uint64, payload []byte) (written, newSize uint64, err error)
    TruncateInode(scope WriteScope, inode, size uint64) error
    SetAttrInode(scope WriteScope, inode uint64, patch SetAttrPatch) error
    CreateFile(scope WriteScope, path string, mode uint32) error
    Mkdir(scope WriteScope, path string, mode uint32) error
    Remove(scope WriteScope, path string, recursive bool) error
    Rename(scope WriteScope, oldPath, newPath string) error
    Link(scope WriteScope, existingPath, newPath string) error
    Symlink(scope WriteScope, target, linkPath string) error
    SetAttr(scope WriteScope, path string, patch SetAttrPatch) error
    SetXattr(scope WriteScope, path, name string, value []byte) error
    RemoveXattr(scope WriteScope, path, name string) error
}
```

- **子路径钳位与 POSIX 语义（Scope Clamping）**: 所有路径读写按词法路径将 scope.Subpath（/ 或任意已存在目录路径）视为逻辑根（不跟随中间软链）；任何经 .. 跳出边界的访问立即返回 ErrPathEscaped，对钳位根本身执行 Remove 或 Rename 返回 ErrInvalidInput；若 scope.Subpath 不存在或非目录返回 ErrSubpathNotFound 或 ErrNotDirectory。Stat 与 StatInode 采用 Lstat 语义（不跟随末级软链，并在 FileAttr 中直接返回 SymlinkTarget 与 Xattrs）；WriteFile 与 WriteInode 在 offset > Size 时自动零填充稀疏空洞；StatInode/ReadInode/WriteInode/TruncateInode/SetAttrInode 直接按视图内稳定 Inode 委托 git 执行（支持 nlink >= 1 多硬链解链后的已打开句柄回写，即使剩余硬链位于 scope.Subpath 之外仍可更新共享 inode，目标 inode 不存在或 nlink == 0 返回 ErrPathNotFound）；Symlink 按原样存储目标字符串。
- **原子卷级配额守卫与委托读写**: 读操作（含 StatInode/ReadInode）支持指向任意分支或不可变提交 Ref（冷数据缺失时经底层透明按需拉取，远端不可用、校验失败或本地容量耗尽时透传错误）；同卷多分支并发写入共享同一卷级原子配额门控——所有写入、扩展与新建条目（含 WriteInode 与 TruncateInode）在提交变更前校验 Quota（硬链接按唯一 inode 计一次），超限时原子返回 ErrQuotaExceeded 且不产生部分写入；Remove（含遮蔽删除）豁免配额超限检查，确保超额后仍可删除释放空间。**Errors**: ErrVolumeNotFound, ErrRefNotFound, ErrBranchNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrIsDirectory, ErrPathEscaped, ErrInvalidInput, ErrPathNotFound, ErrXattrNotFound, ErrAlreadyExists, ErrNotEmpty, ErrQuotaExceeded, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted。

### Intention 3: Git 版本演进、路径覆盖合并与按需提取（Versioning & Scoped Merge）

*支持分支提交、零拷贝分叉、分支查询、回滚、整卷覆盖取舍合并、隔离系统噪声的局部合并及可选子路径独立提取。*

```go
type VolumeVersioning interface {
    Commit(volumeID, branch string, annotations map[string]string) (CommitInfo, error)
    Fork(volumeID string, source Ref, newBranch string) (headCommitID string, err error)
    DeleteBranch(volumeID, branch string, force bool) error
    Reset(volumeID, branch, targetCommitID string, force bool) (previousHeadCommitID string, err error)
    GetBranch(volumeID, branch string) (BranchInfo, error)
    ListBranches(volumeID, cursor string, limit uint32) (branches []BranchInfo, nextCursor string, err error)
    Diff(volumeID string, base, target Ref, subpath, cursor string, limit uint32) (changes []PathChange, nextCursor string, err error)

    Merge(volumeID, targetBranch string, source Ref, policy MergePolicy) (commit CommitInfo, fastForward bool, conflicts []MergeConflict, err error)
    MergeSubpath(volumeID, targetBranch string, source Ref, subpath string, policy MergePolicy) (commit CommitInfo, conflicts []MergeConflict, err error)
    ExtractSubpath(volumeID string, source Ref, subpath, targetVolumeID string, quota Quota) (VolumeInfo, error)

    GetCommit(volumeID, commitID string) (CommitInfo, error)
    ListAncestors(volumeID, commitID, cursor string, limit uint32) (commits []CommitInfo, nextCursor string, err error)
    ListReflog(volumeID, branch, cursor string, limit uint32) (entries []ReflogEntry, nextCursor string, err error)
}
```

- **Commit / Fork / DeleteBranch / Reset / 分支、历史与 Reflog 查询**: 委托 git 执行提交封口、零拷贝分叉、带脏区守卫的分支删除（默认分支返回 ErrProtectedBranch；脏分支未传 force 返回 ErrDirtyUpper）、带脏区守卫的回滚（脏分支未传 force 返回 ErrDirtyUpper；成功返回 previousHeadCommitID）、纯元数据分支查询（HeadCommitID、Dirty、UpperBytes、UpperEntries）、祖先历史与 Reflog 分支头变更流水账查询；Diff 将 subpath 透传为前缀过滤参数，仅返回该子路径内的净变更。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrAlreadyExists, ErrProtectedBranch, ErrRefNotFound, ErrCommitNotFound, ErrEmptyUpper, ErrDirtyUpper, ErrLocalCapacityExhausted, ErrInvalidInput。
- **Merge（整卷覆盖取舍与按路径裁决）**: 要求 targetBranch 的工作区 Upper 为空（否则返回 ErrDirtyUpper），并在执行前校验合并净增量不突破卷级 Quota；委托 git.Merge 执行快进或路径级三路合并（支持 policy.PathResolutions 单路径 ours/theirs 裁决、policy.Annotations 提交说明及 StripPrivilegedBits 特权位剥离）；policy.Strategy 默认 "fail"，存在未裁决冲突时原子中止并返回完整 conflicts。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrDirtyUpper, ErrMergeConflict, ErrQuotaExceeded, ErrLocalCapacityExhausted, ErrInvalidInput。
- **MergeSubpath（隔离系统噪声的增量局部合并）**: 要求 targetBranch 的 Upper 为空（否则返回 ErrDirtyUpper）且 subpath 为非根有效子路径，并校验合并净增量不突破卷级 Quota；委托 git.MergeSubpath 按完整 MergePolicy（含 Strategy、PathResolutions、StripPrivilegedBits 与 Annotations）结合历史 SubpathSource 推进子路径共同祖先仅合并 source 在 subpath 内的净变更并原子产出单父提交（持久化写入 CommitInfo.SubpathSource），subpath 之外的一切路径严格保持 targetBranch 原状不被修改。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrInvalidInput, ErrDirtyUpper, ErrMergeConflict, ErrQuotaExceeded, ErrLocalCapacityExhausted。
- **ExtractSubpath（子路径独立提取）**: 委托 git.CreateRepoFromSubpath 将 source 已提交视图中 subpath 目录（允许 "/" 经单元素零拷贝叠加铸造独立 LayerID 做整卷提取，绝不与源卷共用层标识；若 source 为分支则明确基于其当前已提交头，不纳入未提交 Upper）提取为独立新卷根目录 /（生成单次压平根提交、零拷贝复用数据块、将跨出 subpath 的外部硬链接解耦为独立副本），按默认配额规则补齐零值 Quota 并校验不超额（超限返回 ErrQuotaExceeded），且不影响源 Volume 的任何状态。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrAlreadyExists, ErrQuotaInvalid, ErrQuotaExceeded, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 4: 提交同步、热层保护清缓存与协调 GC 保护集（Sync, Evict & Coordinated GC）

*复用提交级批量云端同步、热层保护逐项清缓存与仓库内回收，并向跨模块协调 Mark-and-Sweep GC 与热层保护暴露全部存活不可变层、活跃分支头、持久化 Upper 与存活卷引用的镜像摘要清单（LiveRefs）。*

```go
type LiveRefs struct {
    LayerIDs     []LayerID
    UpperIDs     []string
    ImageDigests []string // deduplicated non-empty ImageDigest across all live volumes (including clones & sandbox-owned derived root volumes)
}

type VolumeSync interface {
    SyncCommits(volumeID string, commitIDs []string) (syncBatchID string, err error)
    GetSyncState(syncBatchID string) (CommitSyncState, error)
    EvictCommitLocal(volumeID string, commitIDs []string, protectedLayerIDs []LayerID, force bool) ([]CommitEvictResult, error)
    GC(volumeID string, opts GCOptions) (GCReport, error)
    ListLiveLayers(extraPinnedCommits []string) (LiveRefs, error)
    ListHeadLayers() ([]LayerID, error)
}
```

- **SyncCommits / GetSyncState / EvictCommitLocal / GC**: 委托 git 执行提交级批量异步同步（未配置远端返回 ErrRemoteNotConfigured）、凭全局唯一 syncBatchID 查询持久化批次状态、带热层保护的逐提交本地清缓存（清缓存后逻辑 UsedBytes/UsedEntries 保持不变，HasLocal/LocalCachedBytes 实时下降）与仓库内可达性回收（支持 opts.PinnedCommitIDs、opts.CreatedBefore 与 opts.DryRun；实际回收后 UsedBytes/UsedEntries 同步下降释放配额空间）。**Errors**: ErrVolumeNotFound, ErrCommitNotFound, ErrBatchNotFound, ErrNotSynced, ErrRemoteNotConfigured, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrInvalidInput。
- **ListLiveLayers / ListHeadLayers**: ListLiveLayers 汇总全部存活 Volume（含由 CloneFromRef 克隆及沙箱 --image/--from-volume 派生的托管根卷）的完整 LiveRefs——同时包含经 git.ListLiveLayers 返回的全部可达提交层、活跃 Upper 基底与 extraPinnedCommits 所引用不可变层（LayerIDs）、全部活跃分支持久化打开中 Upper 的 ID 清单（UpperIDs），以及全部存活卷非空 VolumeInfo.ImageDigest 的去重清单（ImageDigests），供上层构建 oci.ImagePinSet 保护在用镜像目录记录并保护 layer.GC 绝不误回收在用底层或活跃 Upper。ListHeadLayers 汇总全部存活卷活跃分支头与活跃 Upper 基底的去重 LayerID 清单，供上层构建清缓存热层保护集。**Errors**: ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 未创建 ─CreateFromImage/CreateFromLayers/CreateEmpty→ 活跃逻辑卷（绑定 git 仓库、ImageConfig 快照与 Quota）─UpdateQuota/Commit/Fork/MergeSubpath→ 更新配额或新快照 ─DeleteVolume→ 已删除

- **VOL-INV-1（严格子路径钳位防逃逸）**: 所有经 ReadScope 与 WriteScope 执行的读写、Rename 与 Link 均按词法严格限制在 scope.Subpath 子树内，越界访问或删除/重命名钳位根均原子拒绝（ErrPathEscaped / ErrInvalidInput）。
- **VOL-INV-2（原子卷级配额门控）**: 同卷并发分支写入共享原子持久卷级配额校验（涵盖 BaseBytes、HistoryBytes 与活跃 UpperBytes），超额时零部分写入返回 ErrQuotaExceeded，且 Remove 始终豁免配额拦截（沙箱 /tmp 等瞬态配额由 sandbox 独立管理，绝不跨层记入 Volume.Quota）。
- **VOL-INV-3（存活引用完整保护及局部合并隔离）**: ListLiveLayers 必须覆盖全部存活卷（含克隆卷与沙箱派生托管根卷）的非空 ImageDigest、全部活跃分支持久化 UpperIDs 及含 extraPinnedCommits 在内的所有不可变层；MergeSubpath 仅变更目标 subpath 内的路径且开销与 subpath 外文件总数无关。
