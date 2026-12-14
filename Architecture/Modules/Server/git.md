# git

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 提供面向工作区的 Git 风格版本图谱与分支管理引擎——在 layer 之上封装隔离仓库（Repo）、全局唯一不可变提交图谱（Commit DAG，每次 Commit 封口并叠加更新 BaseLayerID 同时留存 DeltaLayerID，子路径合并提交额外留存 SubpathMergeSource 血缘）、分支头变更流水账（Reflog）、客观去重用量计量与层计量辅助（MeasureLayers）以及命名分支（Branch，绑定最新提交 BaseLayerID 与可写 Upper，跨服务端进程重启保留）；统一提供按 Ref 的 POSIX 读写代理、从堆叠层或子路径提取初始化仓库、Commit、Fork、带脏区守卫的 Reset/DeleteBranch、前缀限定 Diff、支持按路径裁决的整仓三路 Merge、增量 LCA 的局部子路径 MergeSubpath、祖先链与 Reflog 回溯、提交级异步同步/清缓存、可达性 GC 及全仓存活层枚举（ListLiveLayers）。
- **Does Not Own**: 不可变文件层存储格式、顺序层叠加算法、按需范围懒加载与底层 object-store 交互（全部委托 layer，严禁绕过 layer 直接访问 object-store）；未提交 Upper 跨服务端整机硬断电的同步落盘承诺（未提交 Upper 跨服务端进程重启完整保留，分支维持 Dirty；Commit 为不可变版本快照与远端同步边界）；跨节点仓库元数据复制与冷启动恢复（v1 远端同步仅上传不可变层）；卷级配额上限校验与动态调额（由 volume 负责）；操作系统挂载、写会话互斥租约与沙箱执行；周期性后台定时 GC 循环。
- **Allowed Dependencies**: layer.

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露底层存储引擎、数据结构、ObjectKey 映射或挂载协议。通过类型别名向 volume 透出 layer 的 LayerID、FileAttr、DirEntry、SetAttrPatch 与 PathChange。*

### Shared Core Types

*所有读、分叉、对比、合并与提取均接受统一 Ref（命名分支或不可变提交）；Commit 一经封口即严格不可变并构成 DAG，根提交与零增量合并提交的 DeltaLayerID 允许为空字符串。*

```go
type LayerID          = layer.LayerID
type LayerSyncFailure = layer.LayerSyncFailure
type FileAttr         = layer.FileAttr
type DirEntry         = layer.DirEntry
type SetAttrPatch     = layer.SetAttrPatch
type PathChange       = layer.PathChange

type RefKind string          // "branch" | "commit"
type Ref struct { Kind RefKind; Value string }

type CommitSyncStatus string // "LOCAL" | "SYNCING" | "SYNCED" | "SYNC_ERROR"

type SubpathMergeSource struct {
    Subpath        string // normalized non-root subpath merged into target branch
    SourceCommitID string // source branch commit merged for this subpath (used for subsequent subpath LCA)
}

type CommitInfo struct {
    CommitID         string
    BaseLayerID      LayerID
    DeltaLayerID     LayerID             // empty for root commit or zero-delta merge commit
    ParentIDs        []string
    SubpathSource    *SubpathMergeSource // non-nil only for MergeSubpath commits
    Annotations      map[string]string
    SyncStatus       CommitSyncStatus
    HasLocal         bool
    LocalCachedBytes uint64
    CreatedAt        time.Time
}
```

### Intention 1：仓库生命周期与客观计量（Repo Lifecycle & Metering）

*以空基座、不可变层栈或源仓子路径初始化隔离仓库，查询客观去重已用量与本地缓存占用，预计量层组，或彻底销毁仓库。*

```go
type RepoInfo struct {
    RepoID           string
    DefaultBranch    string // protected default branch, e.g. "main"
    RootCommitID     string
    BaseBytes        uint64 // deduplicated base immutable layer bytes (counted once per repo)
    HistoryBytes     uint64 // unique surviving delta layer bytes across repo history
    UpperBytes       uint64 // net bytes across active branch uppers
    UsedBytes        uint64 // BaseBytes + HistoryBytes + UpperBytes
    UsedEntries      uint64
    HasLocal         bool
    LocalCachedBytes uint64
    CreatedAt        time.Time
}

type RepoLifecycle interface {
    CreateRepo(repoID string) (defaultBranch, rootCommitID string, err error)
    CreateRepoFromLayers(repoID string, baseLayerIDs []LayerID) (defaultBranch, rootCommitID string, err error)
    CreateRepoFromSubpath(targetRepoID, srcRepoID string, source Ref, subpath string) (defaultBranch, rootCommitID string, err error)
    MeasureLayers(layerIDs []LayerID) (sizeBytes, entryCount uint64, err error)
    MeasureSubpath(repoID string, source Ref, subpath string) (sizeBytes, entryCount uint64, err error)
    GetRepo(repoID string) (RepoInfo, error)
    ListRepos(cursor string, limit uint32) (repos []RepoInfo, nextCursor string, err error)
    DeleteRepo(repoID string) error
}
```

- **创建与子路径提取**: CreateRepo 经 layer.CreateEmptyLayer 初始化默认受保护分支（DefaultBranch="main"）与根提交（DeltaLayerID=""）；CreateRepoFromLayers 经 layer.StackLayers(baseLayerIDs) 零拷贝叠加生成根提交 BaseLayerID（DeltaLayerID=""）并初始化默认分支；CreateRepoFromSubpath 从 (srcRepoID, source) 提取已存在目录 subpath（允许 "/" 进行整仓克隆，此时必须经单元素 layer.StackLayers([srcBaseLayerID]) 以纯元数据零拷贝为 targetRepoID 根提交铸造全新唯一 LayerID，底层数据块零拷贝共享但绝不跨仓共用同一 LayerID；非 "/" 时经 layer.ImportEntry 零拷贝压平为 targetRepoID 的单一根提交，以 / 为根、自动解绑指向 subpath 外部的硬链接，均不影响源仓任何状态）。
- **客观计量、缓存观测与销毁**: MeasureLayers 以纯元数据方式计量 layerIDs 叠加后的去重逻辑字节与条目数（供上层 CreateFromLayers 预检配额，避免绕过 git 访问 layer）；MeasureSubpath 以只读方式统计 (repoID, source) 下目标 subpath（支持 "/"）的去重逻辑字节与条目数（供上层卷级容量预估，零泄漏底层层标识）。GetRepo 与 ListRepos 返回仓库元信息、构成拆分与本地缓存观测字段：BaseBytes、HistoryBytes、UpperBytes 分别对应“仓内去重基底不可变层（每仓仅计一次）”、“仓内所有存活唯一增量 DeltaLayer”与“各活跃分支 Upper 净增量”，UsedBytes 为三者之和，硬链接按唯一 inode 仅计一次，遮蔽删除标记不计入条目数，且在 EvictCommitLocal 清理本地缓存后保持数值不变；HasLocal 与 LocalCachedBytes 实时反映仓库关联层当前驻留本地的缓存完整性与缓存字节汇总（CommitInfo.HasLocal / LocalCachedBytes 同理反映对应提交的本地缓存态）。DeleteRepo 删除仓库元信息并经 layer.DiscardUpper 与 layer.DeleteLayers 释放本仓独占的全部关联工作区与层（因仓库间及与外部镜像永不共用同一 LayerID，绝不误删或因 ErrLayerInUse 阻塞其他仓库或镜像层）。**Errors**: ErrAlreadyExists, ErrRepoNotFound, ErrRefNotFound, ErrLayerNotFound, ErrEmptyLayerList, ErrPathNotFound, ErrNotDirectory, ErrPathEscaped, ErrLocalCapacityExhausted, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrInvalidInput。

### Intention 2：按 Ref 只读 POSIX 视图（Read POSIX View）

*在不修改任何状态的前提下，按分支最新态（含 Upper）或任意不可变历史提交读取目录树元数据与文件字节。*

```go
type TreeReader interface {
    Stat(repoID string, ref Ref, path string) (FileAttr, error)
    ListDir(repoID string, ref Ref, dirPath, cursor string, limit uint32) (entries []DirEntry, nextCursor string, err error)
    ReadFile(repoID string, ref Ref, path string, offset, length uint64) (data []byte, eof bool, err error)
    StatInode(repoID string, ref Ref, inode uint64) (FileAttr, error)
    ReadInode(repoID string, ref Ref, inode, offset, length uint64) (data []byte, eof bool, err error)
}
```

- **规则**: 将 ref 解析为 layer.ViewRef（branch 映射至该分支绑定的 Upper，commit 映射至该提交的 BaseLayerID）并委托 layer 按词法路径或稳定 Inode 执行只读查询，拒绝任何逃逸仓库根的路径；Stat、StatInode 与 ListDir 为纯元数据读，ReadFile 与 ReadInode 透明支持冷数据按需懒加载并在文件尾返回 eof=true（目标 inode 不存在或 nlink == 0 返回 ErrPathNotFound，对目录调用 ReadInode 返回 ErrIsDirectory）。**Errors**: ErrRepoNotFound, ErrRefNotFound, ErrPathNotFound, ErrNotDirectory, ErrIsDirectory, ErrPathEscaped, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 3：分支工作区写入（Mutate Branch Upper）

*在指定分支绑定的隔离可写 Upper 上执行 POSIX 变更，绝不触碰不可变 BaseLayer 或其他分支。*

```go
type TreeWriter interface {
    WriteFile(repoID, branch, path string, offset uint64, payload []byte) (written, newSize uint64, err error)
    Truncate(repoID, branch, path string, size uint64) error
    WriteInode(repoID, branch string, inode, offset uint64, payload []byte) (written, newSize uint64, err error)
    TruncateInode(repoID, branch string, inode, size uint64) error
    SetAttrInode(repoID, branch string, inode uint64, patch SetAttrPatch) error
    CreateFile(repoID, branch, path string, mode uint32) error
    Mkdir(repoID, branch, path string, mode uint32) error
    Remove(repoID, branch, path string, recursive bool) error
    Rename(repoID, branch, oldPath, newPath string) error
    Link(repoID, branch, existingPath, newPath string) error
    Symlink(repoID, branch, target, linkPath string) error
    SetAttr(repoID, branch, path string, patch SetAttrPatch) error
    SetXattr(repoID, branch, path, name string, value []byte) error
    RemoveXattr(repoID, branch, path, name string) error
}
```

- **规则**: 所有写操作（含按稳定 Inode 寻址的 WriteInode / TruncateInode / SetAttrInode，目标 inode 不存在或 nlink == 0 返回 ErrPathNotFound，对目录调用 WriteInode/TruncateInode 返回 ErrIsDirectory）委托分支绑定的 layer Upper 执行并同步更新客观用量计量（Remove 写入遮蔽删除标记且不增加 UsedEntries，便于满配额时释放空间）；未提交变更跨服务端进程重启完整保留（分支维持 Dirty，整机硬断电持久性依赖 OS 刷盘或显式 Commit）；RemoveXattr 删除不存在属性透传 ErrXattrNotFound。**Errors**: ErrRepoNotFound, ErrBranchNotFound, ErrPathNotFound, ErrXattrNotFound, ErrAlreadyExists, ErrNotEmpty, ErrIsDirectory, ErrNotDirectory, ErrPathEscaped, ErrLocalCapacityExhausted, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrInvalidInput。

### Intention 4：Commit DAG 演化、分叉、整仓与局部合并（DAG Versioning & Merge）

*提供 Git 风格的提交、分叉、回退、前缀对比、整仓三路合并、局部子路径合并、分支查询与历史回溯。*

```go
type BranchInfo struct {
    Name         string
    HeadCommitID string
    Dirty        bool
    UpperBytes   uint64
    UpperEntries uint64
    UpdatedAt    time.Time
}

type ReflogAction string // "init" | "commit" | "fork" | "merge" | "merge_subpath" | "reset"

type ReflogEntry struct {
    EntryID     string
    Branch      string
    OldCommitID string // empty for initial branch creation
    NewCommitID string
    Action      ReflogAction
    Message     string
    CreatedAt   time.Time
}

type ConflictStrategy string // "fail" | "ours" | "theirs"

type MergePolicy struct {
    Strategy            ConflictStrategy            // empty defaults to "fail"
    PathResolutions     map[string]ConflictStrategy // optional per-path "ours" | "theirs" override
    StripPrivilegedBits bool
    Annotations         map[string]string           // optional commit annotations (e.g. "message")
}

type MergeConflict struct { Path, Reason string }

type DAGVersioning interface {
    Commit(repoID, branch string, annotations map[string]string) (CommitInfo, error)
    Fork(repoID string, source Ref, newBranch string) (headCommitID string, err error)
    DeleteBranch(repoID, branch string, force bool) error
    Reset(repoID, branch, targetCommitID string, force bool) (previousHeadCommitID string, err error)

    GetBranch(repoID, branch string) (BranchInfo, error)
    ListBranches(repoID, cursor string, limit uint32) (branches []BranchInfo, nextCursor string, err error)

    Diff(repoID string, base, target Ref, prefix, cursor string, limit uint32) (changes []PathChange, nextCursor string, err error)
    Merge(repoID, targetBranch string, source Ref, policy MergePolicy) (commit CommitInfo, fastForward bool, conflicts []MergeConflict, err error)
    MergeSubpath(repoID, targetBranch string, source Ref, subpath string, policy MergePolicy) (commit CommitInfo, conflicts []MergeConflict, err error)
    GetCommit(repoID, commitID string) (CommitInfo, error)
    ListAncestors(repoID, commitID, cursor string, limit uint32) (commits []CommitInfo, nextCursor string, err error)
    ListReflog(repoID, branch, cursor string, limit uint32) (entries []ReflogEntry, nextCursor string, err error)
}
```

- **封口、分叉、删分支与回滚（Commit / Fork / DeleteBranch / Reset）**: Commit 为不可变版本快照与远端同步边界——调用 layer.SealUpper 将分支 Upper 原子封口为不可变 DeltaLayerID，再经 layer.StackLayers([oldBaseLayerID, deltaLayerID]) 生成新 BaseLayerID，原子持久化全局唯一 CommitID（ParentIDs=[head]）、推进分支头、追加 ReflogEntry（Action="commit"）并将分支工作区重置为空（Dirty=false，Commit 绝不隐式触发 SyncLayers）。Fork 零拷贝创建新分支并基于源提交 BaseLayerID 开空 Upper（源为 branch 时取其 HeadCommitID，不复制未提交 Upper），同步追加 ReflogEntry（Action="fork"）。DeleteBranch 拒绝删除仓库 DefaultBranch（ErrProtectedBranch），当分支存在未提交脏 Upper（Dirty==true）且 force==false 时拒绝并返回 ErrDirtyUpper；其余情形移除分支引用并丢弃 Upper，历史提交留待 GC。Reset 在分支存在脏 Upper 且 force==false 时拒绝并返回 ErrDirtyUpper；通过后丢弃当前 Upper、基于 targetCommitID.BaseLayerID 重开空 Upper、将分支头迁至同仓任意已存在 targetCommitID、原子追加 ReflogEntry（Action="reset"）并返回迁移前的 previousHeadCommitID。**Errors**: ErrRepoNotFound, ErrBranchNotFound, ErrRefNotFound, ErrCommitNotFound, ErrEmptyUpper, ErrDirtyUpper, ErrAlreadyExists, ErrProtectedBranch, ErrLocalCapacityExhausted, ErrInvalidInput。
- **分支、图谱与 Reflog 查询（GetBranch / ListBranches / Diff / GetCommit / ListAncestors / ListReflog）**: GetBranch 与 ListBranches 为纯元数据只读查询，Dirty 与 Upper 是否存在可提交净变更一致；Diff 委托 layer.Diff(..., prefix, ...) 返回确定性净变更集（prefix 非空时开销与前缀外路径无关）；GetCommit 与 ListAncestors 返回不可变提交元信息与祖先链；ListReflog 按时间倒序分页返回指定分支（branch 为空时返回全仓）的分支头变更流水账（覆盖 CreateRepo*/Commit/Fork/Merge/MergeSubpath/Reset），供误 Reset 后找回历史提交 ID。**Errors**: ErrRepoNotFound, ErrBranchNotFound, ErrRefNotFound, ErrCommitNotFound, ErrPathEscaped, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrInvalidInput。
- **整仓合并与子路径增量合并（Merge / MergeSubpath）**: 两者均要求 targetBranch 的 Upper 为空（否则返回 ErrDirtyUpper），当 source 为 branch 时取其 HeadCommitID（忽略 source 未提交 Upper），policy.Strategy 为空默认 "fail"；policy.PathResolutions 支持按规范路径指定 "ours" 或 "theirs" 覆盖全局策略（非法策略值返回 ErrInvalidInput），任一未裁决冲突在全局策略为 "fail" 时原子中止返回 ErrMergeConflict 与完整 conflicts。Merge 沿 DAG 确定性选取 LCA 并优先 Fast-Forward（若 policy.StripPrivilegedBits=true 且引入路径含 SUID/SGID 特权位则禁止 FF 并剥离特权位）；三路合并经 layer.Diff 与 layer.ImportEntry 零拷贝引入变更并原子产出带 policy.Annotations 的双父提交（零净变更合并合法产出 DeltaLayerID="" 的双父提交），同步追加 ReflogEntry（Action="merge"）。MergeSubpath 要求 subpath 为非根有效子路径，计算基准点时除常规 DAG LCA 外，还回溯目标分支历史中最近一次覆盖当前 subpath 且 SourceCommitID 属于 source 祖先（或等于 source）的 CommitInfo.SubpathSource 记录，取二者中更新的提交作为本次子路径三路合并基准点（消除二次合并假冲突与旧版覆盖）；仅经带前缀 layer.Diff(..., subpath, ...) 与 layer.ImportEntry 按完整 policy 合入 subpath 净变更，原子产出单父提交（ParentIDs=[targetHead]，持久化记录 SubpathSource={Subpath: subpath, SourceCommitID: sourceHead} 与 policy.Annotations）并追加 ReflogEntry（Action="merge_subpath"），严格不修改 subpath 之外任何路径。**Errors**: ErrRepoNotFound, ErrBranchNotFound, ErrRefNotFound, ErrCommitNotFound, ErrPathNotFound, ErrPathEscaped, ErrDirtyUpper, ErrMergeConflict, ErrLocalCapacityExhausted, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrInvalidInput。

### Intention 5：提交级同步、热层保护清缓存、存活层/Upper 枚举与可达性 GC（Sync, Evict, Live Sets & GC）

*以 commitID 为粒度封装批量异步同步、热层保护逐项清缓存与仓库内可达性回收，并向跨模块协调回收暴露全仓存活不可变层、活跃分支头与持久化 Upper 根集。*

```go
type CommitSyncState struct {
    SyncBatchID  string
    RepoID       string
    CommitIDs    []string
    Status       CommitSyncStatus
    PendingBytes uint64
    FailedCount  uint64
    Failures     []LayerSyncFailure
    Err          error // nil | ErrSyncFailed | ErrIntegrityMismatch | ErrRemoteUnavailable
    CreatedAt    time.Time
    UpdatedAt    time.Time
}

type CommitEvictResult struct {
    CommitID           string
    OK                 bool
    FreedBytes         uint64
    SkippedSharedBytes uint64
    Err                error // nil | ErrCommitNotFound | ErrNotSynced | ErrInvalidInput
}

type LiveLayerSet struct {
    LayerIDs []LayerID
    UpperIDs []string
}

type GCOptions struct {
    PinnedCommitIDs []string
    CreatedBefore   *time.Time // optional; nil reclaims all unreachable commits regardless of age
    DryRun          bool
}

type GCReport struct {
    ReclaimedCommits uint64
    ReclaimedLayers  uint64
    ReclaimedBytes   uint64
}

type CommitLifecycle interface {
    SyncCommits(repoID string, commitIDs []string) (syncBatchID string, err error)
    GetSyncState(syncBatchID string) (CommitSyncState, error)
    EvictCommitLocal(repoID string, commitIDs []string, protectedLayerIDs []LayerID, force bool) ([]CommitEvictResult, error)
    ListLiveLayers(repoID string, pinnedCommitIDs []string) (LiveLayerSet, error)
    ListHeadLayers(repoID string) ([]LayerID, error)
    GC(repoID string, opts GCOptions) (GCReport, error)
}
```

- **提交级批量同步与热层保护清缓存（SyncCommits / GetSyncState / EvictCommitLocal）**: SyncCommits 校验 repoID 与非空 commitIDs 均存在后，汇总全部目标已封口提交及其尚未同步或处于 SYNC_ERROR 的祖先关联不可变层委托 layer.SyncLayers 异步上传（绝不触碰任何分支 Upper，不阻塞持续写入与新本地 Commit），持久化记录批次关联并立即返回 syncBatchID；GetSyncState 仅凭全局唯一 syncBatchID 查询持久化批次进度与按层聚合的 Failures（无需冗余 repoID，重启后仍可追溯）。EvictCommitLocal 按输入顺序逐提交独立执行（不再因单个未同步提交整体中断其余目标），将 protectedLayerIDs 与 force 透传给 layer.EvictLayerLocal（默认跳过共享热对象，force==true 强制清冷；清缓存不改变 RepoInfo.UsedBytes/UsedEntries）并返回逐项 CommitEvictResult。**Errors**: ErrRepoNotFound, ErrCommitNotFound, ErrBatchNotFound, ErrNotSynced, ErrRemoteNotConfigured, ErrInvalidInput。
- **存活层/Upper 枚举、活跃分支头与可达性回收（ListLiveLayers / ListHeadLayers / GC）**: ListLiveLayers 返回目标仓库（repoID 为空时聚合全部存活仓库）的 LiveLayerSet——LayerIDs 涵盖所有存活提交、pinnedCommitIDs 对应提交及活跃分支 Upper 绑定 BaseLayer 的去重清单，UpperIDs 涵盖全部存活分支的持久化打开中 Upper ID 清单，供上层跨模块协调 GC 同时保护 layer.GC 中的不可变层与活跃 Upper。ListHeadLayers 返回目标仓库（repoID 为空时聚合全部存活仓库）全部活跃分支头及活跃 Upper 基底的去重 LayerID 清单，供上层构建热层保护集。GC 删除从全部存活分支头与 opts.PinnedCommitIDs 沿 ParentIDs 均不可达（且当 opts.CreatedBefore 非空时创建时间严格早于该截止时间）的历史提交，委托 layer.DeleteLayers 共享安全销毁其不再被引用的层并同步下调 UsedBytes 与 UsedEntries；当 opts.DryRun == true 时仅计算并返回 GCReport，零状态变更。**Errors**: ErrRepoNotFound, ErrRemoteUnavailable, ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 分支 Clean ─WriteFile→ Dirty（进程重启保留 Upper）─Commit→ Clean（持久化新不可变提交并推进 HeadCommitID）─Reset/Merge/MergeSubpath→ 新分支头

- **GIT-INV-1（不可变提交图谱、单主层与分支隔离）**: CommitID 全局唯一且 ParentIDs 构成严格 DAG，每个仓库的全部提交严格独占独立 LayerID（零拷贝共享底层数据，绝不跨仓或与外部镜像共用同一 LayerID）；写入、Fork、Reset、MergeSubpath、DeleteRepo 与 GC 均不篡改历史提交、兄弟仓库及其他分支视图。
- **GIT-INV-2（提交崩溃原子与分支并发边界）**: Commit、Reset、Merge 与 MergeSubpath 具备崩溃原子性，未提交 Upper 跨服务端进程重启完整保留（分支维持 Dirty，整机硬断电持久性以显式 Commit 为准）；同一分支的写操作与版本演进严格串行化，不同分支及所有基于 commit Ref 的只读查询无阻塞并发。
