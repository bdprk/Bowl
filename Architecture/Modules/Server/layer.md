# layer

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 提供纯粹的分层不可变 POSIX 文件树与层叠加引擎——维护每次创建全局唯一且不可变的自包含文件层（Layer，承载目录树元数据、显式遮蔽/不透明目录标记与数据块引用）及附着在任意 BaseLayer 之上的可写工作区（Upper，跨服务端进程重启保留）；统一提供词法路径只读 POSIX 视图、前缀限定净差异（Diff）、权限无关的 Upper 变更与遮蔽标记写入（MarkWhiteout/MarkOpaque）、递归零拷贝条目引入（ImportEntry）、净变更封口（SealUpper）、严格结合律零拷贝叠加（StackLayers），并以 LayerID 为粒度封装面向 object-store 的异步远端同步、显式清缓存、共享安全销毁与孤儿层标记清扫回收（对外彻底隐藏 ObjectKey）。
- **Does Not Own**: 不可变字节对象的底层存储、冷读缓存与远端同步传输（委托 object-store）；未封口 Upper 跨服务端整机硬断电的同步落盘承诺（Upper 跨服务端进程重启完整保留，整机掉电持久性依赖底层 OS 刷盘或显式 SealUpper）；POSIX DAC 访问权限校验与软链路径解析遍历（忠实保存 Mode/UID/GID 与软链目标字符串，路径严格按词法解析）；仓库、分支、Commit DAG 与三路合并策略（由 git 负责）；卷级配额限制（由 volume 负责）；操作系统挂载、写会话租约与运行期 open-unlinked 句柄（由 control 与 mount 负责）；OCI 镜像解析与沙箱运行（由 oci 与 sandbox 负责）。
- **Allowed Dependencies**: object-store.

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露底层存储引擎、数据结构、ObjectKey 映射或挂载协议。*

### Shared Core Types

*所有只读视图与净差异操作均接受统一 ViewRef（不可变 Layer 或打开中的 Upper）；LayerID 每次创建全局唯一且不可变，遮蔽与不透明目录标记在层内一等留存以保证叠加结合律。*

```go
type LayerID string
type ViewKind string        // "layer" | "upper"
type ViewRef struct { Kind ViewKind; ID string }

type LayerSyncStatus string // "LOCAL" | "SYNCING" | "SYNCED" | "SYNC_ERROR"

type LayerMeta struct {
    LayerID          LayerID
    SizeBytes        uint64
    EntryCount       uint64
    SyncStatus       LayerSyncStatus
    HasLocal         bool
    LocalCachedBytes uint64
}
```

### Intention 1：不可变层构建、结合律叠加与元信息（Layer Composition & Inspect）

*创建空基座层、将任意有序不可变层零拷贝结合律叠加为新层，或查询层元信息与同步状态。*

```go
type LayerComposer interface {
    CreateEmptyLayer() (LayerID, error)
    StackLayers(layerIDs []LayerID) (LayerID, error)
    StatLayer(layerID LayerID) (LayerMeta, error)
}
```

- **规则**: CreateEmptyLayer 创建仅含根目录 / 的全新唯一不可变空层并落本地（SyncStatus=LOCAL，0 远端写请求）；StackLayers 按 layerIDs 从底层到顶层零拷贝叠加（高序号层覆盖低序号层、遮蔽删除标记与不透明目录标记隐藏下层匹配路径并在产出层中完整保留以维持结合律），原子产出全新唯一不可变 LayerID（SyncStatus=LOCAL，0 远端写请求）；StatLayer 以纯元数据方式返回层逻辑字节计量 SizeBytes（硬链接按唯一 inode 载荷仅计一次、不含遮蔽标记）、条目数 EntryCount（不含遮蔽标记）、实时聚合的 SyncStatus、本地完整缓存标记 HasLocal（当且仅当该层全部底层对象 CacheState 为 FULL 时为 true）与本地实际驻留缓存字节汇总 LocalCachedBytes。**Errors**: ErrLayerNotFound, ErrEmptyLayerList, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 2：只读 POSIX 视图与前缀净差异（Read POSIX View & Scoped Diff）

*在不修改任何状态的前提下，按词法路径读取不可变 Layer 或打开中 Upper 的元数据、文件字节与可选前缀范围内的净差异。*

```go
type EntryType string  // "file" | "dir" | "symlink"
type DirEntry struct { Name string; Type EntryType }

type FileAttr struct {
    Type                  EntryType
    Size                  uint64
    Mode, UID, GID, Nlink uint32
    Inode                 uint64
    Atime, Mtime, Ctime   time.Time
    SymlinkTarget         string
    Xattrs                map[string][]byte
}

type ChangeKind string // "added" | "deleted" | "modified" | "meta_changed"
type PathChange struct { Path string; Kind ChangeKind; OldType, NewType EntryType }

type TreeReader interface {
    Stat(view ViewRef, path string) (FileAttr, error)
    ListDir(view ViewRef, dirPath, cursor string, limit uint32) (entries []DirEntry, nextCursor string, err error)
    ReadFile(view ViewRef, path string, offset, length uint64) (data []byte, eof bool, err error)
    StatInode(view ViewRef, inode uint64) (FileAttr, error)
    ReadInode(view ViewRef, inode, offset, length uint64) (data []byte, eof bool, err error)
    Diff(base, target ViewRef, prefix, cursor string, limit uint32) (changes []PathChange, nextCursor string, err error)
}
```

- **规则**: view.Kind == "upper" 返回 Upper 覆盖其 BaseLayer 的合并视图，view.Kind == "layer" 返回不可变层视图（遮蔽与不透明标记在读视图中不可见）。所有路径严格按词法规范化在 / 内，绝不跟随任何软链（中间路径遇到软链返回 ErrNotDirectory，末级 Stat 采用 Lstat 语义返回 SymlinkTarget 与 Xattrs，逃逸根路径返回 ErrPathEscaped）。Inode 在单视图内全局唯一，未变更条目的 Inode 跨越 SealUpper 与 StackLayers 保持稳定且无跨层碰撞。Stat、StatInode 与 ListDir 均为纯元数据读；ReadFile 与 ReadInode 读至文件尾或 offset >= Size 时返回剩余/空字节与 eof=true，命中冷数据时经 object-store.ReadRange 透明懒加载；StatInode 与 ReadInode 在目标 inode 不存在或视图内 nlink == 0 时返回 ErrPathNotFound，对目录调用 ReadInode 返回 ErrIsDirectory。Diff 仅输出 added/deleted/modified/meta_changed（不输出 renamed，重命名等价表现为 deleted 与 added），按 Path 字典序确定性分页；当 prefix 非空且非 "/" 时仅扫描并返回该前缀子树内的净变更（开销与前缀外未改动路径无关）。**Errors**: ErrLayerNotFound, ErrUpperNotFound, ErrPathNotFound, ErrNotDirectory, ErrIsDirectory, ErrPathEscaped, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 3：可写工作区、遮蔽标记与封口（Writable Upper, Whiteouts & Seal）

*在任意不可变 BaseLayer 之上打开隔离可写 Upper 执行权限无关的 POSIX 变更、显式遮蔽标记或子树零拷贝引入，并原子封口为不可变增量层。*

```go
type SetAttrPatch struct {
    Mode  *uint32
    UID   *uint32
    GID   *uint32
    Atime *time.Time
    Mtime *time.Time
}

type UpperStats struct {
    UpperID     string
    BaseLayerID LayerID
    UsedBytes   uint64
    UsedEntries uint64
}

type UpperSession interface {
    OpenUpper(baseLayerID LayerID) (upperID string, err error)
    StatUpper(upperID string) (UpperStats, error)
    SealUpper(upperID string) (deltaLayerID LayerID, err error)
    DiscardUpper(upperID string) error

    WriteFile(upperID, path string, offset uint64, payload []byte) (written, newSize uint64, err error)
    Truncate(upperID, path string, size uint64) error
    WriteInode(upperID string, inode, offset uint64, payload []byte) (written, newSize uint64, err error)
    TruncateInode(upperID string, inode, size uint64) error
    SetAttrInode(upperID string, inode uint64, patch SetAttrPatch) error
    CreateFile(upperID, path string, mode uint32) error
    Mkdir(upperID, path string, mode uint32) error
    Remove(upperID, path string, recursive bool) error
    Rename(upperID, oldPath, newPath string) error
    Link(upperID, existingPath, newPath string) error
    Symlink(upperID, target, linkPath string) error
    SetAttr(upperID, path string, patch SetAttrPatch) error
    SetXattr(upperID, path, name string, value []byte) error
    RemoveXattr(upperID, path, name string) error
    MarkWhiteout(upperID, path string) error
    MarkOpaque(upperID, dirPath string) error
    ImportEntry(upperID string, srcLayerID LayerID, srcPath, dstPath string) error
}
```

- **可写工作区与 POSIX 变更**: OpenUpper 在指定 baseLayerID 之上创建隔离可写 Upper（同一 upperID 上的变更与 SealUpper/DiscardUpper 严格串行化；服务端进程重启后未封口 Upper 完整保留，整机硬断电持久性依赖 OS 刷盘或 SealUpper）。写操作严格按词法路径解析且权限无关（仅忠实记录 Mode/UID/GID，不因目录只读位拒绝写入）。WriteFile 与 WriteInode 当 offset > Size 时自动零填充稀疏空洞（与 Truncate/TruncateInode 语义一致）；WriteInode、TruncateInode 与 SetAttrInode 按稳定 Inode 直接更新共享 inode 的内容与属性（供 nlink >= 1 多硬链解链后的已打开句柄回写；目标 inode 不存在或视图中 nlink == 0 返回 ErrPathNotFound，对目录调用 WriteInode/TruncateInode 返回 ErrIsDirectory）；CreateFile/Mkdir/Link/Symlink 遇已存在目标返回 ErrAlreadyExists；Link 拒绝目录（ErrIsDirectory）并在跨层修改时保持共享 inode 语义；SetAttr/SetAttrInode/SetXattr/RemoveXattr 不跟随软链（RemoveXattr 删除不存在属性返回 ErrXattrNotFound）；Remove(recursive=false) 对非空目录返回 ErrNotEmpty，删除 BaseLayer 路径时在 Upper 记录遮蔽删除标记。
- **显式遮蔽、递归引入与封口**: MarkWhiteout 在 Upper 显式写入 path 的遮蔽删除标记（即使 baseLayerID 为空层亦可写入，并清除 Upper 内同路径暂存条目）；MarkOpaque 将 Upper 内已存在目录 dirPath 标记为不透明目录（叠加时隐藏所有下层子项），支持构建独立可结合律复用的增量层。ImportEntry 从不可变 srcLayerID 零拷贝引入 srcPath 至 upperID 的 dstPath（若 dstPath 已存在则原子覆盖）；当 srcPath 为目录时递归零拷贝引入整棵子树，保留子树内部硬链接并自动解绑指向子树外部的硬链接。StatUpper 返回 Upper 净增量字节与净条目数（不含遮蔽/不透明标记）。SealUpper 折叠暂存临时改写，原子封口为全局唯一不可变 deltaLayerID 并经 object-store.PutLocal 落本地，同时关闭 Upper（无净变更返回 ErrEmptyUpper）；DiscardUpper 丢弃全部变更并关闭 Upper。**Errors**: ErrLayerNotFound, ErrUpperNotFound, ErrEmptyUpper, ErrPathNotFound, ErrXattrNotFound, ErrAlreadyExists, ErrNotEmpty, ErrIsDirectory, ErrNotDirectory, ErrPathEscaped, ErrLocalCapacityExhausted, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrInvalidInput。

### Intention 4：层同步、清缓存、销毁与孤儿回收（Sync, Evict, Delete & GC）

*以 LayerID 为粒度封装冷热同步、热层保护清缓存、共享安全销毁与受控孤儿层/Upper/对象清扫，彻底隐藏 ObjectKey。*

```go
type LayerSyncFailure struct {
    LayerID     LayerID
    FailedCount uint64
    Err         error // ErrSyncFailed | ErrIntegrityMismatch | ErrRemoteUnavailable
}

type LayerSyncState struct {
    SyncBatchID  string
    Status       LayerSyncStatus
    PendingBytes uint64
    FailedCount  uint64
    Failures     []LayerSyncFailure
    Err          error // nil | ErrSyncFailed | ErrIntegrityMismatch | ErrRemoteUnavailable
    CreatedAt    time.Time
    UpdatedAt    time.Time
}

type EvictOptions struct {
    ProtectedLayerIDs []LayerID // shared objects referenced by these layers are skipped unless Force=true
    Force             bool
}

type LayerEvictReport struct {
    FreedBytes         uint64
    SkippedSharedBytes uint64
}

type LayerGCReport struct {
    ReclaimedLayers  uint64
    ReclaimedUppers  uint64
    ReclaimedObjects uint64
    ReclaimedBytes   uint64
}

type LayerLifecycle interface {
    SyncLayers(layerIDs []LayerID) (syncBatchID string, err error)
    GetSyncState(syncBatchID string) (LayerSyncState, error)
    ListSyncBatches(status *LayerSyncStatus, cursor string, limit uint32) (batches []LayerSyncState, nextCursor string, err error)
    EvictLayerLocal(layerIDs []LayerID, opts EvictOptions) (LayerEvictReport, error)
    DeleteLayers(layerIDs []LayerID) (reclaimedBytes uint64, err error)
    GC(liveLayerIDs []LayerID, liveUpperIDs []string, createdBefore time.Time, dryRun bool) (LayerGCReport, error)
}
```

- **层异步同步与批次查询（SyncLayers / GetSyncState / ListSyncBatches）**: 仅针对已封口不可变层及其尚未同步或处于 SYNC_ERROR 的底层对象委托 object-store.Sync 异步上传（支持 SYNC_ERROR -> SYNCING 幂等重传）并持久化记录批次与 LayerID 映射，立即返回 syncBatchID，绝不触碰任何打开中的 Upper，不阻塞前台读写与新 SealUpper；GetSyncState 与 ListSyncBatches 委托 object-store.GetBatchState / ListBatches，将底层 Failed []KeyFailure 按 LayerID 与错误类别聚合为 FailedCount 与 Failures []LayerSyncFailure（对外彻底隐藏 ObjectKey），服务端重启后仍可追溯持久化历史/中断批次。**Errors**: ErrLayerNotFound, ErrBatchNotFound, ErrRemoteNotConfigured, ErrInvalidInput。
- **热层保护清缓存（EvictLayerLocal）**: 原子预检全部目标层均存在且达 SYNCED（任一层未同步时整批返回 ErrNotSynced 且不清理任何对象）。当 opts.Force == false 时，汇总 opts.ProtectedLayerIDs 引用的底层对象作为热保护集，跳过与保护集共享的底层对象（将其当前驻留本地字节计入 SkippedSharedBytes），仅对其余独享已同步对象委托 object-store.EvictLocal 清理并返回 FreedBytes；当 opts.Force == true 时忽略保护集强制清理目标层全部已同步底层对象（SkippedSharedBytes == 0）；清缓存后冷读仍可经 ReadRange 透明懒加载，StatLayer 的 HasLocal 与 LocalCachedBytes 实时反映最新缓存态。**Errors**: ErrLayerNotFound, ErrNotSynced, ErrInvalidInput。
- **共享安全销毁与孤儿回收（DeleteLayers / GC）**: DeleteLayers 幂等销毁目标层记录（若正被打开中 Upper 绑定为 BaseLayer 返回 ErrLayerInUse），仅对不再被任何存活层或打开中 Upper 引用的底层对象调用 object-store.Delete。GC 必须同时保护 liveLayerIDs 与 liveUpperIDs 两个根集：清扫所有不在 liveLayerIDs 中且未被 liveUpperIDs 绑定为 BaseLayer、创建时间严格早于 createdBefore 的孤儿不可变层，以及所有不在 liveUpperIDs 中且创建时间严格早于 createdBefore 的超龄崩溃孤儿 Upper（绝不误扫长活分支早于截止时间创建的持久化 Upper），随后汇总全部存活层与存活 Upper 引用的 ObjectKey 委托 object-store.GC(liveKeys, createdBefore, dryRun) 清扫崩溃孤儿对象；当 dryRun == true 时仅计算并返回 LayerGCReport，零状态变更。**DeleteLayers Errors**: ErrLayerInUse, ErrRemoteUnavailable, ErrInvalidInput；**GC Errors**: ErrRemoteUnavailable, ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 不存在 ─OpenUpper→ 可写 Upper（进程重启保留）─SealUpper→ 不可变层（LOCAL）─SyncLayers→ SYNCED ─EvictLayerLocal→ 仅远端懒读 ─DeleteLayers/GC→ 已销毁

- **LAYER-INV-1（不可变结合律叠加）**: LayerID 每次创建全局唯一且严格不可变，Upper 写入绝不篡改任何基座层或兄弟 Upper；StackLayers 零拷贝保留遮蔽与不透明目录标记，满足结合律并支持增量层跨基座复用。
- **LAYER-INV-2（深度无关查找与前缀差异）**: 经任意次数连续叠加后，Stat 与 ReadFile 的元数据及数据查找开销与叠加深度无关；带 prefix 的 Diff 开销仅与该前缀内净变更规模相关，与前缀外未改动路径总数无关。
- **LAYER-INV-3（封口崩溃原子与共享安全回收）**: SealUpper、StackLayers、DeleteLayers 与 GC 具备崩溃原子性，未封口 Upper 跨服务端进程重启完整保留（整机硬断电持久性以显式 SealUpper 为准）；DeleteLayers 与 GC 必须同时保护 liveLayerIDs 与 liveUpperIDs，绝不误删存活长活分支的持久化 Upper 或任何存活层/在用 Upper 仍引用的底层对象。
