# object-store

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 提供单机场景下统一的不可变对象本地暂存、冷热缓存与异步远端冷层同步底座——所有完整不可变对象（含卷文件数据块、层元数据快照与清单对象）统一经由同一套原语完成本地写入、对象元信息查询、按需范围懒加载、后台异步 SYNCING 至 SYNCED 上传、显式本地缓存清理（未同步禁清）、与在途上传互斥的永久销毁及孤儿对象标记清扫回收。
- **Does Not Own**: 本地零散小写向大对象的打包整理（由上层 layer 模块负责）；业务元数据语义（目录树、分支、提交图谱与清单解析）；写端挂载会话权限与控制面租约裁决；任何黑盒自动缓存淘汰算法与 Pin/Unpin 锁（冷读回填的本地副本仅经显式 EvictLocal 清理）；跨节点或新主机冷启动的远端元数据恢复（v1 远端同步仅限单机冷热分层）；独立于显式 GC 调用之外的周期性后台回收循环。
- **Allowed Dependencies**: *None (leaf module)*.

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露内部存储引擎、文件格式、缓存结构或协议栈。*

### Shared Core Types

*对象按不可变内容寻址标识（ObjectKey），同步状态演进至 SYNCED（失败置 SYNC_ERROR 并支持 SYNC_ERROR -> SYNCING 幂等重传；服务端异常重启将中断的 SYNCING 对象复位为 LOCAL 供重放收敛，并将重启前未收敛批次持久化标记为 SYNC_ERROR 供追溯）；CacheState 精确区分无本地缓存、区间懒读部分缓存与完整本地副本，LocalCachedBytes 反映当前驻留本地的字节数。*

```go
type ObjectKey string
type SyncStatus string // "LOCAL" | "SYNCING" | "SYNCED" | "SYNC_ERROR"
type CacheState string // "NONE" | "PARTIAL" | "FULL"

type ObjectMeta struct {
    Key              ObjectKey
    Size             uint64
    SyncStatus       SyncStatus
    CacheState       CacheState
    LocalCachedBytes uint64 // 0 when NONE, Size when FULL, cached bytes when PARTIAL
}
```

### Intention 1：本地暂存与异步落云（Stage & Async Sync）

*写入完整不可变对象到本地，并按持久化批次幂等异步持久化至远端冷存储。*

```go
type KeyFailure struct {
    Key ObjectKey
    Err error
}

type BatchFilter struct {
    Status *SyncStatus // optional filter
}

type BatchState struct {
    SyncBatchID  string
    Status       SyncStatus
    PendingBytes uint64
    Failed       []KeyFailure
    CreatedAt    time.Time
    UpdatedAt    time.Time
}

type ObjectWriter interface {
    PutLocal(key ObjectKey, size uint64, payload io.Reader) error
    Sync(keys []ObjectKey) (batchID string, err error)
    GetBatchState(batchID string) (BatchState, error)
    ListBatches(filter BatchFilter, cursor string, limit uint32) (batches []BatchState, nextCursor string, err error)
}
```

- **本地暂存（PutLocal）**: 从 payload 精确读取 size 字节的完整不可变对象并仅写入本地存储（0 远端写请求；流长度与 size 不符返回 ErrInvalidInput），写入成功后立即可读（SyncStatus=LOCAL, CacheState=FULL, LocalCachedBytes=size），在达到 SYNCED 前禁止被 EvictLocal 清理。**Errors**: ErrAlreadyExists, ErrLocalCapacityExhausted, ErrInvalidInput。
- **异步同步与持久化批次（Sync / GetBatchState / ListBatches）**: 未配置远端存储（纯单机离线模式）时 Sync 立即返回 ErrRemoteNotConfigured；否则校验本地存在性与入参后持久化创建新批次记录、立即返回 batchID 并在后台异步上传（已达 SYNCED 幂等跳过；已在 SYNCING 幂等合并收敛不重复上传；处于 SYNC_ERROR 的对象允许经 Sync 从 SYNC_ERROR -> SYNCING 幂等重传恢复），不阻塞并发读写。遇远端已存在同名对象时校验大小与内容完整性：字节一致则幂等收敛至 SYNCED（支持崩溃后重放收敛），内容不一致则原子拒绝覆盖并在 Failed 中记录 ErrIntegrityMismatch（批次置 SYNC_ERROR）；其他远端故障在 Failed 中记录 ErrSyncFailed 或 ErrRemoteUnavailable。批次元数据持久化保存（按容量/保留期滚动清理过旧终态记录），服务端重启后中断的 SYNCING 对象复位为 LOCAL 供重放收敛，重启前未收敛的运行中批次持久化标记为 SYNC_ERROR（记录中断原因）供 GetBatchState 与 ListBatches（按 UpdatedAt 倒序分页，支持 Status 过滤）事后追溯。**Sync Errors**: ErrObjectNotFound, ErrRemoteNotConfigured, ErrInvalidInput；**GetBatchState / ListBatches Errors**: ErrBatchNotFound, ErrInvalidInput。

### Intention 2：元信息查询与按需懒读（Inspect & Lazy Read）

*纯元数据查询对象状态，并按字节区间读取本地热数据或按需懒加载远端冷数据。*

```go
type ByteRange struct {
    Key    ObjectKey
    Offset uint64
    Length uint64
}

type ObjectReader interface {
    Stat(key ObjectKey) (ObjectMeta, error)
    ReadRange(r ByteRange) ([]byte, error)
}
```

- **纯元信息查（Stat）**: 返回对象的不可变大小 Size、当前同步状态 SyncStatus 与本地缓存态 CacheState，不拉取任何对象载荷字节。**Errors**: ErrObjectNotFound, ErrRemoteUnavailable, ErrInvalidInput。
- **按需范围懒读（ReadRange）**: 返回 [Offset, Offset+Length) 精确字节切片（Length == 0 且 Offset <= Size 返回空切片）；优先命中本地缓存，未命中仅按缺失区间从远端懒加载并写入本地缓存（CacheState 变为 PARTIAL 或 FULL），不等待整对象下载。模块不做任何自动淘汰，已缓存区间保持在本地直至显式 EvictLocal；若冷读回填触发本地容量不足则返回 ErrLocalCapacityExhausted。**Errors**: ErrObjectNotFound, ErrOutOfRange, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrRemoteUnavailable, ErrInvalidInput。

### Intention 3：本地缓存清理、销毁与孤儿回收（Evict, Destroy & Orphan GC）

*明确区分“仅清本地缓存保留远端”、“永久销毁废弃对象”与“按存活根清扫崩溃孤儿对象”。*

```go
type ObjectGCReport struct {
    ReclaimedObjects uint64
    ReclaimedBytes   uint64
}

type ObjectReclaimer interface {
    EvictLocal(keys []ObjectKey) (freedBytes uint64, err error)
    Delete(keys []ObjectKey) error
    GC(liveKeys []ObjectKey, createdBefore time.Time, dryRun bool) (ObjectGCReport, error)
}
```

- **显式清本地缓存（EvictLocal）**: 全批原子预检——仅当 keys 中全部对象均处于 SYNCED 状态时，清理其全部或部分本地缓存副本（FULL 与 PARTIAL 均回收，置 CacheState=NONE、LocalCachedBytes=0，远端保留可再次懒读）并返回本次实际释放的本地字节数 freedBytes（已为 NONE 幂等成功且计 0 字节）；任一对象未同步时整批原子拒绝且不清理任何对象。**Errors**: ErrNotSynced, ErrObjectNotFound, ErrInvalidInput。
- **永久销毁（Delete）**: 幂等销毁废弃对象（不存在的 key 视为成功）；仅本地存在时只删本地且 0 远端请求，远端存在时本地与远端一并删除。若目标 key 正处于 SYNCING，必先原子取消或等待在途上传终止后再执行删除，杜绝在途上传在删后复活远端对象。**Errors**: ErrRemoteUnavailable, ErrInvalidInput。
- **孤儿对象回收（GC）**: 标记清扫所有不在 liveKeys 中且创建时间严格早于 createdBefore 的崩溃孤儿对象（保护晚于或等于该时间线的在途写入对象），复用与 Delete 一致的 SYNCING 栅栏语义执行本地与远端清理并返回回收统计；当 dryRun == true 时仅计算并返回拟回收的 ObjectGCReport，严禁删除任何本地或远端对象。**Errors**: ErrRemoteUnavailable, ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 不存在 ─PutLocal→ LOCAL（FULL）─Sync→ SYNCING ─完成→ SYNCED（FULL）─EvictLocal→ SYNCED（NONE，仍可懒读）─Delete/GC→ 已销毁

- **OBJ-INV-1（写入不可变与幂等防覆写）**: 对象经 PutLocal 写入本地后字节与大小严格不可变；Sync 遇远端同名对象时仅在内容与大小一致时幂等收敛至 SYNCED，内容冲突则原子拒绝覆写并报 ErrIntegrityMismatch。
- **OBJ-INV-2（未同步禁清与受限懒读）**: 批次内任一对象未达 SYNCED 时 EvictLocal 整批原子拒绝（ErrNotSynced），不清理任何本地副本；已清缓存对象在本地容量充足时经 ReadRange 按区间透明懒加载，不做隐式自动淘汰。
- **OBJ-INV-3（热写同步解耦与删除栅栏）**: PutLocal 严格仅落本地（0 远端写请求），SYNCING 不阻塞并发 ReadRange、Stat 与新对象写入；Delete 与 GC 对在途 SYNCING 严格栅栏防远端复活，服务端重启将中断的 SYNCING 对象复位为 LOCAL 供重放收敛，并将未收敛运行中批次持久化标记为 SYNC_ERROR 供追溯。
