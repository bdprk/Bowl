# control

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 作为 Bowl 的统一单机业务中控台，在 volume、oci、sandbox、layer 与 egress 之上提供：（1）按 (VolumeID, Branch) 互斥的持久化读写会话与租约治理（区分 mount 与 sandbox 两类会话、单写端独占、无限并发只读、持久化记录客户端 ClientID/MountPath/State/LastErr 并提供按客户端与路径的最长前缀挂载解析 ResolveClientMount、活跃挂载单事务原子切分支 SwitchSessionBranch、分支只读会话固定解析至已确认的不可变 HeadCommitID、租约续期不自动推进 ResolvedCommit、基于内存分支头缓存与显式 AckBranchHead 的快照对齐，以及服务端重启保留未提交工作区与会话历史并将重启前 ACTIVE 会话标为 STALE）；（2）会话强守卫的 POSIX 读写、按 Ref 无会话只读文件查询（StatRef / ReadRefFile）、Git 版本演进（Commit 校验 scopeSubpath 防盲提交；Commit/Reset/Merge/MergeSubpath 支持持锁 mount 写会话本人原地放行并严格拒绝第三方与沙箱写会话；分支头 Reflog 查询）与防在用误删（同时校验活跃会话、未销毁沙箱与脏区守卫）；（3）完整 OCI 镜像控制面代理与跨模块协调 Mark-and-Sweep GC（注入活跃提交读会话与沙箱启动基准，汇总 volume 与 oci 存活层后驱动 layer.GC 清理孤儿层与对象）；（4）纯 Guest 多卷沙箱生命周期、运行期动态热挂载/热卸载与会话原子协同编排（从 volume.ImageConfig 注入默认配置、原子抢占并自动续期全部卷会话、监听 WatchExit 立即回收会话、运行期流式执行、在线文件访问与外部定向热提交）；（5）仅面向控制面的宿主机逻辑凭证目录 CRUD（含未销毁沙箱防在用删凭证保护）与沙箱脱敏出站审计查询代理（零沙箱出站网络数据面经过 control）。
- **Does Not Own**: 底层不可变对象存取、文件层内部实现、Git 版本图谱、OCI 镜像解包、逻辑卷内核、沙箱虚拟化引擎与网络出站策略/代理数据面（严禁绕过声明接口访问内部状态，沙箱网络流量绝不经过 control）；沙箱内任何控制面入口（沙箱内仅运行纯 Guest 负载，严禁向沙箱暴露 control 通道）；客户端 OS 挂载驱动执行、本机挂载点空目录/末级非软链校验、独立挂点进程托管与客户端预提交刷脏停顿（归属客户端每挂点独立 mount 进程）；客户端 writeback 写缓冲挂载（v1 仅支持 sync 直通挂载）；多租户鉴权、API 级权限/RBAC 控制（v1 专注受信任单机宿主机控制面，鉴权延至 v2）；跨节点冷重建、多节点分布式选主与跨机租约同步；终端命令行交互与参数解析（由 Bowl CLI 负责）。
- **Allowed Dependencies**: volume（逻辑卷生命周期、ImageConfig 快照、配额、读写、版本演进与存活层清单）、oci（公开镜像拉取、目录查询、标签、受保护移除、同步清缓存、存活层清单与镜像 GC）、sandbox（多卷沙箱生命周期、动态热挂载/热卸载、退出监听、流式执行、在线文件访问与定向热提交）、layer（跨模块协调 Mark-and-Sweep 孤儿层与底层对象回收 GC）、egress（仅控制面管理：宿主机逻辑凭证目录 CRUD 与脱敏结构化出站审计查询；沙箱网络数据面流量绝不经过 control）。

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露底层存储引擎、锁原语、虚拟化引擎、网络数据面、传输协议或进程内流句柄细节。直接复用 layer 的 LayerID、LayerSyncStatus、LayerSyncFailure，oci 的 Platform、PullOptions、ImageFilter、ImageRecord、ImagePinSet、ImageSyncState、ImageEvictResult、GCOptions（别名 ImageGCOptions），volume 的 Quota、VolumeInfo、Ref、BranchInfo、SubpathMergeSource、CommitInfo、ReflogAction、ReflogEntry、FileAttr、DirEntry、SetAttrPatch、PathChange、MergePolicy、MergeConflict、CommitSyncState、CommitEvictResult、LiveRefs、GCOptions（别名 VolumeGCOptions）、GCReport，egress 的 NetworkMode、EgressPolicy、SecretMeta、AuditEventKind、NetAuditEvent，以及 sandbox 的 SandboxState、NetworkSpec、NetworkPatch、ResourceLimits、ExecDefaults、VolumeMount、SandboxInfo、ExecRequest、ExecChunk、ExecResult、ExecInfo、ExecLogOptions、ExecLogEntry、ExecSession、FileTreeEntry、FileTreeStream、CopyOptions、CopyResult 与 CopyTo/CopyFrom。*

### Shared Core Types

*SessionInfo 表示一条持久化会话记录（含 ACTIVE/STALE/CLOSED 状态、客户端标识 ClientID、规范化挂载路径 MountPath、失效原因 LastErr、租约期限与分支头快照一致性状态）；只读会话绑定至不可变 CommitID（ResolvedCommit，其中分支只读会话仅通过显式 AckBranchHead 切换，并通过 LatestCommitID 暴露观测到的最新分支头 HeadCommitID），写会话要求 Ref.Kind == "branch"。*

```go
type SessionMode string  // "read" | "write"
type SessionKind string  // "mount" | "sandbox"
type SessionState string // "ACTIVE" | "STALE" | "CLOSED"

type ClientMount struct {
    ClientID  string // client host/machine identifier; empty for sandbox sessions
    MountPath string // canonicalized absolute client mount directory; empty for sandbox sessions
}

type SessionFilter struct {
    VolumeID string
    Branch   string // optional branch name filter
    ClientID string
    Kind     *SessionKind
    Mode     *SessionMode
    State    *SessionState // nil defaults to ACTIVE + STALE (excludes CLOSED); pass explicit state or include CLOSED via list-all
    IncludeClosed bool     // true returns ACTIVE + STALE + CLOSED history
}

type SessionInfo struct {
    SessionID      string
    Kind           SessionKind
    Mode           SessionMode
    State          SessionState
    VolumeID       string
    Ref            Ref       // write session requires Ref.Kind == "branch"; read session accepts branch or commit
    ResolvedCommit string    // for read sessions: pinned immutable CommitID (for branch reads, updated only via AckBranchHead); empty for write sessions
    LatestCommitID string    // for branch read sessions: branch's latest HeadCommitID observed at call time; empty for write and immutable commit reads
    Subpath        string    // normalized path inside volume; "/" means full root
    ClientID       string    // client identifier for mount sessions
    MountPath      string    // canonicalized absolute mount path on client for mount sessions
    Owner          string    // caller/client or sandboxID identifier for diagnostics
    LastErr        string    // reason for STALE transition (e.g. "lease expired", "server restarted")
    ExpiresAt      time.Time // lease deadline
    CreatedAt      time.Time
}
```

### Intention 1：读写会话与租约治理（Session & Lease Control）

*按 (VolumeID, Branch) 维护单写端独占与无限并发只读会话，提供持久化会话记录、续期、显式分支头快照对齐、强踢保护、按客户端就近挂载解析与含 STALE/LastErr 在内的历史查询。*

```go
type SessionManager interface {
    OpenWriteSession(volumeID, branch, subpath, owner string, client ClientMount, ttl time.Duration) (SessionInfo, error)
    OpenReadSession(volumeID string, ref Ref, subpath, owner string, client ClientMount, ttl time.Duration) (SessionInfo, error)
    RenewSession(sessionID string, ttl time.Duration) (SessionInfo, error)
    AckBranchHead(sessionID, targetCommitID string) (SessionInfo, error)
    SwitchSessionBranch(sessionID, targetBranch string) (SessionInfo, error)
    CloseSession(sessionID string) error
    ForceCloseSession(sessionID string) error

    GetSession(sessionID string) (SessionInfo, error)
    ListSessions(filter SessionFilter) ([]SessionInfo, error)
    ResolveClientMount(clientID, path string) (SessionInfo, error)
}
```

- **OpenWriteSession / OpenReadSession**: 校验目标卷、分支/提交与 subpath（必须为有效目录，非目录返回 ErrNotDirectory）且 ttl > 0，生成并持久化 Kind="mount"、State="ACTIVE" 的会话（记录 client.ClientID 与规范化 client.MountPath；仅当同 (ClientID, MountPath) 存在未过期 ACTIVE 会话时返回 ErrMountPathInUse，若同路径仅遗留 STALE 会话含租约过期、服务端重启或强踢残留，则在新会话创建同一事务内自动将旧 STALE 记录归档为 CLOSED，保留原 LastErr 或追加 "replaced by re-attach"）。OpenWriteSession 在 (volumeID, branch) 维度原子抢占唯一 ACTIVE 未过期写会话（同分支已有 ACTIVE 写会话返回 ErrWriteSessionHeld；已过期会话先转入 STALE 并记录 LastErr="lease expired" 后释放写锁），同卷不同分支可并发持有写会话。OpenReadSession 允许对任意分支或不可变提交开启无限并发只读会话；当 ref.Kind == "branch" 时，control 经 volume.GetBranch 读取该分支当前 HeadCommitID，将 ResolvedCommit 与 LatestCommitID 均固定为该 headCommitID，并刷新 control 的内存分支头缓存；当 ref.Kind == "commit" 时，ResolvedCommit 固定为该不可变提交 ID 且 LatestCommitID 为空。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrWriteSessionHeld, ErrMountPathInUse, ErrInvalidInput。
- **RenewSession / AckBranchHead / SwitchSessionBranch / CloseSession / ForceCloseSession**: RenewSession 延长活跃未过期会话的 ExpiresAt，对分支只读会话直接从 control 内存分支头缓存返回当前 LatestCommitID（零持久化查询），但**绝不自动推进** Session.ResolvedCommit（避免客户端清理本地状态前静默切换读视图）。客户端清理完本地缓存后显式调用 AckBranchHead(sessionID, targetCommitID)——对写会话与不可变提交只读会话为空操作；对分支只读会话，经 volume.GetBranch 读取权威 HeadCommitID（同步刷新内存分支头缓存）：若 targetCommitID 为空返回 ErrInvalidInput，若目标提交在卷内不存在返回 ErrCommitNotFound，若 targetCommitID != currentHeadCommitID 返回 ErrStaleBranchHead，若 targetCommitID == currentHeadCommitID 则原子更新 Session.ResolvedCommit = currentHeadCommitID 与 Session.LatestCommitID = currentHeadCommitID。SwitchSessionBranch 面向活跃未过期的 Kind=="mount" 会话（拒绝 Kind=="sandbox" 返回 ErrSandboxRunning、拒绝不可变 commit 只读会话返回 ErrInvalidInput）单事务原子切换目标分支：若为写会话，先校验原分支工作区干净（Dirty==true 返回 ErrDirtyUpper）且目标 (volumeID, targetBranch) 无冲突活跃写会话（否则返回 ErrWriteSessionHeld），并校验原 Subpath 在 targetBranch 下存在且为目录（ErrSubpathNotFound / ErrNotDirectory），通过后单事务将 Session.Ref 切换至 targetBranch（保持 MountPath 与 ClientID 不变，任一步失败原分支会话完全不受破坏）；若为分支只读会话，同步将 ResolvedCommit 与 LatestCommitID 重绑至 targetBranch 当前 HeadCommitID。租约到期时将 ACTIVE 会话转为 STALE 并持久化记录 LastErr="lease expired"（后续写/续期返回 ErrSessionExpired，触发客户端 Fail-Closed 隔离态而不自卸载）；CloseSession 幂等将 ACTIVE 或 STALE 会话标记为 CLOSED 并释放写锁（对已 CLOSED 会话亦幂等返回 nil，保留历史记录不做额外定时清理；支持客户端 Detach 清理本机已无挂点但服务端同路径仍存 STALE 幽灵记录的场景）；ForceCloseSession 仅允许强踢 Kind=="mount" 的 ACTIVE 会话，立即释放写锁并拒绝后续读写/续期，状态置为 **STALE**（记录 LastErr="force closed"）而非 CLOSED，使本机仍处于 Fail-Closed 占用的挂点继续在 bowl mounts 与 ResolveClientMount 中可见（对已为 STALE 且 LastErr=="force closed" 或已 CLOSED 的 mount 会话幂等返回 nil），对 Kind=="sandbox" 原子拒绝并返回 ErrSandboxRunning（须经 StopSandbox 终止沙箱释放）。服务端重启时保留持久化的卷、Git 分支头（HeadCommitID）、未提交分支工作区 Upper、沙箱元数据与持久化会话历史，将重启前全部 ACTIVE 会话批量标记为 STALE（LastErr="server restarted"，既有客户端后续请求返回 ErrSessionExpired 触发原地 Fail-Closed 隔离态），仅清空内存分支头缓存（按需从 volume.GetBranch 重建）。**Errors**: ErrSessionNotFound, ErrSessionExpired, ErrStaleBranchHead, ErrCommitNotFound, ErrBranchNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrDirtyUpper, ErrWriteSessionHeld, ErrSandboxRunning, ErrInvalidInput。
- **GetSession / ListSessions / ResolveClientMount**: GetSession 返回持久化会话记录（含 ACTIVE/STALE/CLOSED 及 LastErr）；ListSessions 按 SessionFilter 过滤（默认返回 ACTIVE 与 STALE，IncludeClosed=true 包含历史 CLOSED 记录；查询前将已超期 ACTIVE 会话转为 STALE），统一服务 bowl mounts 与 bowl session ls；ResolveClientMount 按 clientID 在该客户端未关闭（ACTIVE/STALE）挂载的 MountPath 中沿路径段边界执行最长前缀匹配（无匹配返回 ErrMountNotFound；命中 STALE 挂载时原样返回以向调用方暴露失效态与 LastErr）。**Errors**: ErrSessionNotFound, ErrMountNotFound, ErrInvalidInput。

### Intention 2：会话强守卫的读写与版本控制面（Session-Guarded I/O & Versioning）

*所有文件写入强制校验活跃写会话凭证；支持无会话按 Ref 只读文件查询（StatRef / ReadRefFile）；分支只读会话统一固定映射到已确认的不可变 HeadCommitID 快照（ResolvedCommit）并在分支头变化时显式收敛；Commit、Reset、Merge 与 MergeSubpath 支持持锁 mount 写会话本人原地放行并严格拒绝第三方与沙箱写会话。*

```go
type GuardedVolumeOps interface {
    Stat(sessionID, path string) (FileAttr, error)
    ListDir(sessionID, dirPath, cursor string, limit uint32) (entries []DirEntry, nextCursor string, err error)
    ReadFile(sessionID, path string, offset, length uint64) (data []byte, eof bool, err error)
    StatInode(sessionID string, inode uint64) (FileAttr, error)
    ReadInode(sessionID string, inode, offset, length uint64) (data []byte, eof bool, err error)

    StatRef(volumeID string, ref Ref, path string) (FileAttr, error)
    ReadRefFile(volumeID string, ref Ref, path string, offset, length uint64) (data []byte, eof bool, err error)

    WriteFile(sessionID, path string, offset uint64, payload []byte) (written, newSize uint64, err error)
    Truncate(sessionID, path string, size uint64) error
    WriteInode(sessionID string, inode, offset uint64, payload []byte) (written, newSize uint64, err error)
    TruncateInode(sessionID string, inode, size uint64) error
    SetAttrInode(sessionID string, inode uint64, patch SetAttrPatch) error
    CreateFile(sessionID, path string, mode uint32) error
    Mkdir(sessionID, path string, mode uint32) error
    Remove(sessionID, path string, recursive bool) error
    Rename(sessionID, oldPath, newPath string) error
    Link(sessionID, existingPath, newPath string) error
    Symlink(sessionID, target, linkPath string) error
    SetAttr(sessionID, path string, patch SetAttrPatch) error
    SetXattr(sessionID, path, name string, value []byte) error
    RemoveXattr(sessionID, path, name string) error

    Commit(volumeID, branch, sessionID, scopeSubpath string, annotations map[string]string) (CommitInfo, error)
    Reset(volumeID, branch, targetCommitID, sessionID string, force bool) (previousHeadCommitID string, err error)
    Merge(volumeID, targetBranch string, source Ref, sessionID string, policy MergePolicy) (commit CommitInfo, fastForward bool, conflicts []MergeConflict, err error)
    MergeSubpath(volumeID, targetBranch string, source Ref, subpath, sessionID string, policy MergePolicy) (commit CommitInfo, conflicts []MergeConflict, err error)

    Fork(volumeID string, source Ref, newBranch string) (headCommitID string, err error)
    DeleteBranch(volumeID, branch string, force bool) error
    GetBranch(volumeID, branch string) (BranchInfo, error)
    ListBranches(volumeID, cursor string, limit uint32) (branches []BranchInfo, nextCursor string, err error)
    Diff(volumeID string, base, target Ref, subpath, cursor string, limit uint32) (changes []PathChange, nextCursor string, err error)
    ExtractSubpath(volumeID string, source Ref, subpath, targetVolumeID string, quota Quota) (VolumeInfo, error)
    GetCommit(volumeID, commitID string) (CommitInfo, error)
    ListAncestors(volumeID, commitID, cursor string, limit uint32) (commits []CommitInfo, nextCursor string, err error)
    ListReflog(volumeID, branch, cursor string, limit uint32) (entries []ReflogEntry, nextCursor string, err error)
}
```

- **会话读写守卫、无会话 Ref 只读查询与分支头一致性校验**: Stat、StatInode、ListDir、ReadFile 与 ReadInode 接受任意活跃未过期 sessionID——写会话按 (VolumeID, Branch, Subpath) 委托 volume（可见未提交工作区），不可变提交读会话按 (VolumeID, Commit, Subpath) 委托 volume；绑定分支的只读会话（Mode=="read" 且 Ref.Kind=="branch"）先在纯内存中比对 Session.ResolvedCommit 与 control 内存缓存的 latestHeadCommitID，若不相等立即返回 ErrStaleBranchHead（强制客户端先失效本地缓存再显式调用 AckBranchHead 对齐），相等时自动改写为 Ref{Kind:"commit", Value: Session.ResolvedCommit} 委托 volume（确保分支只读端仅见一致的已提交快照）。StatRef 与 ReadRefFile 为无会话纯只读接口，按 ReadScope{VolumeID, Ref, Subpath: "/"} 直接委托 volume.Stat 与 volume.ReadFile，服务 bowl show 与 bowl diff -p（不创建会话、零状态变更）。所有写操作（含基于稳定 Inode 的 WriteInode / TruncateInode / SetAttrInode，用于 nlink >= 1 多硬链解链后的已打开句柄回写，即使原 --subpath 路径已解链仍受目标卷配额门控）原子校验 sessionID 为活跃未过期写会话（只读会话返回 ErrReadOnlySession，过期或失效返回 ErrSessionExpired / ErrSessionNotFound）；写会话永不触发 ErrStaleBranchHead（由单写端独占 CTRL-INV-1、仅允许持锁 mount 本人执行 Reset/Merge/MergeSubpath 及服务端重启将旧会话置为 STALE 共同保证其分支头不会被第三方背后篡改）。**Errors**: ErrSessionNotFound, ErrSessionExpired, ErrReadOnlySession, ErrStaleBranchHead, ErrVolumeNotFound, ErrRefNotFound, ErrBranchNotFound, ErrPathNotFound, ErrXattrNotFound, ErrAlreadyExists, ErrNotEmpty, ErrIsDirectory, ErrNotDirectory, ErrPathEscaped, ErrQuotaExceeded, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrInvalidInput。
- **版本演进 Fencing（支持持锁 mount 本人原地演进）、子路径盲提交守卫、Reflog 与删分支保护**: Commit 在目标 (volumeID, branch) 存在活跃写会话 S 时要求传入匹配 sessionID == S（不匹配、为空或传入只读会话返回 ErrWriteSessionHeld / ErrReadOnlySession；无活跃写会话时允许 sessionID == ""）；当 scopeSubpath 非空且不为 "/" 时（由 --subpath 挂载就近提交传入），Commit 预检未提交脏改动是否全部落在 scopeSubpath 内，若存在范围外脏改动则原子拒绝并返回 ErrDirtyOutsideSubpath（显式整卷提交传入 scopeSubpath="/" 放行）。Reset、Merge 与 MergeSubpath 对目标分支存在活跃写会话 S 时执行精准持锁放行：若 S.Kind == "sandbox" 或 sessionID != S.SessionID（含为空或只读会话），原子拒绝并返回 ErrWriteSessionHeld（或 ErrReadOnlySession / ErrSessionExpired）；若 S.Kind == "mount" 且 sessionID == S.SessionID（且未过期 ACTIVE），或目标分支无活跃写会话且 sessionID == ""，则放行委托 volume 执行（Merge/MergeSubpath 仍要求目标分支干净，Reset 仅在 force==true 时允许丢弃脏 Upper，否则返回 ErrDirtyUpper）。上述四者经 volume 成功后均直接以最新 CommitID 更新 control 内存中的 per-(volumeID, branch) latestHeadCommitID 缓存（无需额外持久化事务），其余同分支只读会话据此感知新快照。DeleteBranch 在目标分支存在任意活跃读写会话时返回 ErrSessionActive，存在任意未销毁沙箱（含 CREATED/STOPPED/ERROR 态的 RootFS 或 Mounts 引用）时返回 ErrSandboxAttached，未传 force 且分支存在脏 Upper 时透传 ErrDirtyUpper，删除成功后同步驱逐该分支的内存 latestHeadCommitID 缓存项。ListReflog 委托 volume.ListReflog 返回按时间倒序分页的分支头变更流水账。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrCommitNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrWriteSessionHeld, ErrReadOnlySession, ErrSessionActive, ErrSandboxAttached, ErrSessionNotFound, ErrSessionExpired, ErrEmptyUpper, ErrDirtyUpper, ErrDirtyOutsideSubpath, ErrMergeConflict, ErrProtectedBranch, ErrQuotaInvalid, ErrQuotaExceeded, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 3：卷、镜像、持久化同步批次与跨模块协调回收编排（Volume, Image, Sync & Coordinated GC）

*统一暴露受保护的卷生命周期与配额管理、完整 OCI 镜像管理、热层保护清缓存、持久化同步批次列表，以及跨 volume/oci/layer 的协调 Mark-and-Sweep GC。*

```go
type SyncBatchKind string // "volume" | "image"

type SyncBatchSummary struct {
    SyncBatchID  string
    Kind         SyncBatchKind
    TargetID     string   // volumeID for "volume", manifestDigest for "image"
    CommitIDs    []string // non-empty for "volume"
    Status       LayerSyncStatus
    PendingBytes uint64
    FailedCount  uint64
    Failures     []LayerSyncFailure
    Err          error // nil | ErrSyncFailed | ErrIntegrityMismatch | ErrRemoteUnavailable
    CreatedAt    time.Time
    UpdatedAt    time.Time
}

type SyncBatchFilter struct {
    Kind   *SyncBatchKind
    Status *LayerSyncStatus
}

type StorageGCOptions struct {
    CreatedBefore  time.Time // default server grace window: now - 1h when zero
    IncludeVolumes bool      // false (default): orphan layers/uppers/objects + dangling images only; true: also GC all volumes respecting CreatedBefore
    DryRun         bool
}

type ImageGCReport struct {
    ReclaimedImages uint64
    ReclaimedLayers uint64
    ReclaimedBytes  uint64
}

type StorageGCReport struct {
    ReclaimedCommits uint64
    ReclaimedImages  uint64
    ReclaimedLayers  uint64
    ReclaimedUppers  uint64
    ReclaimedObjects uint64
    ReclaimedBytes   uint64
}

type ControlPlane interface {
    CreateVolumeFromImage(volumeID, imageRefOrDigest string, platform Platform, quota Quota) (VolumeInfo, error)
    CreateVolumeFromLayers(volumeID string, baseLayerIDs []LayerID, quota Quota) (VolumeInfo, error)
    CreateEmptyVolume(volumeID string, quota Quota) (VolumeInfo, error)
    CloneVolume(newVolumeID, srcVolumeID string, source Ref, quota Quota) (VolumeInfo, error)
    MeasureVolumeSubpath(volumeID string, source Ref, subpath string) (sizeBytes, entryCount uint64, err error)
    UpdateVolumeQuota(volumeID string, patch QuotaPatch) (VolumeInfo, error)
    GetVolume(volumeID string) (VolumeInfo, error)
    ListVolumes(includeManaged bool, cursor string, limit uint32) (items []VolumeInfo, nextCursor string, err error)
    DeleteVolume(volumeID string) error

    PullImage(ctx context.Context, imageRef string, opts PullOptions) (ImageRecord, error)
    ResolveImage(refOrDigest string, platform Platform) (ImageRecord, error)
    GetImage(manifestDigest string) (ImageRecord, error)
    ListImages(filter ImageFilter, cursor string, limit uint32) (items []ImageRecord, nextCursor string, err error)
    TagImage(sourceRefOrDigest string, platform Platform, targetRef string) (ImageTagResult, error)
    RemoveImage(refOrDigest string, opts RemoveImageOptions) (RemoveImageResult, error)
    SyncImage(manifestDigest string) (syncBatchID string, err error)
    GetImageSyncState(syncBatchID string) (ImageSyncState, error)
    EvictImageLocal(manifestDigests []string, force bool) ([]ImageEvictResult, error)

    SyncVolumeCommits(volumeID string, commitIDs []string) (syncBatchID string, err error)
    GetVolumeSyncState(syncBatchID string) (CommitSyncState, error)
    ListSyncBatches(filter SyncBatchFilter, cursor string, limit uint32) (items []SyncBatchSummary, nextCursor string, err error)
    EvictVolumeCommitLocal(volumeID string, commitIDs []string, force bool) ([]CommitEvictResult, error)
    GCVolume(volumeID string, opts VolumeGCOptions) (GCReport, error)
    GCImages(opts ImageGCOptions) (ImageGCReport, error)
    GCStorage(opts StorageGCOptions) (StorageGCReport, error)
}
```

- **卷生命周期与在用保护**: 卷创建、零拷贝克隆（CloneVolume）、只读子路径用量预估（MeasureVolumeSubpath）、查询与服务端原子局部调额（UpdateVolumeQuota 接受 QuotaPatch，消除客户端读改写竞争）统一委托 volume（CreateVolumeFromImage / CloneVolume / CreateEmptyVolume 均支持零值默认配额；GetVolume/ListVolumes 透出 OwnerSandboxID、BaseBytes/HistoryBytes/UpperBytes 与 HasLocal/LocalCachedBytes，ListVolumes 默认 includeManaged=false 隐藏沙箱托管根卷）；DeleteVolume 原子预检目标卷既无任何活跃读写会话（否则返回 ErrSessionActive），也无任何未销毁沙箱通过 RootFS（含托管根卷 OwnerSandboxID）或 Mounts 引用（否则返回 ErrSandboxAttached）后，才委托 volume.DeleteVolume，删除成功后同步驱逐该卷全部内存 latestHeadCommitID 缓存项。**Errors**: ErrAlreadyExists, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrInvalidRef, ErrLayerNotFound, ErrEmptyLayerList, ErrQuotaInvalid, ErrQuotaExceeded, ErrSessionActive, ErrSandboxAttached, ErrLocalCapacityExhausted, ErrInvalidInput。
- **镜像代理、受保护移除、持久化同步与热层保护清缓存**: PullImage（仅匿名拉取公开 OCI 仓库，支持经 ctx 取消或超时中止并透传 ErrCanceled，零值 Platform 默认客体平台 linux/<hostArch>）、ResolveImage（支持 <ref|digest> 与本地单平台自动回退）、GetImage（按裸 manifestDigest 精确直查）、ListImages（透传 ImageFilter 支持 SyncStatus/LocalOnly/Dangling 过滤）、TagImage（支持 <ref|digest> 源镜像）、SyncImage 与 GetImageSyncState 委托 oci；SyncVolumeCommits 与 GetVolumeSyncState（仅凭全局唯一 syncBatchID，无需冗余 volumeID）委托 volume；ListSyncBatches 经 layer.ListSyncBatches 结合控制面持久化批次索引按 UpdatedAt 倒序分页返回最近卷/镜像同步批次摘要（重启后仍可追溯历史/中断批次与按层聚合 Failures）。RemoveImage 汇总与 GCImages 一致的跨模块保护集——经 volume.ListLiveLayers(extraPinnedCommits) 获取 liveVolRefs（涵盖全部存活卷/克隆卷/沙箱派生根卷的 ImageDigests 与全部存活 LayerIDs），构造 oci.ImagePinSet{ImageDigests: liveVolRefs.ImageDigests, LayerIDs: liveVolRefs.LayerIDs} 后委托 oci.Remove(refOrDigest, opts, pins) 执行解绑与受保护层清理（多标签按摘要删除或命中 pins.ImageDigests / pins.LayerIDs 且 Force=false 返回 ErrImageInUse）。EvictVolumeCommitLocal 与 EvictImageLocal 在 force==false 时由 control 统一汇总严格热层保护集 protectedLayerIDs——覆盖 volume.ListHeadLayers()（全部存活卷活跃分支头与活跃 Upper 基底）、全部 ACTIVE 挂载会话（含只读 ResolvedCommit 与可写分支头）以及全部 RUNNING/PAUSED 沙箱的 BootCommitID 与 Mounts 引用层，随后委托 volume.EvictCommitLocal / oci.EvictImageLocal 逐目标执行并返回含 FreedBytes、SkippedSharedBytes 与单项 Err 的结果数组（仅 force==true 时跳过保护集强制驱逐）。**Errors**: ErrVolumeNotFound, ErrCommitNotFound, ErrBatchNotFound, ErrNotSynced, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrImageInUse, ErrInvalidRef, ErrDigestMismatch, ErrInvalidArchive, ErrPathEscaped, ErrRegistryUnavailable, ErrRemoteNotConfigured, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrCanceled, ErrInvalidInput。
- **跨模块协调 Mark-and-Sweep GC（GCVolume / GCImages / GCStorage）**: 三者均统一汇总全部活跃不可变提交读会话（含分支只读会话当前 ResolvedCommit）、全部活跃（RUNNING/PAUSED）沙箱 BootCommitID，以及任意未销毁沙箱（含 CREATED/STOPPED/ERROR 态）在 Mounts 中引用的不可变提交（Ref.Kind=="commit"）作为保护提交集（extraPinnedCommits），并统一支持 DryRun（仅计算报告零状态变更）。GCVolume 将目标卷对应的保护提交并入 opts.PinnedCommitIDs 后委托 volume.GC（支持单次 PinnedCommitIDs 与可选 CreatedBefore 截止时间）；GCImages 以全部保护提交调用 volume.ListLiveLayers(extraPinnedCommits) 获取 liveVolRefs 并构造 oci.ImagePinSet{ImageDigests: liveVolRefs.ImageDigests, LayerIDs: liveVolRefs.LayerIDs} 后委托 oci.GC(pins, opts)（opts.All=false 仅清非保护悬空镜像与悬空 ChainID 缓存，opts.All=true 额外清理全部非保护本地镜像，均遵守可选 opts.CreatedBefore）；GCStorage 执行全仓 Mark-and-Sweep（opts.CreatedBefore 为零值时默认取当前时刻减去服务端安全宽限窗口 1h）：默认 opts.IncludeVolumes=false 仅清超龄崩溃孤儿与悬空镜像以保护各卷 reflog 历史，opts.IncludeVolumes=true 时先对全部存活卷按同一 CreatedBefore 与 DryRun 依次执行 volume.GC 并累加 ReclaimedCommits；随后调用 volume.ListLiveLayers(extraPinnedCommits) 获取完整 LiveRefs{LayerIDs, UpperIDs, ImageDigests}，构造 oci.ImagePinSet{ImageDigests: liveVolRefs.ImageDigests, LayerIDs: liveVolRefs.LayerIDs} 经 oci.GC(pins, ImageGCOptions{All: false, CreatedBefore: &cutoff, DryRun: opts.DryRun}) 与 oci.ListLiveLayers() 合并存活不可变层并集 liveLayerIDs，最后调用 layer.GC(liveLayerIDs, liveVolRefs.UpperIDs, cutoff, opts.DryRun) 同时保护存活层与长活分支持久化 Upper，清扫超龄崩溃孤儿层、孤儿 Upper 与底层孤儿对象。**Errors**: ErrVolumeNotFound, ErrRemoteUnavailable, ErrInvalidInput。

### Intention 4：多卷沙箱生命周期、动态热挂载、执行、拷贝与会话协同（Sandbox Orchestration）

*统一编排纯保活 Guest 多卷沙箱启停、基于 volume.ImageConfig 快照的 ExecDefaults 注入、多分支写/读会话原子抢占与自动续期/回收、运行期/离线期动态热挂载与热卸载，以及流式命令执行与后台托管、流式文件树拷贝与热/离线提交。*

```go
type SandboxStartOptions struct {
    // Exactly one root source must be specified:
    // (1) ImageRefOrDigest (+ optional Platform): zero-copy derive sandbox-owned root volume from OCI image
    // (2) FromVolumeID (+ optional FromRef): zero-copy derive sandbox-owned root volume from existing volume snapshot
    // (3) VolumeID (+ optional Branch): directly mount user-managed persistent volume (exclusive RW, preserved on Destroy)
    ImageRefOrDigest string
    Platform         Platform
    FromVolumeID     string
    FromRef          *Ref          // defaults to source volume DefaultBranch committed head
    VolumeID         string
    Branch           string        // defaults to volume DefaultBranch (only with VolumeID)
    RootQuota        Quota         // optional quota for derived managed root volume (0 applies default rule)
    Mounts           []VolumeMount // optional secondary volume mounts (path-segment nesting allowed)
    ExecDefaults     *ExecDefaults // optional Env/WorkDir/User overrides merged on top of ImageConfig
    Resources        ResourceLimits
    Network          NetworkSpec   // empty Mode defaults to "none"
}

type SandboxControl interface {
    CreateSandbox(sandboxID string, opts SandboxStartOptions) (SandboxInfo, error)
    StartSandbox(sandboxID string) (SandboxInfo, error)
    PauseSandbox(sandboxID string) (SandboxInfo, error)
    ResumeSandbox(sandboxID string) (SandboxInfo, error)
    StopSandbox(sandboxID string, timeout time.Duration, force bool) (SandboxInfo, error)
    DestroySandbox(sandboxID string) error
    AttachSandboxMount(sandboxID string, mount VolumeMount) (SandboxInfo, error)
    DetachSandboxMount(sandboxID, mountPath string, force bool) (SandboxInfo, error)
    UpdateSandboxNetwork(sandboxID string, patch NetworkPatch) (SandboxInfo, error)
    GetSandbox(sandboxID string) (SandboxInfo, error)
    ListSandboxes(volumeID string, state *SandboxState, secretRef, cursor string, limit uint32) (items []SandboxInfo, nextCursor string, err error)

    ExecSandbox(sandboxID string, req ExecRequest) (ExecSession, error)
    ListSandboxExecs(sandboxID string) ([]ExecInfo, error)
    ReadSandboxExecLogs(sandboxID, execID string, opts ExecLogOptions) ([]ExecLogEntry, error)
    WaitSandboxExec(sandboxID, execID string, timeout time.Duration) (ExecResult, error)
    KillSandboxExec(sandboxID, execID, signal string) error
    CopyToSandbox(sandboxID, dstPath string, src FileTreeStream, opts CopyOptions) (CopyResult, error)
    CopyFromSandbox(sandboxID, srcPath string, opts CopyOptions) (FileTreeStream, error)
    CommitSandbox(sandboxID, targetPath string, annotations map[string]string) (CommitInfo, error)
    CommitSandboxAllMounts(sandboxID string, annotations map[string]string, skipEmpty bool) ([]CommitResult, error)
}
```

- **创建、零拷贝根卷派生与默认执行环境注入（CreateSandbox）**: 若 sandboxID 为空则自动生成全局唯一 ID；校验三选一根卷来源互斥合法（ImageRefOrDigest / FromVolumeID / VolumeID，多选或全空返回 ErrInvalidInput）及全部 Mounts 有效、合法嵌套且同沙箱内无重复可写 (volumeID, branch)。当选用 ImageRefOrDigest 或 FromVolumeID 时，零拷贝调用 volume.CreateFromImage 或 volume.CloneFromRef 创建归属该沙箱的独立托管根卷（OwnerSandboxID=sandboxID、RootOwned=true，多沙箱共享基础不可变层、零写锁冲突；后续 sandbox.Create 若失败则原子回滚删除该托管根卷）；当选用 VolumeID 时直接挂载用户持久化根卷（RootOwned=false）。直接读取根卷 VolumeInfo.ImageConfig 快照（与 oci.GC 完全解耦）获取默认 Env、WorkDir 与 User 并与 opts.ExecDefaults 覆写合并（绝不继承或运行镜像 Entrypoint/Cmd，沙箱固定使用内置保活 Init，且绝不写入真实凭证明文），随后委托 sandbox.Create 创建实例（同步经 egress.ValidatePolicy 校验网络与凭证引用）。**Errors**: ErrAlreadyExists, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrQuotaInvalid, ErrQuotaExceeded, ErrSecretNotFound, ErrPolicyInvalid, ErrInvalidInput。
- **启停、超时幂等与多卷会话原子协同（StartSandbox / PauseSandbox / ResumeSandbox / StopSandbox / DestroySandbox）**: StartSandbox 原子为 RootFS 及所有可写 Mounts 抢占 Kind=="sandbox" 独占写会话，并为所有只读 Mounts 开启 Kind=="sandbox" 只读会话（任一冲突立即原子回滚已抢占的全部会话并返回 ErrWriteSessionHeld），再委托 sandbox.Start（启动失败同步回滚全部会话）；沙箱处于 RUNNING 或 PAUSED 态期间由 control 自动持续续期其全部会话；当任意只读分支挂载会话在续期中观测到 LatestCommitID != ResolvedCommit 时，control 严格按单向下行顺序调用 sandbox.RefreshReadMount(sandboxID, mountPath, latestCommitID) 失效 Guest 本地缓存并切换读视图，完成后调用 AckBranchHead(sessionID, latestCommitID) 完成分支头快照收敛（与宿主机客户端只读分支挂载 100% 同构；不可变 commit 挂载始终锁定原提交），并订阅 sandbox.WatchExit 在沙箱异常退出或停机时立即将 ExitEvent 中的 ExitCode/ExitReason/ExitedAt 持久化回 SandboxInfo 并释放全部关联会话。StopSandbox(sandboxID, timeout, force) 对已处于 STOPPED 或 ERROR 态的沙箱幂等返回当前 SandboxInfo（保留原 State 与 ExitReason），对 CREATED 态返回 ErrInvalidState；对 RUNNING/PAUSED 态委托 sandbox.Stop（默认优雅超时 10s，到期自动升级强杀）后原子释放该沙箱持有的全部会话。DestroySandbox 在 sandbox.Destroy(sandboxID) 完成后，若该沙箱 RootOwned==true，同步原子删除其专属托管根卷（直挂用户持久卷 RootOwned==false 保持不变）。服务端重启后将遗留处于 RUNNING/PAUSED 态的孤儿沙箱协调为 ERROR（ExitReason="host_restarted"）并释放其网络绑定与关联会话。**Errors**: ErrSandboxNotFound, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrWriteSessionHeld, ErrInvalidState, ErrSandboxRunning, ErrQuotaExceeded, ErrResourceExhausted, ErrInvalidInput。
- **动态热挂载与热卸载会话协同（AttachSandboxMount / DetachSandboxMount）**: 当目标沙箱处于 RUNNING 或 PAUSED 态时，AttachSandboxMount 先为新挂载卷原子抢占 Kind=="sandbox" 独占写会话（ReadOnly=false）或只读会话（ReadOnly=true）并纳入该沙箱的后台自动续期，随后委托 sandbox.AttachMount 动态挂入命名空间并持久化至 Mounts（若 AttachMount 失败则原子回滚刚抢占的会话）；DetachSandboxMount 先委托 sandbox.DetachMount 从命名空间与持久化 Mounts 摘除目标挂载，再立即原子释放对应沙箱会话。当沙箱处于 CREATED / STOPPED / ERROR 态时直接委托 sandbox 修改持久化 Mounts（不抢占会话，待下次 StartSandbox 统一原子抢占）。**Errors**: ErrSandboxNotFound, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrMountNotFound, ErrMountPathInUse, ErrMountBusy, ErrWriteSessionHeld, ErrInvalidState, ErrInvalidInput。
- **沙箱网络策略更新与凭证引用反查（UpdateSandboxNetwork / ListSandboxes）**: UpdateSandboxNetwork 对标 UpdateVolumeQuota(QuotaPatch)，直接接受 NetworkPatch 并委托 sandbox.UpdateNetwork 执行服务端单事务原子校验与合入（消除客户端读改写并发丢规则竞争）——在 CREATED / STOPPED / ERROR 态支持全量/增量策略变更及 none <-> egress 模式切换（切 "none" 自动清空 Policy 为 nil 且禁止同时传 ReplacePolicy/增量字段；切 "egress" 可一步组合 ReplacePolicy 或增量 Add* 字段）；在 RUNNING / PAUSED 态保持 Mode=="egress" 时不重启原子热重载（多域规则按域精准剔除并在仍有 SecretBinding 引用被移除域时拒绝返 ErrPolicyInvalid，运行态内存占位符注入集整体替换且绝不污染持久化 ExecDefaults.Env，代理层对后续新建连接即时生效、更新后占位符对后续新发起的 Exec 生效），若尝试运行期切换 none <-> egress 模式则返回 ErrSandboxRunning。ListSandboxes 委托 sandbox.ListSandboxes 确定性分页返回 (items []SandboxInfo, nextCursor string)，除 volumeID 与 state 外支持按 secretRef 精确筛选引用指定凭证的沙箱，用于 ErrSecretInUse 排障定位。**Errors**: ErrSandboxNotFound, ErrSandboxRunning, ErrSecretNotFound, ErrPolicyInvalid, ErrInvalidState, ErrInvalidInput。
- **流式执行与后台托管、流式拷贝及热/离线提交（Exec / Copy / CommitSandbox）**: ExecSandbox 与 List/ReadLogs/Wait/KillSandboxExec 校验运行态并委托 sandbox 执行或管理后台进程（严格区分启动前语义错误与进程终态 ExecResult）。CopyToSandbox / CopyFromSandbox 在 RUNNING 态直接委托 sandbox 经 Guest 视图流式拷贝，PAUSED 态拒绝并返回 ErrInvalidState；在 STOPPED/ERROR 态下经持久化 Mounts 解析目标卷，其中写方向 CopyToSandbox 必须先施加与离线写操作一致的写锁栅栏校验——若目标可写 (volumeID, branch) 当前已被其他活跃写会话持有则立即返回 ErrWriteSessionHeld，空闲时委托 sandbox.CopyTo 写入持久化工作区。CommitSandbox 严格面向外部宿主机调用：在 RUNNING/PAUSED 态委托 sandbox.Commit 执行不停机热提交；在 STOPPED/ERROR 态按持久化 Mounts 解析目标可写 (volumeID, branch) 并执行与离线 Commit 一致的写锁栅栏校验（存在其他活跃写会话返回 ErrWriteSessionHeld），通过后委托 sandbox.Commit 离线封存；CommitSandboxAllMounts 遍历该沙箱全部可写挂载（含根卷及可写 Mounts，自动跳过所有只读挂载），按单目标一致的 RUNNING/PAUSED 热提交与 STOPPED/ERROR 离线写锁栅栏语义顺序提交并返回 []CommitResult（支持 skipEmpty=true 跳过空工作区）；所有成功提交均以返回的 CommitInfo.CommitID 更新 control 内存中的目标分支 latestHeadCommitID 缓存，使同分支只读客户端与只读沙箱挂载一致感知新快照。**Errors**: ErrSandboxNotFound, ErrSandboxNotRunning, ErrExecNotFound, ErrCommandNotFound, ErrCommandNotExecutable, ErrTimeout, ErrWriteSessionHeld, ErrInvalidState, ErrMountNotFound, ErrReadOnly, ErrEmptyUpper, ErrPathNotFound, ErrNotDirectory, ErrIsDirectory, ErrPathEscaped, ErrQuotaExceeded, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 5：宿主机逻辑凭证与网络审计代理（Host Secret Catalog & Network Audit）

*仅在控制面代理宿主机逻辑凭证目录 CRUD（含未销毁沙箱防误删校验）与沙箱脱敏出站审计查询及实时流式追踪；沙箱出站网络数据面流量绝不经过 control。*

```go
type NetworkGovernanceControl interface {
    PutSecret(name string, value []byte, formatHint *string) (SecretMeta, error)
    GetSecretMeta(name string) (SecretMeta, error)
    ListSecrets(cursor string, limit uint32) (items []SecretMeta, nextCursor string, err error)
    DeleteSecret(name string) error
    QuerySandboxNetAudit(sandboxID string, opts AuditQueryOptions) (events []NetAuditEvent, nextCursor string, err error)
    StreamSandboxNetAudit(sandboxID string, opts AuditQueryOptions) (AuditStream, error)
}
```

- **凭证目录管理与防在用删除（PutSecret / GetSecretMeta / ListSecrets / DeleteSecret）**: PutSecret、GetSecretMeta 与 ListSecrets 直接委托 egress（永不回显明文；PutSecret 拒收非法控制字符、原地更新 formatHint == nil 时保留原值、返回含不可逆短指纹 Fingerprint 的 SecretMeta 并即时刷新活跃沙箱内存中的轮换真值）；DeleteSecret 预检目标凭证未被任何未销毁沙箱（含 CREATED / STOPPED / ERROR / RUNNING / PAUSED）的 Network.Policy.Secrets 引用（存在引用返回 ErrSecretInUse，调用方可经 ListSandboxes("", nil, name) 定位占用者）后再委托 egress.DeleteSecret 原子删除并清零内存。**Errors**: ErrSecretNotFound, ErrSecretInUse, ErrInvalidInput。
- **脱敏出站审计查询与流式追踪（QuerySandboxNetAudit / StreamSandboxNetAudit）**: 直接委托 egress.QueryAudit 与 egress.StreamAudit 按 Kind、Decision、Host（匹配 Host 或 SNI）与 Since 返回或实时推送脱敏结构化出站审计事件（http_request / security_event / tls_handshake）；与沙箱存活态解耦，沙箱销毁（rm）后在审计滚动保留期内仍可按原 sandboxID 查询历史事件（超出保留期或无记录时返回空列表）。**Errors**: ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 无会话 ─OpenWriteSession/OpenReadSession/StartSandbox→ ACTIVE（持久化）─RenewSession / AckBranchHead→ 续期并显式对齐分支头快照 ─租约到期 / 服务端重启 / ForceCloseSession(mount)→ STALE（记录 LastErr，写锁释放但本机挂点仍可观测）─CloseSession / 同路径重挂覆盖 / StopSandbox / WatchExit→ CLOSED

- **CTRL-INV-1（分支写互斥与沙箱会话保护）**: 任意时刻同一 (volumeID, branch) 至多存在 1 个未过期写会话且不阻塞其他分支写或任意只读会话；过期、关闭或强踢会话立即拒绝后续写入，且 ForceCloseSession 严禁绕过 StopSandbox 强踢 sandbox 会话（ErrSandboxRunning）。
- **CTRL-INV-2（强守卫变更、分支只读快照隔离与在用保护）**: 所有受守卫写入、在线提交以及活跃挂载下的原地 Reset/Merge/MergeSubpath 均须持匹配写凭证（严禁第三方或绕过运行中沙箱写锁篡改分支头），分支只读会话始终严格固定解析至已确认的不可变 ResolvedCommit 并仅经显式 AckBranchHead 收敛至最新分支头；DeleteVolume 与 DeleteBranch 严禁在存在活跃会话或未销毁关联沙箱时执行。
- **CTRL-INV-3（单一分支头真相、重启围栏与协调 GC 安全）**: git 的 HeadCommitID 是分支头的唯一持久化真相源，服务端重启保留已持久化的卷/Git 分支头/未提交工作区 Upper/沙箱元数据、持久化同步批次历史与会话历史，将重启前 ACTIVE 会话批量置为 STALE（记录 LastErr）、清空内存分支头缓存并协调孤儿沙箱；GCVolume、GCImages、RemoveImage 与 GCStorage 必须保护全部存活卷（含克隆卷与沙箱派生托管根卷）的 ImageDigests 与存活卷层、全部活跃分支持久化 Upper（liveUpperIDs）、ACTIVE 提交读会话及沙箱启动基准层后再回收 oci 与 layer。
