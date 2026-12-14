# mount

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 作为客户端每挂载点独立运行的轻薄 POSIX 同步挂载进程（客户端零全局常驻守护进程、零本机挂载列表缓存），面向短命无状态 Bowl CLI 暴露单挂点控制面（Attach、Detach、Switch、BeginCommitFlush、EndCommitFlush、Invalidate）；负责挂载点父目录真实路径规范化、末级非软链与严格空目录校验、无跟随句柄防替换竞争及陈旧失效挂载点（ENOTCONN）清理；v1 以全同步直通模式（sync）向 control 申请并周期续期会话租约，将逻辑卷分支/提交及子路径投影为标准 OS POSIX 目录；承担客户端 UID/GID 视图映射（--uid-map caller|preserve）、仅 nlink==0 触发的 open-unlinked 孤儿暂存、客户端局部瞬态特殊文件（FIFO 与 Unix 域套接字）、所有普通客户端挂载统一的软链防逃逸与界内绝对软链动态转相对路径、bowl commit 与原地 merge/reset 预提交脏页刷清与短暂写停顿协同、活跃挂载原地切分支与写挂载缓存失效、基于 control.AckBranchHead 的显式分支头快照收敛，以及失联原地 Fail-Closed 隔离态（STALE，绝不自卸载）。
- **Does Not Own**: 沙箱内部挂载上下文或 Guest 侧运行代理（沙箱内仅运行纯 Guest 负载，严禁暴露 mount 代理、control 通道或 Bowl CLI，沙箱多卷挂载与动态热挂载统一由 sandbox 与 control 负责）；客户端全局常驻挂载守护进程、挂载列表缓存与 cwd 上下文解析（统一由 Bowl CLI 直连 control.ListSessions / ResolveClientMount 获取）；客户端写缓冲挂载模式（writeback 延迟回写统一延至 v2）；底层不可变对象、文件层叠加、Git 版本图谱、OCI 镜像与卷配额存储实现（严禁绕过 control 直接访问下层模块）；服务端写会话互斥仲裁、会话持久化记录、分支头快照缓存与多卷沙箱编排（由 control 与 sandbox 负责）；断网离线卸载降级（连不上 control 时 Detach 直接失败）；服务端整机硬断电同步落盘承诺（fsync 保障客户端崩溃与服务端进程重启零丢数据，整机断电安全依赖服务端 OS 刷盘或显式 bowl commit）；命令行参数解析与交互输出（由 Bowl CLI 负责）。
- **Allowed Dependencies**: control（读写会话申请、续期、显式分支头快照确认与关闭，卷容量查询，以及会话强守卫 POSIX 读写）。

## 2. Public Interfaces

*采用混合边缘契约形式：以 Go 风格接口定义面向本机调用方（如 Bowl CLI）的挂载管理与分支头快照收敛控制面，以原生 OS POSIX 系统调用与 errno 契约表定义面向工作负载进程的挂载边界，不暴露具体内核用户态挂载驱动库、传输通道或并发锁原语。直接复用 control 的 Ref。*

### Shared Core Types

*MountSpec 描述一次客户端 POSIX 挂载意图（v1 固定为 sync 直通语义，支持 UIDMap 视图映射）；MountAttachment 返回本次 Attach 建立的挂点实例凭证、规范化真实 MountPath、关联 SessionID 与只读挂载已固定的不可变提交 ID（ResolvedCommit）。*

```go
type MountState string // "MOUNTING" | "ACTIVE" | "STALE" | "UNMOUNTING" | "UNMOUNTED"
type UIDMapMode string // "caller" | "preserve"

type MountSpec struct {
    VolumeID  string
    Ref       Ref           // empty defaults to volume DefaultBranch; write mode requires Ref.Kind == "branch"; readOnly accepts branch or commit
    Subpath   string        // normalized path inside volume; "/" means full root
    MountPath string        // canonicalized absolute empty OS directory on this client
    ReadOnly  bool
    UIDMap    UIDMapMode    // default "caller"; maps stat UID/GID in client view only without mutating server metadata
    Owner     string
    ClientID  string        // client host/machine identifier recorded in control session
    LeaseTTL  time.Duration // <= 0 defaults to 60s
}

type MountAttachment struct {
    SessionID      string
    ResolvedCommit string // pinned immutable commit ID for read-only mounts; empty for writable mounts
    Spec           MountSpec
    State          MountState
    ExpiresAt      time.Time
    LastErr        string
    AttachedAt     time.Time
}
```

### Intention 1：单挂点生命周期管理（Per-Mount Lifecycle）

*在客户端操作系统上安全校验空目录、清理陈旧挂载、申请持久化 control 会话并启停独立每挂点 sync 模式 POSIX 挂载进程（列表与 cwd 查询直连 control，客户端零中心缓存）。*

```go
type MountLifecycle interface {
    Attach(spec MountSpec) (MountAttachment, error)
    Detach(mountPath string, force bool) error
    Switch(mountPath, targetBranch string) (MountAttachment, error)
}
```

- **Attach（父路径规范化、末级非软链、强制空目录与防替换竞争）**: 先规范化 spec.MountPath 的父目录真实路径（允许 macOS /tmp -> /private/tmp、Linux /var/run -> /run 等标准 OS 祖先符号链接，并在 MountAttachment.Spec.MountPath 记录规范化真实路径；Ref 为空默认取目标卷 DefaultBranch，LeaseTTL <= 0 默认 60s）；严格拒绝末级挂载点自身为符号链接（返回 ErrMountPathInvalid）；若目标路径残留前次进程异常退出的陈旧失效挂载点（ENOTCONN），先自动清理；若本机发现该路径仍被存活的本地 ACTIVE 或 STALE 挂点进程占用，返回 ErrMountPathInUse（提示先执行 bowl umount）；随后校验末级目录存在且严格为空目录（非空返回 ErrMountPathNotEmpty，杜绝新挂载遮蔽本机已有文件）。调用 control.OpenWriteSession 或 control.OpenReadSession（写入 ClientMount{ClientID, MountPath}，服务端在同路径仅遗留 STALE 记录时自动将其归档为 CLOSED 接管）获取会话租约与初始 ResolvedCommit，基于无跟随句柄/规范真实路径以 nosuid、nodev 安全属性拉起独立挂点进程并启动周期 RenewSession（封死 Check-to-Use 符号链接替换竞争窗口）；任一步失败原子回滚已申请的 control 会话（不留僵尸写锁）。**Errors**: ErrMountPathInvalid, ErrMountPathNotEmpty, ErrMountPathInUse, ErrWriteSessionHeld, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrInvalidInput。
- **Detach（联网显式卸载，支持 ACTIVE、STALE 与服务端幽灵记录清理）**: 强制要求与服务端 control 保持连通（连不上服务端直接失败，不做离线降级），统一按规范化 mountPath 定位：当本机存在挂点（ACTIVE、Fail-Closed STALE 或残留 ENOTCONN）时，非强制卸载（force=false）等待在途同步请求完成并校验无活跃打开句柄（存在打开句柄返回 ErrMountBusy），摘除 OS 挂载点、终止该独立挂点进程并调用 control.CloseSession 将持久化会话归档为 CLOSED；强制卸载（force=true）即使存在活跃打开句柄、STALE 态或残留 ENOTCONN 也立即执行 OS 卸载（必要时延迟摘除）、终止挂点进程并调用 control.CloseSession 归档为 CLOSED（已 CLOSED 幂等返回 nil）。若本机已无任何挂载点但经 control.ResolveClientMount 命中同路径服务端 STALE 幽灵记录，直接调用 control.CloseSession 将其归档为 CLOSED 并返回成功；两者皆无才返回 ErrMountNotFound。原目录仅在显式 Detach 完成后恢复为普通本机空目录。**Errors**: ErrMountNotFound, ErrMountBusy, ErrSessionNotFound, ErrRemoteUnavailable, ErrInvalidInput。
- **Switch（活跃挂点原地原子切换分支）**: 面向本机 ACTIVE 挂点（拒绝 STALE 与不可变 commit 挂载），先刷清并短暂停顿该挂点发往 control 的新写，随后调用 control.SwitchSessionBranch(sessionID, targetBranch) 在服务端单事务校验原写分支工作区干净（脏返回 ErrDirtyUpper）、目标分支无写锁冲突（占返回 ErrWriteSessionHeld）且原 Subpath 有效并原子切换会话目标分支（任一步失败均恢复原挂点放行且原分支挂载不受破坏）；服务端切换成功后立即清除该挂点全子树 OS 目录项、属性与页缓存，更新本地挂载状态与 ResolvedCommit 并恢复放行，返回更新后的 MountAttachment。**Errors**: ErrMountNotFound, ErrSessionNotFound, ErrSessionExpired, ErrBranchNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrDirtyUpper, ErrWriteSessionHeld, ErrRemoteUnavailable, ErrInvalidInput。

### Intention 2：预提交/原地演进刷脏写停顿与分支头快照收敛（Flush Fence & Coherency）

*面向本机可写挂载在 bowl commit 及原地 merge/reset 前提供两段式脏页刷清与短暂写停顿协同，并在原地版本变更后失效可写挂载缓存，同时基于 control.AckBranchHead 完成分支只读挂载快照收敛与失联 Fail-Closed 隔离。*

```go
type CommitFlushLease string // opaque handle for a temporarily quiesced local writable mount

type MountCoherency interface {
    BeginCommitFlush(mountPath string) (CommitFlushLease, error)
    EndCommitFlush(lease CommitFlushLease) error
    Invalidate(mountPath string, paths []string) error
}
```

- **BeginCommitFlush / EndCommitFlush（两段式预提交/原地演进刷脏与短暂写停顿）**: 供 bowl commit 以及活跃写挂载下的原地 bowl merge / bowl reset 在调用 control 变更分支头前消除客户端 OS 页缓存（含 MAP_SHARED）脏页漏提与并发写竞争：阶段 A 不阻塞业务，先将目标挂点积压的客户端 OS 脏页刷达 control；阶段 B 短暂停顿该单个挂点发往 control 的新写与脏页回写（仅阻塞当前挂点而不影响其他挂点/分支，业务写短暂排队等待不报错）并补刷残余脏页后返回 CommitFlushLease；control 完成提交、合并或回滚（且原地 merge/reset 完成本地 Invalidate）后，调用方必须调用 EndCommitFlush 立即放行写闸门（挂点内置有界安全超时以防调用方异常退出导致长期阻塞）。**Errors**: ErrMountNotFound, ErrReadOnlySession, ErrSessionExpired, ErrInvalidInput。
- **Invalidate 与显式分支头快照对齐**: 面向目标挂载点（按规范化 mountPath 定位），清除指定 paths（空切片表示整棵挂载子树）在 OS 侧的本地目录项、属性与页缓存：（1）对分支只读挂载，清缓存完成后显式调用 control.AckBranchHead(sessionID, latestCommitID) 对齐最新分支头快照并更新本地 ResolvedCommit；（2）对活跃可写挂载（在原地 bowl merge / bowl reset 推进或回滚分支头之后），清缓存使后续读写立即呈现服务端新分支头视图（无需调用 AckBranchHead）；（3）仅指向不可变 commit 的只读挂载为幂等空操作。只读分支挂载代理须按顺序串行轮询周期性 RenewSession（或在客户端以请求序号门控，防范乱序响应导致本地状态回退）：当观察到 LatestCommitID != ResolvedCommit 或任意只读操作命中 ErrStaleBranchHead 时，自动执行“先失效本地 OS 缓存、再调用 control.AckBranchHead(sessionID, latestCommitID)”收敛流程；若 AckBranchHead 本身因并发连续提交返回 ErrStaleBranchHead，则执行有界重试收敛——经 RenewSession 重新获取最新 LatestCommitID、再次全子树失效本地缓存（Invalidate(nil)）并重试 AckBranchHead；若命中 ErrSessionExpired 或 ErrSessionNotFound（租约到期、被强踢或服务端重启），**绝不自动卸载 OS 挂载点**，而是原地转入 Fail-Closed 隔离态（STALE）并保持挂载占用——后续所有 OS 读、写、创建与元数据修改稳定返回 EIO/ESTALE，彻底阻断静默写穿客户端本机磁盘；直至用户联网显式执行 Detach（bowl umount）后才摘除挂点。**Errors**: ErrMountNotFound, ErrSessionNotFound, ErrSessionExpired, ErrInvalidInput。

### Intention 3：运行期 OS POSIX 系统调用契约（Native OS POSIX Surface）

*工作负载进程通过标准 OS 文件系统调用直接访问已挂载目录（不经过 Bowl CLI）。v1 全量采用 sync 同步直通语义，所有文件与目录变更须到达 control 后才向调用进程返回。*

| **POSIX 表面** | **可观察行为契约（v1 sync 模式）** | **关键 errno / 错误映射** |
| --- | --- | --- |
| **open / read / write / truncate** | 全同步直通 control；只读挂载拒绝一切写打开与修改；分支只读挂载读取经 control 自动映射为当前已确认 ResolvedCommit 对应的不可变快照；写入在 control 确认返回后才返回调用进程（客户端崩溃 0 丢已确认写）。 | EROFS（只读）、ENOSPC（ErrQuotaExceeded）、EIO（远端/校验/容量错误）、ESTALE（会话失效） |
| **stat / lstat / readdir / xattr** | 委托 control.Stat、ListDir、SetXattr、RemoveXattr；当 UIDMap=="caller"（默认）时仅在客户端视图层将 stat/lstat 属主映射为当前调用者 UID/GID，不污染服务端已有文件真实属主（仅显式 chown 修改服务端），UIDMap=="preserve" 原样透出服务端属主；lstat 不跟随末级软链且仅返回 S_IFLNK 元数据，绝不因越界目标拦截拒绝（保障 ls -la、stat 与 rm 正常执行；越界软链 EACCES/ELOOP 拦截严格收口至 readlink 与路径解析）；RemoveXattr 缺失属性经 ErrXattrNotFound 统一映射 ENODATA（macOS 为 ENOATTR）；不触发文件内容字节读取。 | ENOENT、ENOTDIR、EISDIR、ENODATA、EIO |
| **create / mkdir / unlink / rmdir / rename / link** | 全部目录结构变更同步落达 control 保持命名空间原子一致；非空目录 rmdir 失败；支持同挂载内原子 rename 与硬链接。 | EEXIST、ENOENT、ENOTEMPTY、EXDEV、EROFS、ENOSPC |
| **open-unlinked 句柄** | 仅当已打开文件经 unlink 或 rename 覆盖后 nlink == 0（真正无路径孤儿）时，既得描述符在最后一个 fd 关闭前转入独立于 Volume.Quota 的客户端本机非持久暂存区（0 回写 control、不污染 Commit）；当 nlink >= 1（仍有存活硬链接）时，后续读写、截断与属性修改经 control.ReadInode / WriteInode / TruncateInode / SetAttrInode / StatInode(sessionID, inode, ...) 同步回写更新该共享 inode，确保剩余硬链接实时可见并正常进入 Commit。 | ENOSPC（本机暂存满）、EBADF |
| **symlink / readlink** | symlink 原样向 control 存储目标字符串；对所有普通客户端挂载（含 --subpath 与整卷挂载，Sandbox 客户端自带独立根命名空间不受影响），readlink 与路径解析交给客户端 OS 内核前由客户端 mount 统一防逃逸处理：未越出当前挂载边界的相对软链原样返回；指向当前挂载边界内的卷内绝对软链动态转为等效相对路径返回（不篡改服务端原值）；越出当前挂载边界的相对/绝对软链直接拦截拒绝，严禁逃逸至客户端本机文件系统。 | EEXIST、ENOENT、EROFS、ENOSPC、EACCES、ELOOP |
| **mkfifo / Unix socket / mknod** | 可写挂载允许创建与使用命名管道（FIFO）与 Unix 域套接字，严格仅存活于本机非持久运行期，绝不写入 control 或进入 Commit；块/字符设备节点 mknod 拒绝。 | EPERM / ENOSYS（设备节点）、EROFS |
| **statfs** | 通过 control.GetVolume 获取逻辑卷 Quota、UsedBytes 与 UsedEntries，计算并返回文件系统总容量、剩余空间与条目配额。 | ESTALE、EIO |
| **fsync / fdatasync** | 将客户端本机脏页与在途同步请求全部刷达 control 后返回 0；明确保障**客户端崩溃与服务端进程重启 0 丢数据**（服务端整机硬断电安全依赖服务端 OS 刷盘或显式 bowl commit）。 | EIO、ESTALE |
| **mmap** | 支持只读、MAP_PRIVATE 与可写 MAP_SHARED 映射，与直接文件读写保持单挂载一致视图；针对 MAP_SHARED 停留在客户端 OS 页缓存的脏页，bowl commit 前通过 BeginCommitFlush 刷清并短暂写停顿，消除脏页漏提。 | EACCES、EROFS、ENOMEM、EIO |
| **flock / fcntl 文件锁** | 由本机挂载代理在单挂载实例内局部仲裁并发进程锁，不跨独立挂载代理同步（单分支单写端互斥已由 control 保障）。 | EAGAIN、EDEADLK、EINVAL |
| **挂载安全与恢复属性** | 强制以 nosuid、nodev 属性挂载；Attach 规范化父目录真实路径（允许 /tmp 等标准祖先软链）、严格拒绝末级自身为软链并强制校验空目录，基于无跟随句柄/规范路径挂载封死替换竞争；Attach 与 Detach(force=true) 自动清理陈旧 ENOTCONN 挂点；失联原地进入 Fail-Closed STALE 态绝不自卸载。 | ErrMountPathInvalid、ErrMountPathNotEmpty、ErrMountBusy、EIO、ESTALE |

## 3. 生命周期与核心红线

**生命周期**: UNMOUNTED ─Attach（规范化父路径、拒末级软链、验空目录并申租约）→ ACTIVE ─RenewSession / Invalidate + AckBranchHead / BeginCommitFlush→ ACTIVE ─租约到期 / 服务端重启 / 被强踢→ STALE（Fail-Closed 返回 EIO/ESTALE，绝不自卸载）─Detach（联网，归档 CLOSED）→ UNMOUNTED

- **MOUNT-INV-1（安全空目录挂载与失联 Fail-Closed）**: Attach 规范化父路径、拒绝末级软链与非空目录，任一步失败原子回滚已申请的 control 会话而不留僵尸写锁；命中 ErrSessionExpired 或 ErrSessionNotFound 后原地转入 STALE 隔离态（所有读写稳定返回 EIO/ESTALE），绝不自动卸载导致写穿客户端本地盘。
- **MOUNT-INV-2（Open-Unlinked 精准隔离、软链防逃逸与瞬态特殊文件边界）**: 仅当已打开文件 nlink == 0 时转入本机非持久暂存区（nlink >= 1 继续同步回写 control），FIFO 与 Unix 套接字仅存本机运行期，均绝不污染 Commit；所有普通客户端挂载统一拦截越界软链（EACCES/ELOOP）并将界内绝对软链动态转为相对路径，绝不逃逸至客户端本机文件系统。
- **MOUNT-INV-3（预提交刷脏停顿、fsync 边界与显式分支头快照确认）**: v1 sync 模式下 fsync 保障客户端崩溃与服务端进程重启零丢数据，且 bowl commit 前必经 BeginCommitFlush/EndCommitFlush 刷清客户端 OS/MAP_SHARED 脏页并短暂停顿新写；分支头快照变化时必先完成本地缓存失效再调用 control.AckBranchHead 对齐最新分支头快照。
