# sandbox

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 提供与具体虚拟化或隔离后端解耦的单机纯 Guest 沙箱计算运行引擎——基于逻辑卷根分支（RootVolumeID / RootBranch）及可选多卷附加挂载（Mounts，支持创建期声明与运行期/离线期由外部驱动的动态热挂载 AttachMount 与热卸载 DetachMount，变更持久化至 Mounts）启动统一内置保活 Init 的隔离根环境，持久路径写入直接透传至目标 volume 分支工作区（无独立离线缓冲、停机/热提交零批量回写）；在沙箱独立 ResourceLimits（EphemeralBytes / EphemeralEntries）下就地硬限额计量非持久化 /tmp 与 /var/tmp 瞬态用量（零跨层耦合 Volume.Quota，停机自动清空）；支持按路径段边界合法嵌套挂载与由外部控制面驱动的只读分支挂载缓存失效刷新（RefreshReadMount）；经 egress 绑定与运行期热重载不可绕过网络隔离与安全代理（UpdateNetwork），并在启动期将客体根卷原有系统 CA 与代理根 CA 片段合并为瞬态只读组合信任包覆挂并注入环境变量（绝不污染持久卷）；提供传输无关流式命令执行（含交互 PTY 与受托管后台进程生命周期）、传输无关流式文件树拷贝（CopyTo / CopyFrom，覆盖运行态 Guest 视图与停机/异常态持久化卷离线视图）、不停机热提交及停机态离线提交（Commit），以及退出诊断持久化与退出事件通知（WatchExit）。
- **Does Not Own**: 底层不可变对象、文件层叠加、Git 版本图谱与 OCI 镜像解析（默认 ExecDefaults 由 control 从 volume.ImageConfig 的 Env/WorkDir/User 合并注入，严禁绕过 volume 访问下层模块）；自定义 PID 1 Entrypoint/Cmd 容器运行模式（统一由保活 Init + Exec 承接）；网络出站策略引擎、宿主机凭证目录与出站审计实现（统一委托 egress）；沙箱内 Bowl control 控制面通道、宿主机挂载代理与 Bowl CLI（沙箱内仅运行纯 Guest 负载，严禁暴露任何控制面通道，全部执行、热挂载、拷贝、策略更新与提交均由外部发起）；分支级写会话互斥租约仲裁与在用防删卷校验（由 control 统一持有并释放）；虚拟机内存休眠/检查点快照、多节点集群调度、跨机热迁移与外部公网入站网关；宿主机 POSIX 挂载代理（由 mount 负责）。
- **Allowed Dependencies**: volume（读取基准快照与卷信息、透传持久路径读写，以及委托 volume.Commit 推进不可变版本）、egress（创建期静态校验网络与凭证策略、运行期原子绑定/热重载/解绑隔离网络，以及获取瞬态代理根 CA 片段与占位符环境变量）。

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露具体虚拟化引擎、磁盘镜像格式、叠加驱动、归档编码格式、网络传输通道或进程内流句柄细节。直接复用 volume 暴露的 Ref、CommitInfo，以及 egress 暴露的 NetworkMode 与 EgressPolicy。*

### Shared Core Types

*ResourceLimits 声明沙箱计算上限、/dev/shm 内存上限与独立的 /tmp 及 /var/tmp 瞬态磁盘配额（EphemeralBytes 默认 1GiB、EphemeralEntries 默认 100000，与 Volume.Quota 完全解耦）；NetworkSpec 与 NetworkPatch 声明沙箱离线/受控出站策略及服务端原子更新补丁；ExecDefaults 仅持久化声明从根卷 ImageConfig 与用户配置合并的默认执行环境（绝不含运行期瞬态 Egress 占位符与 CA 变量）；VolumeMount 声明沙箱内附加的只读或可写逻辑卷挂载（允许按路径段边界合法嵌套，只读挂载记录当前已收敛的不可变提交快照 ResolvedCommit）；SandboxSpec 为纯保活沙箱规格；SandboxInfo 跟踪根卷、托管根卷标记、附加挂载、网络规格、默认执行环境、启动/头提交锚点、独立 /tmp 瞬态用量及最近一次启动与退出诊断状态（持久化保存）。*

```go
type SandboxState string // "CREATED" | "RUNNING" | "PAUSED" | "STOPPED" | "DESTROYED" | "ERROR"

type NetworkSpec struct {
    Mode   NetworkMode   // empty defaults to "none"
    Policy *EgressPolicy // nil when Mode == "none"; empty Policy under "egress" is strict Default-Deny
}

type NetworkPatch struct {
    Mode                     *NetworkMode  // optional: offline mode transition ("none" clears Policy to nil; running returns ErrSandboxRunning)
    ReplacePolicy            *EgressPolicy // optional: full policy replacement (mutually exclusive with incremental fields and Mode=="none")
    AddAllowDomains          []string      // append allow HTTPS 443 domain rule(s)
    RemoveAllowDomains       []string      // prune exact domain(s) from matching allow rules (drops empty rules; rejects if referenced by SecretBinding)
    AddDenyDomains           []string      // append high-priority deny domain rule(s)
    RemoveDenyDomains        []string      // prune exact domain(s) from matching deny rules (drops empty rules)
    AddPassthroughDomains    []string      // append TLS passthrough domain(s)
    RemovePassthroughDomains []string      // remove TLS passthrough domain(s)
    RemoveSecrets            []string      // unbind secret binding(s) by SecretRef
}

type ResourceLimits struct {
    VCPUs            uint32
    MemoryBytes      uint64
    ShmBytes         uint64 // optional cap for /dev/shm within MemoryBytes; 0 defaults to min(64MiB, MemoryBytes/4)
    EphemeralBytes   uint64 // independent /tmp & /var/tmp cap (decoupled from Volume.Quota); 0 defaults to 1GiB
    EphemeralEntries uint64 // independent /tmp & /var/tmp entry cap; 0 defaults to 100000
}

type ExecDefaults struct {
    Env     []string // persisted image/user default env vars only (never stores transient egress placeholders or runtime CA paths)
    WorkDir string
    User    string
}

type VolumeMount struct {
    MountPath      string // normalized absolute target path inside sandbox (e.g. "/workspace" or nested "/workspace/data")
    VolumeID       string
    Ref            Ref    // writable mount requires Ref.Kind == "branch"; readOnly accepts branch or commit
    Subpath        string // normalized path inside volume; "/" means full root
    ReadOnly       bool   // implicit true when Ref.Kind == "commit"
    ResolvedCommit string // output-only: pinned immutable CommitID for read-only mounts (refreshed via RefreshReadMount)
}

type SandboxSpec struct {
    SandboxID       string
    RootVolumeID    string
    RootBranch      string        // writable root branch (managed derived root volume or direct persistent volume)
    RootOwned       bool          // true when RootVolumeID was zero-copy derived for this sandbox (auto-deleted on Destroy)
    Mounts          []VolumeMount // optional secondary volume mounts (path-segment nesting allowed; duplicate MountPath or duplicate RW (VolumeID, Branch) forbidden)
    ExecDefaults    ExecDefaults  // default env/workdir/user for Exec (built-in keep-alive init always runs as PID 1)
    Resources       ResourceLimits
    Network         NetworkSpec
}

type SandboxInfo struct {
    SandboxID        string
    RootVolumeID     string
    RootBranch       string
    RootOwned        bool
    Mounts           []VolumeMount
    BootCommitID     string // immutable commit snapshot on RootBranch this run booted from
    HeadCommitID     string // latest committed commit on RootBranch (advances on root Commit)
    Resources        ResourceLimits
    Network          NetworkSpec
    ExecDefaults     ExecDefaults
    EphemeralBytes   uint64 // live /tmp and /var/tmp bytes metered against Resources.EphemeralBytes
    EphemeralEntries uint64 // live /tmp and /var/tmp entries metered against Resources.EphemeralEntries
    State            SandboxState
    CreatedAt        time.Time
    UpdatedAt        time.Time
    StartedAt        *time.Time // latest transition into RUNNING; nil when CREATED
    ExitedAt         *time.Time // latest transition into STOPPED or ERROR; nil while CREATED/RUNNING/PAUSED
    ExitReason       string     // "" | "stopped" | "killed" | "oom_killed" | "guest_crashed" | "host_restarted"
    ExitCode         *int       // underlying exit status on STOPPED/ERROR; nil when never exited or currently running
}
```

### Intention 1：沙箱生命周期、动态热挂载、目录归属与退出事件（Sandbox Lifecycle, Dynamic Mounts & Exit Watch）

*创建、启停、暂停恢复、销毁纯保活 Guest 隔离沙箱实例，支持由外部驱动运行期或离线期动态热挂载/热卸载附加逻辑卷（持久化至 Mounts）以及网络策略持久化更新与运行期热重载，在直通 volume 持久化边界下明确目录归属、合并瞬态 CA 零污染注入、优雅停机超时与退出诊断持久化。*

```go
type ExitEvent struct {
    SandboxID  string
    FinalState SandboxState // "STOPPED" | "ERROR"
    ExitCode   int
    Reason     string       // "stopped" | "killed" | "oom_killed" | "guest_crashed" | "host_restarted"
    OccurredAt time.Time
}

type SandboxLifecycle interface {
    Create(spec SandboxSpec) (SandboxInfo, error)
    Start(sandboxID string) (SandboxInfo, error)
    Pause(sandboxID string) (SandboxInfo, error)
    Resume(sandboxID string) (SandboxInfo, error)
    Stop(sandboxID string, timeout time.Duration, force bool) (SandboxInfo, error)
    Destroy(sandboxID string) error
    AttachMount(sandboxID string, mount VolumeMount) (SandboxInfo, error)
    DetachMount(sandboxID, mountPath string, force bool) (SandboxInfo, error)
    RefreshReadMount(sandboxID, mountPath, commitID string) error
    UpdateNetwork(sandboxID string, patch NetworkPatch) (SandboxInfo, error)
    GetSandbox(sandboxID string) (SandboxInfo, error)
    ListSandboxes(volumeID string, state *SandboxState, secretRef, cursor string, limit uint32) (items []SandboxInfo, nextCursor string, err error)
    WatchExit(sandboxID string) (ExitEvent, error)
}
```

- **Create / Start 与纯保活 Guest 运行模型**: Create 校验 spec（VCPUs > 0、MemoryBytes > 0、ShmBytes <= MemoryBytes、补齐零值 EphemeralBytes=1GiB / EphemeralEntries=100000，校验目标根卷分支及全部 Mounts 有效、不覆盖系统/瞬态禁区路径、无重复 MountPath（允许按路径段边界合法嵌套）且同沙箱内不存在重复的可写 (VolumeID, Branch)（含根卷，违者提前返回 ErrInvalidInput），Ref.Kind=="commit" 自动隐含 ReadOnly=true），并调用 egress.ValidatePolicy(spec.Network.Mode, spec.Network.Policy) 校验网络策略与 SecretRef 存在性后登记实例进入 CREATED 态（StartedAt/ExitedAt/ExitCode 为 nil，ExitReason 为空）。Start 先调用 egress.Bind(sandboxID, spec.Network.Mode, spec.Network.Policy) 获取 NetAttachment（任一步失败原子回滚已绑定网络），按路径深度从浅到深将根卷 / 与全部 Mounts（支持合法嵌套挂载）以直通方式映射至隔离根环境，并将各只读挂载当前锁定的不可变提交记录于 VolumeMount.ResolvedCommit；当 Mode=="egress" 且 NetAttachment.TrustBundle 非空时，由 sandbox 在启动期读取客体根卷原有系统 CA 信任包并与代理根 CA 片段合并为瞬态只读组合信任包（绝不写入持久化 volume），在运行态内存中独立持有本次 NetAttachment.EnvOverrides 拟真占位符及 6 个瞬态 CA 环境变量（SSL_CERT_FILE、CURL_CA_BUNDLE、REQUESTS_CA_BUNDLE、CARGO_HTTP_CAINFO、GIT_SSL_CAINFO 指向该合并包，NODE_EXTRA_CA_CERTS 指向代理 CA 片段；绝不写入持久化 ExecDefaults.Env），确保 PassthroughDomains 公网证书与镜像自带自定义 CA 均可正常通过校验；固定运行内置保活 Init 且绝不向沙箱内暴露任何 Bowl control 通道、mount 代理或 Bowl CLI；记录 RootBranch 当前 HeadCommitID 为 BootCommitID、刷新 StartedAt 并清空 ExitedAt/ExitCode/ExitReason 后进入 RUNNING 态；重启已 STOPPED/ERROR 沙箱时自动以最新 HeadCommitID、持久化工作区、持久化 Mounts 与最新持久化 Network 重启。**Errors**: ErrAlreadyExists, ErrSandboxNotFound, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrSecretNotFound, ErrPolicyInvalid, ErrInvalidState, ErrQuotaExceeded, ErrResourceExhausted, ErrInvalidInput。
- **动态热挂载与热卸载（AttachMount / DetachMount）**: AttachMount 校验目标挂载卷、引用与子路径有效，且 MountPath 为规范化绝对路径、严禁命中系统/瞬态禁区（/、/tmp、/var/tmp、/run、/dev、/proc、/sys）、不与现有 Mounts 重复同一 MountPath（允许按路径段边界合法嵌套，否则返回 ErrMountPathInUse）且不与本沙箱已有可写挂载（含根卷）重复同一 (VolumeID, Branch)（否则返回 ErrInvalidInput）；在 RUNNING 或 PAUSED 态立即动态挂入沙箱命名空间（零重启实时生效，挂载点支架绝不污染根卷持久工作区），在 CREATED / STOPPED / ERROR 态更新持久化挂载表；两种情形均持久化写入 SandboxInfo.Mounts（直至显式 DetachMount 前，后续 Stop/Start 自动续挂）。DetachMount 严禁卸载根卷 /（返回 ErrInvalidInput）；在 RUNNING 或 PAUSED 态从沙箱命名空间卸载目标挂载（存在进程占用或该路径下仍有活跃子嵌套挂点且 force=false 返回 ErrMountBusy；force=true 强制分离并完整保留已直通落入 volume 的持久写入，且不留空目录污染根卷），同时从持久化 SandboxInfo.Mounts 移除该项。**Errors**: ErrSandboxNotFound, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrMountNotFound, ErrMountPathInUse, ErrMountBusy, ErrInvalidState, ErrInvalidInput。
- **网络策略更新与运行期热重载（UpdateNetwork）与凭证引用筛选（ListSandboxes）**: UpdateNetwork(sandboxID, patch) 在服务端单事务原子读取当前持久化 NetworkSpec 并应用 NetworkPatch（消除并发读改写丢规则竞争）：全空补丁、ReplacePolicy 与任意增量字段（Add*/Remove*）混传、或 Mode=="none" 与 ReplacePolicy/增量字段混传均返回 ErrInvalidInput；Mode 设为 "none" 时自动将 Policy 置 nil；增量 RemoveAllowDomains / RemoveDenyDomains 从对应方向规则的 Domains 中精准剔除匹配域名，规则 Domains 为空时自动移除该规则，若仍有 SecretBinding 引用被移除域则原子拒绝并返回 ErrPolicyInvalid；合并后的目标规格须先通过 egress.ValidatePolicy 静态校验（含全部 SecretRef 存在性）。当沙箱处于 CREATED / STOPPED / ERROR 态时，直接原子写入持久化 SandboxInfo.Network（支持全量/增量修改及 none <-> egress 模式切换，含切 "egress" 一步组合 ReplacePolicy 或增量 Add* 字段，待下次 Start 生效）；当沙箱处于 RUNNING / PAUSED 态时，若切换 NetworkMode（none <-> egress）拒绝并返回 ErrSandboxRunning（须先 Stop 后切换），保持 Mode=="egress" 时调用 egress.ReloadPolicy(sandboxID, nextPolicy) 不重启原子热重载 L7 规则、PassthroughDomains、限额与凭证绑定（对后续新建出站连接即时生效），同步更新持久化 SandboxInfo.Network 并整体替换运行态内存中的 Egress 占位符注入集（绝不污染持久化 ExecDefaults.Env，已解绑旧占位符立即清除、新占位符对后续新发起的 Exec 生效，不改写更新前已启动进程的 environ）。ListSandboxes 支持按 volumeID、state 及 secretRef（精确匹配持久化 Network.Policy.Secrets 中引用目标凭证名的沙箱）组合过滤。**Errors**: ErrSandboxNotFound, ErrSandboxRunning, ErrSecretNotFound, ErrPolicyInvalid, ErrInvalidState, ErrInvalidInput。
- **目录持久化、配额计量与网络隔离边界**: （1）持久挂载路径（/ 及可写 Mounts，排除下列临时/虚拟目录）：读写直接透传至对应 volume 分支工作区，实时受各自 Volume.Quota（MaxBytes + MaxEntries）与动态 UpdateQuota 约束；（2）瞬态临时目录（/tmp、/var/tmp）：隔离非持久化存储，不进入 Commit 且于 Stop、Destroy 或重启时自动清空；运行期由 sandbox 就地按 ResourceLimits.EphemeralBytes（默认 1GiB）与 ResourceLimits.EphemeralEntries（默认 100000）硬限额计量（超限原子返回 ENOSPC / ErrQuotaExceeded，与 Volume.Quota 完全解耦、零跨沙箱配额串扰），停止或销毁时就地清空归零；（3）有界非持久系统目录与瞬态只读注入视图（/run、/dev/shm、/proc、/sys、/dev 及瞬态 CA 信任包与动态挂载支架）：全部受限于沙箱 MemoryBytes 预算（其中 /dev/shm 受 ResourceLimits.ShmBytes 精确硬上限约束，不消耗 Volume.Quota），绝不持久化或进入 Commit，停机自动清空；（4）网络隔离与出站安全代理完全委托 egress 强制执行，且沙箱内绝无 control 通道。
- **Pause / Resume / Stop / Destroy / WatchExit**: Pause 与 Resume 挂起或恢复沙箱内全部计算进程并保留运行状态。Stop(sandboxID, timeout, force) 支持优雅超时与幂等停机：对已处于 STOPPED 或 ERROR 态的沙箱幂等返回当前 SandboxInfo 且保留原 State 与 ExitReason（绝不抹除 ERROR 故障诊断）；对 CREATED 态返回 ErrInvalidState；对 RUNNING/PAUSED 态，当 force=false 且 timeout > 0（调用方默认 10s）时，先将 Guest 内所有可写挂载点的 OS 页缓存脏页刷达持久化 Upper 并触发有序停机（成功落为 State="STOPPED"、ExitReason="stopped"、ExitCode=0），若到期未退出则自动升级强杀并记 ExitReason="killed"；当 force=true 或 timeout <= 0 时立即强杀（ExitReason="killed"）；两者均保留已落达 volume 持久化工作区的写入（不自动提交、保持分支 Dirty 状态）、调用 egress.Unbind(sandboxID) 解绑网络并彻底丢弃运行态内存 Egress 占位符与瞬态 CA 注入变量（持久化 ExecDefaults.Env 保持纯净）、清空 /tmp 与受托管后台进程表/日志、将沙箱自身 EphemeralBytes/EphemeralEntries 清零并持久化 ExitedAt/ExitReason/ExitCode。Destroy 要求处于 CREATED、STOPPED 或 ERROR 态（运行中返回 ErrSandboxRunning），彻底清理实例元数据与残留状态且不影响 volume 已有分支与提交。WatchExit 阻塞等待运行中或暂停中的沙箱到达终态（STOPPED 或 ERROR）并返回 ExitEvent（到达终态前同步完成 egress.Unbind 并丢弃运行态内存 Egress/CA 注入变量、清空 /tmp 瞬态用量归零与 SandboxInfo 退出诊断持久化），供 control 立即回收会话。ListSandboxes 按 volumeID 过滤时同时匹配 RootVolumeID 与 Mounts 中的卷。**Errors**: ErrSandboxNotFound, ErrInvalidState, ErrSandboxRunning, ErrInvalidInput。

### Intention 2：传输无关流式命令执行、受托管后台进程与流式文件树拷贝（Runtime Exec, Managed Background & Streaming Copy）

*在运行中沙箱内提供同步/交互 PTY/后台托管命令执行，并统一以传输无关的流式文件树接口（CopyTo / CopyFrom）覆盖运行态（经 Guest 视图）与停机/异常态（经持久化挂载表）的文件与目录拷贝。*

```go
type StreamKind string  // "stdout" | "stderr"
type EntryKind string   // "file" | "dir" | "symlink"
type ExecState string   // "RUNNING" | "EXITED"

type ExecRequest struct {
    Cmd         []string
    Env         []string      // highest precedence: persisted ExecDefaults.Env < runtime egress/CA env overlay < ExecRequest.Env
    WorkDir     string        // empty inherits SandboxSpec.ExecDefaults.WorkDir
    User        string        // empty inherits SandboxSpec.ExecDefaults.User
    AttachStdin bool          // false closes stdin immediately to prevent non-TTY hangs
    TTY         bool          // allocate interactive PTY when true
    Cols        uint16        // initial PTY columns when TTY == true
    Rows        uint16        // initial PTY rows when TTY == true
    Detach      bool          // start as managed background process and return immediately
    Timeout     time.Duration // 0 means no timeout
}

type ExecChunk struct {
    Stream StreamKind
    Data   []byte
}

type ExecResult struct {
    ExecID   string // stable ID across sync and detached executions
    PID      int    // process PID inside sandbox
    ExitCode int    // 0 or 1..255 (128+sig when terminated by signal)
    Exited   bool   // true on normal exit; false when killed by signal or timeout
    TimedOut bool   // true when terminated by ExecRequest.Timeout
    Status   string // e.g. "exited" | "signal:killed" | "timed_out"
    Error    string // optional human-readable termination detail
}

type ExecInfo struct {
    ExecID    string
    PID       int
    Cmd       []string
    State     ExecState
    StartedAt time.Time
    ExitedAt  *time.Time
    Result    *ExecResult // populated once State == "EXITED"
}

type ExecLogOptions struct {
    Follow bool
    Tail   uint32     // 0 means all retained entries
    Since  *time.Time // optional lower timestamp bound
}

type ExecLogEntry struct {
    Timestamp time.Time
    Stream    StreamKind
    Data      []byte
}

type ExecSession interface {
    Info() ExecInfo
    WriteStdin(data []byte) error
    CloseStdin() error
    Resize(cols, rows uint16) error
    ReadOutput() (chunk ExecChunk, eof bool, err error)
    Wait() (ExecResult, error)
    Kill(signal string) error
}

type FileTreeEntry struct {
    RelPath       string    // normalized relative path inside transfer root
    Kind          EntryKind // "file" | "dir" | "symlink"
    Mode          uint32    // POSIX permission bits (e.g. 0755)
    ModTime       time.Time
    Size          uint64    // exact byte length for Kind == "file"
    SymlinkTarget string    // literal target for Kind == "symlink"
    Content       io.Reader // streaming file payload for Kind == "file"
}

type FileTreeStream interface {
    Next() (FileTreeEntry, bool, error)
    Close() error
}

type CopyOptions struct {
    FollowSymlinks bool // false preserves symlinks literally (default)
}

type CopyResult struct {
    CopiedBytes   uint64
    CopiedEntries uint64
}

type SandboxRuntime interface {
    Exec(sandboxID string, req ExecRequest) (ExecSession, error)
    ListExecs(sandboxID string) ([]ExecInfo, error)
    ReadExecLogs(sandboxID, execID string, opts ExecLogOptions) ([]ExecLogEntry, error)
    WaitExec(sandboxID, execID string, timeout time.Duration) (ExecResult, error)
    KillExec(sandboxID, execID, signal string) error
    CopyTo(sandboxID, dstPath string, src FileTreeStream, opts CopyOptions) (CopyResult, error)
    CopyFrom(sandboxID, srcPath string, opts CopyOptions) (FileTreeStream, error)
}
```

- **Exec（同步、交互 PTY 与后台托管执行）**: 仅在 RUNNING 态允许启动命令，启动进程时按「持久化 ExecDefaults.Env < 运行态内存 Egress 占位符与 6 个瞬态 CA 变量 < ExecRequest.Env」优先级动态叠加环境变量（严格区分启动前语义错误与进程终态：命令找不到返回 ErrCommandNotFound，不可执行返回 ErrCommandNotExecutable；一旦进程成功启动，无论退出码是否为 0 均正常返回 ExecResult 而非控制面错误）。同步模式通过 WriteStdin / CloseStdin / Resize / ReadOutput / Wait / Kill 驱动；Detach=true 时在沙箱内脱钩启动并登记至该沙箱受托管进程表，立即返回可用 Info() 读取的 ExecSession，后台进程持续以带时间戳与流区分的有界日志缓冲保留 stdout/stderr，直至沙箱 Stop 或 Destroy 时统一清理。**Errors**: ErrSandboxNotFound, ErrSandboxNotRunning, ErrCommandNotFound, ErrCommandNotExecutable, ErrInvalidInput。
- **受托管后台进程查询与控制（ListExecs / ReadExecLogs / WaitExec / KillExec）**: 仅在 RUNNING 态面向该沙箱受托管后台进程表生效；ListExecs 返回全部 RUNNING 与保留期内的 EXITED 进程摘要；ReadExecLogs 支持 Follow/Tail/Since 拉取有界日志（进程结束后在沙箱 Stop/Destroy 前仍可读）；WaitExec 在目标已结束时立即返回持久化 ExecResult（防竞态），运行中则阻塞至结束或超时；KillExec 向目标进程投递信号（默认 SIGTERM）。**Errors**: ErrSandboxNotFound, ErrSandboxNotRunning, ErrExecNotFound, ErrTimeout, ErrInvalidInput。
- **流式文件树拷贝（CopyTo / CopyFrom）**: 传输无关的单次流式文件/目录树拷贝接口，支持 RUNNING 态与 STOPPED/ERROR 态，**明确禁止 PAUSED 态**（Guest 已冻结，返回 ErrInvalidState）。RUNNING 态经 Guest 视图打包/解包（天然保障与 Guest 页缓存强一致并覆盖 RootFS、动态 Mounts 与 /tmp）；STOPPED/ERROR 态按持久化 Mounts 路由至底层 volume 持久化工作区执行离线打包/解包（不含已清空 /tmp，访问 /tmp 返回 ErrPathNotFound）。CopyTo 覆写已有文件必须经同目录临时文件落盘后原子替换（零尾部旧字节残留，中途配额不足或断连不损毁原文件）、保留权限/mtime/空目录/软链，目标为已有软链时默认替换软链本身而不跟随写穿，禁止目录覆写普通文件；双向路径严格按沙箱根钳位并默认按字面保留软链（严禁越界逃逸，只读挂载写入返回 ErrReadOnly，受各自 Volume.Quota 或 /tmp 瞬态配额约束）。**Errors**: ErrSandboxNotFound, ErrInvalidState, ErrPathNotFound, ErrNotDirectory, ErrIsDirectory, ErrPathEscaped, ErrReadOnly, ErrQuotaExceeded, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 3：不停机热提交与停机态离线提交（Targeted Hot & Offline Commit）

*按目标挂载路径将指定可写逻辑卷的持久变更原子固化为不可变提交——支持运行期不停机热提交及停机/异常态离线提交。*

```go
type SandboxCommitter interface {
    Commit(sandboxID, targetPath string, annotations map[string]string) (CommitInfo, error)
}
```

- **Commit**: 允许在 RUNNING、PAUSED、STOPPED 或 ERROR 态调用（CREATED 态返回 ErrInvalidState）；targetPath 为空或 "/" 时默认目标为 RootFS（RootVolumeID / RootBranch），否则精确匹配 Mounts 中的可写挂载路径（命中只读挂载返回 ErrReadOnly，未命中返回 ErrMountNotFound）。在 RUNNING/PAUSED 态下先将 Guest 内目标挂载点的 OS 页缓存脏页刷达宿主机、短暂停顿目标挂载的在途写入并补刷残余脏页以保证强时点一致，随后委托 volume.Commit 产出不可变 CommitInfo 并立即放行（/tmp、/var/tmp 与虚拟目录从未进入 volume，自动排除且运行期 /tmp 不清空）；在 STOPPED/ERROR 态下经持久化 Mounts 直接委托 volume.Commit 离线封存持久化工作区（由 control 提前完成分支写锁栅栏校验）。提交 RootFS 时同步推进 SandboxInfo.HeadCommitID 且不改变沙箱当前 State 或退出诊断字段。若目标分支无持久净变更返回 ErrEmptyUpper。**Errors**: ErrSandboxNotFound, ErrInvalidState, ErrMountNotFound, ErrReadOnly, ErrEmptyUpper, ErrLocalCapacityExhausted, ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 未创建 ─Create→ CREATED ─Start（绑定 egress 与瞬态 CA、内置保活 Init）→ RUNNING ⇄Pause/Resume⇄ PAUSED（禁止 cp/exec）─Stop（先 syncfs 优雅停机/超时强杀，解绑 egress、清 /tmp 与后台进程表，持久化退出诊断）或异常退出→ STOPPED / ERROR（支持离线 cp 与 commit --sandbox）─Start（重基最新 HeadCommit 与持久化工作区）→ RUNNING / ─Destroy→ DESTROYED

- **SBX-INV-1（绝对 OS、文件系统与控制面隔离边界）**: 沙箱内仅运行受隔离的纯 Guest 负载，命令执行与流式文件树拷贝严格隔离在沙箱独立 OS 与挂载命名空间内，绝不逃逸至宿主机文件系统或其他沙箱，且绝不向沙箱内暴露任何 Bowl control 通道、宿主机挂载代理或 Bowl CLI（网络出站与零暴露凭证红线由底层 egress 模块 EGRESS-INV-1..2 强制守护）。
- **SBX-INV-2（持久直通、独立瞬态配额与零卷污染）**: 持久路径写入直接透传至目标 volume 分支工作区而不经独立回写层；/tmp 与 /var/tmp 受每沙箱独立的 ResourceLimits.EphemeralBytes / EphemeralEntries 硬上限就地约束（绝不跨层记入 Volume.Quota，防止写爆宿主机盘与跨沙箱饥饿）；/tmp、运行时瞬态只读 CA 信任视图、受托管后台进程日志与动态挂载点支架均绝不进入 Commit 且于 Stop/Destroy 自动清空归零。
- **SBX-INV-3（刷脏一致提交与优雅停机一致边界）**: 运行期 Commit 与优雅 Stop 均先刷清 Guest 内目标挂载点 OS 页缓存脏页达宿主机持久化工作区，热提交期间短暂停顿在途写入并补刷残余脏页后原子封存并立即放行，绝不终止运行中沙箱进程或清空运行期 /tmp；STOPPED/ERROR 态离线拷贝与提交严格基于持久化工作区且不重启沙箱。
