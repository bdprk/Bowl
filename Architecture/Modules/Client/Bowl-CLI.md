# Bowl CLI

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · Happy Paths: [Happy Paths](../../Happy-Paths/README.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Dependencies

- **Owns**: 作为面向人类与外部编排 Agent、运行于沙箱外部（宿主机侧）的无状态短命纯非交互式命令行入口（bowl），将 control 提供的逻辑卷与配额、Git 版本控制（含原地 merge/reset、按路径冲突裁决、内容级 diff -p 与 show 直读及 reflog 流水账）、完整 OCI 镜像生命周期、跨模块协调 GC、纯 Guest 多卷沙箱运行/动态热挂载/文件拷贝/外部热提交/出站审计查询、宿主机逻辑凭证目录管理、持久化挂载与全局会话查询（含 STALE 与 LastErr）及就近 cwd 上下文解析，以及客户端每挂点独立 mount 进程提供的 sync 挂载启停、原地切分支（Switch）、预提交/原地演进刷脏写停顿与缓存失效封装为一致的原生 CLI 命令面；提供严格 stdout/stderr 分离、三层输出模式（TTY 人类视图、非 TTY 无表头 ANSI-free TSV 管道视图、-q 主键 ID 流与 --json 确定性 camelCase JSON）、变参批量与 stdin - 消费、稳定退出码与 Unix 信号语义，以及 bowl sandbox exec 客体退出码透传。
- **Does Not Own**: 沙箱 Guest 内部命令入口（沙箱内严禁内置 Bowl CLI 或暴露 control 通道，一切操作均由外部宿主机发起）；任何后端状态持久化、存储引擎内核、配额校验、租约仲裁、网络出站策略代理或沙箱隔离运行（均委托 control）；客户端全局常驻挂载守护进程（客户端零中心代理；每挂点独立挂载进程、OS 挂载驱动与后台续期循环由独立 mount 进程承担）；writeback 客户端写缓冲挂载（v1 仅支持 sync 挂载，writeback 延至 v2）；多租户认证登录流程（v1 依赖宿主机单机受信任控制面，鉴权延至 v2）；交互式 TUI 或图形界面（严禁任何交互式选择菜单或阻塞提示，缺参立即以退出码 2 失败；bowl sandbox exec -t/--tty 仅做 Guest 原始 PTY 字节透传而非 CLI 交互菜单）。
- **Allowed Dependencies**: control（卷与配额、版本演进与 Reflog、无会话 Ref 只读查询、完整镜像生命周期、协调 GC、沙箱编排/动态热挂载/执行/流式文件拷贝/脱敏出站审计、宿主机逻辑凭证目录、持久化挂载/会话列表 ListSessions、就近 cwd 解析 ResolveClientMount 与强踢）、mount（客户端每挂点独立进程启停 Attach/Detach、原地切分支 Switch、预提交/原地演进刷脏写停顿 BeginCommitFlush/EndCommitFlush 与显式缓存失效 Invalidate）。

## 2. Public Interfaces

*按调用方命令意图（Intention Group）组织原生 CLI 命令契约、端点发现、上下文推断、三层输出与 TSV 列规范、camelCase JSON 载荷、批量与信号约定及语义错误，不暴露命令行解析库、网络传输协议或挂载驱动细节。--json 输出直接复用 mount 的 MountAttachment，control 的 SessionMode、SessionKind、SessionInfo、SyncBatchKind、SyncBatchSummary、ImageGCReport、StorageGCReport，egress 的 NetworkMode、EgressPolicy、SecretMeta、AuditEventKind、NetAuditEvent，以及下层已定义的 Platform、ImageRecord、ImageSyncState、Quota、VolumeInfo、Ref、BranchInfo、SubpathMergeSource、CommitInfo、ReflogAction、ReflogEntry、PathChange、MergeConflict、CommitSyncState、LayerSyncFailure、GCReport、NetworkSpec、VolumeMount 与 SandboxInfo（序列化统一采用 camelCase 字段名，空集合一律序列化为 [] 而非 null）。*

### 全局标志、三层输出、TSV 列规范、批量契约与退出码（Global Surface, Output Modes & Exit Codes）

*bowl 运行于客户端/宿主机侧，连接服务端 control（按 --endpoint > 环境变量 BOWL_ENDPOINT > 默认本机 UDS 发现），客户端零全局常驻 mount 守护进程（仅在 mount/umount/commit 刷脏/缓存失效时与目标单挂点 mount 进程交互）。全部全局标志可出现在参数终止符 -- 之前的任意位置；版本命令（Intention 1）未显式指定 --volume/-b 时，统一按规范化工作目录（默认进程 cwd，可用 -C/--cwd 覆盖）经服务端 control.ResolveClientMount(clientID, canonicalCwd) 执行最长前缀就近解析（其他命令组绝不隐式推断 cwd 卷）。所有命令严格非交互执行：缺少必填参数时立即返回退出码 2 并在 stderr 输出可执行用法提示，绝不阻塞等待终端输入。*

```bash
# 全局标志（适用于全部 bowl 子命令，可在 -- 之前任意位置出现）
bowl [--json] [-q|--quiet] [--endpoint <url>] [-C|--cwd <dir>] <command> ...

# 无冲突局部短标志（全 CLI 唯一绑定；--all / --volume / --target / --from / --before / --wait / --dry-run / --include-volumes / --sync-status / --local / --dangling 刻意仅保留长标志）
#   -m/--message（commit / merge）、-b/--branch、-f/--force（变更/强删/强制驱逐命令）与 -f/--follow（仅 sandbox exec logs / sandbox net-log）、-p/--patch（仅 diff）、-n/--limit（分页命令）、
#   -w/--workdir、-e/--env、-u/--user（仅 sandbox create / sandbox exec）、-t/--timeout（sandbox stop）与 -i/--stdin、-t/--tty、-d/--detach（仅 sandbox exec）

# 严格流分离与三层输出模式（按优先级从高到低）
#   stdout 仅输出纯净数据（绝不混入横幅、进度、告警或分页提示）；stderr 输出全部诊断、告警、进度与分页提示
#   1. --json（纯布尔开关；与 -q/--quiet 及 diff -p/--patch 互斥 -> 退出码 2 ErrInvalidInput）：
#        TTY 与管道输出完全一致、无 ANSI 转义；stdout 退出码为 0 时必输出单一合法 camelCase JSON 文档（严禁空输出）；空数组一律输出 []（绝非 null）
#   2. -q/--quiet（TTY 与管道输出完全一致、无表头、无 ANSI 转义）：
#        列表命令每行输出第 1 列未截断主键 ID/路径；创建/变更/查询命令输出主键 ID 或状态（volume create/clone/extract/quota -> volumeID，
#        image pull/inspect/tag -> manifestDigest，sandbox create/run/start/pause/resume/stop/mount/umount/policy update -> sandboxID，mount -> mountPath，
#        secret set/inspect -> name，status/reset -> headCommitID，fork -> newBranch，switch -> branch，merge -> commit.commitID，
#        volume/image sync -> syncBatchID，volume/image sync-status -> STATUS(LOCAL|SYNCING|SYNCED|SYNC_ERROR)，sync ls -> SYNC_BATCH_ID，
#        commit -> 每条非 skipped 成功项的 commitID）；无返回值操作（rm/umount/kick/evict/gc）stdout 为空
#   3. 默认模式（按 stdout 是否连接交互终端自动切换）：
#        TTY 终端   -> 对齐表格或键值摘要、人类可读容量/相对时间，颜色遵循 NO_COLOR（非空）、CLICOLOR=0 与 TERM=dumb；
#                      若 nextCursor 非空，向 stderr 输出分页提示
#        非 TTY 管道 -> 自动降级为纯净、无表头、无 ANSI、单行 \t 分隔 TSV（每条记录 1 行）：
#                      第 1 列固定为未截断主键 ID（与 -q 及首列提取对齐），容量用精确整数字节，时间用 UTC RFC3339，
#                      空标量渲染为 -，文本内 \t/\n/\r 折叠为单空格，自由文本（如 MESSAGE）固定置于末列；
#                      若 nextCursor 非空，向 stderr 输出 truncated: nextCursor=<token>

# 规范非 TTY TSV 列定义（13 类列表与流式查询命令；Col 1 = -q 输出）
#   volume ls       : VOLUME_ID  DEFAULT_BRANCH  USED_BYTES  MAX_BYTES  USED_ENTRIES  CREATED_AT
#   branch ls       : BRANCH  HEAD_COMMIT  STATE(dirty|clean)  UPPER_BYTES  UPPER_ENTRIES  UPDATED_AT
#   image ls        : MANIFEST_DIGEST  REFS(逗号拼接或-)  PLATFORM  SIZE_BYTES  SYNC_STATUS  LOCAL(true|false)  PULLED_AT
#   sync ls         : SYNC_BATCH_ID  KIND  TARGET_ID  STATUS  PENDING_BYTES  FAILED_COUNT  UPDATED_AT
#   sandbox ls      : SANDBOX_ID  STATE  ROOT_VOLUME  ROOT_BRANCH  NETWORK  EPHEMERAL_BYTES  UPDATED_AT
#   sandbox exec ls : EXEC_ID  PID  STATE  EXIT_CODE  STATUS  STARTED_AT  CMD
#   sandbox net-log : EVENT_ID  TIMESTAMP  KIND  DECISION  METHOD  HOST  SNI  PATH  STATUS  RULE  SECRET_INJECTED  REASON
#   secret ls       : NAME  FORMAT_HINT  FINGERPRINT  UPDATED_AT
#   mounts          : MOUNT_PATH  SESSION_ID  VOLUME_ID  REF  MODE(ro|rw)  STATE  LAST_ERR  EXPIRES_AT
#   session ls      : SESSION_ID  KIND  MODE  VOLUME_ID  REF  SUBPATH  MOUNT_PATH  OWNER  STATE  LAST_ERR  EXPIRES_AT
#   log             : COMMIT_ID  CREATED_AT  SYNC_STATUS  PARENTS(逗号拼接或-)  MESSAGE
#   reflog          : NEW_COMMIT  OLD_COMMIT  BRANCH  ACTION  CREATED_AT  MESSAGE
#   diff            : PATH  KIND(added|deleted|modified|meta_changed)  OLD_TYPE  NEW_TYPE

# JSON 结果与两类错误信封规则（Two-Case JSON Error Rule）
#   Case 1（预检失败或单目标命令失败，--json 且退出码非 0 时输出至 stdout）：
#     { "error": { "code": "<ErrName>", "message": "<string>", "conflicts": []MergeConflict } }
#   Case 2（批量/变参命令一旦进入目标执行阶段，无论是否发生部分失败，stdout 始终输出完整数组并附逐项结构化 error，
#           存在任一失败项时以首个失败目标对应的退出码 1/2/3 退出）：
#     CommitResult（bowl commit --json 始终返回 []CommitResult；sandboxID/error 为空时省略）：
#       { "volumeID": "", "branch": "", "sandboxID": "", "mountPath": "", "commitID": "", "skipped": false, "error": { "code": "", "message": "" } }
#     BatchResult（变参批量命令 --json 始终返回 []BatchResult；sandbox 仅 sandbox start/pause/resume/stop 成功项返回；imageRemove 仅 image rm 成功项返回）：
#       { "target": "", "ok": true, "sandbox": SandboxInfo, "imageRemove": RemoveImageResult, "error": { "code": "", "message": "" } }
#     EvictResult（volume evict 与 image evict --json 始终返回 []EvictResult）：
#       { "target": "", "ok": true, "freedBytes": 0, "skippedSharedBytes": 0, "error": { "code": "", "message": "" } }
#   ExecJSONResult（bowl sandbox exec --json 返回；只要客体成功执行完毕无论 exitCode 是否为 0，CLI 退出码固定为 0）：
#     { "execId": "", "pid": 0, "exitCode": 0, "exited": true, "timedOut": false, "status": "exited", "error": "", "stdout": "", "stdoutEncoding": "utf-8|base64", "stdoutTruncated": false, "stdoutBytes": 0, "stderr": "", "stderrEncoding": "utf-8|base64", "stderrTruncated": false, "stderrBytes": 0 }

# 变参批量与 stdin - 契约（适用于 volume rm / branch rm / image rm / umount / unmount / session kick / volume sync / volume evict / image evict / sandbox start|pause|resume|stop|rm / secret rm）
#   传 <target>... 或 -（从 stdin 按行读取目标，去除末尾 \r\n 并忽略空行；0 条非空行视为纯净空操作：退出码 0、--json 返回 []；
#   同时混传位置目标与 - 返回退出码 2 ErrInvalidInput）。全部变参逐项命令（含 volume evict 与 image evict）均按输入顺序尽力逐项执行，单项失败不阻断后续目标。
#   另：volume sync-status 与 image sync-status 支持单行 stdin '-' 承接 sync -q 管道。

# 确定性退出码与 Unix 信号语义（bowl sandbox exec 详见下方隔离规则；其余命令严格遵守）
#   0    成功（含 stdin - 读取到 0 条目标的纯净空操作及 commit --skip-empty 跳过空提交）
#   1    服务端、存储、远端、未找到或服务端 ErrCanceled / ErrTimeout 错误（ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound,
#        ErrCommitNotFound, ErrImageNotFound, ErrPlatformNotFound, ErrSandboxNotFound, ErrSecretNotFound, ErrBatchNotFound,
#        ErrSessionNotFound, ErrSessionExpired, ErrNotSynced, ErrSyncFailed, ErrRemoteNotConfigured, ErrRemoteUnavailable,
#        ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrDigestMismatch, ErrRegistryUnavailable, ErrCanceled, ErrTimeout 等）
#   2    参数、策略、引用、互斥标志、缺失必填参数或上下文校验错误（ErrInvalidInput, ErrInvalidRef, ErrPlatformAmbiguous, ErrPolicyInvalid,
#        ErrMountNotFound, ErrMountPathInvalid, ErrMountPathNotEmpty, ErrQuotaInvalid, ErrEmptyLayerList, ErrNotDirectory, ErrIsDirectory,
#        ErrReadOnlySession, ErrReadOnly 等）
#   3    写锁、在用引用、状态、配额或合并冲突（ErrWriteSessionHeld, ErrSessionActive, ErrSandboxAttached, ErrSandboxRunning,
#        ErrSecretInUse, ErrImageInUse, ErrInvalidState, ErrMergeConflict, ErrEmptyUpper, ErrDirtyUpper, ErrDirtyOutsideSubpath, ErrQuotaExceeded,
#        ErrAlreadyExists, ErrMountPathInUse, ErrMountBusy, ErrProtectedBranch, ErrResourceExhausted）
#   124  bowl sandbox exec / exec wait --timeout 超时
#   125  bowl sandbox exec 非 --json 模式下 Bowl 控制面/参数/连接/沙箱未运行错误（与客体退出码 0..123 严格隔离）
#   126  bowl sandbox exec 非 --json 模式下目标命令不可执行（ErrCommandNotExecutable）
#   127  bowl sandbox exec 非 --json 模式下目标命令不存在（ErrCommandNotFound）
#   130  本机收到 SIGINT 中断；143 本机收到 SIGTERM 终止（sandbox exec 非 --json 模式经 ExecSession.Kill() 转发信号至客体进程）
#   SIGPIPE 下游管道提前关闭时静默正常退出（stderr 零错误文本，不输出 JSON 错误信封）
```

### Intention 1：上下文感知的 Git 版本控制（Version Control Commands）

*面向日常开发与外部编排 Agent 检查点的状态查询、统一提交（含宿主机就近、宿主机批量与外部沙箱定向热提交）、原地回滚、分叉、原地切分支、分支管理、路径与内容级差异对比、无挂载文件直读、合并与历史/Reflog 回溯，统一支持经服务端 control.ResolveClientMount 就近推断。*

```bash
bowl status [--sandbox <id> [--target </path>] | [--volume V] [-b|--branch B]]                                      # -> BranchInfo
bowl commit [-m|--message <msg>] [--skip-empty] [--all | --sandbox <id> [--target </path> | --all-mounts] | [--volume V] [-b|--branch B]] # -> []CommitResult
bowl reset <targetCommitID> [-f|--force] [--volume V] [-b|--branch B]                                                # -> {volumeID, branch, previousHeadCommitID, headCommitID}
bowl fork <newBranch> [--from <ref>] [--volume V]                                                                    # -> {volumeID, branch, headCommitID}
bowl switch <branch>                                                                                                 # -> MountAttachment
bowl branch ls [--volume V] [-n|--limit N] [--cursor C]                                                              # -> {items: []BranchInfo, nextCursor}
bowl branch rm (<branch>... | -) [-f|--force] [--volume V]                                                           # -> []BatchResult
bowl diff [<baseRef> [<targetRef>]] [-p|--patch] [--subpath P] [--sandbox <id> [--target </path>] | [--volume V] [-b|--branch B]] [-n|--limit N] [--cursor C] # -> {items: []PathChange, nextCursor} | unified diff (-p)
bowl show <ref>:<path> [--volume V]                                                                                  # -> raw bytes (stdout) | {volumeID, ref, path, sizeBytes, encoding, content} (--json)
bowl merge <sourceRef> [--subpath P] [--strategy fail|ours|theirs] [--resolve <path>=ours|theirs]... \
    [-m|--message <msg>] [--strip-privileged] [--volume V] [-b|--branch B]                                           # -> {commit, fastForward, conflicts}
bowl log [<ref>] [-n|--limit N] [--cursor C] [--sandbox <id> [--target </path>] | [--volume V] [-b|--branch B]]     # -> {items: []CommitInfo, nextCursor}
bowl reflog [--branch B | --all-branches] [-n|--limit N] [--cursor C] [--volume V]                                   # -> {items: []ReflogEntry, nextCursor}
```

- **统一提交契约（bowl commit，4 种互斥模式，始终返回 []CommitResult）**: 本地活跃可写挂载提交前必须执行两段式预提交刷脏与短暂写停顿（mount.BeginCommitFlush -> control.Commit -> mount.EndCommitFlush），彻底消除客户端 OS/MAP_SHARED 脏页漏提；-m/--message 写入 annotations["message"]；单目标遇空工作区（ErrEmptyUpper）默认返回状态类退出码 3，传入 --skip-empty 时返回 skipped=true 且退出码 0；组合冲突的模式标志或未传 --sandbox 却传 --target 时立即返回退出码 2（ErrInvalidInput）。(1) 默认就近模式（未传 --all/--sandbox/--volume/-b）：经 control.ResolveClientMount(clientID, canonicalCwd) 命中本客户端最近挂载——STALE 挂载返回 ErrSessionExpired（退出码 1）、只读挂载返回 ErrReadOnlySession（退出码 2），ACTIVE 可写挂载先调 mount.BeginCommitFlush(sess.MountPath)、携 sess.SessionID 与 scopeSubpath=sess.Subpath 调用 control.Commit 并确保调用 mount.EndCommitFlush(lease) 放行（命中 --subpath 挂载且子路径外存在同分支脏改动时返回 ErrDirtyOutsideSubpath 退出码 3 并在 stderr 提示改用整卷提交，绝不跨界盲提交）。(2) 沙箱定向提交模式（--sandbox <id> [--target </path>]）：经 control.GetSandbox(id) 与 control.CommitSandbox(id, target, annotations) 支持运行中/暂停沙箱不停机热提交及 STOPPED/ERROR 态沙箱离线提交（--target 省略默认 "/" 即 RootFS），返回单元素 []CommitResult。(3) 显式卷/分支模式（[--volume V] [-b|--branch B]）：先经 control.ListSessions 匹配本客户端同分支 ACTIVE 可写挂载（命中则包以 BeginCommitFlush/EndCommitFlush 并携 sessionID 与 scopeSubpath="/" 走 control.Commit，未命中则传空 sessionID 与 scopeSubpath="/" 执行离线 Commit）。(4) 本客户端批量模式（--all，刻意无短标志）：仅遍历 control.ListSessions 返回的本客户端 ACTIVE 可写挂载逐卷刷脏停顿并提交（绝不触碰运行中沙箱或其他客户端挂载），干净卷遇 ErrEmptyUpper 标记 skipped=true，单卷失败不阻断其余卷，按 Case 2 返回完整 []CommitResult 与首个失败退出码。全部本地提交模式成功后，均与 merge/reset 一致经 control.ListSessions 定位本客户端同分支 ACTIVE 只读挂载并调用 mount.Invalidate(roSess.MountPath, nil) 刷新只读快照。
- **原地回滚/合并/切分支、分叉、删分支、差异/直读与历史/Reflog 回溯**: 未显式传 --volume/-b 时均经 control.ResolveClientMount(clientID, canonicalCwd) 推断上下文；<ref> 统一消歧规则为“优先精确匹配分支名，无匹配再按 commitID，支持 branch:<name> / commit:<id> 显式前缀”。bowl reset 与 bowl merge 支持活跃写挂载原地执行：命中本客户端同分支 ACTIVE 写挂载（就近 cwd 推断或显式 --volume/-b 经 control.ListSessions 匹配）时，自动包以 mount.BeginCommitFlush -> 携 sess.SessionID 调用 control.Reset / Merge / MergeSubpath -> mount.Invalidate(sess.MountPath, nil) 刷新本机写挂载缓存 -> mount.EndCommitFlush（离线无写会话时传空 sessionID；第三方或运行中 sandbox 写锁仍报 ErrWriteSessionHeld 退出码 3），成功后同步经 control.ListSessions 定位本客户端同分支 ACTIVE 只读挂载调用 mount.Invalidate 对齐快照。bowl reset 支持 -f/--force（未传且分支脏返回 ErrDirtyUpper 退出码 3），--json 返回 {volumeID, branch, previousHeadCommitID, headCommitID}（-q 输出 headCommitID）。bowl merge 默认 --strategy fail，支持可重复 --resolve <path>=ours|theirs（按路径裁决）与 -m/--message（写入 Annotations）及 --strip-privileged；遇 ErrMergeConflict 时退出码 3 并在 --json 错误信封返回完整 conflicts 列表。bowl switch <branch> 经 control.ResolveClientMount 定位当前活跃挂载并委托 mount.Switch(sess.MountPath, branch) 原地原子切换分支（要求原写分支干净，脏报 ErrDirtyUpper 退出码 3；目标分支被占报 ErrWriteSessionHeld 退出码 3）。bowl fork 零拷贝基于源头建分支且不切当前挂载，源为脏分支时向 stderr 输出警告（未提交改动保留在源分支，新分支以空 Upper 起步），--json 返回 {volumeID, branch, headCommitID}、-q 输出新分支名。bowl branch rm 接受变参 <branch>... 或 stdin - 与 -f/--force，顺序调用 control.DeleteBranch(vol, branch, force) 并返回 []BatchResult（脏分支缺 -f 返回 ErrDirtyUpper 退出码 3）。bowl diff 支持 0 参、1 参 <baseRef> 与 2 参 <baseRef> <targetRef>；默认返回路径变更清单（JSON/TSV），传 -p/--patch（与 --json/-q 互斥，退出码 2）时经 control.StatRef 与 control.ReadRefFile 输出文本行级 unified diff 及二进制/属性摘要。bowl show <ref>:<path> 经 control.StatRef 与 control.ReadRefFile 直接向 stdout 流式输出原始文件字节（目录返回 ErrIsDirectory 退出码 2；--json 返回 {volumeID, ref, path, sizeBytes, encoding: "utf-8|base64", content}）。bowl log [<ref>] 移除 --from 标志，按统一 <ref> 规则回溯祖先链。bowl reflog 委托 control.ListReflog 查询当前分支（或 --all-branches 全卷）分支头变更流水账。**Errors**: ErrMountNotFound, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrCommitNotFound, ErrPathNotFound, ErrIsDirectory, ErrSandboxNotFound, ErrSandboxNotRunning, ErrWriteSessionHeld, ErrReadOnlySession, ErrReadOnly, ErrSessionActive, ErrSandboxAttached, ErrSessionNotFound, ErrSessionExpired, ErrEmptyUpper, ErrDirtyUpper, ErrDirtyOutsideSubpath, ErrMergeConflict, ErrProtectedBranch, ErrQuotaExceeded, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 2：逻辑卷、配额、同步批次与全局协调回收（Volume, Quota, Sync & Coordinated GC Commands）

*创建、查询、动态调额、子路径提取、批量异步同步与持久化批次查询、热层保护清缓存、单卷回收、跨模块全仓协调回收与批量销毁逻辑卷。*

```bash
bowl volume create <id> [--image <ref|digest> [--platform os/arch] | --layer <id>... | --empty] \
    [--max-bytes <size>] [--max-entries <M>]                                                           # -> VolumeInfo
bowl volume clone <srcVol> <newVol> [--from <ref>] [--max-bytes <size>] [--max-entries <M>]            # -> VolumeInfo
bowl volume du <id> [--from <ref>] [--subpath <p>]                                                     # -> {volumeID, ref, subpath, sizeBytes, entryCount}
bowl volume ls [--all] [-n|--limit N] [--cursor C]                                                     # -> {items: []VolumeInfo, nextCursor}
bowl volume inspect <id>                                                                               # -> VolumeInfo
bowl volume quota <id> [--max-bytes <size>] [--max-entries <M>]                                        # -> VolumeInfo
bowl volume extract <srcVol> <subpath> <targetVol> [--from <ref>] [--max-bytes <size>] [--max-entries <M>] # -> VolumeInfo
bowl volume sync <id> [<branch|commitID>... | -] [--wait] [--timeout D]                                # -> {syncBatchID} | CommitSyncState(--wait)
bowl volume sync-status (<syncBatchID> | -)                                                            # -> CommitSyncState
bowl sync ls [--kind volume|image] [--status LOCAL|SYNCING|SYNCED|SYNC_ERROR] [-n|--limit N] [--cursor C] # -> {items: []SyncBatchSummary, nextCursor}
bowl volume evict <id> (<commitID>... | -) [-f|--force]                                                # -> []EvictResult
bowl volume gc <id> [--pin <commitID>...] [--before <RFC3339|duration>] [--dry-run]                    # -> GCReport
bowl volume rm (<id>... | -)                                                                           # -> []BatchResult
bowl gc [--before <RFC3339|duration>] [--include-volumes] [--dry-run]                                  # -> StorageGCReport
```

- **规则**: 全部卷、同步批次与存储回收命令委托 control。bowl volume create 在省略 --image/--layer 时默认创建空卷（--empty 为可选显式标志，不可与镜像或层来源混用；已移除冗余 --layers，统一使用可重复 --layer <id>），--image 同时支持标签引用（省略 --platform 时本地单平台自动命中，多平台回退 linux/<hostArch>）与裸 manifestDigest（sha256:...，可直接承接 image pull -q / image ls -q 输出）；volume create / clone / extract 的 --max-bytes 与 --max-entries 均为可选（省略时由服务端应用默认配额：空卷 10Gi / 1000000，镜像/克隆/提取卷 max(10Gi, baseBytes+2Gi) / max(1000000, baseEntries+100000)；均支持 IEC/SI 单位）。bowl volume clone 委托 control.CloneVolume 零拷贝复用源快照根层与 ImageConfig 派生独立新卷（省略 --from 取源卷 defaultBranch 已提交头）；bowl volume du 委托 control.MeasureVolumeSubpath 只读统计任意 Ref/subpath 容量与条目数（绝不暴露底层 LayerID）；bowl volume extract 省略 --from 取 defaultBranch 已提交头、允许 subpath="/" 整卷提取，传入脏分支名时向 stderr 明确告警「仅提取已提交快照，已忽略未提交变更」。bowl volume ls 默认隐藏沙箱派生托管根卷（--all 显示全部）；bowl volume inspect 与 volume ls 返回的 VolumeInfo 同步包含 ownerSandboxID、baseBytes/historyBytes/upperBytes 构成拆分及 hasLocal/localCachedBytes 本地缓存观测字段。bowl volume quota 至少指定 --max-bytes 或 --max-entries 之一，直接向服务端下发原子 QuotaPatch（消除客户端读改写并发覆盖竞争）。bowl volume sync 省略目标时默认同步目标卷默认分支当前 HeadCommitID，亦支持变参 <branch|commitID>... 或 stdin - 批量同步（分支名按统一 <ref> 规则解析为 HeadCommitID，绝不触碰未提交 Upper），委托 control.SyncVolumeCommits 并支持 SYNC_ERROR -> SYNCING 幂等重传；传入 --wait 时轮询 control.GetVolumeSyncState 直至收敛为 SYNCED（退出码 0）或 SYNC_ERROR（退出码 1）或 --timeout 到期（退出码 1 ErrTimeout），--json 返回最终 CommitSyncState（省略 --wait 立即返回 {"syncBatchID"}；-q 始终仅输出 syncBatchID）。bowl volume sync-status 仅需 <syncBatchID>（移除冗余 <volumeID>，同步支持 stdin - 承接 volume sync -q 管道），委托 control.GetVolumeSyncState 返回含 failedCount 与 failures 的 CommitSyncState（重启后仍可查持久化历史/中断批次），-q 仅输出 STATUS（LOCAL|SYNCING|SYNCED|SYNC_ERROR）。bowl sync ls 委托 control.ListSyncBatches 分页列举最近持久化的卷/镜像同步批次（支持 --kind 与 --status 过滤；非 TTY 输出 TSV，-q 逐行输出 SYNC_BATCH_ID）。bowl volume evict 支持变参或 stdin - 委托 control.EvictVolumeCommitLocal(id, commitIDs, force) 逐提交独立执行：默认跳过活跃挂载、RUNNING/PAUSED 沙箱与各卷活跃分支头共享的热对象（-f/--force 强制驱逐），--json 始终返回 []EvictResult（含 freedBytes 与 skippedSharedBytes；遇失败项以首个失败目标退出码退出而不阻断其余已同步项）。bowl volume gc 委托 control.GCVolume（保留单次 --pin 豁免，不引入持久化 pin/unpin，长期保护用 bowl fork 建分支，不可达提交经 bowl reflog 与 --dry-run 发现；--before 同时支持 RFC3339 与相对时长如 24h、7d；--dry-run 仅预览零删除）。bowl volume rm 支持变参或 stdin - 逐卷调用 control.DeleteVolume 并返回 []BatchResult（遇活跃会话或未销毁沙箱分别返回 ErrSessionActive 或 ErrSandboxAttached，退出码 3）。顶层 bowl gc 委托 control.GCStorage：--before 同时支持 RFC3339 与相对时长（省略时默认取当前时刻减去服务端安全宽限窗口 1h）；默认温和模式仅清超龄崩溃孤儿与悬空镜像（不动各卷 reflog 历史提交），显式 --include-volumes 时联动对全部卷执行 volume.GC（遵守同一 --before 宽限窗）；支持 --dry-run 预览。**Errors**: ErrAlreadyExists, ErrVolumeNotFound, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrInvalidRef, ErrLayerNotFound, ErrEmptyLayerList, ErrSubpathNotFound, ErrNotDirectory, ErrCommitNotFound, ErrBatchNotFound, ErrQuotaInvalid, ErrQuotaExceeded, ErrSessionActive, ErrSandboxAttached, ErrNotSynced, ErrSyncFailed, ErrRemoteNotConfigured, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrTimeout, ErrInvalidInput。

### Intention 3：OCI 镜像管理（Image Commands）

*拉取公开镜像、按标签或摘要查询/过滤列举/打标签/受保护移除、镜像级异步同步/状态查询/热层保护清缓存与受保护回收本地镜像。*

```bash
bowl image pull <imageRef> [--platform os/arch]                                                                 # -> ImageRecord
bowl image ls [--sync-status LOCAL|SYNCING|SYNCED|SYNC_ERROR] [--local] [--dangling] [-n|--limit N] [--cursor C] # -> {items: []ImageRecord, nextCursor}
bowl image inspect <ref|digest> [--platform os/arch]                                                            # -> ImageRecord
bowl image tag <ref|digest> <targetRef> [--platform os/arch]                                                    # -> ImageTagResult
bowl image rm (<ref|digest>... | -) [--platform os/arch] [-f|--force]                                           # -> []BatchResult
bowl image sync <ref|digest> [--platform os/arch] [--wait] [--timeout D]                                        # -> {syncBatchID} | ImageSyncState(--wait)
bowl image sync-status (<syncBatchID> | -)                                                                      # -> ImageSyncState
bowl image evict (<ref|digest>... | -) [--platform os/arch] [-f|--force]                                        # -> []EvictResult
bowl image gc [--all] [--before <RFC3339|duration>] [--dry-run]                                                 # -> ImageGCReport
```

- **规则**: 全部镜像命令委托 control。bowl image pull 仅匿名拉取公开 OCI 仓库（v1 不支持私有仓库鉴权），支持取消信号并透传 ErrCanceled，省略 --platform 时默认目标为沙箱客体平台 linux/<hostArch>。bowl image ls 委托 control.ListImages 并透传 ImageFilter（--sync-status 按同步状态过滤，--local 仅列出本地存在缓存字节的镜像，--dangling 仅列出无标签悬空镜像，支持 bowl image ls --sync-status SYNCED --local -q | bowl image evict - 管道组合），返回含 hasLocal 与 localCachedBytes 的 ImageRecord。本地离线命令（inspect / tag / rm / sync / evict）统一接受标签引用或裸 manifestDigest（sha256:...）：传入标签且省略 --platform 时，本地仅存在唯一平台镜像则自动命中，多平台并存优先匹配 linux/<hostArch>，仍不命中返回 ErrPlatformAmbiguous（退出码 2）；传入裸摘要时按主键精确命中（bowl image inspect 传裸摘要且省略 --platform 时委托 control.GetImage，其余经 control.ResolveImage）。bowl image tag 委托 control.TagImage（支持对悬空无标签镜像按摘要重新打标）。bowl image rm 接受变参 <ref|digest>... 或 stdin -，逐项调用 control.RemoveImage(target, RemoveImageOptions{Platform, Force}) 并返回 []BatchResult（成功项含 imageRemove）：多标签按标签删除仅解绑该标签，末标签或按摘要删除则解绑并移出记录及回收非保护独有层；多标签按摘要删除或目标镜像正被存活卷/活跃会话/未销毁沙箱引用时默认返回 ErrImageInUse（退出码 3），指定 -f/--force 强制解绑并移出目录同时严格保护在用底层层。bowl image sync 传入标签引用时先经 control.ResolveImage 解析为 manifestDigest 再调用 control.SyncImage（支持 SYNC_ERROR -> SYNCING 幂等重传），传 --wait 时轮询 control.GetImageSyncState 至收敛返回 ImageSyncState（--timeout 超时退出码 1 ErrTimeout；-q 始终输出 syncBatchID）。bowl image sync-status 支持 stdin - 承接 image sync -q 管道，委托 control.GetImageSyncState 返回含 failedCount 与 failures 的持久化 ImageSyncState，-q 仅输出 STATUS（LOCAL|SYNCING|SYNCED|SYNC_ERROR）。bowl image evict 支持变参或 stdin - 委托 control.EvictImageLocal(digests, force) 逐目标执行：默认跳过活跃挂载、RUNNING/PAUSED 沙箱与各卷活跃分支头共享热对象（-f/--force 强制驱逐），--json 始终返回 []EvictResult（单项未同步仅该项报 ErrNotSynced 不阻断其余已同步镜像）。bowl image gc 委托 control.GCImages(ImageGCOptions{All, CreatedBefore, DryRun})（默认清理悬空镜像与悬空 ChainID 缓存；--all 额外回收全部非保护本地镜像；--before 支持 RFC3339 与相对时长；--dry-run 仅预览零删除）。**Errors**: ErrInvalidRef, ErrImageNotFound, ErrPlatformNotFound, ErrPlatformAmbiguous, ErrImageInUse, ErrDigestMismatch, ErrInvalidArchive, ErrPathEscaped, ErrRegistryUnavailable, ErrBatchNotFound, ErrNotSynced, ErrSyncFailed, ErrRemoteNotConfigured, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrCanceled, ErrTimeout, ErrInvalidInput。

### Intention 4：挂载与会话控制（Mount & Session Commands）

*委托每挂点独立 mount 进程启停 sync 模式客户端挂载（零客户端全局守护进程），并直接向服务端 control 拉取持久化挂载列表（bowl mounts）与全局会话列表（bowl session ls，均含 STALE 与 LastErr），CLI 自身无状态不驻留。*

```bash
bowl mount <volumeID> <mountPath> [-b|--branch B | --commit C] [--subpath P] [--ro] \
    [--uid-map caller|preserve] [--ttl D]                                                              # -> MountAttachment
bowl umount|unmount (<mountPath>... | -) [-f|--force]                                                  # -> []BatchResult
bowl mounts [--volume V] [--state active|stale|all]                                                    # -> []SessionInfo
bowl session ls [--volume V] [-b|--branch B] [--kind mount|sandbox] [--mode read|write] \
    [--state active|stale|all]                                                                         # -> []SessionInfo
bowl session kick (<sessionID>... | -)                                                                 # -> []BatchResult
```

- **规则**: bowl mount 固定以 v1 sync 直通模式委托 mount.Attach 校验空目录与末级非软链（允许父目录如 /tmp 等标准祖先软链）、清理陈旧 ENOTCONN 挂点、拉起该挂点独立进程并返回 ACTIVE MountAttachment（无 mountID 字段，-q 输出规范化 spec.mountPath）后立即退出；省略 -b/--branch 且未传 --commit 时默认挂载目标卷 DefaultBranch，省略 --ttl 时默认 60s，--uid-map 默认 caller（仅客户端视图映射为当前调用者 UID/GID、不污染服务端已有文件属主；preserve 原样透出），指定 --commit C 时自动隐含 --ro；非空目录返回 ErrMountPathNotEmpty（退出码 2），同路径存在存活本机挂点或同分支已有活跃写会话分别返回 ErrMountPathInUse / ErrWriteSessionHeld（退出码 3），服务端同路径仅遗留 STALE 会话时自动归档接管。bowl umount（别名 bowl unmount）接受变参本机挂载路径或 stdin -，严格仅面向本机挂载路径且强制要求连通服务端 control（断网连不上服务端直接失败退出码 1，不做离线降级）：对本客户端挂点（含 ACTIVE、STALE Fail-Closed、陈旧 ENOTCONN 及本机无挂点但服务端同路径遗留 STALE 幽灵记录）调用 mount.Detach(mountPath, force) 摘除并经 control.CloseSession 归档为 CLOSED，统一返回 []BatchResult；拼错路径或本机与服务端均无对应挂点时即使携带 -f 也固定返回退出码 2 ErrMountNotFound（绝不回退强踢远端会话）。bowl mounts 直接向服务端 control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, ...}) 拉取本客户端挂载（默认返回 ACTIVE 与 STALE 并展示 STATE 与 LAST_ERR，含被 session kick 强踢后滞留本机的 STALE 挂点，--state all 含历史 CLOSED；固定返回 []SessionInfo，非 TTY TSV 第 1 列与 -q 仍为 MOUNT_PATH 可直接管道传给 bowl umount -）。bowl session ls 委托 control.ListSessions 查询全局持久化会话（默认返回 ACTIVE 与 STALE 含 LAST_ERR，--state all 含 CLOSED；非 TTY TSV 第 1 列与 -q 为 SESSION_ID）。bowl session kick (<sessionID>... | -) 按变参或 stdin - 逐项调用 control.ForceCloseSession(sessionID) 并返回 []BatchResult，立即释放目标 mount 会话写锁并将其标为 STALE（LastErr="force closed"）以供原客户端在 bowl mounts 观测与 bowl umount 清理（对已强踢 STALE 或 CLOSED 会话幂等成功）；若误传 sandbox 会话则单条返回 ErrSandboxRunning（退出码 3，绝不绕过 sandbox stop）。**Errors**: ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrWriteSessionHeld, ErrMountPathInvalid, ErrMountPathNotEmpty, ErrMountPathInUse, ErrMountBusy, ErrSessionNotFound, ErrMountNotFound, ErrSandboxRunning, ErrRemoteUnavailable, ErrInvalidInput。

### Intention 5：多卷沙箱运行、动态热挂载、流式拷贝、执行与后台托管、出站审计（Sandbox Commands）

*通过 control 统一编排纯保活 Guest 多卷沙箱生命周期（支持变参批量与 stdin -）、外部动态热挂载/热卸载、网络策略持久化更新与运行期热重载、流式命令执行与后台进程托管、流式文件树拷贝与脱敏出站审计查询/追踪；沙箱定向热提交与停机态离线提交统一归口至 Intention 1 的 bowl commit --sandbox。*

```bash
bowl sandbox create [<id>] (--image <ref|digest> [--platform os/arch] | --from-volume <vol>[:<ref>] | --volume <volID> [-b|--branch B]) \
    [--root-quota <size>] [--root-entries <M>] [--mount <mountSpec>]... \
    [--vcpus N] [--memory <size>] [--shm-bytes <size>] [--ephemeral-bytes <size>] [--ephemeral-entries <M>] \
    [--network none|egress] [--network-policy <file|->] [--allow-domain <domain>]... \
    [--deny-domain <domain>]... [--passthrough-domain <domain>]... \
    [-e|--env K=V]... [-w|--workdir D] [-u|--user U]                                                     # -> SandboxInfo
bowl sandbox run [<id>] (<same root/mount/resource/network/exec flags as create>) [--rm] [-- <cmd...>]  # -> SandboxInfo | Exec stream/JSON
bowl sandbox start (<id>... | -)                                                                         # -> []BatchResult
bowl sandbox pause (<id>... | -)                                                                         # -> []BatchResult
bowl sandbox resume (<id>... | -)                                                                        # -> []BatchResult
bowl sandbox stop (<id>... | -) [-t|--timeout 10s] [-f|--force]                                          # -> []BatchResult
bowl sandbox rm (<id>... | -) [-f|--force]                                                               # -> []BatchResult
bowl sandbox mount <id> <mountSpec>                                                                      # -> SandboxInfo
bowl sandbox umount <id> <mountPath> [-f|--force]                                                        # -> SandboxInfo (alias: unmount)
bowl sandbox policy update <id> [--network none|egress] [--network-policy <file|->] \
    [--add-allow-domain <domain>]... [--remove-allow-domain <domain>]... \
    [--add-deny-domain <domain>]... [--remove-deny-domain <domain>]... \
    [--add-passthrough-domain <domain>]... [--remove-passthrough-domain <domain>]... \
    [--remove-secret <name>]...                                                                          # -> SandboxInfo
bowl sandbox ls [--volume V] [--state S] [--secret <name>] [-n|--limit N] [--cursor C]                   # -> {items: []SandboxInfo, nextCursor}
bowl sandbox inspect <id>                                                                                # -> SandboxInfo
bowl sandbox exec <id> [-i|--stdin] [-t|--tty] [-d|--detach] [-w|--workdir D] [-e|--env K=V]... \
    [-u|--user U] [--timeout T] [--max-output-bytes N] -- <cmd...>                                       # -> stream | ExecJSONResult | ExecInfo(-d)
bowl sandbox exec ls <id>                                                                                # -> []ExecInfo
bowl sandbox exec logs <id> <execID> [-f|--follow] [--tail N] [--since RFC3339]                          # -> stream | []ExecLogEntry
bowl sandbox exec wait <id> <execID> [--timeout T]                                                       # -> ExecResult
bowl sandbox exec kill <id> <execID> [--signal SIGTERM|SIGKILL]                                          # -> void
bowl sandbox cp <src> <dst> [-L|--follow-link]                                                           # -> {copiedBytes, copiedEntries}
bowl sandbox net-log <id> [--kind http_request|security_event|tls_handshake] \
    [--decision allow|deny|passthrough] [--host <host>] [--since RFC3339] [-f|--follow] \
    [-n|--limit N] [--cursor C]                                                                          # -> {items: []NetAuditEvent, nextCursor} | stream(-f)
```

- **纯保活创建默认值、声明式策略与超时幂等停机**: bowl sandbox create 与 sandbox run 省略 <id> 时自动生成唯一沙箱 ID，且强制三选一根卷来源：--image <ref|digest> 或 --from-volume <vol>[:<ref>]（零拷贝派生每沙箱独立托管根卷，支持无限并发、停机保留现场、sandbox rm 自动销毁，可用 --root-quota/--root-entries 覆写默认配额），或 --volume <volID> [-b B]（直挂用户持久化卷，sandbox rm 不删卷）；省略资源与网络标志时默认采用 --vcpus 1、--memory 512Mi、--ephemeral-bytes 1Gi、--ephemeral-entries 100000、--network none（容量参数均支持 IEC/SI 单位）。bowl sandbox run 不带 -- <cmd> 时一步完成 create + start 返回 RUNNING 保活沙箱（此时传 --rm 返回退出码 2 ErrInvalidInput）；带 -- <cmd...> 时一步完成 create + start + 同步托管 exec（退出码与输出契约同 sandbox exec），若传 --rm 则命令结束后自动 stop + rm 销毁沙箱。沙箱固定采用内置保活 Init 模型（不提供 --entrypoint/--cmd/--stop-signal），-e/--env、-w/--workdir、-u/--user 合并为 ExecDefaults 供后续 exec 继承。网络黑白名单与 L7 策略支持两种组合写法（仅在 --network egress 下允许，--network none 时传入返回退出码 2 ErrPolicyInvalid）：（1）--network-policy <file|-> 读取声明式 EgressPolicy JSON（支持 '-' 从 stdin 读取；全部逻辑凭证绑定 SecretBinding 统一经此声明，不提供易歧义的 --secret 快捷参数，绝不接受明文凭证值）；（2）高频快捷标志 --allow-domain、--deny-domain 与 --passthrough-domain 均可重复传入并自动叠加合并至同一 EgressPolicy（严格遵循 Explicit Deny > Explicit Allow > Default Deny）。--mount 支持重复传入挂载多个附加逻辑卷（可指定分支/提交及 :ro 只读后缀）。bowl sandbox start / pause / resume / stop / rm 均支持变参 <id>... 或 stdin - 逐项执行并返回统一 []BatchResult（start/pause/resume/stop 成功项在 sandbox 字段返回最新 SandboxInfo；rm 仅返回 ok=true）。sandbox start 原子抢占根卷及所有附加可写卷独占写会话（任一冲突透传 ErrWriteSessionHeld，退出码 3）；sandbox stop 支持 -t/--timeout（默认 10s，先刷清 Guest 脏页再优雅停机，到期自动升级强杀并记 exitReason="killed"；-f/--force 等价 --timeout 0），对已处于 STOPPED 或 ERROR 态的沙箱幂等返回退出码 0 且保留原状态与 exitReason（CREATED 态返回 ErrInvalidState）；sandbox rm -f/--force 对运行中或暂停沙箱先委托 control.StopSandbox(id, 0, true) 再调用 control.DestroySandbox(id)。bowl sandbox ls 的 --state 参数按大小写不敏感匹配状态枚举，--secret <name> 过滤引用指定凭证的沙箱（便于排查 ErrSecretInUse）；bowl sandbox inspect 完整输出含 execDefaults、startedAt、exitedAt、exitReason、exitCode 的 SandboxInfo。
- **外部动态热挂载、策略热更新与脱敏出站审计**: --mount 与 bowl sandbox mount 统一采用无歧义风格 A 键值语法 vol=<id>[,branch=<b>|commit=<c>][,subpath=<p>],target=<path>[,ro]（同时支持高频简写 <vol>=<path>[:ro] 挂载默认分支根路径；传 commit= 自动隐含 ro；省略 branch/commit 默认取 DefaultBranch；省略 subpath 默认 /；支持按路径段边界合法嵌套并在创建/挂载期静态预检同沙箱重复可写卷），bowl sandbox mount 委托 control.AttachSandboxMount 在运行/暂停态即时热生效并持久化写入 SandboxInfo.Mounts（离线态更新配置表），只读分支挂载遵循与 bowl mount 一致的分支头快照收敛语义（RefreshReadMount + AckBranchHead）；bowl sandbox umount（别名 unmount）委托 control.DetachSandboxMount 摘除附加挂载并立即释放对应沙箱会话（严禁卸载根卷 /，占用且未传 -f 返回 ErrMountBusy 退出码 3）。bowl sandbox policy update 直接构造 NetworkPatch 委托 control.UpdateSandboxNetwork 执行服务端单事务原子更新（无客户端读改写并发丢规则竞争），支持全量覆盖（--network-policy <file|->）与增量编辑（--add-allow-domain / --remove-allow-domain / --add-deny-domain / --remove-deny-domain / --add-passthrough-domain / --remove-passthrough-domain / --remove-secret <name>），全量与增量标志严格互斥（同传返回退出码 2 ErrInvalidInput）：（1）--remove-allow-domain / --remove-deny-domain 从对应方向规则中精准剔除匹配域名，规则域列表为空时自动移除该规则，若仍有 SecretBinding 引用被移除域则原子拒绝返 ErrPolicyInvalid（退出码 2）；（2）CREATED/STOPPED/ERROR 态支持 --network none|egress 模式切换——切 --network none 自动清空 Policy 为 nil（与 --network-policy 或增量标志同传返 ErrInvalidInput 退出码 2），切 --network egress 允许一步组合 --network-policy 或增量 --add-* 标志；（3）RUNNING/PAUSED 态在 egress 模式下不重启热重载（切模式返 ErrSandboxRunning 退出码 3），运行态内存占位符注入集整体替换（已解绑旧占位符立即失效、新占位符对后续新 exec 生效，绝不残留于持久化 ExecDefaults.Env）；（4）若 --add-allow-domain 命中的域名同时被返回策略中既有 allow=false 拒绝规则覆盖，允许落盘并向 stderr 输出明确遮蔽告警（不污染 stdout）。bowl sandbox net-log 委托 control.QuerySandboxNetAudit（传入 -f/--follow 时委托 StreamSandboxNetAudit 实时追踪），支持 --host（匹配 Host/SNI）与 --since 过滤，非 TTY TSV 输出含 SNI、SECRET_INJECTED 与 REASON 列，并在沙箱 rm 后的审计滚动保留期内继续支持按同 id 查询历史审计（绝不含真凭证明文）。
- **流式执行、退出码隔离与后台进程托管**: bowl sandbox exec 委托 control.ExecSandbox：非 TTY 下默认关闭 stdin 转发防止脚本卡死（显式 -i/--stdin 才转发），-t/--tty 分配交互 PTY 并透传终端窗口缩放（Resize）。非 --json 模式下严格隔离退出码：125 为 Bowl 控制面/参数/连接错误，126 为 ErrCommandNotExecutable，127 为 ErrCommandNotFound，124 为超时，130/143 为本机信号转发中断，其余原样透出客体退出码；--json 模式下只要客体成功启动并执行完毕，CLI 固定以退出码 0 输出 ExecJSONResult（客体真实退出码在 exitCode 字段，单流默认上限 4 MiB 可由 --max-output-bytes 调整，超限时置 stdoutTruncated/stderrTruncated 与总字节数；合法 UTF-8 文本用 stdoutEncoding="utf-8"，含非法 UTF-8 字节自动切为 base64 且 stdoutEncoding="base64"），仅控制面启动前失败才以非 0 退出并输出 error 信封。传入 -d/--detach 时后台脱钩启动并立即返回 ExecInfo，配套 exec ls / exec logs [-f] [--tail] [--since] / exec wait [--timeout] / exec kill [--signal] 管理后台进程（进程结束后在沙箱 Stop/Destroy 前仍可读有界日志与退出码）。
- **流式文件树拷贝（bowl sandbox cp）**: 支持 <id>:<sandboxPath> 与本机路径双向单文件/目录树拷贝，委托 control.CopyToSandbox / CopyFromSandbox 单次流式传输（保留权限位、mtime、空目录与字面软链，-L/--follow-link 显式解引用）。支持 RUNNING 态（经 Guest 视图强一致，覆盖 RootFS、Mounts 与 /tmp）及 STOPPED/ERROR 态（经持久化挂载表直连持久卷工作区，不含已清空 /tmp；写方向受写锁栅栏保护），明确禁止 PAUSED 态（返回 ErrInvalidState）。目标路径碰撞规则对齐 cp -a / docker cp（支持 /. 合并，禁目录覆写普通文件），覆写已有文件采用同目录临时文件落盘后原子替换（零尾部旧字节残留），双向解包严格阻断软链越界逃逸。**Errors**: ErrAlreadyExists, ErrSandboxNotFound, ErrVolumeNotFound, ErrBranchNotFound, ErrRefNotFound, ErrSubpathNotFound, ErrNotDirectory, ErrIsDirectory, ErrMountNotFound, ErrMountPathInUse, ErrMountBusy, ErrSecretNotFound, ErrPolicyInvalid, ErrWriteSessionHeld, ErrSandboxNotRunning, ErrSandboxRunning, ErrExecNotFound, ErrCommandNotFound, ErrCommandNotExecutable, ErrTimeout, ErrInvalidState, ErrReadOnly, ErrEmptyUpper, ErrPathNotFound, ErrPathEscaped, ErrQuotaExceeded, ErrResourceExhausted, ErrRemoteUnavailable, ErrIntegrityMismatch, ErrLocalCapacityExhausted, ErrInvalidInput。

### Intention 6：宿主机逻辑凭证管理（Host Secret Vault Commands）

*通过 control 管理跨沙箱复用的宿主机逻辑凭证目录，明文仅经标准输入或只读文件传入，全 CLI 永不回显明文。*

```bash
bowl secret set <name> (--value-stdin | --value-file <path>) [--raw] [--format-hint <prefix>]            # -> SecretMeta
bowl secret ls [-n|--limit N] [--cursor C]                                                               # -> {items: []SecretMeta, nextCursor}
bowl secret inspect <name>                                                                               # -> SecretMeta
bowl secret rm (<name>... | -)                                                                           # -> []BatchResult
```

- **规则**: 全部凭证命令委托 control 的宿主机凭证代理接口（零明文回显）。bowl secret set 强制要求且仅允许二选一传入 --value-stdin 或 --value-file <path>（严禁提供明文命令行参数 --value，防范进程列表与命令历史泄露；未传或同传返回退出码 2 ErrInvalidInput）；默认裁剪输入末尾单个 \r\n 或 \n 防止 echo/编辑器尾换行静默污染凭证（传入 --raw 禁用裁剪），内嵌 \r/\n/\0 控制字符由服务端硬拒绝（ErrInvalidInput）；--format-hint 可选声明占位符前缀（如 sk-、ghp_），原地更新省略该标志时保留原有 FormatHint（传空串清空）；返回与查询的 SecretMeta 均含 12 位不可逆短指纹 fingerprint 便于轮换核验。bowl secret rm 支持变参 <name>... 或 stdin - 顺序批处理并返回 []BatchResult，若目标凭证被任一未销毁沙箱引用则返回 ErrSecretInUse（退出码 3，可经 bowl sandbox ls --secret <name> 定位占用沙箱）。**Errors**: ErrSecretNotFound, ErrSecretInUse, ErrInvalidInput。

## 3. 生命周期与核心红线

- **CLI-INV-1（无状态短命执行边界）**: 所有 bowl 子命令（含 bowl mount）均为短命无状态调用，绝不在 CLI 进程内常驻后台守护循环，也不引入客户端全局挂载守护进程（每次 bowl mount 仅派生该挂点独立 mount 进程）。
- **CLI-INV-2（本机上下文、纯净管道流与零挂起契约）**: 版本命令省略 --volume/-b 时必经服务端 control.ResolveClientMount(clientID, canonicalCwd) 按工作目录（-C/--cwd 优先于进程 cwd）最长前缀解析，绝不跨挂载边界提交；所有命令严格非交互执行（缺参立即以退出码 2 失败绝不挂起），stdout 仅输出纯净数据（--json 单一 camelCase 文档、-q 主键 ID 流或非 TTY 无表头 ANSI-free TSV），诊断与提示一律输出至 stderr。
