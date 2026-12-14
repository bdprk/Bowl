# Multi-Volume Sandbox

> **Canon Happy Paths — Multi-Volume Sandbox（READ-ONLY）** · Parent Index: [Happy Paths](./README.md) · Root: [Bowl — Architecture Canon](../README.md) · 覆盖多卷纯 Guest 保活沙箱全生命周期、流式执行与托管后台进程、流式文件树拷贝、外部动态热挂载/卸载与统一热/离线提交的 **16 个 CLI 原子操作**（共 19 条活跃原子 Happy Path：HP-SBX-1..22（新增 sandbox run），其中 HP-SBX-3 与 HP-SBX-5 已废弃）。严格线性成功路径，完整语义错误请查阅 sandbox、egress、control 与 Bowl CLI 第 2 节。仅通过 **/canon** 编辑。

## 1. 核心原子操作（Core Atomic Operations）

### HP-SBX-1 · 创建纯保活多卷沙箱（零拷贝派生根卷、风格 A 嵌套挂载与独立瞬态配额）

- **Given**: 本地镜像 python:3.12（或已定制基础卷 rootfs）、可写工作区卷 ws（分支 main）与只读数据卷 data（存在不可变提交 c001）均已存在，且不存在名为 sbx-1 的沙箱。

**When**:

```bash
# 并行主力模式：基于 --image（或 --from-volume rootfs:main）零拷贝派生沙箱专属托管根卷，多沙箱无限并行无写锁冲突
# 支持风格 A 键值 --mount、简写 <vol>=<path>[:ro] 及按路径段边界合法嵌套（如 /workspace 与 /workspace/data）
# 独立 /tmp 瞬态配额 --ephemeral-bytes（默认 1Gi）与 Volume.Quota 完全解耦；直挂具名持久卷仍可用 --volume rootfs [-b main]
$ bowl sandbox create sbx-1 --image python:3.12 \
    --mount ws=/workspace --mount vol=data,commit=c001,target=/workspace/data \
    --vcpus 2 --memory 2Gi --shm-bytes 128Mi --ephemeral-bytes 1Gi --network none \
    --env APP_ENV=dev --workdir /workspace --user 1000 --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox create sbx-1 --image python:3.12 --mount ws=/workspace --mount vol=data,commit=c001,target=/workspace/data ... --json
└─ control.CreateSandbox("sbx-1", opts)                                     -> SandboxInfo      # 三选一根源校验 + 静态预检无重复可写 (volumeID, branch)
   ├─ volume.CreateFromImage(managedRootVolID, "python:3.12", ..., "sbx-1") -> VolumeInfo       # 零拷贝派生沙箱专属托管根卷（OwnerSandboxID="sbx-1"，零锁冲突）
   └─ sandbox.Create(spec)                                                  -> SandboxInfo      # 合并 ImageConfig 的 Env/WorkDir/User、合法嵌套挂载与独立 /tmp 限额，进入 CREATED 态
      └─ egress.ValidatePolicy("none", nil)                                 -> nil
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一合法 camelCase JSON（-q 仅输出 sandboxID），其中 sandboxID 为 "sbx-1"、state 为 "CREATED"、rootVolumeID 为 "rootfs"、rootBranch 为 "main"、network.mode 为 "none"，resources 满足 vcpus=2、memoryBytes=2147483648（2Gi）、shmBytes=134217728（128Mi），execDefaults 包含 workDir="/workspace"、user="1000" 与 env 含 "APP_ENV=dev"（绝不含真实凭证明文），startedAt/exitedAt/exitCode 为 null 且 exitReason 为 ""。
- 返回的 mounts 包含 2 条记录：/workspace 绑定 ws 分支 main（readOnly=false）与 /data 绑定 data 提交 c001（readOnly=true）。
- bowl session ls --json 确认尚未抢占任何活跃写/读会话；底层卷 rootfs、ws、data 的提交与工作区均零变更。

### HP-SBX-2 · 启动保活多卷沙箱并原子抢占多卷会话（支持多目标 / stdin - 批量）

- **Given**: 多卷沙箱 sbx-1（含零拷贝派生托管根卷或直挂根卷、可写挂载 ws:main 与只读挂载 data:c001）处于 CREATED（或 STOPPED / ERROR）态，且各可写卷分支当前无活跃写会话（基于同一基础镜像/模板卷创建的其他并行沙箱 sbx-2 因各自持有独立托管根卷而互不阻塞）。

**When**:

```bash
$ bowl sandbox start sbx-1 --json
# 支持多位置参数 <id>... 或 stdin '-' 顺序批量启动（如 bowl sandbox start sbx-1 sbx-2 --json）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox start sbx-1 --json
└─ control.StartSandbox("sbx-1")                                            -> SandboxInfo      # 原子抢占 rootfs/ws 写会话与 data 只读会话并开启自动续期
   ├─ sandbox.Start("sbx-1")                                                -> SandboxInfo      # RUNNING，直通映射多卷、纯 Guest 隔离启动保活 Init（刷新 startedAt，清空上次退出诊断）
   │  └─ egress.Bind("sbx-1", "none", nil)                                  -> NetAttachment    # 绑定隔离网络（none 仅保留环回禁外联）
   └─ sandbox.WatchExit("sbx-1")                                            -> ExitEvent        # control 后台订阅退出事件，终态时持久化 exitCode/exitReason/exitedAt 并回收会话
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出 1 项 []BatchResult JSON 数组：[{target: "sbx-1", ok: true, sandbox: SandboxInfo}]（失败项携带结构化 error: {code, message}；stdin '-' 空输入返回 [] 且退出码为 0；-q 仅输出 sbx-1），其中 sandbox.state 为 "RUNNING"、bootCommitID 等于 rootfs:main 当前 HeadCommitID、headCommitID 等于 bootCommitID、ephemeralBytes 为 0、startedAt 非空且 exitedAt/exitCode 为 null、exitReason 为 ""。
- bowl session ls --json 返回 3 条归属 owner="sbx-1" 且 kind="sandbox" 的活跃会话：rootfs:main（write）、ws:main（write）与 data:c001（read）。
- 无外部命令触发时沙箱凭借内置保活 Init 持续保持 RUNNING 态，且沙箱内不暴露任何 Bowl control 通道或 CLI；未关联卷保持零变更。

### HP-SBX-3 [Deprecated] · 自定义入口任务自然退出与 WatchExit 自动回收会话

- **Deprecated**: Bowl 沙箱已统一收敛为「纯保活 Init + 托管 bowl sandbox exec」运行模型（不再支持自定义 PID 1 Entrypoint/Cmd）。一次性任务与后台常驻服务统一通过 HP-SBX-4（同步流式执行）与 HP-SBX-18..20（后台托管执行、日志、等待、列举与终止）承接；保留原编号不重排以维持历史引用有效。

### HP-SBX-4 · 运行期流式命令执行、退出码隔离与 /tmp 瞬态配额计量

- **Given**: 多卷保活沙箱 sbx-1 处于 RUNNING 态，挂载根卷 rootfs:main（/）与可写卷 ws:main（/workspace），两卷剩余配额充足。

**When**:

```bash
# 机器消费模式（--json 下客体执行完毕无论 exitCode 是否为 0，CLI 退出码固定为 0；控制面失败才非 0 退出并输出 error 信封）
$ bowl --json sandbox exec sbx-1 --workdir /workspace --env BUILD_ID=42 --user 1000 --timeout 30s -- \
    sh -c "echo tmp > /tmp/work && echo v1 > /workspace/out.txt && cat /workspace/out.txt"
# 交互终端与显式输入透传（非 TTY 默认关闭 stdin 防卡死；-i/--stdin 显式透传输入；-t/--tty 分配 PTY 并同步窗口缩放）
# 非 --json 模式下 Bowl 控制面错误严格隔离至 125（控制面/参数错误）、126（不可执行）、127（命令不存在）、124（超时）、130/143（本机信号中断）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl --json sandbox exec sbx-1 --workdir /workspace --env BUILD_ID=42 --user 1000 --timeout 30s -- sh -c "..."
└─ control.ExecSandbox("sbx-1", req)                                        -> ExecSession      # 创建传输无关流式执行会话（合并 ExecDefaults；收集有界输出并等待结果）
   └─ sandbox.Exec("sbx-1", req)                                            -> ExecSession
      ├─ sandbox(local): meter /tmp against Resources.EphemeralBytes        -> nil              # /tmp 瞬态写入由 sandbox 就地按独立配额硬限额计量（零跨层耦合 Volume.Quota）
      ├─ volume.WriteFile(writeScope, "/out.txt", 0, "v1\n")                -> (3, 3)           # 持久写入直通 ws:main 工作区（无离线回写层）
      │  └─ git.WriteFile("ws", "main", "/out.txt", 0, "v1\n")              -> (3, 3)
      │     └─ layer.WriteFile(upperID, "/out.txt", 0, "v1\n")              -> (3, 3)
      └─ ExecSession.Wait()                                                 -> ExecResult       # {execId, pid, exitCode: 0, exited: true, timedOut: false, status: "exited"}
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一合法 ExecJSONResult JSON：execId 非空、pid > 0、exitCode 为 0、exited 为 true、timedOut 为 false、status 为 "exited"、stdout 为 "v1\n"、stdoutEncoding 为 "utf-8"、stdoutTruncated 为 false、stdoutBytes 为 3、stderr 为 ""（若输出含非法 UTF-8 字节则自动切为 base64 编码且 stdoutEncoding 为 "base64"；单流默认上限 4 MiB，可由 --max-output-bytes 调整）。
- bowl sandbox inspect sbx-1 --json 显示 ephemeralBytes > 0 且 ephemeralEntries >= 1（独立受限于 resources.ephemeralBytes / resources.ephemeralEntries，不占用也不影响任何持久卷的 Volume.Quota）。
- bowl status --volume ws --branch main --json 显示 dirty 为 true，且 /out.txt 已实时直通落入 ws:main 工作区（未产生自动提交）；只读挂载 data 保持零变更。

### HP-SBX-5 [Deprecated] · 沙箱 Guest 内执行 bowl CLI 就近热提交静态挂载

- **已废弃说明**: 沙箱已严格收口为纯 Guest 隔离执行环境（绝不向沙箱内暴露 Bowl control 通道、mount 代理或 Bowl CLI），所有命令执行、动态热挂载与不停机定向热提交均由外部宿主机控制面发起（定向热提交统一见 HP-SBX-6，运行期动态热挂载见 HP-SBX-16..17）。保留原编号不重排以维持历史引用有效。

### HP-SBX-6 · 宿主机不停机定向热提交沙箱可写卷（统一 bowl commit --sandbox）

- **Given**: 沙箱 sbx-1 处于 RUNNING（或 PAUSED）态，目标可写挂载 /workspace（ws:main）存在新的未提交持久变更（省略 --target 时默认指向根卷 /），且 /tmp/work 存在瞬态文件。（停机/异常态离线提交见 HP-SBX-21。）

**When**:

```bash
$ bowl commit --sandbox sbx-1 --target /workspace -m "checkpoint after build" --json
# 支持一次热提交沙箱全部可写挂载（自动跳过只读挂载，可组合 --skip-empty）：
$ bowl commit --sandbox sbx-1 --all-mounts --skip-empty -m "checkpoint all" --json
# 提交前可用 bowl status / diff / log --sandbox sbx-1 [--target /workspace] 对称观测变更
```

**Top-Down Flow**:

```text
Bowl CLI: bowl commit --sandbox sbx-1 --target /workspace -m "checkpoint after build" --json
├─ control.GetSandbox("sbx-1")                                              -> SandboxInfo      # 解析 /workspace 绑定的 volumeID="ws" 与 branch="main"
│  └─ sandbox.GetSandbox("sbx-1")                                           -> SandboxInfo
└─ control.CommitSandbox("sbx-1", "/workspace", annotations)                -> CommitInfo       # 成功后更新 control 内存中 ws:main 的 latestHeadCommitID 缓存
   └─ sandbox.Commit("sbx-1", "/workspace", annotations)                    -> CommitInfo       # 先刷清 Guest 内 /workspace OS 脏页并短暂停顿在途写、补刷残余脏页，再封存并立即放行
      └─ volume.Commit("ws", "main", annotations)                           -> CommitInfo
         └─ git.Commit("ws", "main", annotations)                           -> CommitInfo
            └─ layer.SealUpper(upperID)                                     -> LayerID          # 原子封存 ws:main Upper；/tmp 从未进入 volume 自动排除
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出包含新 commitID、branch="main"、annotations["message"]="checkpoint after build" 的 CommitInfo JSON。
- sbx-1 保持原 RUNNING 态零中断，运行期 /tmp/work 文件完好且 ephemeralBytes 未清空；当 --target 为 / 时，bowl sandbox inspect sbx-1 --json 显示 headCommitID 推进至新 commitID（bootCommitID 保持不变）。
- bowl status --volume ws --branch main --json 显示 dirty 恢复为 false；根卷 rootfs 与其余挂载卷未受影响。

### HP-SBX-7 · 暂停运行中沙箱并保持会话与在线状态（支持多目标 / stdin - 批量）

- **Given**: 沙箱 sbx-1 处于 RUNNING 态，已持有 rootfs:main 与 ws:main 沙箱写会话及 data:c001 只读会话。

**When**:

```bash
$ bowl sandbox pause sbx-1 --json
# 支持多位置参数 <id>... 或 stdin '-' 顺序批量暂停（如 bowl sandbox ls --state running -q | bowl sandbox pause - --json）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox pause sbx-1 --json
└─ control.PauseSandbox("sbx-1")                                            -> SandboxInfo      # 保持全部沙箱会话及后台自动续期
   └─ sandbox.Pause("sbx-1")                                                -> SandboxInfo      # 挂起沙箱内全部计算进程 -> PAUSED
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出 1 项 []BatchResult JSON 数组：[{target: "sbx-1", ok: true, sandbox: SandboxInfo}]，其中 sandbox.sandboxID 为 "sbx-1"、sandbox.state 为 "PAUSED"（支持 variadic <id>... 与 stdin '-' 批量，-q 仅输出 sbx-1）。
- bowl session ls --json 确认 sbx-1 持有的全部 sandbox 会话保持活跃（rootfs:main 与 ws:main 写互斥锁不释放）。
- PAUSED 态下 /tmp 内容与 ephemeralBytes/ephemeralEntries 保持不变，定向热提交（bowl commit --sandbox）仍可执行；由于 Guest 计算已冻结，PAUSED 态下禁止 bowl sandbox cp 与 bowl sandbox exec（返回 ErrInvalidState）。

### HP-SBX-8 · 恢复已暂停沙箱继续执行（支持多目标 / stdin - 批量）

- **Given**: 沙箱 sbx-1 处于 PAUSED 态，全部进程处于挂起状态且沙箱会话持续有效。

**When**:

```bash
$ bowl sandbox resume sbx-1 --json
# 支持多位置参数 <id>... 或 stdin '-' 顺序批量恢复
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox resume sbx-1 --json
└─ control.ResumeSandbox("sbx-1")                                           -> SandboxInfo
   └─ sandbox.Resume("sbx-1")                                               -> SandboxInfo      # 恢复沙箱内全部挂起进程 -> RUNNING
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出 1 项 []BatchResult JSON 数组：[{target: "sbx-1", ok: true, sandbox: SandboxInfo}]，其中 sandbox.sandboxID 为 "sbx-1"、sandbox.state 为 "RUNNING"（支持 variadic <id>... 与 stdin '-' 批量，-q 仅输出 sbx-1）。
- 随后执行 bowl sandbox exec sbx-1 -- echo alive 退出码为 0 且 stdout 输出 "alive"。
- 暂停前的进程内存上下文、多卷挂载视图与 /tmp 瞬态文件保持完整未丢失。

### HP-SBX-9 · 宿主机向运行中沙箱流式拷贝文件或目录（原子覆写与元信息保真）

- **Given**: 沙箱 sbx-1 处于 RUNNING 态，宿主机本地文件 ./app.conf（128 字节，权限 0644）或可执行脚本 ./deploy.sh（0755）及含空目录与软链的目录存在，沙箱内 /workspace/app.conf 已有 500 字节旧内容且 ws 卷配额充足。（停机/异常态离线拷贝见 HP-SBX-21。）

**When**:

```bash
$ bowl sandbox cp ./app.conf sbx-1:/workspace/app.conf --json
# 支持单文件与目录递归拷贝（目标路径碰撞对齐 cp -a / docker cp 规则，支持 /. 合并与 -L/--follow-link 显式解引用）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox cp ./app.conf sbx-1:/workspace/app.conf --json
└─ control.CopyToSandbox("sbx-1", "/workspace/app.conf", stream, opts)      -> CopyResult       # 单次流式文件树传输（携带精确 size、mode、mtime、空目录与软链）
   └─ sandbox.CopyTo("sbx-1", "/workspace/app.conf", stream, opts)          -> CopyResult       # RUNNING 态经 Guest 视图同目录临时文件落盘并原子替换（零尾部旧字节残留，与 Guest 页缓存强一致）
      └─ volume.WriteFile / Rename / SetAttr (ws:main)                      -> CopyResult       # 校验 ws Volume.Quota，直通持久化工作区
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；JSON 返回 {copiedBytes: 128, copiedEntries: 1}。
- 在沙箱内执行 bowl sandbox exec sbx-1 -- wc -c /workspace/app.conf 输出精确为 128（无任何旧文件尾部字节残留），且内容与宿主机 ./app.conf 逐字节一致；拷贝脚本与目录时权限位（如 0755）、mtime、空子目录与字面软链均完整保留。
- bowl status --volume ws --branch main --json 显示 dirty 为 true；宿主机源文件与沙箱其余挂载卷保持零变更。

### HP-SBX-10 · 从运行中沙箱流式拷贝目录至宿主机（保真与软链防逃逸）

- **Given**: 沙箱 sbx-1 处于 RUNNING 态，沙箱内 /workspace/artifacts 目录包含 2 个文件（共 256 字节，含 0755 可执行脚本）、1 个空子目录与 1 条相对软链，宿主机目标目录 ./artifacts-out 尚不存在。（停机/异常态离线拷贝见 HP-SBX-21。）

**When**:

```bash
$ bowl sandbox cp sbx-1:/workspace/artifacts ./artifacts-out --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox cp sbx-1:/workspace/artifacts ./artifacts-out --json
└─ control.CopyFromSandbox("sbx-1", "/workspace/artifacts", opts)           -> FileTreeStream   # 单次流式文件树拉取（RUNNING 态经 Guest 视图读取，保障 Guest 脏页实时可见）
   └─ sandbox.CopyFrom("sbx-1", "/workspace/artifacts", opts)               -> FileTreeStream   # 打包文件/目录/软链条目与精确元信息；CLI 端解包严格禁止穿过软链写穿 ./artifacts-out 边界
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；JSON 返回 {copiedBytes: 256, copiedEntries: 5}（目录、空子目录、软链及 2 个文件）。
- 宿主机 ./artifacts-out 下全部文件与沙箱内 /workspace/artifacts 逐字节一致，可执行权限、空子目录与字面软链完整保留，且目标目录外零文件被触碰。
- 沙箱保持 RUNNING 原状态且 ws 卷与 /tmp 零状态变更。

### HP-SBX-11 · 优雅超时停机（先刷脏、超时自动强杀、幂等并保留持久工作区）

- **Given**: 沙箱 sbx-1 处于 RUNNING（或 PAUSED）态，/workspace/input.txt 存在未提交持久写入，且 /tmp/work 占用非零 ephemeralBytes。

**When**:

```bash
$ bowl sandbox stop sbx-1 --timeout 10s --json
# -t/--timeout 默认 10s（到期自动升级强杀）；支持多位置参数 <id>... 或 stdin '-' 批量停机；对已 STOPPED/ERROR 沙箱幂等返回成功且保留原状态与 exitReason
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox stop sbx-1 --timeout 10s --json
└─ control.StopSandbox("sbx-1", 10s, false)                                 -> SandboxInfo      # 停机后持久化 exitReason="stopped"、exitCode=0、exitedAt，并原子释放全部 sandbox 会话
   └─ sandbox.Stop("sbx-1", 10s, false)                                     -> SandboxInfo      # 先刷清 Guest 脏页至持久化 Upper，优雅停机（超 10s 自动升级强杀记 "killed"），清 /tmp 与后台进程表
      ├─ egress.Unbind("sbx-1")                                             -> nil              # 原子解绑隔离网络与瞬态占位符上下文
      └─ sandbox(local): clear /tmp & reset EphemeralBytes=0                    -> nil              # 归零 RootFS 瞬态配额占用
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出 1 项 []BatchResult JSON 数组：[{target: "sbx-1", ok: true, sandbox: SandboxInfo}]，其中 sandbox.state 为 "STOPPED"、exitReason 为 "stopped"、exitCode 为 0、exitedAt 非空、ephemeralBytes 为 0、ephemeralEntries 为 0（重复对已 STOPPED 沙箱执行 stop 仍幂等返回退出码 0）。
- bowl session ls --json 中归属 sbx-1 的全部会话已清空；rootfs:main 与 ws:main 可立即被 bowl mount 或其他沙箱抢占写入。
- bowl status --volume ws --branch main --json 显示 dirty 为 true，且 /workspace/input.txt 完整保留在 ws:main 持久化工作区（可通过 HP-SBX-21 离线 cp 或 commit --sandbox）。

### HP-SBX-12 · 强制立即停机并回收瞬态配额、网络与会话（支持多目标 / stdin - 批量）

- **Given**: 沙箱 sbx-1 处于 RUNNING 或 PAUSED 态，沙箱内进程阻塞未响应优雅停机，且仍持有全部卷会话、网络绑定与 /tmp 瞬态配额。

**When**:

```bash
$ bowl sandbox stop sbx-1 --force --json
# 支持 -f 短选项（等价 --timeout 0）、多位置参数 <id>... 与 stdin '-' 批量强制停机
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox stop sbx-1 --force --json
└─ control.StopSandbox("sbx-1", 0, true)                                    -> SandboxInfo      # 立即强停，持久化 exitReason="killed" 与 exitedAt，并原子释放全部 sandbox 会话
   └─ sandbox.Stop("sbx-1", 0, true)                                        -> SandboxInfo      # 立即强杀 Guest，保留已直通落达 volume 的持久化写入，清 /tmp 与后台进程表
      ├─ egress.Unbind("sbx-1")                                             -> nil              # 原子解绑隔离网络与瞬态占位符上下文
      └─ sandbox(local): clear /tmp & reset EphemeralBytes=0                    -> nil              # 释放 RootFS 瞬态配额
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出 1 项 []BatchResult JSON 数组：[{target: "sbx-1", ok: true, sandbox: SandboxInfo}]，其中 sandbox.state 为 "STOPPED"、exitReason 为 "killed"、exitedAt 非空、ephemeralBytes 为 0、ephemeralEntries 为 0（-q 仅输出 sbx-1）。
- bowl session ls --json 确认 sbx-1 的全部写/读会话均已释放；已直通落入 volume 持久化工作区的写入完好保留且可离线 cp/commit。
- 其余正在运行的沙箱与非关联逻辑卷保持零影响。

### HP-SBX-13 · 销毁沙箱实例并保留关联逻辑卷（支持多目标 / stdin - 批量与 -f/--force 强停并销毁）

- **Given**: 沙箱 sbx-1 处于 STOPPED（或 CREATED / ERROR）态，沙箱 sbx-2 处于 RUNNING（或 PAUSED）态，二者关联根卷 rootfs 与附加挂载卷 ws、data。

**When**:

```bash
# 模式 A：销毁已停机沙箱（支持多位置参数 <id>... 或 stdin '-' 顺序批量销毁）
$ bowl sandbox rm sbx-1 --json

# 模式 B：对运行中或暂停中沙箱一步执行强制停机并销毁（-f / --force）
$ bowl sandbox rm sbx-2 -f --json
```

**Top-Down Flow**:

```text
[A] Bowl CLI: bowl sandbox rm sbx-1 --json
    └─ control.DestroySandbox("sbx-1")                                      -> nil
       └─ sandbox.Destroy("sbx-1")                                          -> nil              # 清理沙箱实例元数据与后台日志，不影响任何关联逻辑卷

[B] Bowl CLI: bowl sandbox rm sbx-2 -f --json（支持 variadic <id>... 与 stdin '-' 顺序批处理）
    ├─ control.StopSandbox("sbx-2", 0, true)                                -> SandboxInfo      # 强制停机、解绑 egress、清 /tmp 并释放全部会话
    │  └─ sandbox.Stop("sbx-2", 0, true)                                    -> SandboxInfo
    └─ control.DestroySandbox("sbx-2")                                      -> nil
       └─ sandbox.Destroy("sbx-2")                                          -> nil              # 彻底移除实例元数据
```

**Then (E2E Observable Outcomes)**:

- 两次调用退出码均为 0；--json 均返回 []BatchResult 数组（每项为 {target, ok: true}，失败项携带结构化 error: {code, message}；-q 仅输出成功销毁的 sandboxID）。
- bowl sandbox ls --json 不再包含 sbx-1 与 sbx-2；bowl session ls --json 不再存在归属二者的活跃会话。
- 关联逻辑卷 rootfs、ws、data 及其全部提交、分支与工作区变更均完好保留。

### HP-SBX-16 · 外部动态热挂载附加逻辑卷至运行中沙箱（持久化至 Mounts）

- **Given**: 沙箱 sbx-1 处于 RUNNING（或 PAUSED / CREATED / STOPPED）态，附加卷 extra（分支 main）当前无活跃写会话，且沙箱内尚未在 /extra 挂载任何卷。

**When**:

```bash
$ bowl sandbox mount sbx-1 vol=extra,branch=main,target=/extra --json
# 统一采用风格 A 键值语法 vol=<id>[,branch=<b>|commit=<c>][,subpath=<p>],target=<path>[,ro]（支持高频简写 extra=/extra[:ro] 及合法嵌套如 target=/workspace/extra；只读分支挂载遵循与 bowl mount 一致的 RefreshReadMount + AckBranchHead 快照收敛）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox mount sbx-1 extra:main=/extra --json
└─ control.AttachSandboxMount("sbx-1", mount)                               -> SandboxInfo      # 运行/暂停态原子抢占 extra:main 沙箱写会话并纳入自动续期
   └─ sandbox.AttachMount("sbx-1", mount)                                   -> SandboxInfo      # 动态挂入 /extra（零重启生效，不污染 rootfs 持久卷）并持久化至 Mounts
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 返回更新后的 SandboxInfo JSON，mounts 中新增 mountPath="/extra"、volumeID="extra"、ref={kind:"branch", value:"main"}、readOnly=false。
- 运行态下 bowl session ls --json 新增归属 owner="sbx-1"、kind="sandbox" 的 extra:main 写会话；在沙箱内执行 bowl sandbox exec sbx-1 -- sh -c "echo hi > /extra/a.txt" 立即生效且可经 bowl commit --sandbox sbx-1 --target /extra 热提交。
- 若未显式卸载，后续 bowl sandbox stop 再 bowl sandbox start sbx-1 时 /extra 自动恢复挂载；rootfs:main 保持零污染。

### HP-SBX-17 · 外部动态卸载沙箱附加挂载并立即释放会话

- **Given**: 运行中沙箱 sbx-1 已挂载可写附加卷 extra:main 于 /extra（见 HP-SBX-16），且 /extra/a.txt 已完成持久直通写入（当前无进程占用 /extra，或传入 -f/--force 强制分离）。

**When**:

```bash
$ bowl sandbox umount sbx-1 /extra --json
# 支持别名 bowl sandbox unmount 及 -f/--force 强制分离；严禁卸载根卷 /
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox umount sbx-1 /extra --json
└─ control.DetachSandboxMount("sbx-1", "/extra", false)                     -> SandboxInfo      # 卸载成功后原子释放 extra:main 沙箱会话
   └─ sandbox.DetachMount("sbx-1", "/extra", false)                         -> SandboxInfo      # 从沙箱命名空间摘除 /extra 并从持久化 Mounts 移除（保留 volume 工作区）
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 返回更新后的 SandboxInfo JSON，mounts 中不再包含 /extra。
- bowl session ls --json 确认归属 sbx-1 的 extra:main 会话已立即释放（其他沙箱或宿主机 bowl mount 可立刻抢占写入）；sbx-1 仍保持 RUNNING 态。
- bowl status --volume extra --branch main --json 仍显示 dirty=true（/extra/a.txt 完整保留，未自动提交）；rootfs:main 零残留空目录污染。

### HP-SBX-18 · 后台托管执行与日志查看（bowl sandbox exec -d / exec logs）

- **Given**: 多卷保活沙箱 sbx-1 处于 RUNNING 态，挂载 /workspace（ws:main）。

**When**:

```bash
# 1. 后台脱钩启动受托管进程（立即返回 execId 与 pid）
$ bowl sandbox exec -d sbx-1 --workdir /workspace -- sh -c "echo boot && sleep 60" --json

# 2. 按 execId 拉取或流式跟踪有界 stdout/stderr 日志（进程结束后仍可读，直至沙箱 Stop/Destroy）
$ bowl sandbox exec logs sbx-1 exec-01 --tail 100 --json
```

**Top-Down Flow**:

```text
[1] Bowl CLI: bowl sandbox exec -d sbx-1 --workdir /workspace -- sh -c "..." --json
    └─ control.ExecSandbox("sbx-1", ExecRequest{Detach: true, ...})         -> ExecSession      # 登记受托管后台进程并立即返回 ExecInfo
       └─ sandbox.Exec("sbx-1", ExecRequest{Detach: true, ...})             -> ExecSession

[2] Bowl CLI: bowl sandbox exec logs sbx-1 exec-01 --tail 100 --json
    └─ control.ReadSandboxExecLogs("sbx-1", "exec-01", opts)                -> []ExecLogEntry   # 读取带时间戳与 stdout/stderr 标记的有界日志（支持 -f/--follow 与 --since）
       └─ sandbox.ReadExecLogs("sbx-1", "exec-01", opts)                    -> []ExecLogEntry
```

**Then (E2E Observable Outcomes)**:

- 步骤 1 退出码为 0，立即返回 ExecInfo JSON（execId="exec-01"、pid > 0、state="RUNNING"、startedAt 非空），不阻塞当前 CLI。
- 步骤 2 退出码为 0，返回含 timestamp、stream="stdout" 与 data="boot\n" 的日志条目；即便该后台进程已结束，在沙箱 Stop/Destroy 前再次调用 exec logs 仍可完整读取保留的有界日志。
- 沙箱保持 RUNNING 原状态，其余后台进程与卷挂载均不受影响。

### HP-SBX-19 · 等待与终止受托管后台进程（bowl sandbox exec wait / exec kill）

- **Given**: 运行中沙箱 sbx-1 内存在受托管后台进程 exec-01（运行中）与 exec-02（已自然退出且退出码为 0）。

**When**:

```bash
# 1. 等待后台进程结束（若已结束则立即返回持久化 ExecResult，消除竞态；支持 --timeout）
$ bowl sandbox exec wait sbx-1 exec-02 --timeout 30s --json

# 2. 终止仍在运行的后台进程
$ bowl sandbox exec kill sbx-1 exec-01 --signal SIGTERM --json
```

**Top-Down Flow**:

```text
[1] Bowl CLI: bowl sandbox exec wait sbx-1 exec-02 --timeout 30s --json
    └─ control.WaitSandboxExec("sbx-1", "exec-02", 30s)                     -> ExecResult       # 已退出则直接返回持久化 ExecResult，运行中则阻塞至结束或超时
       └─ sandbox.WaitExec("sbx-1", "exec-02", 30s)                         -> ExecResult

[2] Bowl CLI: bowl sandbox exec kill sbx-1 exec-01 --signal SIGTERM --json
    └─ control.KillSandboxExec("sbx-1", "exec-01", "SIGTERM")               -> nil              # 向指定后台进程投递信号并更新终态
       └─ sandbox.KillExec("sbx-1", "exec-01", "SIGTERM")                   -> nil
```

**Then (E2E Observable Outcomes)**:

- 步骤 1 退出码为 0，stdout 返回 ExecResult JSON（execId="exec-02"、exitCode=0、exited=true、timedOut=false、status="exited"）。
- 步骤 2 退出码为 0，随后 bowl sandbox exec ls sbx-1 --json 显示 exec-01 状态转为 "EXITED" 且 exited 为 false；沙箱 sbx-1 本身保持 RUNNING（保活 Init 不受子进程终止影响）。

### HP-SBX-21 · 停机或异常态离线拷贝与提交产物（STOPPED / ERROR 态 cp 与 commit --sandbox）

- **Given**: 沙箱 sbx-1 已处于 STOPPED（或 ERROR）态，其持久化挂载表绑定 /workspace -> ws:main（持久化工作区含未提交产物 /out/report.txt），且 ws:main 当前无其他活跃写会话。

**When**:

```bash
# 1. 无需重新启动沙箱，直接离线拷贝持久化挂载卷产物至宿主机
$ bowl sandbox cp sbx-1:/workspace/out ./out-local --json

# 2. 无需重新启动沙箱，直接经沙箱挂载路径离线提交目标可写卷
$ bowl commit --sandbox sbx-1 --target /workspace -m "commit after stop" --json
```

**Top-Down Flow**:

```text
[1] Bowl CLI: bowl sandbox cp sbx-1:/workspace/out ./out-local --json
    └─ control.CopyFromSandbox("sbx-1", "/workspace/out", opts)             -> FileTreeStream   # 按持久化 Mounts 路由至 ws:main 离线读取（不含已清空 /tmp）
       └─ sandbox.CopyFrom("sbx-1", "/workspace/out", opts)                 -> FileTreeStream
          └─ volume (ws:main 持久化工作区)                                   -> FileTreeStream

[2] Bowl CLI: bowl commit --sandbox sbx-1 --target /workspace -m "commit after stop" --json
    ├─ control.GetSandbox("sbx-1")                                          -> SandboxInfo      # 解析 /workspace -> ws:main
    └─ control.CommitSandbox("sbx-1", "/workspace", annotations)            -> CommitInfo       # 校验 ws:main 无其他活跃写会话（复用离线写锁栅栏）后离线提交并刷新 latestHeadCommitID
       └─ sandbox.Commit("sbx-1", "/workspace", annotations)                -> CommitInfo
          └─ volume.Commit("ws", "main", annotations)                       -> CommitInfo
```

**Then (E2E Observable Outcomes)**:

- 步骤 1 退出码为 0，./out-local/report.txt 与持久化工作区逐字节一致且权限完整保留；sbx-1 保持原 STOPPED/ERROR 态未重启。
- 步骤 2 退出码为 0，输出包含新 commitID 的 CommitInfo JSON；bowl status --volume ws --branch main --json 显示 dirty 恢复为 false（当 --target 为 / 时同步推进 sbx-1.headCommitID）。
- sbx-1 的 state 与 exitReason/exitCode/exitedAt 诊断字段保持原值不变；bowl session ls --json 零新增会话。

## 2. 快速路径表（只读列举与查询操作）

| **ID** | **操作** | **When** | **Top-Down Call** | **Expected Outcome** |
| --- | --- | --- | --- | --- |
| **HP-SBX-14** | 列举沙箱（支持按卷、状态与凭证引用过滤） | bowl sandbox ls --volume ws --state running --limit 20 --json（另支持 --secret <name>、--cursor） | Bowl CLI -> control.ListSandboxes("ws", &RUNNING, "", "", 20) -> sandbox.ListSandboxes("ws", &RUNNING, "", "", 20) -> ([]SandboxInfo, nextCursor) | 退出码 0；--state 大小写无关解析（running 等价于 RUNNING），--secret 精确匹配 Network.Policy.Secrets 引用目标凭证的沙箱；JSON 返回统一分页信封 {"items":[...],"nextCursor":"..."}（空结果返回 {"items":[],"nextCursor":""}）；非 TTY 默认输出无表头 TSV 且第 1 列为未截断 SANDBOX_ID（-q 仅输出 SANDBOX_ID，可直接管道接入 bowl sandbox stop/rm -）；零状态变更。 |
| **HP-SBX-15** | 查询单沙箱完整元数据与退出诊断 | bowl sandbox inspect sbx-1 --json | Bowl CLI -> control.GetSandbox("sbx-1") -> sandbox.GetSandbox("sbx-1") -> SandboxInfo | 退出码 0；返回含 state、bootCommitID、headCommitID、mounts、resources、network、execDefaults、ephemeralBytes/Entries、startedAt、exitedAt、exitReason、exitCode 的 SandboxInfo JSON；零状态变更。 |
| **HP-SBX-20** | 列举沙箱内受托管后台进程 | bowl sandbox exec ls sbx-1 --json | Bowl CLI -> control.ListSandboxExecs("sbx-1") -> sandbox.ListExecs("sbx-1") -> []ExecInfo | 退出码 0；JSON 返回该沙箱内受托管后台进程数组（含 RUNNING 与最近 EXITED 项的 execId、pid、cmd、state、startedAt、exitedAt、exitCode、status；空返回 []）；非 TTY 默认输出无表头 TSV 且第 1 列为 EXEC_ID（-q 仅输出 EXEC_ID）；零状态变更。 |
| **HP-SBX-22** | 一步创建启动保活沙箱或执行一次性任务（bowl sandbox run） | bowl sandbox run --image python:3.12 --mount ws=/workspace --rm -- pytest -q（不带 -- <cmd> 时一步 create+start 返回 RUNNING 保活沙箱；省略 <id> 自动生成唯一 ID） | Bowl CLI -> control.CreateSandbox("", opts) -> control.StartSandbox(id) [-> control.ExecSandbox(id, req) -> control.StopSandbox(id) -> control.DestroySandbox(id)] | 不带 -- <cmd> 时退出码 0 并返回 RUNNING 态 SandboxInfo（-q 输出自动生成的 sandboxID；此时传 --rm 返回退出码 2 ErrInvalidInput）；带 -- <cmd> 时透传托管 exec 流与退出码契约，传入 --rm 时命令结束后自动停机并连同派生托管根卷一并销毁，外部持久挂载 ws 保持完整保留。 |
