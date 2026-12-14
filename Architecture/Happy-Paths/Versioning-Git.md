# Versioning (Git)

> **Canon Happy Paths — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../README.md) · 能力域：**Versioning (Git)**（覆盖 Bowl CLI Intention 1 全部 12 类版本控制命令，编号 HP-GIT-1..16，HP-GIT-3 已废弃）。上下文解析统一使用全局 **-C/--cwd <dir>**；bowl commit 统一返回 []CommitResult（失败项采用结构化 error: {code, message}），宿主机远端沙箱热提交同样统一使用 bowl commit --sandbox <id> [--target </path>]（见 [Multi-Volume Sandbox](./Multi-Volume-Sandbox.md) 的 HP-SBX-6）。严格线性成功路径与黑盒 E2E 验收断言；完整语义错误请查阅各模块第 2 节。仅通过 **/canon** 编辑。

## 1. 核心原子操作（Core Atomic Operations）

### HP-GIT-1 · 本地挂载工作目录就近提交与只读快照刷新（bowl commit — Local cwd）

- **Given**: 逻辑卷 ws 的 main 分支挂载在宿主机 /mnt/ws（整卷挂载 Subpath="/"，Dirty=true，存在已同步落达的新增文件 a.txt），本机同时存在指向 ws/main 的活跃只读挂载 /mnt/ws-ro，且当前工作目录位于 /mnt/ws（或通过全局 -C/--cwd /mnt/ws 指定）。

**When**:

```bash
$ bowl commit -m "init workspace" --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl commit -m "init workspace" --json
├─ control.ResolveClientMount(clientID, "/mnt/ws")                              -> SessionInfo       # 按 cwd 最长前缀命中本客户端活跃写挂载（携带 Subpath="/"）
├─ mount.BeginCommitFlush("/mnt/ws")                                            -> CommitFlushLease  # 预刷客户端 OS/MAP_SHARED 脏页，短暂停顿新写并补刷残余脏页
├─ control.Commit("ws", "main", sessionID, "/", {"message": "init workspace"})  -> CommitInfo        # 校验写会话凭证与 scopeSubpath 范围，成功后更新内存 latestHeadCommitID
│  └─ volume.Commit("ws", "main", {"message": "init workspace"})                -> CommitInfo
│     └─ git.Commit("ws", "main", {"message": "init workspace"})                -> CommitInfo        # 不可变版本快照与远端同步边界，原子追加 ReflogEntry，不触发远端同步
│        ├─ layer.SealUpper(upperID)                                            -> deltaLayerID      # 封口分支 Upper 为不可变增量层
│        │  └─ object-store.PutLocal(key, size, payload)                        -> nil               # 仅落本地（SyncStatus=LOCAL）
│        └─ layer.StackLayers([oldBaseLayerID, deltaLayerID])                   -> newBaseLayerID    # 零拷贝结合律叠加新基底并重置分支工作区为空
├─ mount.EndCommitFlush(lease)                                                  -> nil               # 立即放行目标挂载新写进入新工作区
├─ control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, VolumeID: "ws", Mode: &read, State: &active}) -> []SessionInfo
└─ mount.Invalidate("/mnt/ws-ro", nil)                                          -> nil               # 失效本机同分支只读挂载缓存并对齐最新分支头快照
   └─ control.AckBranchHead(roSessionID, newCommitID)                           -> SessionInfo
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一合法 JSON 数组 CommitResult[]（长度为 1），元素包含 volumeID="ws"、branch="main"、mountPath="/mnt/ws"、非空全局唯一 commitID、skipped=false 且无 error 字段；若工作区干净且传入 --skip-empty 则退出码为 0 并返回 skipped=true（默认空工作区返回状态类退出码 3 ErrEmptyUpper）；若传 -q 则仅逐行输出非跳过的 commitID。
- 随后执行 bowl status --volume ws --branch main --json，返回 headCommitID 等于新 commitID、dirty=false、upperBytes=0 与 upperEntries=0；本机只读挂载 /mnt/ws-ro 立即读到新提交快照；bowl log --volume ws --branch main --json 首条记录的 parentIDs 指向原分支头、annotations.message="init workspace" 且 syncStatus="LOCAL"；bowl reflog --volume ws --branch main --json 首条记录 action="commit" 且 newCommitID 等于新 commitID。
- 同卷其他分支（如 dev）、历史提交以及宿主外层或嵌套子挂载均保持原状不被跨界提交；若命中 --subpath 挂载且子路径外存在同分支脏改动，拒绝提交（ErrDirtyOutsideSubpath 退出码 3）并提示改用整卷提交。

### HP-GIT-2 · 本机全部活跃挂载批量提交（bowl commit --all）

- **Given**: 宿主机存在两个活跃写挂载：/mnt/ws-a（卷 ws-a/main，Dirty=true）与 /mnt/ws-b（卷 ws-b/dev，Dirty=false），本机存在指向 ws-a/main 的活跃只读挂载 /mnt/ws-a-ro，同时存在一个运行中多卷沙箱 sbx-1（挂载卷 ws-c/main）。

**When**:

```bash
$ bowl commit --all -m "batch checkpoint" --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl commit --all -m "batch checkpoint" --json
├─ control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, Mode: &write, State: &active}) -> []SessionInfo  # 拉取本客户端活跃写挂载
├─ mount.BeginCommitFlush("/mnt/ws-a")                                                                  -> CommitFlushLease
├─ control.Commit("ws-a", "main", sessionID_a, sess_a.Subpath, {"message": "batch checkpoint"})         -> CommitInfo     # 提交脏挂载，干净卷跳过并标记 skipped=true
│  └─ volume.Commit("ws-a", "main", {"message": "batch checkpoint"})                                    -> CommitInfo
│     └─ git.Commit("ws-a", "main", {"message": "batch checkpoint"})                                    -> CommitInfo
│        ├─ layer.SealUpper(upperID_a)                                                                  -> deltaLayerID
│        │  └─ object-store.PutLocal(key, size, payload)                                                -> nil
│        └─ layer.StackLayers([oldBaseLayerID_a, deltaLayerID])                                         -> newBaseLayerID
├─ mount.EndCommitFlush(lease)                                                                          -> nil
├─ control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, VolumeID: "ws-a", Mode: &read, State: &active}) -> []SessionInfo
└─ mount.Invalidate("/mnt/ws-a-ro", nil)                                                                -> nil
   └─ control.AckBranchHead(roSessionID_a, newCommitID)                                                 -> SessionInfo
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出含 2 个元素的 JSON 数组 CommitResult[]：ws-a 项返回非空 commitID、skipped=false 且无 error 字段；ws-b 项返回 commitID=""、skipped=true 且无 error 字段（批量提交中如有失败项则携带结构化 error={code, message}，仍输出完整数组）。
- 随后执行 bowl status --volume ws-a --branch main --json 显示 dirty=false 且 headCommitID 推进至新 commitID，本机只读挂载 /mnt/ws-a-ro 立即对齐至新提交；ws-b/dev 的 headCommitID 保持不变。
- 运行中沙箱 sbx-1 的挂载卷及其他主机的写挂载均未被本次批量提交触碰。

### HP-GIT-3 [Deprecated] · 沙箱 Guest 内就近热提交静态挂载

- **已废弃说明**: 沙箱已严格收口为纯 Guest 隔离执行环境（绝不向沙箱内暴露 Bowl control 通道、mount 代理或 Bowl CLI），沙箱不停机定向热提交统一由宿主机侧通过 bowl commit --sandbox <id> [--target </path> | --all-mounts] 完成（见 [Multi-Volume Sandbox](./Multi-Volume-Sandbox.md) 的 HP-SBX-6）。保留原编号不重排以维持历史引用有效。

### HP-GIT-4 · 基于分支或提交零拷贝分叉新分支（bowl fork）

- **Given**: 逻辑卷 ws 的 main 分支最新已提交头为 commit-1（无论 main 当前是否处于活跃挂载或是否存在未提交脏改动），且卷内尚无名为 feat-a 的分支。

**When**:

```bash
$ bowl fork feat-a --from main --volume ws --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl fork feat-a --from main --volume ws --json
├─ control.GetBranch("ws", "main")                                     -> BranchInfo     # 若源为分支且 Dirty=true，向 stderr 输出未提交改动保留在源分支的明确警告
└─ control.Fork("ws", Ref{Kind: "branch", Value: "main"}, "feat-a")    -> headCommitID
   └─ volume.Fork("ws", Ref{Kind: "branch", Value: "main"}, "feat-a")  -> headCommitID
      └─ git.Fork("ws", Ref{Kind: "branch", Value: "main"}, "feat-a")  -> headCommitID   # 取源分支 HeadCommitID（不复制未提交 Upper）零拷贝建分支并记 ReflogEntry
         └─ layer.OpenUpper(headBaseLayerID)                           -> newUpperID     # 基于源提交 BaseLayerID 重开独立空 Upper
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 {"volumeID": "ws", "branch": "feat-a", "headCommitID": "commit-1"}，-q 仅输出新分支名 "feat-a"；若源分支 main 存在未提交改动，stderr 输出明确警告（绝不污染 stdout）。
- 随后执行 bowl branch ls --volume ws --json 可见 feat-a，且 bowl status --volume ws --branch feat-a --json 显示 headCommitID="commit-1"、dirty=false、upperBytes=0 与 upperEntries=0。
- 不切换任何现有宿主机挂载目标；源分支 main 的 headCommitID、既有未提交工作区内容及历史提交完全保持原状，feat-a 以全新空 Upper 起步。

### HP-GIT-5 · 删除无活跃引用的非默认分支（bowl branch rm）

- **Given**: 逻辑卷 ws 存在非默认分支 feat-a 与 feat-b，两分支当前均无活跃读写会话、无未销毁关联沙箱，且工作区均干净（Dirty=false；若存在未提交改动须显式传入 -f/--force）。

**When**:

```bash
$ bowl branch rm feat-a feat-b --volume ws --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl branch rm feat-a feat-b --volume ws --json      # 支持可变参 <branch>...（单目标或批量）、-f/--force 及 stdin '-' 逐行输入
└─ control.DeleteBranch("ws", branch, false)   -> nil          # 逐项顺序执行；校验无活跃会话、无未销毁关联沙箱且未传 -f 时分支干净（脏则 ErrDirtyUpper）
   └─ volume.DeleteBranch("ws", branch, false) -> nil
      └─ git.DeleteBranch("ws", branch, false) -> nil          # 移除分支引用并丢弃其 Upper，历史提交留待 GC
         └─ layer.DiscardUpper(upperID)        -> nil
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回长度与目标数一致的 []BatchResult（[{"target": "feat-a", "ok": true}, {"target": "feat-b", "ok": true}]；单目标同样返回长度为 1 的数组，经 stdin - 传入 0 行输入时作为无操作返回 [] 且退出码为 0，失败项携带结构化 error={code, message}）。
- 随后执行 bowl branch ls --volume ws --json，返回的 items 中不再包含 feat-a 与 feat-b。
- 默认分支 main、其他兄弟分支以及原 feat-a/feat-b 指向的历史不可变提交均保持完好，仍可通过原 commitID 查询祖先日志或通过 bowl reflog 追溯。

### HP-GIT-6 · 对比当前分支未提交工作区净差异（bowl diff — Working Tree & --subpath）

- **Given**: 逻辑卷 ws 的 main 分支挂载在宿主机 /mnt/ws，工作区已修改 /src/app.go、新增 /src/util.go 并修改了 /docs/readme.md，尚未提交。

**When**:

```bash
$ bowl -C /mnt/ws diff --subpath /src --json
# 同步支持沙箱上下文对称查询（与 --volume/-b 互斥，省略 --target 默认根卷 /）：
$ bowl diff --sandbox sbx-1 --target /workspace --subpath /src --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl -C /mnt/ws diff --subpath /src --json
├─ control.ResolveClientMount(clientID, "/mnt/ws")                                                          -> SessionInfo
├─ control.GetBranch("ws", "main")                                                                          -> BranchInfo      # 读取 HeadCommitID 作为 baseRef
│  └─ volume.GetBranch("ws", "main")                                                                        -> BranchInfo
│     └─ git.GetBranch("ws", "main")                                                                        -> BranchInfo
└─ control.Diff("ws", Ref{Kind: "commit", Value: headCommitID}, Ref{Kind: "branch", Value: "main"}, "/src", "", 0) -> ([]PathChange, nextCursor)
   └─ volume.Diff("ws", Ref{Kind: "commit", Value: headCommitID}, Ref{Kind: "branch", Value: "main"}, "/src", "", 0) -> ([]PathChange, nextCursor)
      └─ git.Diff("ws", Ref{Kind: "commit", Value: headCommitID}, Ref{Kind: "branch", Value: "main"}, "/src", "", 0) -> ([]PathChange, nextCursor)
         └─ layer.Diff(ViewRef{Kind: "layer", ID: baseLayerID}, ViewRef{Kind: "upper", ID: upperID}, "/src", "", 0) -> ([]PathChange, nextCursor)
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 {items, nextCursor}，items 按 path 字典序包含 /src/app.go（kind="modified"）与 /src/util.go（kind="added"）；非 TTY 管道默认输出无表头 TSV（列序：PATH、KIND、OLD_TYPE、NEW_TYPE）。
- 前缀 /src 之外的改动路径（如 /docs/readme.md）不出现在 items 列表中。
- 纯只读查询，零状态变更：目标分支的 headCommitID、dirty 状态与 Upper 用量均保持不变。

### HP-GIT-7 · 对比单引用或双引用历史差异及行级补丁（bowl diff <baseRef> [<targetRef>] [-p|--patch]）

- **Given**: 逻辑卷 ws 存在历史提交 commit-1 与后继提交 commit-2（同时为当前分支 main 的目标状态），其中 commit-2 删除了 /docs/old.md、修改了文本文件 /src/app.go 的内容并更新了其权限位。

**When**:

```bash
$ bowl diff commit-1 commit-2 --volume ws --limit 50 --json
# 单参数形式：对比 <baseRef> 与当前分支（经 -C/--cwd 或 --branch 解析）
$ bowl -C /mnt/ws diff commit-1 --limit 50 --json
# 行级内容补丁形式（与 --json/-q 互斥）
$ bowl diff commit-1 commit-2 --volume ws -p
```

**Top-Down Flow**:

```text
Bowl CLI: bowl diff commit-1 commit-2 --volume ws --limit 50 --json
└─ control.Diff("ws", Ref{Kind: "commit", Value: "commit-1"}, Ref{Kind: "commit", Value: "commit-2"}, "/", "", 50) -> ([]PathChange, nextCursor)
   └─ volume.Diff("ws", Ref{Kind: "commit", Value: "commit-1"}, Ref{Kind: "commit", Value: "commit-2"}, "/", "", 50) -> ([]PathChange, nextCursor)
      └─ git.Diff("ws", Ref{Kind: "commit", Value: "commit-1"}, Ref{Kind: "commit", Value: "commit-2"}, "/", "", 50) -> ([]PathChange, nextCursor)
         └─ layer.Diff(ViewRef{Kind: "layer", ID: baseLayer1}, ViewRef{Kind: "layer", ID: baseLayer2}, "/", "", 50) -> ([]PathChange, nextCursor)

Bowl CLI: bowl diff commit-1 commit-2 --volume ws -p
├─ control.Diff("ws", Ref{Kind: "commit", Value: "commit-1"}, Ref{Kind: "commit", Value: "commit-2"}, "/", "", 0) -> ([]PathChange, nextCursor)
└─ (逐变更文件) control.StatRef("ws", ref, path) + control.ReadRefFile("ws", ref, path, offset, length)            -> (FileAttr, bytes) # 文本输出 unified diff，二进制输出字节/属性摘要
```

**Then (E2E Observable Outcomes)**:

- --json 模式退出码为 0；stdout JSON 返回 {items, nextCursor}，items 按 path 字典序精确列出 /docs/old.md（kind="deleted", oldType="file"）与 /src/app.go（kind="modified"），单页条目数不超过 50；单参数形式 bowl diff <baseRef> 自动以当前分支作为 targetRef，非 TTY 管道默认输出无表头 TSV（列序：PATH、KIND、OLD_TYPE、NEW_TYPE）。
- -p/--patch 模式退出码为 0；stdout 输出标准 unified diff 文本流，准确展示 /src/app.go 的增删行及权限位变化（二进制/非文本文件输出字节大小与属性变化摘要）；重复调用路径列表返回完全一致的排序与游标。
- 纯只读查询，零挂载创建、零状态变更：卷内所有分支头、提交记录与工作区均保持不变。

### HP-GIT-8 · 活跃写挂载原地整卷合并、按路径裁决与缓存刷新（bowl merge — Full-Volume FF / 3-Way）

- **Given**: 逻辑卷 ws 的目标分支 main 当前由本客户端挂载于 /mnt/ws（ACTIVE 写会话 sessionID，Dirty=false），源分支 feat-a 与 main 存在分叉提交（同时修改了 /config.yaml，其余路径无冲突），本机同时存在指向 ws/main 的活跃只读挂载 /mnt/ws-ro。

**When**:

```bash
$ bowl -C /mnt/ws merge feat-a --resolve /config.yaml=ours -m "merge feat-a" --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl -C /mnt/ws merge feat-a --resolve /config.yaml=ours -m "merge feat-a" --json
├─ control.ResolveClientMount(clientID, "/mnt/ws")                                                           -> SessionInfo       # 解析当前卷 ws、分支 main 与持锁写 sessionID
├─ mount.BeginCommitFlush("/mnt/ws")                                                                         -> CommitFlushLease  # 预刷并短暂停顿本机写挂载
├─ control.Merge("ws", "main", Ref{Kind: "branch", Value: "feat-a"}, sessionID,
│      MergePolicy{Strategy: "fail", PathResolutions: {"/config.yaml": "ours"}, Annotations: {"message": "merge feat-a"}) -> (CommitInfo, false, nil) # 校验 sessionID 为持锁 mount 写会话本人
│  └─ volume.Merge("ws", "main", Ref{Kind: "branch", Value: "feat-a"}, policy)                               -> (CommitInfo, false, nil)
│     └─ git.Merge("ws", "main", Ref{Kind: "branch", Value: "feat-a"}, policy)                               -> (CommitInfo, false, nil) # 按 PathResolutions 裁决冲突并原子产出双父提交与 ReflogEntry
│        ├─ layer.Diff(lcaView, targetView, "/", "", 0)                                                      -> (targetChanges, "")
│        ├─ layer.Diff(lcaView, sourceView, "/", "", 0)                                                      -> (sourceChanges, "")
│        ├─ layer.OpenUpper(targetBaseLayerID)                                                               -> mergeUpperID
│        ├─ layer.ImportEntry(mergeUpperID, sourceBaseLayerID, path, path)                                   -> nil               # 零拷贝引入源分支变更（/config.yaml 保留 ours）
│        ├─ layer.SealUpper(mergeUpperID)                                                                    -> deltaLayerID
│        │  └─ object-store.PutLocal(key, size, payload)                                                     -> nil
│        └─ layer.StackLayers([targetBaseLayerID, deltaLayerID])                                             -> newBaseLayerID
├─ mount.Invalidate("/mnt/ws", nil)                                                                          -> nil               # 立即清除本机写挂载 OS 缓存，原地呈现新分支头视图
├─ mount.EndCommitFlush(lease)                                                                               -> nil               # 放行本机写挂载
├─ control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, VolumeID: "ws", Mode: &read, State: &active}) -> []SessionInfo
└─ mount.Invalidate("/mnt/ws-ro", nil)                                                                       -> nil               # 清除本机同分支只读挂载缓存并对齐最新分支头快照
   └─ control.AckBranchHead(roSessionID, latestCommitID)                                                     -> SessionInfo
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 {commit, fastForward: false, conflicts: []}（当 main 为 feat-a 祖先且未剥离特权位时返回 fastForward: true 且不生成新增量层），三路合并提交的 commit.parentIDs 同时包含原 main 头与 feat-a 头，且 commit.annotations.message="merge feat-a"；--strategy 省略默认 "fail"。
- 用户无需退出 /mnt/ws 或卸载挂载：/mnt/ws 与本机只读挂载 /mnt/ws-ro 立即读到合并后视图（/config.yaml 保留原 main 内容，feat-a 其余新增/修改文件立即可见）；bowl status 显示 headCommitID 等于 commit.commitID 且 dirty=false；bowl reflog 记录本次 action="merge"。
- 源分支 feat-a 的 headCommitID 与工作区状态完全保持原状不被修改；若目标分支由其他客户端或运行中沙箱（Kind=="sandbox"）持写锁，仍原子拒绝返回 ErrWriteSessionHeld（退出码 3）。

### HP-GIT-9 · 隔离系统噪声的子路径增量局部合并（bowl merge --subpath）

- **Given**: 逻辑卷 ws 的目标分支 main 工作区干净（Dirty=false，离线或由本客户端 mount 持锁），源分支 agent-exp 当前头为 agentHead1 且在 /workspace 与 /var/cache 均有已提交变更，需要仅合并 /workspace 变更并剥离特权位。

**When**:

```bash
$ bowl merge agent-exp --subpath /workspace --strategy theirs --strip-privileged -m "sync agent workspace" --volume ws --branch main --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl merge agent-exp --subpath /workspace --strategy theirs --strip-privileged -m "sync agent workspace" --volume ws --branch main --json
├─ control.MergeSubpath("ws", "main", Ref{Kind: "branch", Value: "agent-exp"}, "/workspace", sessionID,
│      MergePolicy{Strategy: "theirs", StripPrivilegedBits: true, Annotations: {"message": "sync agent workspace"}) -> (CommitInfo, nil) # 若命中本机同分支写挂载则同样包以 BeginCommitFlush/Invalidate/EndCommitFlush
│  └─ volume.MergeSubpath("ws", "main", Ref{Kind: "branch", Value: "agent-exp"}, "/workspace", policy)              -> (CommitInfo, nil)
│     └─ git.MergeSubpath("ws", "main", Ref{Kind: "branch", Value: "agent-exp"}, "/workspace", policy)              -> (CommitInfo, nil) # 结合历史 SubpathSource 选取子路径 LCA，产出单父提交并记录 SubpathSource 与 ReflogEntry
│        ├─ layer.Diff(subpathLcaView, sourceView, "/workspace", "", 0)                                             -> (srcChanges, "")  # 开销仅与 /workspace 内净变更相关
│        ├─ layer.OpenUpper(targetBaseLayerID)                                                                      -> mergeUpperID
│        ├─ layer.ImportEntry(mergeUpperID, sourceBaseLayerID, path, path)                                          -> nil               # 零拷贝合入子路径变更并清除 SUID/SGID 位
│        ├─ layer.SealUpper(mergeUpperID)                                                                           -> deltaLayerID
│        │  └─ object-store.PutLocal(key, size, payload)                                                            -> nil
│        └─ layer.StackLayers([targetBaseLayerID, deltaLayerID])                                                    -> newBaseLayerID
├─ control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, VolumeID: "ws", Mode: &read, State: &active}) -> []SessionInfo
└─ mount.Invalidate("/mnt/ws-ro", nil)                                                                              -> nil
   └─ control.AckBranchHead(roSessionID, latestCommitID)                                                            -> SessionInfo
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 {commit, fastForward: false, conflicts: []}，commit.parentIDs 为长度为 1 的单父切片（仅指向原 main 头），且 commit.subpathSource 持久化记录 {"subpath": "/workspace", "sourceCommitID": "agentHead1"}。
- 随后执行 bowl diff <oldMainHead> <newMainHead> --volume ws --json，返回的全部变更路径均严格位于 /workspace 前缀之下，且新引入文件不含 SUID/SGID 特权位；后续对 agent-exp 再次执行 bowl merge agent-exp --subpath /workspace 时，基准点自动推进至 agentHead1（不再退回最初分叉点，消除误冲突与旧版静默覆盖）。
- 目标分支 main 在 /workspace 之外的一切路径（如 /var/cache、/etc）及源分支 agent-exp 均严格保持原状不被修改。

### HP-GIT-10 · 活跃挂载原地回滚、脏区 -f 守卫与 Reflog 可找回（bowl reset）

- **Given**: 逻辑卷 ws 的 main 分支当前由本客户端挂载于 /mnt/ws（ACTIVE 写会话 sessionID），当前头为 commit-3 且存在未提交临时改动（Dirty=true），同卷 DAG 中存在目标提交 commit-1，本机同时存在指向 ws/main 的活跃只读挂载 /mnt/ws-ro。

**When**:

```bash
$ bowl -C /mnt/ws reset commit-1 --force --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl -C /mnt/ws reset commit-1 --force --json
├─ control.ResolveClientMount(clientID, "/mnt/ws")                            -> SessionInfo       # 解析当前卷 ws、分支 main 与持锁写 sessionID
├─ mount.BeginCommitFlush("/mnt/ws")                                          -> CommitFlushLease  # 预刷并短暂停顿本机写挂载
├─ control.Reset("ws", "main", "commit-1", sessionID, true)                   -> "commit-3"        # 校验 sessionID 为持锁 mount 写会话本人；force=true 允许丢弃脏 Upper（false 遇脏返回 ErrDirtyUpper）
│  └─ volume.Reset("ws", "main", "commit-1", true)                            -> "commit-3"
│     └─ git.Reset("ws", "main", "commit-1", true)                            -> "commit-3"        # 丢弃当前 Upper，重开基于 commit-1 的空 Upper，并原子追加 ReflogEntry(commit-3 -> commit-1)
│        ├─ layer.DiscardUpper(oldUpperID)                                    -> nil
│        └─ layer.OpenUpper(commit1BaseLayerID)                               -> newUpperID
├─ mount.Invalidate("/mnt/ws", nil)                                           -> nil               # 清除本机写挂载 OS 缓存，原地对齐 commit-1
├─ mount.EndCommitFlush(lease)                                                -> nil
├─ control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, VolumeID: "ws", Mode: &read, State: &active}) -> []SessionInfo
└─ mount.Invalidate("/mnt/ws-ro", nil)                                        -> nil               # 失效本机同分支只读挂载缓存并对齐 commit-1
   └─ control.AckBranchHead(roSessionID, "commit-1")                          -> SessionInfo
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回 {"volumeID": "ws", "branch": "main", "previousHeadCommitID": "commit-3", "headCommitID": "commit-1"}（-q 仅输出 "commit-1"）；若分支脏且未传 -f/--force，原子拒绝并返回 ErrDirtyUpper（退出码 3）。
- 用户无需退出 /mnt/ws 或卸载挂载：随后执行 bowl status -C /mnt/ws --json 返回 headCommitID="commit-1"、dirty=false、upperBytes=0 与 upperEntries=0；/mnt/ws 与 /mnt/ws-ro 均立即呈现 commit-1 快照。
- 原 commit-2、commit-3 仍在卷 DAG 中保留直至显式 GC，执行 bowl reflog -C /mnt/ws --json 首条记录包含 oldCommitID="commit-3"、newCommitID="commit-1"、action="reset"，可直接通过 bowl reset commit-3 找回；同卷其他分支（如 feat-a）完全不受影响。

### HP-GIT-14 · 活跃挂载原地切换目标分支（bowl switch）

- **Given**: 逻辑卷 ws 的 main 分支挂载在宿主机 /mnt/ws（ACTIVE 写会话，Dirty=false），同卷存在另一分支 feat-a 且当前无冲突写会话。

**When**:

```bash
$ bowl -C /mnt/ws switch feat-a --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl -C /mnt/ws switch feat-a --json
├─ control.ResolveClientMount(clientID, "/mnt/ws")       -> SessionInfo      # 解析本客户端活跃挂载路径与会话
└─ mount.Switch("/mnt/ws", "feat-a")                     -> MountAttachment  # 短暂停顿写闸门 -> 服务端原子切会话 -> 清空本机全子树 OS 缓存 -> 恢复放行
   └─ control.SwitchSessionBranch(sessionID, "feat-a")   -> SessionInfo      # 单事务校验原分支干净（脏报 ErrDirtyUpper）、feat-a 无写锁冲突（占报 ErrWriteSessionHeld）且 Subpath 有效，原子切换 Ref
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout JSON 返回更新后的 MountAttachment，其中 spec.ref 为 {"kind": "branch", "value": "feat-a"}、spec.mountPath="/mnt/ws" 且 state="ACTIVE"（-q 仅输出 "feat-a"）。
- 用户无需退出目录或卸载重挂：/mnt/ws 立即呈现 feat-a 的目录树与工作区内容，随后执行 bowl status -C /mnt/ws --json 返回 name="feat-a"。
- 原分支 main 的独占写锁立即释放且历史提交保持完好；若切换因原分支脏或目标分支被占失败，/mnt/ws 保持完整挂载在原分支 main 不受破坏。

## 2. 快速路径表（Quick-Path Table — 轻量只读 / 列举 / 历史回溯操作）

| **ID** | **Operation** | **When** | **Top-Down Call** | **Expected Outcome** |
| --- | --- | --- | --- | --- |
| **HP-GIT-11** | 查询分支状态与工作区脏态 | bowl status --volume ws --branch main --json（另支持 --sandbox <id> [--target </path>] 对称查询沙箱挂载状态） | Bowl CLI -> control.GetBranch("ws", "main") -> volume.GetBranch("ws", "main") -> git.GetBranch("ws", "main") -> BranchInfo（传 --sandbox <id> 时先经 control.GetSandbox(id) 解析挂载 (volumeID, branch)；省略时经 control.ResolveClientMount(clientID, canonicalCwd) 解析） | 退出码 0；JSON 返回 BranchInfo（含 name、headCommitID、dirty、upperBytes、upperEntries、updatedAt）；-q 仅输出 headCommitID（单行）供管道组合；零状态变更。 |
| **HP-GIT-12** | 分页列举卷内全部分支 | bowl branch ls --volume ws --limit 20 --json | Bowl CLI -> control.ListBranches("ws", "", 20) -> volume.ListBranches("ws", "", 20) -> git.ListBranches("ws", "", 20) -> ([]BranchInfo, nextCursor) | 退出码 0；JSON 返回 {items: []BranchInfo, nextCursor}（空列表序列化为 []）；非 TTY 管道输出无表头 TSV（Col 1 = BRANCH，列序：BRANCH、HEAD_COMMIT、STATE、UPPER_BYTES、UPPER_ENTRIES、UPDATED_AT），-q 仅逐行输出 BRANCH 供下游管道组合；零状态变更。 |
| **HP-GIT-13** | 回溯提交祖先历史链 | bowl log commit-3 --limit 10 --volume ws --json（支持可选位置参数 [<ref>]；无 --from 标志）（另支持 --sandbox <id> [--target </path>] 对称查看沙箱挂载历史） | Bowl CLI -> control.ListAncestors("ws", "commit-3", "", 10) -> volume.ListAncestors("ws", "commit-3", "", 10) -> git.ListAncestors("ws", "commit-3", "", 10) -> ([]CommitInfo, nextCursor)（<ref> 优先精确匹配分支名再按 commitID，支持 branch:/commit: 显式前缀） | 退出码 0；JSON 返回 {items: []CommitInfo, nextCursor}，每条含 commitID、baseLayerID、deltaLayerID、parentIDs、subpathSource（可选）、annotations 与 syncStatus；非 TTY 管道输出无表头 TSV（Col 1 = COMMIT_ID，列序：COMMIT_ID、CREATED_AT、SYNC_STATUS、PARENTS、MESSAGE），-q 仅逐行输出 COMMIT_ID；零状态变更。 |
| **HP-GIT-15** | 无挂载直读指定版本文件内容 | bowl show commit-1:/src/app.go --volume ws（及 --json） | Bowl CLI -> control.StatRef("ws", Ref{commit, "commit-1"}, "/src/app.go") + control.ReadRefFile("ws", Ref{commit, "commit-1"}, "/src/app.go", offset, length) -> volume -> git -> layer | 退出码 0；默认直接向 stdout 流式输出精确原始文件字节（--json 返回 {volumeID, ref, path, sizeBytes, encoding: "utf-8\|base64", content}）；零挂载创建、零状态变更。 |
| **HP-GIT-16** | 查询分支头变更流水账（误回滚找回） | bowl reflog --volume ws --branch main --limit 10 --json | Bowl CLI -> control.ListReflog("ws", "main", "", 10) -> volume.ListReflog("ws", "main", "", 10) -> git.ListReflog("ws", "main", "", 10) -> ([]ReflogEntry, nextCursor) | 退出码 0；JSON 按时间倒序返回 {items: []ReflogEntry, nextCursor}（含 entryID、branch、oldCommitID、newCommitID、action、message、createdAt）；非 TTY 管道输出无表头 TSV（Col 1 = NEW_COMMIT，列序：NEW_COMMIT、OLD_COMMIT、BRANCH、ACTION、CREATED_AT、MESSAGE），-q 仅输出 NEW_COMMIT；零状态变更。 |
