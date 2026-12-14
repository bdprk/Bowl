# Mount & POSIX

> **Canon Happy Paths — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../README.md) · Happy Paths Index: [Happy Paths](./README.md) · **Mount & POSIX** 能力域自顶向下原子操作 Happy Path 与 E2E 验收契约（覆盖全部 5 个挂载与会话 CLI 命令：mount、umount/unmount、mounts、session ls、session kick，以及全部 11 项原生 OS POSIX 挂载表面，共 15 项原子操作，HP-MNT-1..14）。仅描述 v1 sync 模式下的严格线性成功路径；语义错误与 errno 映射请查阅 **Bowl CLI**、**mount**、**control** 与 **volume** 模块文档第 2 节。仅通过 **/canon** 编辑。

## 1. Core Atomic Operations

### HP-MNT-1 · 挂载可写分支（独占写会话与安全挂载恢复属性）

- **Given**: 逻辑卷 ws 的分支 main 当前无活跃写会话；本机 /mnt/ws 为空目录且末级路径自身非符号链接（允许父目录包含标准 OS 祖先软链如 macOS /tmp -> /private/tmp、Linux /var/run -> /run；若残留前次异常退出的陈旧失效挂载点 ENOTCONN 则先自动清理，服务端同路径遗留 STALE 会话亦在新会话事务内自动归档为 CLOSED 接管；省略 -b/--branch 且未传 --commit 时默认取目标卷 DefaultBranch，省略 --ttl 时默认 60s）。

**When**:

```bash
$ bowl mount ws /mnt/ws --branch main --uid-map caller --ttl 60s --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl mount ws /mnt/ws --branch main --uid-map caller --ttl 60s --json
└─ mount.Attach(MountSpec{VolumeID: "ws", Ref: {Kind: "branch", Value: "main"}, Subpath: "/", MountPath: "/mnt/ws", ReadOnly: false, UIDMap: "caller", ClientID: clientID, LeaseTTL: 60s}) -> MountAttachment
   ├─ control.OpenWriteSession("ws", "main", "/", owner, ClientMount{ClientID: clientID, MountPath: "/mnt/ws"}, 60s) -> SessionInfo   # 抢占分支唯一写会话并持久化挂点元数据
   └─ control.RenewSession(sessionID, 60s)                                                                          -> SessionInfo   # 独立挂点进程以 nosuid/nodev 挂出 sync 目录并周期续期
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0 且短命 bowl 进程立即退出；stdout 输出单一 camelCase JSON（MountAttachment），包含非空 sessionID、state 为 ACTIVE、resolvedCommit 为空、spec.readOnly 为 false、spec.uidMap 为 caller 与规范化真实 spec.mountPath（-q 仅输出规范化 spec.mountPath，可直接管道接入 bowl umount -）。
- 客户端独立挂点进程以 nosuid、nodev 与 sync 语义挂出 /mnt/ws（允许规范化父目录软链、拒绝末级软链与非空目录，并经无跟随句柄挂载防替换竞争，且先行清理陈旧 ENOTCONN 挂载点）；bowl mounts --volume ws --json 直接向 control 拉取返回 /mnt/ws（state=ACTIVE），且 bowl session ls --volume ws --mode write --json 返回该持久化活跃写会话。
- 同卷其他分支的写挂载与本分支并发只读挂载均不受阻塞，卷内历史提交保持不变。

### HP-MNT-2 · 只读挂载分支与显式分支头快照收敛（快照隔离 + AckBranchHead 刷新）

- **Given**: 逻辑卷 ws 的分支 main 位于已提交快照 c1（HeadCommitID="c1"），/mnt/ws-ro 为本机规范化空目录（末级非软链）；随后写端向 ws:main 写入并提交新版本 c2（HeadCommitID 推进至 "c2"）。

**When**:

```bash
$ bowl mount ws /mnt/ws-ro --branch main --ro --ttl 60s --json
# 写端提交 c2（HeadCommitID -> c2）后，只读代理经续期发现分支头变化、清本地缓存并显式 AckBranchHead 后服务读取：
$ cat /mnt/ws-ro/a.txt
```

**Top-Down Flow**:

```text
[1] Bowl CLI: bowl mount ws /mnt/ws-ro --branch main --ro --ttl 60s --json
    └─ mount.Attach(MountSpec{VolumeID: "ws", Ref: {Kind: "branch", Value: "main"}, Subpath: "/", MountPath: "/mnt/ws-ro", ReadOnly: true, UIDMap: "caller", ClientID: clientID, LeaseTTL: 60s}) -> MountAttachment
       └─ control.OpenReadSession("ws", Ref{Kind: "branch", Value: "main"}, "/", owner, ClientMount{ClientID: clientID, MountPath: "/mnt/ws-ro"}, 60s) -> SessionInfo   # 固定 ResolvedCommit="c1", LatestCommitID="c1"

[2] 写端提交 c2 后，客户端独立 mount 挂点进程执行显式分支头快照收敛并响应 OS POSIX read（不经 Bowl CLI）
    ├─ control.RenewSession(roSessionID, 60s)                                        -> SessionInfo   # 返回 LatestCommitID="c2"，不自动推进 ResolvedCommit
    ├─ mount.Invalidate("/mnt/ws-ro", [])                                            -> nil           # 先失效本机 OS 目录项与属性缓存
    │  └─ control.AckBranchHead(roSessionID, "c2")                                   -> SessionInfo   # 显式对齐 ResolvedCommit="c2" 与 LatestCommitID="c2"
    └─ mount (OS POSIX open / read /mnt/ws-ro/a.txt)                                 -> bytes
       └─ control.ReadFile(roSessionID, "/a.txt", 0, length)                         -> (data, eof)   # 改写为 ResolvedCommit=c2 的不可变提交读
          └─ volume.ReadFile(ReadScope{VolumeID: "ws", Ref: {Kind: "commit", Value: "c2"}, Subpath: "/"}, "/a.txt", 0, length) -> (data, eof)
             └─ git.ReadFile("ws", Ref{Kind: "commit", Value: "c2"}, "/a.txt", 0, length) -> (data, eof)
                └─ layer.ReadFile(view, "/a.txt", 0, length)                         -> (data, eof)
```

**Then (E2E Observable Outcomes)**:

- bowl mount --ro 退出码为 0（省略 -b 默认卷 DefaultBranch、省略 --ttl 默认 60s，同路径遗留 STALE 亦自动归档接管）；JSON 返回 MountAttachment 含非空 sessionID、spec.readOnly 为 true、state 为 ACTIVE、规范化 spec.mountPath 与初始 resolvedCommit 为 "c1"（-q 仅输出规范化 spec.mountPath），且可与同分支写挂载并发共存。
- 在写端提交 c2 前，/mnt/ws-ro 读取始终固定呈现已提交快照 c1（对写端未提交的工作区变更不可见）；RenewSession 仅返回 latestCommitID="c2" 而不静默切换读视图（若期间发生读 I/O 则返回 ErrStaleBranchHead 触发同类收敛）。
- 本机缓存失效并显式执行 AckBranchHead(roSessionID, "c2") 后，cat /mnt/ws-ro/a.txt 返回 c2 对应字节内容，且 bowl session ls --volume ws --mode read --json 显示该会话 resolvedCommit 为 "c2"、latestCommitID 为 "c2"。

### HP-MNT-3 · 不可变历史提交挂载与子路径钳位挂载（--commit 自动隐含只读与 --subpath）

- **Given**: 逻辑卷 ws 存在历史提交 c1，其中包含有效目录 /app/src 且存在文件 /app/src/main.go；本机 /mnt/ws-src 为规范化空目录（允许父目录祖先软链，末级自身非软链）。

**When**:

```bash
# --commit 自动隐含 --ro，无需显式重复传递 --ro
$ bowl mount ws /mnt/ws-src --commit c1 --subpath /app/src --ttl 60s --json
$ cat /mnt/ws-src/main.go
```

**Top-Down Flow**:

```text
[1] Bowl CLI: bowl mount ws /mnt/ws-src --commit c1 --subpath /app/src --ttl 60s --json
    └─ mount.Attach(MountSpec{VolumeID: "ws", Ref: {Kind: "commit", Value: "c1"}, Subpath: "/app/src", MountPath: "/mnt/ws-src", ReadOnly: true, UIDMap: "caller", ClientID: clientID, LeaseTTL: 60s}) -> MountAttachment   # --commit 自动隐含只读 ReadOnly=true
       └─ control.OpenReadSession("ws", Ref{Kind: "commit", Value: "c1"}, "/app/src", owner, ClientMount{ClientID: clientID, MountPath: "/mnt/ws-src"}, 60s) -> SessionInfo   # 不可变提交读会话（ResolvedCommit="c1", LatestCommitID=""）

[2] 工作负载读取钳位目录内文件（OS POSIX open / read，不经 Bowl CLI）
    └─ mount (OS POSIX open / read /mnt/ws-src/main.go)                                           -> bytes
       └─ control.ReadFile(sessionID, "/main.go", 0, length)                                      -> (data, eof)
          └─ volume.ReadFile(ReadScope{VolumeID: "ws", Ref: {Kind: "commit", Value: "c1"}, Subpath: "/app/src"}, "/main.go", 0, length) -> (data, eof)
             └─ git.ReadFile("ws", Ref{Kind: "commit", Value: "c1"}, "/app/src/main.go", 0, length) -> (data, eof)
                └─ layer.ReadFile(view, "/app/src/main.go", 0, length)                            -> (data, eof)
```

**Then (E2E Observable Outcomes)**:

- bowl mount 退出码为 0（--commit 自动隐含只读模式，无需额外传 --ro；省略 --ttl 默认 60s，同路径遗留 STALE 自动归档接管）；JSON 返回 MountAttachment 中含非空 sessionID、规范化 spec.mountPath、spec.ref 为 {"kind":"commit","value":"c1"}、spec.subpath 为 /app/src、spec.readOnly 为 true、resolvedCommit 为 "c1"（-q 仅输出规范化 spec.mountPath）。
- /mnt/ws-src 根目录仅暴露 c1 中 /app/src 子树内的条目，cat /mnt/ws-src/main.go 返回与提交 c1 中 /app/src/main.go 完全一致的字节，/app/src 之外的卷路径不可访问；且指向 /app/src 边界内的卷内绝对软链由客户端 mount 动态转为等效相对路径，任何越出挂载边界的相对/绝对软链直接拦截返回 EACCES/ELOOP，绝不逃逸至客户端本机文件系统。
- 分支后续任何新提交、合并或重置均不改变 /mnt/ws-src 的只读时间旅行视图，且该不可变提交会话在存活期间受协调 GC 保护。

### HP-MNT-4 · 卸载本机挂载点与释放会话（umount / unmount 别名、多目标与 stdin - 批量及 -f 强卸）

- **Given**: 本机存在活跃无打开句柄挂载 /mnt/ws（对应写会话 sess-rw，分支存在未提交变更）与 /mnt/ws-ro（对应读会话 sess-ro），以及已进入 Fail-Closed 失效态（STALE）或繁忙/陈旧 ENOTCONN 的本机挂载 /mnt/ws-stale；客户端与服务端 control 保持网络连通（断网时 umount 直接报错不做离线降级；强踢非本机失联会话统一由 HP-MNT-14 bowl session kick 承担）。

**When**:

```bash
# 模式 A：正常批量卸载本机活跃挂载（支持 unmount 别名、多位置参数 <mountPath>... 或 stdin '-' 逐行输入）
$ bowl umount /mnt/ws /mnt/ws-ro --json
# 等价别名与管道组合：bowl mounts --volume ws -q | bowl unmount - --json

# 模式 B：强制卸载本机繁忙或陈旧 ENOTCONN 挂载（支持 -f / --force；仅面向本机挂载路径，拼错路径直接报退出码 2 ErrMountNotFound）
$ bowl umount /mnt/ws-stale -f --json
```

**Top-Down Flow**:

```text
[A] Bowl CLI: bowl umount /mnt/ws /mnt/ws-ro --json（别名 bowl unmount；支持 stdin '-' 按行批量）
    ├─ mount.Detach("/mnt/ws", false)              -> nil   # 摘除 /mnt/ws OS 挂载点并结束独立挂点进程（分支脏时向 stderr 输出友好提示）
    │  └─ control.CloseSession(sess-rw)            -> nil   # 联网将持久化会话标为 CLOSED 并释放独占写会话
    └─ mount.Detach("/mnt/ws-ro", false)           -> nil   # 顺序摘除 /mnt/ws-ro OS 挂载点
       └─ control.CloseSession(sess-ro)            -> nil   # 幂等释放只读会话

[B] Bowl CLI: bowl umount /mnt/ws-stale -f --json
    └─ mount.Detach("/mnt/ws-stale", true)         -> nil   # 强制卸载 STALE/繁忙/陈旧 ENOTCONN 挂载点（本机无挂点但服务端同路径仍存 STALE 幽灵记录时经 ResolveClientMount 定位并归档）
       └─ control.CloseSession(sess-stale)         -> nil   # 联网幂等将关联 mount 会话归档为 CLOSED
```

**Then (E2E Observable Outcomes)**:

- 两次调用退出码均为 0；--json 始终返回 []BatchResult 数组（每项为 {target, ok: true}，失败项携带结构化 error: {code, message}；stdin '-' 空输入返回空数组 [] 且退出码为 0）；卸载存在未提交变更的 /mnt/ws 时仅向 stderr 输出友好提示（提醒未提交 Upper 仍持久保留于服务端，stdout JSON 保持纯净）；拼错本机挂载路径时即使携带 -f 也固定返回退出码 2 ErrMountNotFound（绝不回退强踢远端会话）。
- 后续 bowl mounts --volume ws --json 与 bowl session ls --volume ws --json（默认视图仅含 ACTIVE/STALE）不再列出上述已关闭记录（--state all 仍可追溯历史 CLOSED 记录），目标分支写锁即刻释放且原空目录恢复可用。
- 卷内所有已提交历史与未提交工作区状态在服务端保持完整，不受卸载动作破坏。

### HP-MNT-5 · POSIX 冷数据懒读与同步写 / 截断 / mmap 写 / 刷盘（open / read / write / truncate / mmap / fsync / fdatasync）

- **Given**: 逻辑卷 ws 分支 main 已可写挂载至 /mnt/ws（SessionID=sess-rw）；历史文件 /mnt/ws/cold.bin 已达 SYNCED 且本地缓存已清理（CacheState=NONE）。

**When**:

```text
# 工作负载直接经 OS POSIX 系统调用访问挂载目录（不经 Bowl CLI）：
# 1. 按字节区间读取冷文件（open + pread）
open("/mnt/ws/cold.bin", O_RDONLY) -> rfd ; pread(rfd, 4096, 4096) -> 4096 bytes

# 2. 创建、同步写入、截断、MAP_SHARED 可写映射写入并刷盘（open/write/truncate/mmap/fsync/fdatasync）
open("/mnt/ws/data.bin", O_RDWR|O_CREAT, 0644) -> wfd
write(wfd, "hello-bowl!", 11)                  -> 11
ftruncate(wfd, 16)                             -> 0
mmap(NULL, 16, PROT_READ|PROT_WRITE, MAP_SHARED, wfd, 0) -> ptr   # 覆写 ptr[0:5] = "HELLO" 并同步落盘
fsync(wfd) -> 0 ; fdatasync(wfd)               -> 0
```

**Top-Down Flow**:

```text
[1] OS POSIX open / read 冷文件（/mnt/ws/cold.bin, offset=4096, length=4096）
    └─ mount (OS POSIX read)                                                      -> bytes
       └─ control.ReadFile(sess-rw, "/cold.bin", 4096, 4096)                      -> (data, eof)
          └─ volume.ReadFile(readScope, "/cold.bin", 4096, 4096)                  -> (data, eof)
             └─ git.ReadFile("ws", Ref{Kind: "branch", Value: "main"}, "/cold.bin", 4096, 4096) -> (data, eof)
                └─ layer.ReadFile(view, "/cold.bin", 4096, 4096)                  -> (data, eof)
                   └─ object-store.ReadRange(ByteRange{Key, Offset, Length})      -> bytes          # 按缺失区间透明懒读回填，不做自动淘汰

[2] OS POSIX create / write / truncate / mmap(MAP_SHARED) / fsync / fdatasync（/mnt/ws/data.bin）
    ├─ mount (OS POSIX open O_CREAT /mnt/ws/data.bin)
    │  └─ control.CreateFile(sess-rw, "/data.bin", 0644)                          -> nil
    │     └─ volume.CreateFile(writeScope, "/data.bin", 0644)                     -> nil            # 原子卷配额门控
    │        └─ git.CreateFile("ws", "main", "/data.bin", 0644)                   -> nil
    │           └─ layer.CreateFile(upperID, "/data.bin", 0644)                   -> nil
    ├─ mount (OS POSIX write & mmap MAP_SHARED 同步写)
    │  └─ control.WriteFile(sess-rw, "/data.bin", offset, payload)                -> (written, newSize)
    │     └─ volume.WriteFile(writeScope, "/data.bin", offset, payload)           -> (written, newSize)
    │        └─ git.WriteFile("ws", "main", "/data.bin", offset, payload)         -> (written, newSize)
    │           └─ layer.WriteFile(upperID, "/data.bin", offset, payload)         -> (written, newSize)
    ├─ mount (OS POSIX truncate, size=16)
    │  └─ control.Truncate(sess-rw, "/data.bin", 16)                              -> nil
    │     └─ volume.Truncate(writeScope, "/data.bin", 16)                         -> nil
    │        └─ git.Truncate("ws", "main", "/data.bin", 16)                       -> nil
    │           └─ layer.Truncate(upperID, "/data.bin", 16)                       -> nil
    └─ mount (OS POSIX fsync / fdatasync)                                         -> nil            # 客户端本机脏页刷达服务端（防客户端崩溃与服务端进程重启）返回 0
```

**Then (E2E Observable Outcomes)**:

- 冷文件 pread 返回与远端对象对应区间完全一致的 4096 字节（无需等待整对象下载），且已回填区间保留于本机直至显式清理。
- write、ftruncate、MAP_SHARED 映射写入及 fsync/fdatasync 均返回 0；/mnt/ws/data.bin 长度为 16 字节、内容为 "HELLO-bowl!" 后接 5 字节零填充，且同一挂载内直接 read 与 mmap 读视图完全一致。
- bowl status --volume ws --branch main --json 显示 dirty 为 true 且 upperBytes 与 upperEntries 同步增加；所有已返回成功的写入及 fsync/fdatasync 在客户端进程崩溃与服务端进程重启时 0 丢失（服务端整机硬断电安全依赖服务端 OS 刷盘或显式 bowl commit）；后续执行 bowl commit 时经 mount.BeginCommitFlush 刷清 MAP_SHARED 脏页并短暂停顿新写，确保提交不漏脏页。

### HP-MNT-6 · POSIX 目录树、硬链、原始软链与属性变更（create / mkdir / rename / link / symlink / readlink / unlink / rmdir / xattr）

- **Given**: 逻辑卷 ws 分支 main 已可写挂载至 /mnt/ws（SessionID=sess-rw），且普通文件 /mnt/ws/a.txt 已存在。

**When**:

```bash
$ mkdir /mnt/ws/dir && ln /mnt/ws/a.txt /mnt/ws/dir/hard.txt
$ ln -s ../a.txt /mnt/ws/dir/sym.txt && readlink /mnt/ws/dir/sym.txt
$ mv /mnt/ws/dir/hard.txt /mnt/ws/dir/renamed.txt
$ setfattr -n user.owner -v alice /mnt/ws/dir/renamed.txt && setfattr -x user.owner /mnt/ws/dir/renamed.txt
$ chmod 0640 /mnt/ws/a.txt && rm /mnt/ws/dir/sym.txt /mnt/ws/dir/renamed.txt && rmdir /mnt/ws/dir
```

**Top-Down Flow**:

```text
OS POSIX 目录树、链接、原始软链与属性变更（v1 sync 直通，不经 Bowl CLI）
├─ mount (OS POSIX mkdir /mnt/ws/dir)
│  └─ control.Mkdir(sess-rw, "/dir", 0755)                                       -> nil
│     └─ volume.Mkdir(writeScope, "/dir", 0755)                                  -> nil
│        └─ git.Mkdir("ws", "main", "/dir", 0755)                                -> nil
│           └─ layer.Mkdir(upperID, "/dir", 0755)                                -> nil
├─ mount (OS POSIX link /mnt/ws/a.txt -> /mnt/ws/dir/hard.txt)
│  └─ control.Link(sess-rw, "/a.txt", "/dir/hard.txt")                           -> nil
│     └─ volume.Link(writeScope, "/a.txt", "/dir/hard.txt")                      -> nil
│        └─ git.Link("ws", "main", "/a.txt", "/dir/hard.txt")                    -> nil
│           └─ layer.Link(upperID, "/a.txt", "/dir/hard.txt")                    -> nil
├─ mount (OS POSIX symlink "../a.txt" -> /mnt/ws/dir/sym.txt & readlink)
│  ├─ control.Symlink(sess-rw, "../a.txt", "/dir/sym.txt")                       -> nil
│  │  └─ volume.Symlink(writeScope, "../a.txt", "/dir/sym.txt")                  -> nil
│  │     └─ git.Symlink("ws", "main", "../a.txt", "/dir/sym.txt")                -> nil
│  │        └─ layer.Symlink(upperID, "../a.txt", "/dir/sym.txt")                -> nil
│  └─ control.Stat(sess-rw, "/dir/sym.txt")                                      -> FileAttr   # 界内相对软链原样透出；界内绝对软链动态转等效相对路径；越界软链拦截 EACCES/ELOOP
│     └─ volume.Stat(readScope, "/dir/sym.txt")                                  -> FileAttr
│        └─ git.Stat("ws", Ref{Kind: "branch", Value: "main"}, "/dir/sym.txt")   -> FileAttr
│           └─ layer.Stat(view, "/dir/sym.txt")                                  -> FileAttr
├─ mount (OS POSIX rename /mnt/ws/dir/hard.txt -> /mnt/ws/dir/renamed.txt)
│  └─ control.Rename(sess-rw, "/dir/hard.txt", "/dir/renamed.txt")               -> nil
│     └─ volume.Rename(writeScope, "/dir/hard.txt", "/dir/renamed.txt")          -> nil
│        └─ git.Rename("ws", "main", "/dir/hard.txt", "/dir/renamed.txt")        -> nil
│           └─ layer.Rename(upperID, "/dir/hard.txt", "/dir/renamed.txt")        -> nil
├─ mount (OS POSIX setxattr / removexattr / chmod)
│  ├─ control.SetXattr(sess-rw, "/dir/renamed.txt", "user.owner", "alice")       -> nil
│  │  └─ volume.SetXattr(writeScope, "/dir/renamed.txt", "user.owner", "alice")  -> nil
│  │     └─ git.SetXattr("ws", "main", "/dir/renamed.txt", "user.owner", "alice") -> nil
│  │        └─ layer.SetXattr(upperID, "/dir/renamed.txt", "user.owner", "alice") -> nil
│  ├─ control.RemoveXattr(sess-rw, "/dir/renamed.txt", "user.owner")             -> nil
│  │  └─ volume.RemoveXattr(writeScope, "/dir/renamed.txt", "user.owner")        -> nil
│  │     └─ git.RemoveXattr("ws", "main", "/dir/renamed.txt", "user.owner")      -> nil
│  │        └─ layer.RemoveXattr(upperID, "/dir/renamed.txt", "user.owner")      -> nil
│  └─ control.SetAttr(sess-rw, "/a.txt", SetAttrPatch{Mode: 0640})               -> nil
│     └─ volume.SetAttr(writeScope, "/a.txt", SetAttrPatch{Mode: 0640})          -> nil
│        └─ git.SetAttr("ws", "main", "/a.txt", SetAttrPatch{Mode: 0640})        -> nil
│           └─ layer.SetAttr(upperID, "/a.txt", SetAttrPatch{Mode: 0640})        -> nil
└─ mount (OS POSIX unlink / rmdir 空目录)
   └─ control.Remove(sess-rw, path, false)                                       -> nil
      └─ volume.Remove(writeScope, path, false)                                  -> nil
         └─ git.Remove("ws", "main", path, false)                                -> nil
            └─ layer.Remove(upperID, path, false)                                -> nil
```

**Then (E2E Observable Outcomes)**:

- ln 后 stat 显示 /mnt/ws/a.txt 与 /mnt/ws/dir/hard.txt 共享同一 Inode 且 Nlink 为 2（卷配额按唯一 inode 仅计一次载荷字节）；readlink /mnt/ws/dir/sym.txt 原样返回 "../a.txt"。
- mv 原子重命名后 /mnt/ws/dir/renamed.txt 保持同一 Inode；setfattr 写入后查询返回 user.owner=alice，setfattr -x 移除后属性消失（再次删除不存在属性经 layer.RemoveXattr 返回 ErrXattrNotFound 并统一映射 POSIX ENODATA / macOS ENOATTR）；chmod 0640 后 stat 返回 Mode 为 0640。
- 依次 unlink 与 rmdir 空目录后，/mnt/ws/dir 不再存在，/mnt/ws/a.txt 的 Nlink 回落为 1 且内容保持完整。

### HP-MNT-7 · 客户端本机隔离运行期语义（open-unlinked 句柄、mkfifo / Unix socket / mknod 边界与 flock / fcntl 文件锁）

- **Given**: 逻辑卷 ws 分支 main 已可写挂载至 /mnt/ws（SessionID=sess-rw），本机临时暂存区可用且文件 /mnt/ws/a.txt 已存在。

**When**:

```text
# 1. open-unlinked 句柄：单链接文件（nlink==1）打开后解链使 nlink==0，经既得 fd 继续读写直至最终 close
open("/mnt/ws/ephemeral.dat", O_RDWR|O_CREAT, 0644) -> fd
unlink("/mnt/ws/ephemeral.dat")                     -> 0
write(fd, "orphan-ok", 9) -> 9 ; pread(fd, 9, 0)    -> "orphan-ok"
close(fd)                                           -> 0

# 2. 本机运行期瞬态特殊文件（mkfifo / Unix 域套接字，非设备节点 mknod）
mkfifo("/mnt/ws/run.pipe", 0600)                    -> 0
bind(AF_UNIX, "/mnt/ws/run.sock")                   -> 0

# 3. 本机单挂载并发进程文件锁（flock / fcntl）
flock(fd_a, LOCK_EX|LOCK_NB) -> 0 ; flock(fd_a, LOCK_UN) -> 0
```

**Top-Down Flow**:

```text
[1] OS POSIX open-unlinked 句柄生命周期（/mnt/ws/ephemeral.dat 与多硬链 nlink>=1 回写）
    ├─ mount (OS POSIX open O_CREAT /mnt/ws/ephemeral.dat)
    │  └─ control.CreateFile(sess-rw, "/ephemeral.dat", 0644)     -> nil
    │     └─ volume.CreateFile(writeScope, "/ephemeral.dat", 0644) -> nil
    │        └─ git.CreateFile("ws", "main", "/ephemeral.dat", 0644) -> nil
    │           └─ layer.CreateFile(upperID, "/ephemeral.dat", 0644) -> nil
    ├─ mount (OS POSIX unlink /mnt/ws/ephemeral.dat)
    │  └─ control.Remove(sess-rw, "/ephemeral.dat", false)        -> nil   # 摘除最后一条链接（nlink==0）后将既得孤儿句柄转入本机非持久暂存区
    │     └─ volume.Remove(writeScope, "/ephemeral.dat", false)   -> nil
    │        └─ git.Remove("ws", "main", "/ephemeral.dat", false) -> nil
    │           └─ layer.Remove(upperID, "/ephemeral.dat", false) -> nil
    ├─ mount (OS POSIX write / pread / close nlink==0 已解链 fd)   -> bytes # 全程由本机非持久暂存区服务（0 写回 control）
    └─ mount (OS POSIX write / pread nlink>=1 多硬链已解链 fd)      -> bytes # 仍有存活硬链时按稳定 Inode 同步回写更新共享 inode
       └─ control.WriteInode / ReadInode(sess-rw, inode, ...)     -> (written/data, ...)
          └─ volume.WriteInode / ReadInode(scope, inode, ...)     -> (written/data, ...)
             └─ git.WriteInode / ReadInode("ws", ..., inode, ...) -> (written/data, ...)
                └─ layer.WriteInode / ReadInode(upper/view, inode, ...) -> (written/data, ...)

[2] OS POSIX 瞬态特殊文件（mkfifo / Unix socket）与本机文件锁（flock / fcntl）
    ├─ mount (OS POSIX mkfifo /mnt/ws/run.pipe & bind /mnt/ws/run.sock) -> nil   # 仅存活于本机运行期，不写入 control
    └─ mount (OS POSIX flock / fcntl LOCK_EX & LOCK_UN /mnt/ws/a.txt)   -> nil   # 单挂载实例内本机局部仲裁
```

**Then (E2E Observable Outcomes)**:

- ephemeral.dat 解链至 nlink==0 后，既得 fd 在最终 close 前稳定读回 "orphan-ok"，同时 ls /mnt/ws 不再可见该条目，且其孤儿内容不计入 Volume.Quota 也不污染后续提交；若文件存在多条硬链接（解链后 nlink>=1），则既得 fd 写入继续同步回写 control 更新剩余硬链接并正常进入后续 Commit。
- /mnt/ws/run.pipe（FIFO）与 /mnt/ws/run.sock（Unix 域套接字）在本机运行期内正常可用，且 bowl diff --volume ws --branch main --json 不包含二者（绝不写入 control 或进入 Commit）。
- flock 与 fcntl 文件锁在同一挂载实例内的并发进程间排他生效并在释放或关闭 fd 后立即解锁，不触发服务端写操作。

## 2. Quick-Path Table (Trivial Read / List / Metadata Ops)

| **ID** | **Operation** | **When** | **Top-Down Call** | **Expected Outcome** |
| --- | --- | --- | --- | --- |
| **HP-MNT-8** | 列举本客户端挂载（含失联 STALE） | bowl mounts --volume ws [--state active\|stale\|all] --json | Bowl CLI -> control.ListSessions(SessionFilter{Kind: "mount", ClientID: clientID, VolumeID: "ws", State: stateFilter}) -> []SessionInfo | 退出码 0；直接向服务端拉取本客户端匹配 ws 的持久化挂载会话 []SessionInfo（默认返回 ACTIVE 与 STALE 并透出 state 与 lastErr，空结果返回 []；--state all 含 CLOSED 历史）；非 TTY 默认输出无表头 TSV 且第 1 列为未截断 MOUNT_PATH（-q 仅输出 MOUNT_PATH，可直接管道接入 bowl umount -）；零状态变更。 |
| **HP-MNT-9** | POSIX 属性与软链目标查询（stat / lstat） | stat /mnt/ws/a.txt 或 lstat /mnt/ws/dir/sym.txt | mount (OS POSIX stat / lstat) -> control.Stat(sessionID, path) -> volume.Stat(readScope, path) -> git.Stat(repoID, ref, clampedPath) -> layer.Stat(view, clampedPath) -> FileAttr | 返回 0；纯元数据返回 Type、Size、Mode、UID/GID（--uid-map caller 默认在客户端视图映射为当前调用者 UID/GID 且不污染服务端属主，preserve 原样透出）、Nlink、Inode、时间戳与 Xattrs（lstat 不跟随末级软链且对越界软链仍正常返回 S_IFLNK 元数据以保障 ls -la、stat 与 rm 正常执行；界内绝对软链动态转相对路径与越界软链 EACCES/ELOOP 拦截仅作用于 readlink 与路径解析）；0 文件字节读取，零状态变更。 |
| **HP-MNT-10** | POSIX 目录列举（readdir） | ls /mnt/ws/dir | mount (OS POSIX readdir) -> control.ListDir(sessionID, "/dir", cursor, limit) -> volume.ListDir(readScope, "/dir", cursor, limit) -> git.ListDir(repoID, ref, clampedDir, cursor, limit) -> layer.ListDir(view, clampedDir, cursor, limit) -> ([]DirEntry, nextCursor) | 返回 0；确定性返回目录内所有可见条目名称与类型（遮蔽删除条目已过滤不可见）；0 文件字节读取，零状态变更。 |
| **HP-MNT-11** | POSIX 卷容量与配额查询（statfs） | df /mnt/ws | mount (OS POSIX statfs) -> control.GetVolume("ws") -> volume.GetVolume("ws") -> VolumeInfo | 返回 0；基于 VolumeInfo.Quota（MaxBytes/MaxEntries）与实时 UsedBytes/UsedEntries 返回文件系统总容量、剩余空间与条目配额；零状态变更。 |
| **HP-MNT-12** | POSIX 只读内存映射读取（mmap 只读 / MAP_PRIVATE） | mmap(NULL, len, PROT_READ, MAP_PRIVATE, fd, 0) | mount (OS POSIX mmap read) -> control.ReadFile(sessionID, path, offset, length) -> volume.ReadFile(readScope, path, offset, length) -> git.ReadFile(repoID, ref, clampedPath, offset, length) -> layer.ReadFile(view, clampedPath, offset, length) -> (data, eof) | 返回有效映射地址且读出字节与直接 read 一致（冷对象经 object-store.ReadRange 透明懒读）；MAP_PRIVATE 仅影响调用进程私有视图，零卷状态变更。 |
| **HP-MNT-13** | 列举全局持久化会话（含 STALE） | bowl session ls --volume ws [--branch main] [--kind mount\|sandbox] [--mode read\|write] [--state active\|stale\|all] --json | Bowl CLI -> control.ListSessions(SessionFilter{VolumeID: "ws", Branch: "main", Kind: &mountKind, Mode: &readMode, State: stateFilter}) -> []SessionInfo | 退出码 0；JSON 返回匹配过滤条件的全局持久化 []SessionInfo 数组（默认返回 ACTIVE 与 STALE，含 mount 与 sandbox 两类、clientID、mountPath、state、lastErr、resolvedCommit、latestCommitID 与 expiresAt；--state all 含 CLOSED 历史）；非 TTY 默认输出无表头 TSV 且第 1 列为未截断 SESSION_ID（-q 仅输出 SESSION_ID，搭配 --kind mount 可直接管道接入 bowl session kick -）；零状态变更。 |
| **HP-MNT-14** | 批量强踢远端陈旧挂载会话（支持 stdin - 管道） | bowl session ls --volume ws --kind mount -q \| bowl session kick - --json | Bowl CLI -> control.ForceCloseSession(sessionID) -> nil（逐条批量执行） | 退出码 0；JSON 返回 []BatchResult（每项含 target、ok；stdin 空输入返回 []）；目标 mount 会话转为 STALE（lastErr="force closed"）并立即释放写锁，原客户端仍可在 bowl mounts 观测到该失效挂点并经 bowl umount 摘除后归档为 CLOSED；若误传运行中沙箱会话 ID 则单条返回 ErrSandboxRunning（退出码 3）绝不绕过 StopSandbox。 |
