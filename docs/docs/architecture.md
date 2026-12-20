---
title: 架构概览
---

Bowl 采用**单一控制面守护进程 + 外部 PostgreSQL + 本地对象目录**的架构。所有用户操作经由 `bowl` CLI 或直接通过 `/v1/` HTTP API 进入 `bowld`，再由内部模块编排镜像、卷、沙箱与代理组件。

## 整体拓扑

```text
+-------------------------+   HTTP over UDS (/tmp/bowl/bowld.sock) or TCP
|   bowl CLI (cmd/bowl)   | ----------------------------------------------+
|   `-- mount (Linux      |   /v1/* & /v1/volumes/{id}/mounts/{mid}/fs/*  |
|       /dev/fuse 0-cache)|                                               |
+-------------------------+                                               v
                                         +----------------------------------------+
                                         |            bowld (cmd/bowld)           |
                                         |                                        |
                                         |  +----------------------------------+  |
                                         |  | control (/v1/ API + Scheduler)   |  |
                                         |  |   `-- control/task (Store+Runner)|  |
                                         |  +----------------------------------+  |
                                         |     |           |           |          |
                                         |     v           v           v          |
                                         |   oci        volume      sandbox       |
                                         |     |        |    |      |    |        |
                                         |     +----+---+    |      |    +-----+  |
                                         |          v        |      |          |  |
                                         |        layer      |    egress    ingress
                                         |          |        |  (TAP/eBPF + (vsock
                                         |          v        v   L7/MITM)    proxy)
                                         |     objectstore                        |
                                         +--------+-----------------------+-------+
                                                  |                       |
                    +-----------------------------+                       |
                    v                                                     v
      +---------------------------+                         +---------------------------+
      | Local data-dir            |                         | PostgreSQL                |
      | - objects/                |                         | - OCI catalog & chain_id  |
      | - blocks/ (cache, deltas) |                         | - volume DAG/refs/mounts  |
      | - sandbox workdirs        |                         | - sandbox/egress/secrets  |
      +---------------------------+                         | - task outbox & logs      |
                                                            +---------------------------+

                     (Linux 生产模式：每沙箱隔离进程与通道)
      bowld  <--- vhost-user-blk --->  Firecracker microVM  <--- vsock:5200 --->  bowl-agent (exec/freeze/thaw)
             <--- TAP + eBPF TC  --->  (guest /dev/vda)     <--- vsock:5201 --->  bowl-agent (ingress bridge)
```

## 核心模块与职责

| 模块 | 依赖方向 | 职责 |
| --- | --- | --- |
| `objectstore` | 无 | 基于本地分片目录的不可变对象存储，负责分块原子写入、读取与幂等删除 |
| `layer` | `objectstore` | 写时复制（CoW）POSIX 快照层，支持 O(1) 克隆、持久化 `upper`、差异计算与引用计数回收 |
| `oci` | `layer` | 多架构 OCI 镜像拉取、摘要校验、`chain_id` 层去重物化、本地标签与 `prune` 回收 |
| `volume` | `layer`、`objectstore` | 逻辑卷（`data`/`rootfs`）、提交 DAG、缓存构建/回收原语、分支与标签、挂载租约、配额、`diff`/`merge`、块设备挂载及 `FuseMount` 会话（共享持久化 `*Upper` 与 `--subpath` 子树边界校验）；通过事务内 `Outbox` 钩子与调度层解耦（零 `task` 依赖） |
| `sandbox` | `volume` | 沙箱生命周期管理（`running`/`stopped`）、`vmm`（Firecracker/`mock`）、`vhost-user-blk`、`agentproto`、`egress` 与 `ingress` |
| `control/task` | 无 | `control` 内部子包：基于 PostgreSQL 的后台异步任务队列（`pending`/`processing`/`failed`/`success`），支持租约围栏、重试、依赖与结构化日志 |
| `control` | `oci`、`volume`、`sandbox`、`layer`、`control/task` | 对外暴露 `/v1/` HTTP API（含 FUSE 挂载租约与同步文件桥接及 POSIX `errno` 映射），统一错误处理、请求校验，并经由 `control.Scheduler` 统一调度全部后台异步任务（实现 `volume.Outbox` 并驱动缓存构建与层回收） |
| `mount` | `control/api`、`control/client` | 客户端侧同步零缓存 FUSE 运行时（由 `cmd/bowl` 调用，依赖方向 `cmd/bowl -> control, mount`、`mount -> control`）：Linux 下通过 `/dev/fuse` 挂载卷分支并维护租约心跳，非 Linux 平台通过构建桩（`!linux`）直接返回平台不支持错误 |

## 关键数据流

### 1. 镜像到版本化卷

1. `oci` 拉取镜像清单与层压缩包（raw tar / `gzip` / `zstd`），校验 `sha256` 摘要并物化为 `layer` 快照。
2. 创建 `rootfs` 卷时，`volume` 基于镜像基础层初始化默认分支（默认 `main`）并生成初始提交。
3. 每次提交（`commit`）完成后，`volume` 通过事务内 `Outbox` 钩子通知 `control` 调度器在 `control/task` 队列投递异步缓存构建任务；任务完成后提交状态从 `processing` 转为 `success`，随后才允许挂载启动沙箱或派生。

### 2. 沙箱运行时与热提交

1. 启动沙箱时，`bowld` 为目标 `(volume_id, branch)` 申请租约（读写挂载独占，只读挂载可共享），通过 `vhost-user-blk` 将卷暴露为 Guest `/dev/vda`。
2. Guest 内的 `bowl-agent` 在 `vsock` 端口 `5200` 接收控制 RPC（`health`/`bootstrap`/`exec`/`freeze`/`thaw`），在端口 `5201` 接收 `ingress` 转发连接。
3. 执行热提交（`sandbox commit`）时，`bowld` 先调用 Guest `freeze` 冻结文件系统，生成快照后立即 `thaw`，再完成提交。

### 3. 宿主机 FUSE 卷挂载

1. 在 Linux 客户端执行 `bowl volume mount` 时，`internal/mount` 先经 `/v1/volumes/{id}/mounts` 申请 `holder_kind=fuse` 挂载租约（与同一分支的 `sandbox` 挂载跨类型互斥，`rw` 模式分支级独占），服务端解析 `--subpath` 确定 `root_ino` 并返回租约信息，客户端随后每 `ttl / 3`（默认 `20s`）自动心跳续租。
2. 客户端通过 `/dev/fuse` 暴露本地挂载点，采用 100% 同步、零本地缓存策略：内核属性/目录项/负缓存 TTL 均为 `0s`（禁用 `READDIRPLUS`），打开和创建文件均启用 `FOPEN_DIRECT_IO` 绕过页缓存。所有 VFS 操作同步映射为 `/v1/volumes/{id}/mounts/{mount_id}/fs/*` HTTP 请求，并将服务端返回的 `error.errno` 还原为标准 POSIX 错误码。
3. 服务端 `volume.FuseMount` 会话在 `rw` 模式下直接共享并操作分支持久化的 `*Upper` 层（`ro` 模式只读访问目标层），对非根 `--subpath` 强制实施 `allowedInos` 子树边界校验；即使 `bowld` 重启，未过期的 `fuse` 租约也可按需从 PostgreSQL 恢复会话。在 macOS 等非 Linux 平台上，`internal/mount` 编译为桩实现，在申请远端租约前即直接报错，避免租约泄漏。

### 4. 网络边界

- **出站（Egress）**：每沙箱分配独立 TAP 设备并挂载 eBPF TC 规则，仅允许 ARP 与发往宿主机本地代理端口的 IPv4 TCP 流量（阻止 UDP、ICMP、IPv6 与直连公网）。如需密钥注入，代理基于临时 CA 执行受控 TLS 终结与占位符替换。
- **入站（Ingress）**：宿主机监听 `--ingress-addr`，按 `<port>-<id>.<domain>` 解析目标沙箱与端口，校验公开/鉴权策略及连接数、带宽限制后，通过 `vsock:5201` 转发至 Guest 的 `127.0.0.1:<port>`。

:::note

入站路由表当前保存在 `bowld` 内存中，重启 `bowld` 后原有运行中沙箱会被标记为 `stopped` 且内存路由随之清空。详见[运维与后台任务](./reference/operations-and-tasks.md)。

:::

## 延伸阅读

- [镜像管理](./guide/images.md)
- [卷与版本控制](./guide/volumes.md)
- [卷挂载与文件操作](./guide/volume-mounts-and-fs.md)
- [沙箱](./guide/sandboxes.md)
- [出站网络与密钥注入](./guide/egress-and-secrets.md)
- [入站访问](./guide/ingress.md)
