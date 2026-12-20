---
title: 架构概览
---

Bowl 采用**单一控制面守护进程 + 外部 PostgreSQL + 本地对象目录**的架构。所有用户操作经由 `bowl` CLI 或直接通过 `/v1/` HTTP API 进入 `bowld`，再由内部模块编排镜像、卷、沙箱与代理组件。

## 整体拓扑

```text
+---------------+      HTTP over UDS (/tmp/bowl/bowld.sock) or TCP
|   bowl CLI    | ------------------------------------------------+
| (cmd/bowl)    |                                                 |
+---------------+                                                 v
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
| `volume` | `layer`、`objectstore` | 逻辑卷（`data`/`rootfs`）、提交 DAG、缓存构建/回收原语、分支与标签、挂载租约、配额、`diff`/`merge` 及块设备挂载；通过事务内 `Outbox` 钩子与调度层解耦（零 `task` 依赖） |
| `sandbox` | `volume` | 沙箱生命周期管理（`running`/`stopped`）、`vmm`（Firecracker/`mock`）、`vhost-user-blk`、`agentproto`、`egress` 与 `ingress` |
| `control/task` | 无 | `control` 内部子包：基于 PostgreSQL 的后台异步任务队列（`pending`/`processing`/`failed`/`success`），支持租约围栏、重试、依赖与结构化日志 |
| `control` | `oci`、`volume`、`sandbox`、`layer`、`control/task` | 对外暴露 `/v1/` HTTP API，统一错误处理、请求校验，并经由 `control.Scheduler` 统一调度全部后台异步任务（实现 `volume.Outbox` 并驱动缓存构建与层回收） |

## 关键数据流

### 1. 镜像到版本化卷

1. `oci` 拉取镜像清单与层压缩包（raw tar / `gzip` / `zstd`），校验 `sha256` 摘要并物化为 `layer` 快照。
2. 创建 `rootfs` 卷时，`volume` 基于镜像基础层初始化默认分支（默认 `main`）并生成初始提交。
3. 每次提交（`commit`）完成后，`volume` 通过事务内 `Outbox` 钩子通知 `control` 调度器在 `control/task` 队列投递异步缓存构建任务；任务完成后提交状态从 `processing` 转为 `success`，随后才允许挂载启动沙箱或派生。

### 2. 沙箱运行时与热提交

1. 启动沙箱时，`bowld` 为目标 `(volume_id, branch)` 申请租约（读写挂载独占，只读挂载可共享），通过 `vhost-user-blk` 将卷暴露为 Guest `/dev/vda`。
2. Guest 内的 `bowl-agent` 在 `vsock` 端口 `5200` 接收控制 RPC（`health`/`bootstrap`/`exec`/`freeze`/`thaw`），在端口 `5201` 接收 `ingress` 转发连接。
3. 执行热提交（`sandbox commit`）时，`bowld` 先调用 Guest `freeze` 冻结文件系统，生成快照后立即 `thaw`，再完成提交。

### 3. 网络边界

- **出站（Egress）**：每沙箱分配独立 TAP 设备并挂载 eBPF TC 规则，仅允许 ARP 与发往宿主机本地代理端口的 IPv4 TCP 流量（阻止 UDP、ICMP、IPv6 与直连公网）。如需密钥注入，代理基于临时 CA 执行受控 TLS 终结与占位符替换。
- **入站（Ingress）**：宿主机监听 `--ingress-addr`，按 `<port>-<id>.<domain>` 解析目标沙箱与端口，校验公开/鉴权策略及连接数、带宽限制后，通过 `vsock:5201` 转发至 Guest 的 `127.0.0.1:<port>`。

:::note

入站路由表当前保存在 `bowld` 内存中，重启 `bowld` 后原有运行中沙箱会被标记为 `stopped` 且内存路由随之清空。详见[运维与后台任务](./reference/operations-and-tasks.md)。

:::

## 延伸阅读

- [镜像管理](./guide/images.md)
- [卷与版本控制](./guide/volumes.md)
- [沙箱](./guide/sandboxes.md)
- [出站网络与密钥注入](./guide/egress-and-secrets.md)
- [入站访问](./guide/ingress.md)
