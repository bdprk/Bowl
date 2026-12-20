---
slug: /
title: Bowl 简介
---

Bowl 是一个面向**版本化卷**与**隔离沙箱**的控制面与命令行工具。它把 OCI 镜像管理、类 Git 的文件系统版本控制、Firecracker microVM 沙箱运行时，以及出站代理/入站网关收敛到一套本地守护进程（`bowld`）和命令行客户端（`bowl`）中。

## 核心能力

- **OCI 镜像管理**：拉取多架构镜像、按 `chain_id` 去重存储层、校验摘要、维护本地标签并清理悬空镜像。详见[镜像管理](./guide/images.md)。
- **版本化卷（Volume）**：支持 `data` 与 `rootfs` 两类逻辑卷，提供类 Git 的提交 DAG、分支（`branch`）、标签（`tag`）、差异对比（`diff`）、三方合并（`merge`，含子路径合并与冲突策略）、配额、Linux FUSE 挂载与直接文件读写。详见[卷与版本控制](./guide/volumes.md)和[卷挂载与文件操作](./guide/volume-mounts-and-fs.md)。
- **隔离沙箱（Sandbox）**：在 Linux 上通过 Firecracker microVM、`vhost-user-blk` 和 `vsock` 运行隔离环境，支持命令执行、热提交（hot-commit）和基于分支的快速派生（`fork`）。详见[沙箱](./guide/sandboxes.md)。
- **出站隔离与密钥注入（Egress & Secrets）**：默认拒绝（fail-closed）的 TAP/eBPF 网络隔离与七层 HTTP/HTTPS 代理，支持使用 AES-256-GCM 加密存储密钥，在 TLS 代理层按主机白名单将占位符替换为真实凭证，并输出脱敏审计日志。详见[出站网络与密钥注入](./guide/egress-and-secrets.md)。
- **入站访问（Ingress）**：通过 `<port>-<id>.<domain>` 子域名经 `vsock` 反向代理到沙箱暴露端口，支持公开访问或短期 HMAC/Cookie 鉴权，以及每沙箱连接数与带宽限制。详见[入站访问](./guide/ingress.md)。

## 组件一览

| 组件 | 入口 | 职责 |
| --- | --- | --- |
| `bowl` | `cmd/bowl` | 宿主侧命令行客户端，通过 Unix Socket 或 TCP HTTP 调用控制面 API（与 `bowld` 共用 `bowl.yaml` 配置） |
| `bowld` | `cmd/bowld` | 控制面与运行时守护进程，托管 `/v1/` API、统一后台任务调度器（`control.Scheduler`）、沙箱管理与出站/入站代理 |
| `bowl-agent` | `cmd/bowl-agent` | 运行在 Guest VM 内的轻量代理，通过 `vsock` 提供执行、文件系统冻结/解冻与入站桥接 |

## 平台与依赖边界

:::note

Bowl 当前**仅支持 PostgreSQL** 作为元数据数据库、**仅支持本地文件系统目录**（`--data-dir`）作为不可变对象存储；不内置 SQLite 或 S3/MinIO。

:::

- 生产运行时（Firecracker、Jailer、`vhost-user-blk`、`TAP/eBPF`、`vsock`、`FIFREEZE`）与 CLI FUSE 挂载（`bowl volume mount`，依赖 `/dev/fuse`）**仅支持 Linux**。
- 在 macOS 等非 Linux 平台上，`bowld` 会回退到 `mock` 驱动，仅用于控制面开发与接口调试，不提供真实虚拟机或网络隔离。

## 阅读路径

1. 理解整体数据流与模块边界：[架构概览](./architecture.md)
2. 5 分钟跑通拉取镜像、创建沙箱、执行命令、提交与派生：[快速上手](./getting-started.md)
3. 核对全部环境变量、启动参数与前置依赖：[部署与配置](./deployment.md)
4. 查阅完整命令与 HTTP 接口：[命令参考](./reference/cli.md)、[HTTP API 参考](./reference/http-api.md)
5. 排查高频报错与了解运行限制：[运维与后台任务](./reference/operations-and-tasks.md)、[故障排查与 FAQ](./reference/troubleshooting-and-faq.md)
