---
title: 部署与配置
---

本文汇总 `bowld` 的全部运行前置依赖、启动参数、环境变量与默认值（对应源码 `cmd/bowld/config.go` 与 `cmd/bowld/main.go`）。

## 运行前置依赖

- **Go**：`1.26.5`（用于构建 `bowld`、`bowl` 与 Guest 内的 `bowl-agent`）。
- **PostgreSQL**：当前唯一支持的元数据后端。`bowld` 启动时会连接并执行内嵌数据库迁移，不再需要手动建表。
- **本地存储目录（`--data-dir`）**：当前唯一支持的对象存储与运行时工作目录，存放内容包括：
  - `objects/`：OCI 镜像与卷层缓存的不可变对象分块。
  - `blocks/`：卷块设备缓存与未提交分支增量（`branch-deltas/`、`image-cache/`）。
  - 沙箱工作目录与 Unix Socket（启用 `--unix-socket` 时默认位于 `/tmp/bowl/bowld.sock`，权限 `0600`）。
- **Linux 生产运行时**（启用 `firecracker` 驱动时）：
  - `firecracker` 二进制与兼容的 Guest 内核镜像（`--kernel-image`）。
  - 可选：`jailer` 二进制与非 root `--jailer-uid` / `--jailer-gid`（用于 chroot 与 cgroup v2 资源隔离）。
  - 宿主机内核支持 `vhost-user-blk`、`AF_VSOCK`、TAP 设备以及 eBPF TC（启用 Egress 时）。
  - Guest 根文件系统需内置并运行 `bowl-agent`（默认控制端口 `vsock:5200`，入站桥接端口 `vsock:5201`）。

:::note

当前没有内置 S3/MinIO/GCS 对象存储后端，也不支持 SQLite/MySQL/Redis 元数据后端。

:::

## 完整配置项

所有参数均可同时通过命令行 flag 或环境变量传入；命令行 flag 优先级高于环境变量。

### 基础与控制面

| Flag | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--database-url` | `BOWL_DATABASE_URL` | *(必填)* | PostgreSQL 连接 URL |
| `--data-dir` | `BOWL_DATA_DIR` | `./data` | 本地对象存储与运行时数据目录（不能为空） |
| `--unix-socket` | `BOWL_UNIX_SOCKET` | `/tmp/bowl/bowld.sock` | 控制面 Unix Socket 路径；设为空字符串可禁用 UDS |
| `--listen-addr` | `BOWL_LISTEN_ADDR` | `""` | 可选的控制面 TCP 监听地址（与 `--unix-socket` 至少设置其一） |
| `--task-concurrency` | `BOWL_TASK_CONCURRENCY` | `4` | 后台任务执行器并发数（必须 `>= 1`） |

:::warning

控制面 HTTP API（`/v1/`）**没有内置鉴权中间件**。生产环境建议仅通过本地 Unix Socket（文件权限 `0600`）暴露；如启用 `--listen-addr`，请限制在受控内网或置于鉴权网关之后。

:::

### 沙箱驱动与 Firecracker / Jailer

| Flag | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--driver` | `BOWL_DRIVER` | `auto` | 沙箱驱动：`auto`、`firecracker` 或 `mock` |
| `--firecracker-bin` | `BOWL_FIRECRACKER_BIN` | `""` | `firecracker` 二进制路径 |
| `--jailer-bin` | `BOWL_JAILER_BIN` | `""` | 可选，`jailer` 二进制路径 |
| `--kernel-image` | `BOWL_KERNEL_IMAGE` | `""` | Guest 内核镜像路径 |
| `--kernel-boot-args` | `BOWL_KERNEL_BOOT_ARGS` | `""` | 默认 Guest 内核启动参数 |
| `--chroot-base-dir` | `BOWL_CHROOT_BASE_DIR` | `""` | Jailer chroot 根目录（驱动默认 `/run/bowl/j`） |
| `--jailer-uid` | `BOWL_JAILER_UID` | `0` | Jailer 运行 UID（必须 `>= 0`） |
| `--jailer-gid` | `BOWL_JAILER_GID` | `0` | Jailer 运行 GID（必须 `>= 0`） |

驱动选择行为（`--driver=auto`）：

- 在 **Linux** 上：同时设置 `--firecracker-bin` 与 `--kernel-image` 时选择 `firecracker`；否则打印告警日志并回退到 `mock`。
- 在 **非 Linux** 上：`auto` 直接回退到 `mock`；显式传入 `--driver=firecracker` 会直接报错退出。

### 出站网络（Egress）与密钥加密

| Flag | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--disable-egress` | `BOWL_DISABLE_EGRESS` | `false` | 禁用出站管理器与代理 |
| `--egress-master-key` | `BOWL_EGRESS_MASTER_KEY` | `""` | 64 位十六进制字符串（32 字节），用于 AES-256-GCM 加密密钥 |
| `--tap-cidr` | `BOWL_TAP_CIDR` | `""` | TAP 子网基础 IPv4 CIDR（底层默认 `10.200.0.0/16`） |
| `--tap-prefix` | `BOWL_TAP_PREFIX` | `""` | TAP 网卡名前缀（底层默认 `btap`） |

:::warning

当 `--disable-egress=false` 且运行驱动为 `firecracker` 时，**必须**提供 `--egress-master-key`（或 `BOWL_EGRESS_MASTER_KEY`）。仅在 `mock` 驱动下未指定时，才会自动生成并持久化开发密钥到 `<data-dir>/egress.key`（权限 `0600`）。请妥善备份主密钥，丢失后将无法解密已存储的 Secret。

:::

### 入站访问（Ingress）与 TLS

| Flag | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--ingress-addr` | `BOWL_INGRESS_ADDR` | `""` | 可选，入站反向代理监听地址（如 `:8443`） |
| `--sandbox-domain` | `BOWL_SANDBOX_DOMAIN` | `""` | 沙箱入站基础域名（设置 `--ingress-addr` 时**必填**，如 `sandbox.example.com`） |
| `--ingress-tls-cert` | `BOWL_INGRESS_TLS_CERT` | `""` | 入站 TLS 证书文件路径（需与 `--ingress-tls-key` 成对设置） |
| `--ingress-tls-key` | `BOWL_INGRESS_TLS_KEY` | `""` | 入站 TLS 私钥文件路径（需与 `--ingress-tls-cert` 成对设置） |
| `--ingress-allow-insecure` | `BOWL_INGRESS_ALLOW_INSECURE` | `false` | 允许入站代理使用明文 HTTP（仅限测试环境） |

TLS 校验规则：

- 启用 `--ingress-addr` 时必须同时提供 `--sandbox-domain`。
- 默认强制启用 TLS（最低 TLS 1.2）：必须同时提供 `--ingress-tls-cert` 与 `--ingress-tls-key`，除非显式设置 `--ingress-allow-insecure=true`。
- DNS 需将 `*.<sandbox-domain>` 泛解析指向入站监听地址。

## 生产启动示例

```bash
export BOWL_DATABASE_URL="postgres://bowl:secret@127.0.0.1:5432/bowl?sslmode=require"
export BOWL_EGRESS_MASTER_KEY="<64位十六进制主密钥>"

./bin/bowld \
  --data-dir /var/lib/bowl \
  --unix-socket /tmp/bowl/bowld.sock \
  --driver firecracker \
  --firecracker-bin /usr/local/bin/firecracker \
  --jailer-bin /usr/local/bin/jailer \
  --chroot-base-dir /run/bowl/j \
  --jailer-uid 1000 \
  --jailer-gid 1000 \
  --kernel-image /var/lib/bowl/vmlinux \
  --ingress-addr :8443 \
  --sandbox-domain sandbox.example.com \
  --ingress-tls-cert /etc/bowl/tls.crt \
  --ingress-tls-key /etc/bowl/tls.key
```

## 退出码与优雅停机

- `bowld` 监听 `SIGINT` 与 `SIGTERM`，收到信号后会在最多 `15s` 内关闭 HTTP/Ingress 服务、沙箱、后台任务执行器与数据库连接。
- 启动参数校验失败返回退出码 `2`；运行时启动或服务错误返回退出码 `1`。
