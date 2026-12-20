---
title: 部署与配置
---

本文汇总 `bowld` 的运行前置依赖、统一 YAML 配置文件（`bowl.yaml`）、配置加载优先级、全部启动参数与环境变量（对应源码 `internal/config`、`cmd/bowld/config.go` 与 `cmd/bowld/main.go`）。

## 运行前置依赖

- **Go**：`1.26.5`（用于构建 `bowld`、`bowl` 与 Guest 内的 `bowl-agent`）。
- **PostgreSQL**：当前唯一支持的元数据后端。`bowld` 启动时会连接并执行内嵌数据库迁移，不再需要手动建表。
- **本地存储目录（`--data-dir` / `data_dir`）**：当前唯一支持的对象存储与运行时工作目录，默认存放内容包括：
  - `objects/`：OCI 镜像与卷层缓存的不可变对象分块。
  - `blocks/`：卷块设备缓存与未提交分支增量（`branch-deltas/`、`image-cache/`；可通过 `volume.block_data_dir` 单独指定）。
  - 沙箱工作目录（可通过 `sandbox.work_dir` 单独指定）与 Unix Socket（启用 `--unix-socket` 时默认位于 `/tmp/bowl/bowld.sock`，权限 `0600`）。
- **Linux 生产运行时**（启用 `firecracker` 驱动时）：
  - `firecracker` 二进制与兼容的 Guest 内核镜像（`--kernel-image`）。
  - 可选：`jailer` 二进制与非 root `--jailer-uid` / `--jailer-gid`（用于 chroot 与 cgroup v1/v2 资源隔离，默认 `cgroup_version: "2"`）。
  - 宿主机内核支持 `vhost-user-blk`、`AF_VSOCK`、TAP 设备以及 eBPF TC（启用 Egress 时）。
  - Guest 根文件系统需内置并运行 `bowl-agent`（默认控制端口 `vsock:5200`，入站桥接端口 `vsock:5201`）。
- **Linux FUSE 卷挂载客户端**（运行 `bowl volume mount` 的机器）：
  - Linux 内核启用 FUSE 支持且当前用户具备 `/dev/fuse` 访问权限。
  - 安装 `fusermount3`（或 `fusermount`）用于用户态挂载与卸载。
  - 在 macOS 等非 Linux 客户端上不支持 `bowl volume mount`，请改用 `bowl volume fs` 直接文件读写接口。

:::note

当前没有内置 S3/MinIO/GCS 对象存储后端，也不支持 SQLite/MySQL/Redis 元数据后端。

:::

## 统一配置文件（`bowl.yaml`）与优先级

`bowld` 与 `bowl` CLI 共用同一套 YAML 配置结构（仓库根目录提供完整模板 `bowl.example.yaml`），采用严格四层合并优先级：

```text
CLI Flags  >  环境变量 (BOWL_*)  >  配置文件 (bowl.yaml)  >  内置默认值
```

### 配置文件搜索路径

1. **显式指定 `--config <path>`**：文件不存在直接报错退出（退出码 `2`）；传入 `--config ""` 可显式禁用配置文件自动搜索（并忽略 `BOWL_CONFIG`）。
2. **环境变量 `BOWL_CONFIG`**：非空时按指定路径读取，文件不存在直接报错。
3. **默认搜索顺序**（未显式指定时依次查找，命中第一个存在的文件即停止，均不存在时静默回退至默认值）：
   1. `./bowl.yaml`
   2. `$HOME/.config/bowl/bowl.yaml`
   3. `/etc/bowl/bowl.yaml`

:::note

YAML 解析采用严格模式（`UnmarshalExact`），任何未知或拼写错误的配置键都会导致启动失败并返回退出码 `2`。当同一配置项列有多个环境变量（括号内为别名）时，按从左到右的顺序取第一个已设置的变量；字符串类环境变量允许空值以显式覆盖 YAML（如 `BOWL_UNIX_SOCKET=""`），非字符串类（`bool`/`int`/`int64`/`duration`）会忽略空白值。

:::

## 完整配置项

### 配置文件元选项

| Flag | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--config` | `BOWL_CONFIG` | *(无)* | *(自动搜索)* | YAML 配置文件路径；`--config ""` 禁用默认搜索 |

### 基础与控制面

| Flag | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--database-url` | `BOWL_DATABASE_URL` | `database.url` | *(必填)* | PostgreSQL 连接 URL |
| `--data-dir` | `BOWL_DATA_DIR` | `data_dir` | `./data` | 本地对象存储与运行时数据目录（不能为空） |
| `--unix-socket` | `BOWL_UNIX_SOCKET` | `unix_socket` | `/tmp/bowl/bowld.sock` | 控制面 Unix Socket 路径；显式设为空字符串可禁用 UDS（并覆盖 YAML） |
| `--listen-addr` | `BOWL_LISTEN_ADDR` | `listen_addr` | `""` | 可选的控制面 TCP 监听地址（与 `--unix-socket` 至少设置其一） |
| `--driver` | `BOWL_DRIVER` | `driver` | `auto` | 沙箱驱动：`auto`、`firecracker` 或 `mock` |
| `--server-shutdown-timeout` | `BOWL_SERVER_SHUTDOWN_TIMEOUT` | `server.shutdown_timeout` | `15s` | 优雅停机最大超时时间（`>= 0`；为 `0` 时回退默认值） |
| `--server-read-header-timeout` | `BOWL_SERVER_READ_HEADER_TIMEOUT` | `server.read_header_timeout` | `10s` | 控制面 HTTP 服务读请求头超时（`>= 0`；为 `0` 时回退默认值） |
| `--server-idle-timeout` | `BOWL_SERVER_IDLE_TIMEOUT` | `server.idle_timeout` | `60s` | 控制面 HTTP 服务空闲连接超时（`>= 0`；为 `0` 时回退默认值） |

:::warning

控制面 HTTP API（`/v1/`）**没有内置鉴权中间件**。生产环境建议仅通过本地 Unix Socket（文件权限 `0600`）暴露；如启用 `--listen-addr`，请限制在受控内网或置于鉴权网关之后。

:::

:::tip 内网远程 FUSE 挂载

如需在另一台 Linux 机器上通过 `bowl volume mount` 挂载 `bowld` 托管的卷，只需在受控内网为 `bowld` 开启 `--listen-addr`（例如 `--listen-addr 10.0.0.10:8080`），客户端无需访问本地 `--data-dir` 或 PostgreSQL，直接指定 `--host` 即可：

```bash
bowl --host http://10.0.0.10:8080 volume mount <vol-id> /mnt/work --branch main
```

由于 `bowl volume mount` 采用同步零缓存 I/O，建议客户端与 `bowld` 处于低延迟内网中，并确保网络路径受访问控制保护。

:::

### 存储、镜像、卷与后台任务调度

| Flag | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--objectstore-max-object-size` | `BOWL_OBJECTSTORE_MAX_OBJECT_SIZE` | `objectstore.max_object_size` | `67108864` (64 MiB) | 单个不可变对象分块上限（字节，`0` 表示使用默认值，否则须 `>= 65536`） |
| `--layer-pack-threshold` | `BOWL_LAYER_PACK_THRESHOLD` | `layer.pack_threshold` | `67108864` (64 MiB) | 层打包阈值（字节，`>= 0`） |
| `--oci-default-platform` | `BOWL_OCI_DEFAULT_PLATFORM` | `oci.default_platform` | `""` (`linux/<GOARCH>`) | 默认 OCI 镜像平台（格式 `os/arch[/variant]`，如 `linux/amd64`、`linux/arm64`） |
| `--oci-insecure` | `BOWL_OCI_INSECURE` | `oci.insecure` | `false` | 允许访问明文 HTTP OCI Registry |
| `--volume-block-data-dir` | `BOWL_VOLUME_BLOCK_DATA_DIR` | `volume.block_data_dir` | `""` (`<data_dir>/blocks`) | 卷块设备缓存与分支增量目录 |
| `--volume-max-cached-images` | `BOWL_VOLUME_MAX_CACHED_IMAGES` | `volume.max_cached_images` | `16` | 空闲 ext4 块镜像最大缓存数量 |
| `--volume-default-max-bytes` | `BOWL_VOLUME_DEFAULT_MAX_BYTES` | `volume.default_max_bytes` | `17179869184` (16 GiB) | 新建卷默认配额上限（字节） |
| `--task-concurrency` | `BOWL_TASK_CONCURRENCY` | `task.concurrency` | `4` | 后台任务执行器并发数（必须 `>= 1`） |
| `--task-worker-id` | `BOWL_TASK_WORKER_ID` | `task.worker_id` | `""` (自动生成) | 后台任务调度器 Worker 标识 |
| `--task-poll-interval` | `BOWL_TASK_POLL_INTERVAL` | `task.poll_interval` | `1s` | 后台任务轮询间隔 |
| `--task-lease-ttl` | `BOWL_TASK_LEASE_TTL` | `task.lease_ttl` | `30s` | 后台任务租约有效期 |
| `--task-reclaim-interval` | `BOWL_TASK_RECLAIM_INTERVAL` | `task.reclaim_interval` | `0s` (自动 `lease_ttl/3`) | 过期租约回收扫描间隔 |
| `--task-base-backoff` | `BOWL_TASK_BASE_BACKOFF` | `task.base_backoff` | `1s` | 失败任务重试初始退避时长 |
| `--task-max-backoff` | `BOWL_TASK_MAX_BACKOFF` | `task.max_backoff` | `60s` | 失败任务重试最大退避时长（均 `> 0` 时须 `>= base_backoff`） |

### 沙箱运行时、Firecracker / Jailer 与 `vhost-user-blk`

| Flag | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--sandbox-work-dir` | `BOWL_SANDBOX_WORK_DIR` | `sandbox.work_dir` | `""` (`<data_dir>`) | 沙箱运行目录 |
| `--sandbox-lease-ttl` | `BOWL_SANDBOX_LEASE_TTL` | `sandbox.lease_ttl` | `60s` | 沙箱卷挂载租约 TTL |
| `--sandbox-ingress-rate-bytes-per-sec` | `BOWL_SANDBOX_INGRESS_RATE_BYTES_PER_SEC` | `sandbox.ingress_rate_bytes_per_sec` | `52428800` (50 MiB/s) | 单沙箱默认入站带宽限制（字节/秒） |
| `--firecracker-bin` | `BOWL_FIRECRACKER_BIN` | `firecracker.bin` | `""` | `firecracker` 二进制路径 |
| `--jailer-bin` | `BOWL_JAILER_BIN` (`BOWL_FIRECRACKER_JAILER_BIN`) | `firecracker.jailer_bin` | `""` | 可选，`jailer` 二进制路径 |
| `--kernel-image` | `BOWL_KERNEL_IMAGE` (`BOWL_FIRECRACKER_KERNEL_IMAGE`) | `firecracker.kernel_image` | `""` | Guest 内核镜像路径 |
| `--kernel-boot-args` | `BOWL_KERNEL_BOOT_ARGS` (`BOWL_FIRECRACKER_KERNEL_BOOT_ARGS`) | `firecracker.kernel_boot_args` | `""` | 默认 Guest 内核启动参数 |
| `--chroot-base-dir` | `BOWL_CHROOT_BASE_DIR` (`BOWL_FIRECRACKER_CHROOT_BASE_DIR`) | `firecracker.chroot_base_dir` | `""` | Jailer chroot 根目录（驱动默认 `/run/bowl/j`） |
| `--jailer-uid` | `BOWL_JAILER_UID` (`BOWL_FIRECRACKER_JAILER_UID`) | `firecracker.jailer_uid` | `0` | Jailer 运行 UID（必须 `>= 0`） |
| `--jailer-gid` | `BOWL_JAILER_GID` (`BOWL_FIRECRACKER_JAILER_GID`) | `firecracker.jailer_gid` | `0` | Jailer 运行 GID（必须 `>= 0`） |
| `--firecracker-socket-wait-timeout` | `BOWL_FIRECRACKER_SOCKET_WAIT_TIMEOUT` | `firecracker.socket_wait_timeout` | `5s` | Firecracker API Socket 等待超时 |
| `--firecracker-shutdown-timeout` | `BOWL_FIRECRACKER_SHUTDOWN_TIMEOUT` | `firecracker.shutdown_timeout` | `5s` | Firecracker VM 优雅关闭超时 |
| `--firecracker-api-timeout` | `BOWL_FIRECRACKER_API_TIMEOUT` | `firecracker.api_timeout` | `10s` | Firecracker HTTP API 请求超时 |
| `--firecracker-cgroup-version` | `BOWL_FIRECRACKER_CGROUP_VERSION` | `firecracker.cgroup_version` | `2` | Jailer cgroup 版本（`1` 或 `2`） |
| `--firecracker-cgroup-cpu-quota` | `BOWL_FIRECRACKER_CGROUP_CPU_QUOTA` | `firecracker.cgroup_cpu_quota` | `""` | Jailer cgroup CPU 配额 |
| `--firecracker-cgroup-memory-max` | `BOWL_FIRECRACKER_CGROUP_MEMORY_MAX` | `firecracker.cgroup_memory_max` | `""` | Jailer cgroup 内存上限 |
| `--firecracker-cgroup-pids-max` | `BOWL_FIRECRACKER_CGROUP_PIDS_MAX` | `firecracker.cgroup_pids_max` | `0` | Jailer cgroup 进程数上限（`0` 不限制） |
| `--firecracker-require-jailer` | `BOWL_FIRECRACKER_REQUIRE_JAILER` | `firecracker.require_jailer` | `false` | 强制要求启用 Jailer |
| *(YAML / Env)* | `BOWL_FIRECRACKER_DEFAULT_NET_{RX,TX}_RATE_{BANDWIDTH,OPS}_{SIZE,ONE_TIME_BURST,REFILL_TIME_MS}` | `firecracker.default_net_{rx,tx}_rate` | *(全 0 不限速)* | 网卡默认令牌桶限速（仅 YAML/环境变量，无 CLI flag，结构见 `bowl.example.yaml`） |
| `--vhostblk-num-queues` | `BOWL_VHOSTBLK_NUM_QUEUES` | `vhostblk.num_queues` | `1` | `vhost-user-blk` 队列数量（`0` 表示使用默认值） |
| `--vhostblk-max-queue-size` | `BOWL_VHOSTBLK_MAX_QUEUE_SIZE` | `vhostblk.max_queue_size` | `256` | `vhost-user-blk` 最大队列深度（`0` 表示使用默认值，否则须为 2 的幂且 `<= 65535`） |
| `--vhostblk-iops-per-sec` | `BOWL_VHOSTBLK_IOPS_PER_SEC` | `vhostblk.iops_per_sec` | `0` | `vhost-user-blk` IOPS 限速（`0` 不限速） |
| `--vhostblk-bytes-per-sec` | `BOWL_VHOSTBLK_BYTES_PER_SEC` | `vhostblk.bytes_per_sec` | `0` | `vhost-user-blk` 吞吐限速（字节/秒，`0` 不限速） |

驱动选择行为（`--driver=auto`）：

- 在 **Linux** 上：同时设置 `--firecracker-bin` 与 `--kernel-image` 时选择 `firecracker`；否则打印告警日志并回退到 `mock`。
- 在 **非 Linux** 上：`auto` 直接回退到 `mock`；显式传入 `--driver=firecracker` 会直接报错退出。

### 出站网络（Egress）与密钥加密

| Flag | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--disable-egress` | `BOWL_DISABLE_EGRESS` (`BOWL_EGRESS_DISABLED`) | `egress.disabled` | `false` | 禁用出站管理器与代理 |
| `--egress-master-key` | `BOWL_EGRESS_MASTER_KEY` | `egress.master_key` | `""` | 64 位十六进制字符串（32 字节），用于 AES-256-GCM 加密密钥 |
| `--tap-cidr` | `BOWL_TAP_CIDR` (`BOWL_EGRESS_TAP_CIDR`) | `egress.tap_cidr` | `""` | TAP 子网基础 IPv4 CIDR（底层默认 `10.200.0.0/16`） |
| `--tap-prefix` | `BOWL_TAP_PREFIX` (`BOWL_EGRESS_TAP_PREFIX`) | `egress.tap_prefix` | `""` | TAP 网卡名前缀（底层默认 `btap`） |
| `--egress-dial-timeout` | `BOWL_EGRESS_DIAL_TIMEOUT` | `egress.dial_timeout` | `15s` | 出站代理上游拨号超时 |

:::warning

当 `--disable-egress=false` 且运行驱动为 `firecracker` 时，**必须**提供 `--egress-master-key`（或 `BOWL_EGRESS_MASTER_KEY` / `egress.master_key`）。仅在 `mock` 驱动下未指定时，才会自动生成并持久化开发密钥到 `<data-dir>/egress.key`（权限 `0600`）。请妥善备份主密钥，丢失后将无法解密已存储的 Secret。

:::

### 入站访问（Ingress）与 TLS

| Flag | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--ingress-addr` | `BOWL_INGRESS_ADDR` | `ingress.addr` | `""` | 可选，入站反向代理监听地址（如 `:8443`） |
| `--sandbox-domain` | `BOWL_SANDBOX_DOMAIN` (`BOWL_INGRESS_SANDBOX_DOMAIN`) | `ingress.sandbox_domain` | `""` | 沙箱入站基础域名（设置 `--ingress-addr` 时**必填**，如 `sandbox.example.com`） |
| `--ingress-tls-cert` | `BOWL_INGRESS_TLS_CERT` | `ingress.tls_cert` | `""` | 入站 TLS 证书文件路径（需与 `--ingress-tls-key` 成对设置） |
| `--ingress-tls-key` | `BOWL_INGRESS_TLS_KEY` | `ingress.tls_key` | `""` | 入站 TLS 私钥文件路径（需与 `--ingress-tls-cert` 成对设置） |
| `--ingress-allow-insecure` | `BOWL_INGRESS_ALLOW_INSECURE` | `ingress.allow_insecure` | `false` | 允许入站代理使用明文 HTTP（仅限测试环境） |
| `--ingress-response-header-timeout` | `BOWL_INGRESS_RESPONSE_HEADER_TIMEOUT` | `ingress.response_header_timeout` | `15s` | 入站代理等待上游响应头超时 |
| `--ingress-idle-conn-timeout` | `BOWL_INGRESS_IDLE_CONN_TIMEOUT` | `ingress.idle_conn_timeout` | `60s` | 入站代理上游空闲连接超时 |
| `--ingress-max-response-header-bytes` | `BOWL_INGRESS_MAX_RESPONSE_HEADER_BYTES` | `ingress.max_response_header_bytes` | `65536` (64 KiB) | 入站代理上游响应头最大字节数 |

TLS 校验规则：

- 启用 `--ingress-addr` 时必须同时提供 `--sandbox-domain`。
- 默认强制启用 TLS（最低 TLS 1.2）：必须同时提供 `--ingress-tls-cert` 与 `--ingress-tls-key`，除非显式设置 `--ingress-allow-insecure=true`。
- DNS 需将 `*.<sandbox-domain>` 泛解析指向入站监听地址。

### 客户端（`bowl` CLI）

`bowl.yaml` 同时支持以下客户端默认项（连接目标与输出优先级规则详见[命令参考](./reference/cli.md)）：

| Flag | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--host` | `BOWL_HOST` (`BOWL_CLIENT_HOST`) | `client.host` | `""` | 控制面 HTTP 地址 |
| `--socket` | `BOWL_SOCKET` (`BOWL_CLIENT_SOCKET`) | `client.socket` | `""` (回退 `unix_socket` / 默认 `/tmp/bowl/bowld.sock`) | 控制面 Unix Socket 路径 |
| `--json` | `BOWL_JSON` (`BOWL_CLIENT_JSON`) | `client.json` | `false` | 默认以 JSON 格式输出 |
| `-q` / `--quiet` | `BOWL_QUIET` (`BOWL_CLIENT_QUIET`) | `client.quiet` | `false` | 默认精简输出（仅主 ID/名称） |

## 生产启动示例

### 方式一：使用统一配置文件 `/etc/bowl/bowl.yaml`

```yaml
data_dir: "/var/lib/bowl"
unix_socket: "/tmp/bowl/bowld.sock"
driver: "firecracker"

firecracker:
  bin: "/usr/local/bin/firecracker"
  jailer_bin: "/usr/local/bin/jailer"
  chroot_base_dir: "/run/bowl/j"
  jailer_uid: 1000
  jailer_gid: 1000
  kernel_image: "/var/lib/bowl/vmlinux"

ingress:
  addr: ":8443"
  sandbox_domain: "sandbox.example.com"
  tls_cert: "/etc/bowl/tls.crt"
  tls_key: "/etc/bowl/tls.key"
```

将敏感凭据通过环境变量注入，直接启动 `bowld`（自动发现 `/etc/bowl/bowl.yaml` 或通过 `--config` 指定）：

```bash
export BOWL_DATABASE_URL="postgres://bowl:secret@127.0.0.1:5432/bowl?sslmode=require"
export BOWL_EGRESS_MASTER_KEY="<64位十六进制主密钥>"

./bin/bowld --config /etc/bowl/bowl.yaml
```

### 方式二：纯命令行参数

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

- `bowld` 监听 `SIGINT` 与 `SIGTERM`，收到信号后会在最多 `server.shutdown_timeout`（默认 `15s`）内关闭 HTTP/Ingress 服务、沙箱、后台任务调度器与数据库连接。
- 启动参数或配置文件校验失败返回退出码 `2`；运行时启动或服务错误返回退出码 `1`。
