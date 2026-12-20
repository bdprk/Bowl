---
title: 故障排查与 FAQ
---

# 故障排查与 FAQ

本文集中收录使用 `bowl` 与 `bowld` 时最常见的错误码、平台限制与高频问题。完整 CLI 参数见 [命令参考](./cli.md)，HTTP 错误码见 [HTTP API 参考](./http-api.md)。

## 排查第一步

1. 检查控制面状态与当前驱动：
   ```bash
   bowl health
   ```
2. 确认配置文件与连接目标是否符合预期（`--config` / `BOWL_CONFIG`、`--host` / `--socket`、`BOWL_HOST` / `BOWL_SOCKET` 或 `BOWL_CLIENT_*`、以及 `bowl.yaml`）。
3. 若涉及后台缓存构建或出站阻断，分别查看：
   ```bash
   bowl task ls --status failed
   bowl egress audit --sandbox <id> --limit 50
   ```
4. 查看 `bowld` 标准错误输出中的启动日志（含 `driver=`、`unix=`、`tcp=`、`ingress=`、`egress=`）。

---

## 常见报错排查

### 配置文件读取或校验失败（退出码 `2`）

- **现象**：启动 `bowld` 或运行 `bowl` 时报 `config: read config file`、`config: decode yaml`、`config: invalid ...` 或参数范围错误。
- **原因**：
  - **严格键名校验**：`bowl.yaml` 使用精确解码，未知键或拼写错误会直接失败（不会静默忽略）。
  - **显式路径必选**：显式传入 `--config <path>` 或设置 `BOWL_CONFIG` 时，目标文件必须存在；仅默认自动搜索（`./bowl.yaml` -> `$HOME/.config/bowl/bowl.yaml` -> `/etc/bowl/bowl.yaml`）会在未找到时跳过。如需禁用自动搜索，可传入 `--config ""`。
  - **常见约束**：`task.max_backoff` 需 `>= task.base_backoff`；`vhostblk.max_queue_size` 需为 `<= 65535` 的 2 的幂（或 `0`）；`firecracker.cgroup_version` 仅接受 `"1"` 或 `"2"`。
- **处理**：对照仓库根目录 `bowl.example.yaml` 与 [部署与配置](../deployment.md) 修正键名和取值后重试。

### `mount_active`（HTTP `409` / 退出码 `4`）

- **现象**：执行 `volume mount`、`sandbox create`、`volume commit`、`volume merge`、`volume fs write`、`volume fs rm`、`volume branch reset`、`volume branch discard`、`volume branch rm` 或 `volume rm` 时报错 `mount_active`。
- **原因**：目标分支存在冲突的活跃挂载租约（同一分支最多允许一个活跃 `rw` 挂载，且沙箱与 FUSE 挂载在同一分支上互斥）。
- **处理**：
  1. 查看占用挂载的持有者：
     ```bash
     bowl volume mounts <vol-id>
     ```
  2. 若 `HOLDER_KIND` 为 `sandbox`，使用 `bowl sandbox commit <id>` 进行热提交，或先 `bowl sandbox rm <id>` 释放挂载后再操作卷。
  3. 若 `HOLDER_KIND` 为 `fuse`，终止对应前台 `bowl volume mount` 进程（`Ctrl+C` / `SIGINT` / `SIGTERM`）或执行 `fusermount3 -u <mountpoint>`（或 `umount <mountpoint>`）释放租约后再重试。

### `commit_not_ready`（HTTP `409` / 退出码 `4`）

- **现象**：创建沙箱或挂载分支时提示提交未就绪。
- **原因**：提交创建后异步缓存构建任务仍在执行中（`status = processing`）。
- **处理**：等待构建完成，或创建/提交/合并时直接加 `--wait`：
  ```bash
  bowl volume wait <vol-id> <commit-id>
  ```

### `commit_failed`（HTTP `422`）

- **现象**：提交状态变为 `failed`。
- **原因**：后台 `volume/build_layer_cache` 任务失败。
- **处理**：查看 `bowl task ls --status failed` 与 `bowl task logs <task-id>` 定位原因，修复后重试：
  ```bash
  bowl volume retry-cache <vol-id> <commit-id> --reset-attempts
  ```

### `upper_dirty`（`conflict` / HTTP `409`）

- **现象**：对分支执行 `volume merge` 时被拒绝。
- **原因**：目标分支存在未提交的 `upper` 写入。
- **处理**：先提交更改（`bowl volume commit <vol-id> --branch <name>`），或显式丢弃更改（`bowl volume branch discard <vol-id> <name>`），再重试合并。

### `quota_exceeded`（HTTP `413`）

- **现象**：创建 `rootfs` 卷或写入文件时超出配额。
- **原因**：触及卷的 `max_bytes`（默认 `16 GiB`）或 `max_files`（默认 `0`，即不限制）。
- **处理**：调高配额或清理不需要的文件：
  ```bash
  bowl volume quota <vol-id> --max-bytes <bytes> --max-files <files>
  ```

### `placeholder_over_plaintext_http` / `placeholder_host_mismatch`

- **现象**：沙箱内发起带密钥占位符的请求失败，`bowl egress audit` 显示 `decision=deny` 且 `reason` 为上述值之一。
- **原因**：
  - `placeholder_over_plaintext_http`：密钥占位符仅允许经 HTTPS（TLS MITM 代理）发送，禁止明文 HTTP。
  - `placeholder_host_mismatch`：目标域名不在该密钥的 `allowed_hosts` 列表中。
- **处理**：改用 `https://` 访问上游，并核对 `bowl egress secret inspect <secret-id>` 中的 `ALLOWED_HOSTS`。详见 [出站网络与密钥注入](../guide/egress-and-secrets.md)。

### `unsupported`（HTTP `501`）

- **现象**：启动 `bowld --driver=firecracker` 或调用部分功能时返回 `unsupported`。
- **原因**：
  - 真实 Firecracker、`vhost-user-blk`、TAP/eBPF 出站隔离、`FIFREEZE`/`FITHAW` 与 CLI FUSE 挂载（`bowl volume mount`，依赖 `/dev/fuse`）**仅支持 Linux**。
  - 或在启动 `bowld` 时禁用了对应组件（如 `--disable-egress` 后调用 `bowl egress ...`）。
- **处理**：在具备 KVM/TAP/eBPF 的 Linux 宿主机运行 `firecracker` 驱动，在具备 `/dev/fuse` 的 Linux 客户端执行 `bowl volume mount`；本地开发或非 Linux 环境仅可使用 `mock` 驱动或 `bowl volume fs` 直接文件操作。

### `driver=auto` 静默回退到 `mock`

- **现象**：在 Linux 上运行 `bowld` 后，`bowl health` 显示 `DRIVER: mock`。
- **原因**：默认 `--driver=auto` 只有在**同时**配置了 `--firecracker-bin` 与 `--kernel-image` 时才会启用 `firecracker`，否则会记录日志并回退到 `mock`。
- **处理**：显式传入 `--driver=firecracker --firecracker-bin <path> --kernel-image <path>`，避免生产环境误用 `mock`（`mock` 不提供真实 VM 或网络隔离）。详见 [部署与配置](../deployment.md)。

### 启用 Ingress 时 Sandbox ID 报错

- **现象**：创建可从外部访问的沙箱时，提示主机名/ID 无效。
- **原因**：沙箱通用 ID 规则允许大写字母、`.` 和 `_`（最长 128 字符），但 **Ingress 子域名要求 DNS 标签格式**：仅限小写字母、数字和 `-`（不以 `-` 开头或结尾），且 `len("<port>-<id>") <= 63`。
- **处理**：为需要暴露端口的沙箱显式指定简短的小写 `--id`（如 `app-01`）。详见 [入站访问](../guide/ingress.md)。

---

## 常见问题（FAQ）

### 销毁沙箱（`bowl sandbox rm`）会自动提交文件更改吗？

不会。`rm` 只会停止并清理沙箱与挂载租约，未提交的文件系统写入不会自动生成新提交。需要保留状态时，请在销毁前显式执行：

```bash
bowl sandbox commit <id> -m "save state" --wait
```

### 为什么 `bowl sandbox exec` 不能流式输出或传输大文件？

`sandbox exec` 基于 framed JSON 的同步 RPC，单帧上限为 `32 MiB`，不支持流式输出。大文件读写建议通过卷文件接口（`bowl volume fs cat` / `write`）或提交卷后操作；长时间运行的服务可通过入站访问或卷日志处理。

### 拉取私有镜像仓库失败怎么办？

当前拉取远端镜像仅使用匿名认证，**不支持** Registry 登录凭据或私有仓库鉴权。请使用公开仓库，或在受控内网使用免认证仓库；若需访问 HTTP 或自签名仓库，请在 `bowld` 启动时设置 `oci.insecure: true`（或 `BOWL_OCI_INSECURE=true` / `--oci-insecure`）。详见 [镜像管理](../guide/images.md) 与 [部署与配置](../deployment.md)。

### Bowl 支持 S3/MinIO 对象存储或 SQLite 数据库吗？

不支持。当前仅实现：

- 元数据存储：**PostgreSQL**（无 SQLite / Bolt / Redis）
- 对象存储：**本地文件系统**（`--data-dir` 下的 `objects/`，无 S3 / MinIO / GCS）

### Bowl 支持把卷直接 FUSE 挂载到宿主机目录吗？

支持（**仅限 Linux 客户端**，依赖 `/dev/fuse`）。可使用以下命令将 `data` 或 `rootfs` 卷的分支（或 `--subpath` 指定的子目录）挂载到本地目录：

```bash
bowl volume mount <vol-id> <mountpoint> [--branch main] [--subpath /] [--ro] [--wait]
```

关键说明：
- 进程在前台运行，按 `Ctrl+C`（`SIGINT`）/ `SIGTERM` 或执行 `fusermount3 -u <mountpoint>`（或 `umount <mountpoint>`）会卸载并释放 `fuse` 租约；`rw` 模式下未提交的改动会留在分支持久化的 `Upper` 层中，直到执行 `bowl volume commit` 或 `bowl volume branch discard`。
- 采用 100% 同步、零本地缓存 I/O（`0s` 元数据 TTL + `FOPEN_DIRECT_IO`；Linux FUSE 在 `FOPEN_DIRECT_IO` 下会拒绝 `mmap(MAP_SHARED)`）。
- 同一分支上沙箱与 FUSE 互斥，且最多允许一个活跃 `rw` FUSE 挂载（冲突返回 `409 mount_active`）。
- 在 macOS 等非 Linux 客户端上，或需要非挂载式单文件读写时，请使用 `bowl volume fs ls|stat|cat|write|rm`。详见[卷挂载与文件操作](../guide/volume-mounts-and-fs.md)。

### `bowl egress` 拦截了 UDP/ICMP 或 IPv6 流量吗？

是的。Linux 下 `btap` 上的 eBPF TC 守卫仅放行 ARP 与指向宿主机代理端口的非分片 IPv4 TCP 流量，其余 UDP、ICMP、IPv6 与直连流量一律丢弃。详见 [出站网络与密钥注入](../guide/egress-and-secrets.md)。

### `bowld` 重启后，正在运行的沙箱、入站链接和 FUSE 挂载还能用吗？

沙箱和入站链接不能，未过期的 FUSE 挂载租约可以按需恢复：`bowld` 启动时会将遗留的 `running` 沙箱标记为 `stopped`，且当前入站路由表仅保存在内存中（请先提交重要状态再重启 `bowld`）；但 PostgreSQL 中仍在 TTL 内的 `fuse` 挂载租约会在后续请求到达时自动重建会话（若租约已过期或挂载的 `--subpath` 已被删除则会失效或返回 `ESTALE`）。详见 [运维与后台任务](./operations-and-tasks.md)。
