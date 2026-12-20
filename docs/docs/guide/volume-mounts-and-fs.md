# 卷挂载与文件操作

本页说明卷挂载租约（Mount Lease）的并发规则、如何通过 `bowl volume mount` 在 Linux 宿主机以同步零缓存 FUSE 挂载卷分支，以及如何在不启动沙箱的情况下直接通过 `bowl volume fs` 读写卷内文件。

## 挂载租约规则

当沙箱（`holder_kind = sandbox`）或 CLI FUSE 客户端（`holder_kind = fuse`）挂载某个卷分支时，Bowl 会向数据库申请一条带过期时间的挂载租约（Mount Lease）：

- **读写并发与跨持有者互斥语义**：
  - **沙箱与 FUSE 跨类型互斥**：同一个 `(volume_id, branch)` 不可同时被沙箱与 FUSE 挂载（无论 `ro` 或 `rw` 组合）；已被沙箱挂载的分支无法再通过 FUSE 挂载，已被 FUSE 挂载的分支也无法被沙箱挂载，冲突均返回 `409 mount_active`。
  - **分支级写挂载（`rw`）互斥**：同一个 `(volume_id, branch)` 在任意时刻**最多只允许一个**活跃的 `rw` 挂载（例如最多一个 `rw` FUSE 挂载，含不同 `--subpath`）；重复申请会返回 `409 mount_active`。
  - **同类型读挂载（`ro`）共享**：同一分支可以同时被多个同类型持有者以 `ro` 模式挂载（以及同类型下的 `1 rw + N ro`）。
- **租约 TTL 与心跳**：默认租约 TTL 为 `60s`，运行中的持有者会定期续租（FUSE 客户端默认每 `20s` 即 `ttl / 3` 心跳续租一次）；过期租约会在后续操作中被自动清理。
- **前置提交状态**：申请挂载时，目标分支的头提交状态必须为 `success`，否则返回 `commit_not_ready` 或 `commit_failed`。
- **增量持久化与脏状态**：
  - 沙箱读写块设备挂载在本地保存未提交的分支增量数据（默认位于 `<data_dir>/blocks`，可通过 `bowld` 的 `volume.block_data_dir` 与 `volume.max_cached_images` 调整目录与空闲镜像缓存上限，见[部署与配置](../deployment.md)）。
  - FUSE `rw` 挂载直接读写分支持久化的 `Upper` 层；卸载释放租约后，未提交修改会继续保留在分支的 `Upper` 层中（`upper_dirty = true`），直到执行 `bowl volume commit` 固化提交或 `bowl volume branch discard` 丢弃。

### 查看活跃挂载

```bash
bowl volume mounts <vol-id>
```

输出包含挂载 `ID`、`BRANCH`、`SUBPATH`、`MODE`（`ro` / `rw`）、`HOLDER_KIND`（`sandbox` / `fuse`）、`HOLDER_ID`、`UPPER_DIRTY` 和 `EXPIRES_AT`。

### 避免 `409 mount_active` 冲突

控制面对所有可能修改分支上层或提交头的在线操作，以及互斥的挂载申请，都会校验活跃挂载租约。以下操作在存在冲突的活跃挂载时会返回 `409 mount_active`（CLI 退出码 `4`）：

- `bowl volume mount` / `bowl sandbox create`（存在跨类型挂载，或申请 `rw` 时已存在同类型 `rw` 挂载）
- `bowl volume commit`
- `bowl volume merge`
- `bowl volume fs write`
- `bowl volume fs rm`
- `bowl volume branch reset` / `discard` / `rm`（任意活跃挂载都会阻止）
- `bowl volume rm`（卷上任意活跃挂载都会阻止）

:::tip

遇到 `mount_active` 时，先用 `bowl volume mounts <vol-id>` 找到对应的 `HOLDER_KIND` 与 `HOLDER_ID`：
- 若持有者为 `sandbox`，请先热提交或销毁沙箱（如 `bowl sandbox commit` 或 `bowl sandbox rm`）。
- 若持有者为 `fuse`，请在前台终止对应的 `bowl volume mount` 进程（`Ctrl+C` / `SIGINT` / `SIGTERM`）或在客户端执行 `fusermount3 -u <mountpoint>`（或 `umount <mountpoint>`）释放租约。

如果需要在不停止旧持有者的情况下继续修改，可以基于已提交版本创建新分支。

:::

## 本地 FUSE 挂载（`bowl volume mount`）

`bowl volume mount` 允许在 Linux 客户端（依赖 `/dev/fuse`）将卷的指定分支或子目录直接挂载到本地目录，像普通本地文件系统一样进行 POSIX 读写；`data` 与 `rootfs` 两类卷的挂载行为完全一致。

```bash
# 读写挂载 main 分支到 /mnt/my-vol（前台运行）
bowl volume mount <vol-id> /mnt/my-vol

# 只读挂载指定分支的子目录，并在初始提交未就绪时自动等待
bowl volume mount <vol-id> /mnt/app-cfg \
  --branch release \
  --subpath /etc/app \
  --ro \
  --wait
```

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--branch` | `main` | 要挂载的分支名称。 |
| `--subpath` | `/` | 仅将分支内的该目录子树挂载为 FUSE 根目录。 |
| `--ro` | `false` | 以只读模式挂载（写操作返回 `EROFS`）。 |
| `--wait` | `false` | 若分支头提交仍在构建缓存（`commit_not_ready`），阻塞等待就绪后再挂载。 |

### 运行模型与行为说明

- **平台与前置校验**：仅支持 Linux 客户端（需 `/dev/fuse` 与 `fusermount3`/`fusermount`）。挂载前会先校验本地 `<mountpoint>` 必须存在且为目录（否则以退出码 `2` 报错）；在非 Linux 平台调用会在申请远端租约前直接以退出码 `1` 失败，不会泄漏租约。
- **前台生命周期与持久化**：`bowl volume mount` 在前台运行，挂载成功后输出 `MOUNT_ID`、`VOLUME_ID`、`BRANCH`、`SUBPATH`、`MODE` 与 `MOUNTPOINT`（支持 `--json` 和 `-q`）。按下 `Ctrl+C`（`SIGINT`）、发送 `SIGTERM` 或外部执行 `fusermount3 -u <mountpoint>` / `umount <mountpoint>` 都会优雅卸载并释放 `fuse` 租约。释放后，`rw` 模式下尚未提交的修改会保留在分支持久化的 `Upper` 层中（`upper_dirty = true`），需显式执行 `bowl volume commit` 固化为新提交，或 `bowl volume branch discard` 丢弃。
- **子路径挂载（`--subpath`）与子树边界**：
  - 服务端会先解析 `--subpath`（不存在返回退出码 `3`，非目录返回退出码 `2`），并对该挂载会话强制实施服务端子树 containment 校验，防止越界访问或删除挂载根之外的 inode，也阻止删除或重命名挂载根自身。
  - **符号链接语义**：符号链接目标**不会被改写**，而是由客户端内核 VFS 按原样解析（与 NFS 子目录导出及 `mount --bind` 一致）。指向挂载点之外的相对符号链接或绝对符号链接将在客户端宿主文件系统上解析，不会逃逸到卷内未授权的上级目录。
  - 若在 `ro` 子路径挂载期间，目标目录被外部删除或替换，对挂载根目录的访问将返回 `ESTALE`。
- **100% 同步、零本地缓存 I/O**：
  - **零元数据缓存**：内核属性/目录项/负缓存 TTL 均为 `0s`（并禁用 `READDIRPLUS`），每次元数据查询均同步直连 `bowld`，保证跨操作强一致。
  - **零数据缓存**：文件打开与创建均启用 `FOPEN_DIRECT_IO` 绕过内核页缓存，所有读写均同步直达 `bowld`（无客户端本地脏页缓存）。
  - **已知限制**：Linux FUSE 在 `FOPEN_DIRECT_IO` 模式下会拒绝 `mmap(MAP_SHARED)`（常规 `read`/`write` 与只读 `MAP_PRIVATE` 不受影响）。

### FUSE 挂载后提交示例

```bash
# 终端 1：前台挂载卷分支
bowl volume mount <vol-id> /mnt/work --branch main

# 终端 2：像本地目录一样编辑文件
cp -r ./src /mnt/work/app

# 回到终端 1 按 Ctrl+C（或执行 fusermount3 -u /mnt/work）释放 fuse 租约，然后提交：
bowl volume commit <vol-id> --branch main -m "sync app source" --wait
```

## 直接文件操作（`bowl volume fs`）

`bowl volume fs` 允许直接从宿主机查看任意提交/分支/标签中的文件，或向未挂载的分支上层写入与删除文件。

### 读取与查看

读取类命令支持通过 `--ref` 指定分支名、标签名或提交 ID：

```bash
# 列出目录（默认路径 /）
bowl volume fs ls <vol-id> --ref main
bowl volume fs ls <vol-id> /etc --ref v1.0

# 查看文件或目录属性（INO、KIND、MODE、UID、GID、NLINK、SIZE、MTIME）
bowl volume fs stat <vol-id> /etc/hosts --ref main

# 输出原始文件内容到 stdout
bowl volume fs cat <vol-id> /app/config.json --ref main
```

`ls` 的别名为 `list`。`cat` 输出原始字节流，适合管道重定向。

### 写入文件

写入会直接作用于目标分支的 `upper` 层（不会自动创建提交）：

```bash
# 从标准输入写入
echo "hello bowl" | bowl volume fs write <vol-id> /app/hello.txt --branch main

# 从本地文件写入并指定八进制权限
bowl volume fs write <vol-id> /usr/local/bin/start.sh \
  --branch main \
  --file ./start.sh \
  --mode 0755
```

| 参数 | 说明 |
| --- | --- |
| `--branch` | 目标分支名（必填）。 |
| `-f` / `--file` | 从本地文件读取内容；省略时从 `stdin` 读取。 |
| `--mode` | 八进制文件权限，默认 `0644`，最大 `07777`。 |

行为说明：

- 会自动创建不存在的父目录（默认权限 `0755`）。
- 写入根目录 `/` 会被拒绝。
- 写入成功后，非 `--json` 模式下无标准输出；分支 `upper_dirty` 会变为 `true`。
- 受卷配额限制，超限会返回 `quota_exceeded`。

### 删除文件或目录

```bash
bowl volume fs rm <vol-id> /app/old-dir --branch main
```

`rm` 的别名包括 `remove` 和 `delete`。行为说明：

- `--branch` 必填。
- 会递归删除目录及其全部子项。
- 删除根目录 `/` 会被拒绝。
- 删除成功后，非 `--json` 模式下无标准输出。

:::warning

通过 `volume fs write` 或 `volume fs rm` 修改分支后，这些改动只存在于分支的 `upper` 层中。若需将其固化为快照、打标签、供 `merge` 使用或作为新分支起点，请务必执行 `bowl volume commit <vol-id> --branch <name>`。

:::

## 典型工作流

向卷内预置配置文件再启动沙箱：

```bash
# 1. 创建卷（可选 --wait）
bowl volume create --name cfg --kind data --wait

# 2. 写入配置文件
bowl volume fs write <vol-id> /etc/app.yaml --branch main -f ./app.yaml

# 3. 提交并等待缓存就绪
bowl volume commit <vol-id> --branch main -m "add app config" --wait

# 4. 启动沙箱挂载该卷（见沙箱文档）
```

## 下一步

- 了解分支、提交、Diff 与 Merge：[卷与版本控制](./volumes.md)
- 在沙箱中挂入卷并执行命令：[沙箱](./sandboxes.md)
- 查看 `fs` 接口的 HTTP 定义（含二进制传输说明）：[HTTP API 参考](../reference/http-api.md)
