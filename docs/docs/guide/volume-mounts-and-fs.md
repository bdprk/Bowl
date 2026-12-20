# 卷挂载与文件操作

本页说明卷挂载租约（Mount Lease）的并发规则，以及如何在不启动沙箱的情况下直接通过 `bowl volume fs` 读写卷内文件。

:::note

当前版本**不提供**将 Bowl 卷直接挂载到宿主机目录的 FUSE / POSIX 客户端 CLI（如 `bowl-mount`）。运行态挂载由 `bowld` 为[沙箱](./sandboxes.md)内部管理；宿主机侧直接访问卷内文件请使用本页的 `bowl volume fs` 命令。

:::

## 挂载租约规则

当沙箱挂载某个卷分支时，Bowl 会向数据库申请一条带过期时间的挂载租约（Mount Lease）：

- **读写并发语义**：
  - **写挂载（`rw`）互斥**：同一个 `(volume_id, branch)` 在任意时刻**最多只允许一个**活跃的 `rw` 挂载；重复申请会返回 `409 mount_active`。
  - **读挂载（`ro`）共享**：同一分支可以同时被多个持有者以 `ro` 模式挂载。
- **租约 TTL 与心跳**：默认租约 TTL 为 `60s`，运行中的持有者会定期续租；过期租约会在后续操作中被自动清理。
- **前置提交状态**：申请挂载时，目标分支的头提交状态必须为 `success`，否则返回 `commit_not_ready` 或 `commit_failed`。
- **增量持久化与脏状态**：读写块设备挂载在本地保存未提交的分支增量数据（默认位于 `<data_dir>/blocks`，可通过 `bowld` 的 `volume.block_data_dir` 与 `volume.max_cached_images` 调整目录与空闲镜像缓存上限，见[部署与配置](../deployment.md)）。如果挂载分离/关闭时仍有未提交修改，对应分支会被标记为 `upper_dirty = true`；下次重新以可写方式打开时会继续使用该增量，或可在释放挂载后执行提交/丢弃。

### 查看活跃挂载

```bash
bowl volume mounts <vol-id>
```

输出包含挂载 `ID`、`BRANCH`、`MODE`（`ro` / `rw`）、`HOLDER_KIND`（如 `sandbox`）、`HOLDER_ID`、`UPPER_DIRTY` 和 `EXPIRES_AT`。

### 避免 `409 mount_active` 冲突

控制面对所有可能修改分支上层或提交头的在线操作都会校验不存在活跃 `rw` 挂载。以下操作在目标分支存在活跃 `rw` 挂载时会返回 `409 mount_active`（CLI 退出码 `4`）：

- `bowl volume commit`
- `bowl volume merge`
- `bowl volume fs write`
- `bowl volume fs rm`
- `bowl volume branch reset` / `discard` / `rm`（任意活跃挂载都会阻止）
- `bowl volume rm`（卷上任意活跃挂载都会阻止）

:::tip

遇到 `mount_active` 时，先用 `bowl volume mounts <vol-id>` 找到对应的 `HOLDER_ID`，如果是沙箱请先提交或销毁沙箱（如 `bowl sandbox commit` 或 `bowl sandbox rm`），然后再重试卷操作。如果需要在不停止旧沙箱的情况下继续修改，可以基于已提交版本创建新分支。

:::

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
