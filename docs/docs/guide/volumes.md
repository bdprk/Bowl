# 卷与版本控制

卷（Volume）是 Bowl 中持久化的逻辑文件系统，内置类似 Git 的分支（Branch）、提交（Commit）、标签（Tag）、差异比较（Diff）和合并（Merge）能力。所有卷操作都位于 `bowl volume`（别名 `bowl vol`）下。

## 卷类型与配额

Bowl 支持两种卷类型（`--kind`）：

| 类型 | 用途 | 初始内容 |
| --- | --- | --- |
| `data` | 通用持久化数据卷（默认），支持 `volume fs` 与 Linux FUSE 挂载 | 空文件系统 |
| `rootfs` | 沙箱根文件系统卷，同时支持 `volume fs` 与 Linux FUSE 挂载 | 从指定的 OCI 镜像克隆（必须同时传入 `--image`） |

每个卷都有容量与文件数配额：

- `max_bytes`：默认 `16 GiB`（`17179869184` 字节），可通过 `bowld` 的 `volume.default_max_bytes`（`--volume-default-max-bytes` / `BOWL_VOLUME_DEFAULT_MAX_BYTES`）调整默认值（见[部署与配置](../deployment.md)）。
- `max_files`：默认 `0`（不限制文件数）。

创建 `rootfs` 卷或向分支写入数据时都会检查配额，超限将返回 `quota_exceeded`。

## 版本模型

每个卷维护一棵提交 DAG，并拥有一个受保护的默认分支（默认名为 `main`）。每个分支都由“当前提交快照（`base`）+ 可写上层（`upper`）”组成：

```text
  c0 (base) ─── c1 ─── c2  <-- main (upper: clean / dirty)
                  \
                   └── c3  <-- feat (upper: dirty, 未提交改动)
```

- **提交异步就绪**：创建卷、执行 `commit` 或产生新的合并提交后，提交状态会先进入 `processing`，后台任务负责构建对应的块设备缓存；就绪后变为 `success`，失败则变为 `failed`。
- **脏上层（`upper_dirty`）**：分支上存在未提交修改时（例如通过 `volume fs` 写入、通过 `bowl volume mount` 以 `rw` 模式 FUSE 挂载修改，或从[沙箱](./sandboxes.md)释放带未提交改动的块设备），`upper_dirty` 会标记为 `true`。其中 FUSE `rw` 挂载卸载后，未提交改动会保留在分支持久化的 `Upper` 层中，需显式执行 `bowl volume commit` 固化为提交或 `bowl volume branch discard` 丢弃；执行 `merge` 前同样必须先提交或丢弃脏改动。
- **引用命名规则**：分支名与标签名最长 `128` 字符，不能是 `HEAD`，不能以 `/` 开头或结尾，不能包含 `//`、`..`、`.` 路径段、空白或控制字符。

:::note

`data` 与 `rootfs` 卷均可在 Linux 上通过 `bowl volume mount`（含 `--subpath` 子目录挂载）直接挂载到宿主机。向已挂载为读写（`rw`）模式的分支执行 `commit`、`merge`、`fs write` 或 `fs rm`，或在已有跨类型挂载（沙箱与 FUSE 互斥）的分支上申请新挂载，均会返回 `409 mount_active`。挂载租约规则与排障方式请见[卷挂载与文件操作](./volume-mounts-and-fs.md)。

:::

## 管理卷

```bash
# 创建空数据卷
bowl volume create --name my-data --kind data

# 从镜像创建 rootfs 卷，并等待初始提交缓存就绪
bowl volume create \
  --name my-app \
  --kind rootfs \
  --image docker.io/library/alpine:3.20 \
  --platform linux/amd64 \
  --pull-policy if_not_present \
  --max-bytes 21474836480 \
  --wait

# 查看与管理
bowl volume ls
bowl volume inspect <vol-id>
bowl volume quota <vol-id> --max-bytes 34359738368 --max-files 100000
bowl volume rm <vol-id>
```

`volume create` 常用参数：

| 参数 | 说明 |
| --- | --- |
| `--id` | 可选，自定义卷 ID。 |
| `--name` | 卷名称。 |
| `--kind` | `data`（默认）或 `rootfs`。 |
| `--image` | 基础 OCI 镜像引用，仅 `kind=rootfs` 可用且必填。 |
| `--platform` | 目标镜像平台。 |
| `--pull-policy` | `if_not_present`（默认，亦接受 `if-not-present`）、`always` 或 `never`（仅使用本地已缓存镜像）。 |
| `--branch` | 自定义默认分支名，默认为 `main`。 |
| `--max-bytes` / `--max-files` | 空间与文件数配额。 |
| `-m` / `--message`、`--author` | 初始提交的说明与作者。 |
| `--wait` | 阻塞等待初始提交状态变为 `success`。 |

`ls` 别名为 `list`，`rm` 别名为 `remove` / `delete`。删除卷时如果仍存在活跃挂载租约，会返回 `mount_active` 拒绝删除。

## 分支管理

所有分支命令位于 `bowl volume branch`（别名 `bowl volume br`）下：

```bash
# 从已有分支、标签或提交创建分支
bowl volume branch create <vol-id> feat main
bowl volume branch create <vol-id> feat --from v1.0

# 列出与查看分支（显示 COMMIT_ID、UPPER_DIRTY、UPPER_BYTES）
bowl volume branch ls <vol-id>
bowl volume branch inspect <vol-id> feat

# 丢弃分支上未提交的 upper 改动，回到当前头提交
bowl volume branch discard <vol-id> feat

# 重置分支头到目标 ref；加 --prune 会同时回收不可达提交
bowl volume branch reset <vol-id> feat <target-ref> --prune

# 删除非默认分支（同时回收不可达提交）
bowl volume branch rm <vol-id> feat
```

- 默认分支（如 `main`）受保护，删除时会返回 `403 forbidden`。
- `reset`、`discard` 和 `rm` 都会在分支存在活跃挂载时拒绝操作。
- 删除分支或带 `--prune` 重置分支时，系统会自动删除不再被任何分支或标签引用的提交，并异步回收其底层数据。

## 提交与历史

```bash
# 提交分支当前改动，并等待缓存构建完成
bowl volume commit <vol-id> --branch main -m "init config" --author "alice" --wait

# 乐观并发提交：仅当分支当前头等于 --expected-parent 时才成功
bowl volume commit <vol-id> --branch main --expected-parent <commit-id> -m "update"

# 查看提交历史
bowl volume log <vol-id> --ref main --limit 20 --offset 0

# 将分支、标签或提交引用解析为完整提交信息
bowl volume resolve <vol-id> main
bowl volume resolve <vol-id> --ref v1.0

# 等待指定提交缓存就绪
bowl volume wait <vol-id> <commit-id>

# 重试失败的提交缓存任务
bowl volume retry-cache <vol-id> <commit-id> --reset-attempts
```

:::tip

`bowl volume commit` 的 `--branch` 参数必须显式传入。只有状态为 `success` 的提交才能作为新挂载（例如启动沙箱）的基准；如果返回 `commit_not_ready`，请先执行 `bowl volume wait`；如果状态为 `failed`，可通过 `bowl volume retry-cache`（可选 `--bypass-dependency`、`--reset-attempts`）重试。

:::

## 标签管理

标签是指向某个提交的不可变命名引用：

```bash
bowl volume tag create <vol-id> v1.0 main -m "first release"
bowl volume tag ls <vol-id>
bowl volume tag inspect <vol-id> v1.0
bowl volume tag rm <vol-id> v1.0
```

删除标签后，如果某些提交不再被任何分支或其他标签可达，系统同样会自动清理并异步回收这些提交。

## Diff 与 Merge

### 查看差异

```bash
bowl volume diff <vol-id> main feat
bowl volume diff <vol-id> main feat --subpath /etc/app
```

输出会列出变更类型（`added`、`modified`、`deleted`）、路径以及前后文件类型（`OLD_KIND` / `NEW_KIND`）。

### 合并分支

```bash
# 默认合并（允许 fast-forward，遇到冲突返回 error）
bowl volume merge <vol-id> --target main --source feat --wait

# 强制生成合并提交，禁用 fast-forward
bowl volume merge <vol-id> --target main --source feat --no-ff -m "merge feat"

# 子路径合并（仅合并 /etc/app 目录下的改动，从不 fast-forward）
bowl volume merge <vol-id> --target main --source feat --subpath /etc/app

# 指定冲突解决策略
bowl volume merge <vol-id> --target main --source feat --strategy theirs
```

| 参数 | 说明 |
| --- | --- |
| `--target` | 目标分支名（必填；目标分支不能有未提交改动，且不能被 `rw` 挂载）。 |
| `--source` | 源分支、标签或提交引用。 |
| `--subpath` | 可选，仅对该非根子路径执行三方合并；子路径合并会记录作用域并在后续合并时独立追踪祖先。 |
| `--strategy` | 冲突策略：`fail`（默认，返回冲突列表）、`ours`（保留目标分支）、`theirs`（采用源分支）。 |
| `--no-ff` | 禁用 fast-forward，强制产生双父节点的合并提交。 |
| `-m` / `--message`、`--author` | 合并提交信息与作者。 |
| `--wait` | 阻塞等待合并提交缓存就绪。 |

当 `--strategy fail` 检测到冲突时，控制面返回 `409 conflict`（CLI 退出码 `4`），并附上冲突路径与原因：

| 冲突原因 | 含义 |
| --- | --- |
| `both_modified` | 双方都修改了同一路径。 |
| `both_added` | 双方在同一路径新增了不同内容。 |
| `modify_delete` | 一方修改而另一方删除了同一路径。 |
| `type_mismatch` | 双方类型不一致（包括文件与目录互为祖先的路径冲突）。 |

:::warning

`merge` 要求目标分支的 `upper_dirty` 为 `false`。若返回 `409 conflict`（分支存在未提交改动），请先对该分支执行 `bowl volume commit` 或 `bowl volume branch discard`。

:::

## 下一步

- 了解挂载租约规则与不启动沙箱直接读写卷内文件：[卷挂载与文件操作](./volume-mounts-and-fs.md)
- 在沙箱中挂载并使用卷：[沙箱](./sandboxes.md)
- 排查 `mount_active`、`commit_not_ready`、`upper_dirty` 等错误：[故障排查与 FAQ](../reference/troubleshooting-and-faq.md)
