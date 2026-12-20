---
title: 命令参考
---

# 命令参考

`bowl` 是 Bowl 控制面的命令行客户端，通过 Unix Domain Socket 或 HTTP/HTTPS 与 `bowld` 通信。本文按职责分组汇总全部子命令、别名与关键标志；完整参数说明请随时运行 `bowl <command> --help`。

## 全局标志、配置文件与连接优先级

所有子命令均继承以下全局标志，并与统一配置文件 `bowl.yaml`、环境变量按 **`CLI Flags > 环境变量 > 配置文件 > 默认值`** 合并：

| 标志 | 环境变量 | YAML 键 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `-c`, `--config <path>` | `BOWL_CONFIG` | *(无)* | *(自动搜索)* | YAML 配置文件路径；`--config ""` 禁用默认搜索 |
| `--host <url>` | `BOWL_HOST` (`BOWL_CLIENT_HOST`) | `client.host` | 无 | 控制面 HTTP/HTTPS 基地址；省略协议时自动补全为 `http://` |
| `--socket <path>` | `BOWL_SOCKET` (`BOWL_CLIENT_SOCKET`) | `client.socket` (回退 `unix_socket`) | `/tmp/bowl/bowld.sock` | 控制面 Unix Domain Socket 路径 |
| `--json` | `BOWL_JSON` (`BOWL_CLIENT_JSON`) | `client.json` | `false` | 输出格式化后的 JSON |
| `-q`, `--quiet` | `BOWL_QUIET` (`BOWL_CLIENT_QUIET`) | `client.quiet` | `false` | 仅输出主 ID 或名称 |

未指定 `--config` / `BOWL_CONFIG` 时，默认按以下顺序查找配置文件：`./bowl.yaml` -> `$HOME/.config/bowl/bowl.yaml` -> `/etc/bowl/bowl.yaml`。配置文件采用严格校验：若显式指定 `--config` / `BOWL_CONFIG` 但文件不存在，或 YAML 含未知键，命令会以退出码 `2` 报错。若配置文件/环境变量开启了 `client.json`，显式传入 `-q`/`--quiet`（且未传 `--json`）时会自动关闭 JSON 输出。

连接目标按层级优先级选择（命中即止）：

1. 显式传入的非空 `--host`
2. 显式传入的非空 `--socket`
3. 环境变量 `BOWL_HOST`（或 `BOWL_CLIENT_HOST`）
4. 环境变量 `BOWL_SOCKET`（或 `BOWL_CLIENT_SOCKET`）
5. `bowl.yaml` 中的 `client.host`
6. `bowl.yaml` 中的 `client.socket`
7. `bowl.yaml` 中的顶层 `unix_socket`（同机共用一份 `bowl.yaml` 时自动复用）
8. 默认 Unix Socket `/tmp/bowl/bowld.sock`

## 输出格式

- **默认输出**：列表命令使用对齐表格，详情与变更命令使用键值对（`tabwriter`）。
- **`--json`**：输出完整 API 响应 JSON，便于脚本解析。
- **`-q` / `--quiet`**：每行输出一个主标识（如 ID、摘要或名称）。

:::note 输出例外

- `rm` 类命令（`sandbox rm`、`volume rm`、`volume branch rm`、`volume tag rm`、`egress policy rm`、`egress secret rm`）在非 `--json` 模式下默认仅输出被删除的 ID/名称。
- `volume fs write` 与 `volume fs rm` 在非 `--json` 模式下成功时无输出。
- `sandbox exec` 在非 `--json` 模式下将客体命令的 `stdout`/`stderr` 原样写入本地标准输出/标准错误。

:::

## 退出码

| 退出码 | 含义 | 触发条件 |
| --- | --- | --- |
| `0` | 成功 | 命令正常完成 |
| `1` | 通用错误 | 网络/连接失败、未分类错误或服务端 5xx |
| `2` | 用法或输入错误 | 标志/参数错误、HTTP `400`、`invalid_input` |
| `3` | 资源不存在 | HTTP `404`、`not_found` |
| `4` | 状态冲突 | HTTP `409`、`conflict`、`already_exists`、`mount_active`、`commit_not_ready`、`not_running` |
| `124` | 执行超时 | `sandbox exec` 超时（`timed_out: true`） |

:::tip 客体退出码透传

执行 `bowl sandbox exec` 且未超时时，若客体命令以非零码退出，`bowl` 会静默透传该退出码。发生合并冲突时，冲突路径与原因会打印到 `stderr`。

:::

---

## 系统命令

| 命令 | 说明 | 关键标志 |
| --- | --- | --- |
| `bowl health` | 检查控制面健康状态、驱动、`egress`/`ingress` 开关与数据库连通性 | 无 |
| `bowl gc` | 触发控制面垃圾回收（当前仅清理未引用镜像，详见 [运维与后台任务](./operations-and-tasks.md)） | 无 |

---

## 镜像管理：`image`

别名：`img`。详见 [镜像管理](../guide/images.md)。

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `image pull <ref>` | - | 拉取 OCI 镜像 | `--platform`（如 `linux/amd64`）、`--policy`（`if_not_present`/`if-not-present`、`always`） |
| `image ls` | `list` | 列出已缓存镜像 | 无 |
| `image inspect <ref>` | - | 查看镜像元数据与配置 | `--platform` |
| `image tag <digest> <ref>` | - | 为镜像摘要添加本地引用标签 | `--platform` |
| `image tags` | - | 列出全部镜像标签 | 无 |
| `image rm <ref>` | `remove`, `delete` | 移除镜像标签或镜像 | `--platform`、`-f`/`--force` |
| `image prune` | - | 清理未被引用的镜像 | 无 |

---

## 卷与版本控制：`volume`

别名：`vol`。详见 [卷与版本控制](../guide/volumes.md) 与 [卷挂载与文件操作](../guide/volume-mounts-and-fs.md)。

### 卷基础操作

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `volume create` | - | 创建 `data` 或 `rootfs` 卷 | `--id`、`--name`、`--kind`（`data`/`rootfs`）、`--image`、`--platform`、`--pull-policy`、`--branch`、`--max-bytes`、`--max-files`、`-m`/`--message`、`--author`、`--wait` |
| `volume ls` | `list` | 列出所有卷 | 无 |
| `volume inspect <vol-id>` | - | 查看卷详情与配额 | 无 |
| `volume quota <vol-id>` | - | 更新卷配额 | `--max-bytes`、`--max-files` |
| `volume rm <vol-id>` | `remove`, `delete` | 删除卷 | 无 |
| `volume mount <vol-id> <mountpoint>` | - | 以同步零缓存 FUSE 将卷分支（或子路径）挂载到 Linux 本地目录（前台运行） | `--branch`（默认 `main`）、`--subpath`（默认 `/`）、`--ro`、`--wait` |
| `volume mounts <vol-id>` | - | 列出卷的活跃挂载租约（含 `SUBPATH` 列） | 无 |

### 分支管理：`volume branch`

别名：`br`。

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `volume branch create <vol-id> <name> [from-ref]` | - | 基于指定引用创建分支 | `--from` |
| `volume branch ls <vol-id>` | `list` | 列出分支 | 无 |
| `volume branch inspect <vol-id> <name>` | - | 查看分支详情与 `upper` 状态 | 无 |
| `volume branch reset <vol-id> <name> <target-ref>` | - | 重置分支到目标引用 | `--prune`（清理不可达提交） |
| `volume branch discard <vol-id> <name>` | - | 丢弃分支未提交的 `upper` 更改 | 无 |
| `volume branch rm <vol-id> <name>` | `remove`, `delete` | 删除分支 | 无 |

### 提交、历史与标签

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `volume commit <vol-id>` | - | 提交分支未提交更改 | `--branch`、`--expected-parent`、`-m`/`--message`、`--author`、`--wait` |
| `volume log <vol-id>` | - | 查看提交历史 | `--ref`、`--limit`、`--offset` |
| `volume resolve <vol-id> [ref]` | - | 将引用解析为提交 | `--ref` |
| `volume wait <vol-id> <commit-id>` | - | 等待提交缓存就绪 | 无 |
| `volume retry-cache <vol-id> <commit-id>` | - | 重试失败的提交缓存构建任务 | `--bypass-dependency`、`--reset-attempts` |
| `volume tag create <vol-id> <name> <target-ref>` | - | 创建提交标签 | `-m`/`--message` |
| `volume tag ls <vol-id>` | `list` | 列出卷标签 | 无 |
| `volume tag inspect <vol-id> <name>` | - | 查看标签详情 | 无 |
| `volume tag rm <vol-id> <name>` | `remove`, `delete` | 删除标签 | 无 |
| `volume diff <vol-id> <base-ref> <target-ref>` | - | 对比两个引用的文件差异 | `--subpath` |
| `volume merge <vol-id>` | - | 将源引用合并到目标分支 | `--target`、`--source`、`--subpath`、`--strategy`（`fail`/`ours`/`theirs`）、`--no-ff`、`-m`/`--message`、`--author`、`--wait` |

### 卷内文件操作：`volume fs`

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `volume fs ls <vol-id> [path]` | `list` | 列出目录项（默认 `/`） | `--ref` |
| `volume fs stat <vol-id> <path>` | - | 查看路径元信息 | `--ref` |
| `volume fs cat <vol-id> <path>` | - | 将文件内容原样输出到 `stdout` | `--ref` |
| `volume fs write <vol-id> <path>` | - | 从 `stdin` 或本地文件写入 | `--branch`、`--mode`（八进制，默认 `0644`）、`-f`/`--file` |
| `volume fs rm <vol-id> <path>` | `remove`, `delete` | 删除文件或目录 | `--branch` |

---

## 沙箱管理：`sandbox`

别名：`sb`。详见 [沙箱](../guide/sandboxes.md) 与 [入站访问](../guide/ingress.md)。

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `sandbox create` | - | 创建并启动沙箱（`--volume` 与 `--image` 互斥且必选其一） | `--id`、`--volume`、`--branch`、`--ro`、`--image`、`--volume-name`、`--max-bytes`、`--max-files`、`--vcpu`、`--mem`、`--egress-policy`、`--expose`（可重复）、`--ingress-public`、`--ingress-max-conns`、`--ingress-max-bytes-per-sec`、`-e`/`--env`（`K=V`，可重复） |
| `sandbox ls` | `list` | 列出沙箱 | `-a`/`--all`（包含已停止沙箱） |
| `sandbox inspect <id>` | - | 查看沙箱详情 | 无 |
| `sandbox rm <id>` | `remove`, `delete` | 销毁沙箱（不自动提交未保存写入） | 无 |
| `sandbox exec <id> -- <cmd> [args...]` | - | 在运行中沙箱执行命令（非流式） | `--workdir`、`-e`/`--env`、`--timeout`（默认 `30s`）、`-i`/`--stdin`（非 TTY `stdin` 会自动读取） |
| `sandbox commit <id>` | - | 热提交运行中沙箱的根文件系统更改 | `-m`/`--message`、`--author`、`--wait` |
| `sandbox fork <id>` | - | 基于源沙箱在新分支上分叉并启动子沙箱 | `--branch`（必填）、`--commit`、`-m`/`--message`、`--author`、`--ro`、`--id`、`--vcpu`、`--mem`、`--egress-policy`、`--expose`、`--ingress-public`、`--ingress-max-conns`、`--ingress-max-bytes-per-sec`、`-e`/`--env` |
| `sandbox ingress-token <id>` | - | 签发短期入站访问令牌 | `--ttl`（默认 `15m`） |

---

## 出站网络与密钥：`egress`

详见 [出站网络与密钥注入](../guide/egress-and-secrets.md)。

### 策略：`egress policy`

别名：`pol`。

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `egress policy create` | - | 创建出站策略 | `--id`、`--name`、`--default-action`（`allow`/`deny`）、`--allow-domain`、`--deny-domain`、`--allow-cidr`、`--deny-cidr`、`--allowed-port`、`--allow-private-ips`、`--secret` |
| `egress policy ls` | `list` | 列出出站策略 | 无 |
| `egress policy inspect <id>` | - | 查看策略详情 | 无 |
| `egress policy update <id>` | - | 更新策略规则（绑定密钥请用 `bind`/`unbind`） | `--name`、`--default-action`、`--allow-domain`、`--deny-domain`、`--allow-cidr`、`--deny-cidr`、`--allowed-port`、`--allow-private-ips` |
| `egress policy rm <id>` | `remove`, `delete` | 删除策略 | 无 |
| `egress policy bind <policy-id> <secret-id>` | - | 将密钥绑定到策略 | 无 |
| `egress policy unbind <policy-id> <secret-id>` | - | 从策略解绑密钥 | 无 |

### 密钥：`egress secret`

别名：`sec`。

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `egress secret create` | - | 创建加密存储的密钥 | `--id`、`--name`、`--placeholder`、`--value` 与 `--value-stdin`（互斥，必填其一且非空）、`--allowed-host`、`--header` |
| `egress secret ls` | `list` | 列出密钥元数据（不返回明文） | 无 |
| `egress secret inspect <id>` | - | 查看密钥元数据 | 无 |
| `egress secret update <id>` | - | 更新密钥 | `--name`、`--placeholder`、`--value` 与 `--value-stdin`（互斥，可选）、`--allowed-host`、`--header` |
| `egress secret rm <id>` | `remove`, `delete` | 删除密钥 | 无 |

### 审计：`egress audit`

| 子命令 | 说明 | 关键标志 |
| --- | --- | --- |
| `egress audit` | 查询脱敏后的出站审计事件 | `--sandbox`、`--decision`、`--limit`、`--offset` |

---

## 后台任务：`task`

`task` 用于查看与重试控制面内部异步任务（如提交缓存构建、层回收），不是客体命令执行器。详见 [运维与后台任务](./operations-and-tasks.md)。

| 子命令 | 别名 | 说明 | 关键标志 |
| --- | --- | --- | --- |
| `task ls` | `list` | 列出后台任务 | `--module`、`--kind`、`--status`、`--limit`、`--offset` |
| `task inspect <id>` | - | 查看任务状态、尝试次数与错误 | 无 |
| `task logs <id>` | - | 查看任务生命周期日志 | `--limit` |
| `task retry <id>` | - | 重试失败任务 | `--bypass-dependency`、`--reset-attempts` |
