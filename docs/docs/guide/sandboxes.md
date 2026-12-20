---
sidebar_label: 沙箱
title: 沙箱（Sandbox）
---

沙箱是基于版本化 `rootfs` 卷运行的隔离 MicroVM 环境，用于执行命令、热提交文件系统快照以及按分支快速分叉（`fork`）。命令行使用 `bowl sandbox`（别名 `bowl sb`）。

## 生命周期与状态

沙箱只有两种状态：

- `running`：实例正在运行，可接受 `exec`、`commit`、`fork` 和入站代理请求。
- `stopped`：实例已销毁，或 `bowld` 重启后被自动标记为已停止（不会恢复进程）。

```text
create (image / volume)
        |
        v
   [ running ] ---- exec -----> 执行命令（返回 stdout/stderr/exit_code）
        |  |
        |  +------- commit ---> 冻结 / -> 快照 -> 解冻 / -> 异步生成新 commit
        |  |
        |  +------- fork -----> 从新提交或当前分支 head 创建分支并启动子沙箱
        v
   rm / daemon 重启
        |
        v
   [ stopped ]
```

:::warning

`bowl sandbox rm` **不会自动提交**沙箱内未保存的写入，销毁前如需保留修改请先执行 `bowl sandbox commit`。此外，沙箱不会跨 `bowld` 重启存活，重启后原有 `running` 记录会统一收敛为 `stopped`。

:::

## 创建与查看

创建沙箱时，`--image` 和 `--volume` 必须且只能指定其一：

- **从 OCI 镜像创建**（自动新建 `rootfs` 卷并等待初始提交就绪）：

```bash
bowl sandbox create \
  --image docker.io/library/alpine:3.20 \
  --volume-name app-rootfs \
  --vcpu 2 \
  --mem 512 \
  --env APP_ENV=dev
```

- **从已有 `rootfs` 卷创建**（仅支持 `rootfs` 类型卷，传入 `data` 卷会返回 `volume kind must be rootfs` 错误）：

```bash
bowl sandbox create \
  --volume <vol-id> \
  --branch main \
  --id dev-box
```

添加 `--ro` 可将卷以只读方式挂载。

:::note 挂载互斥规则

同一 `(volume_id, branch)` 上的**沙箱挂载与 FUSE 挂载（`bowl volume mount`）跨类型互斥**（无论 `ro` 或 `rw`），且同一分支最多只允许一个活跃的 `rw` 挂载。如果目标分支已被 FUSE 挂载或已被其他可写沙箱占用，`bowl sandbox create` 会返回 `409 mount_active`（反之亦然）。请先通过 `bowl volume mounts <vol-id>` 查看持有者并卸载/清理冲突挂载，或基于已有提交创建新分支。详见[卷挂载与文件操作](./volume-mounts-and-fs.md)。

:::

:::warning

如果打算为沙箱开启入站访问（`--expose`），自定义 `--id` 必须符合 DNS 标签规范（仅小写字母、数字和 `-`，且不能以 `-` 开头或结尾，详见 [入站访问](./ingress.md#sandbox-id-与子域名约束)）。

:::

常用 `create` 参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--id` | 自动生成 | 自定义沙箱 ID |
| `--image` / `--volume` | 二选一必填 | OCI 镜像引用或已有 `rootfs` 卷 ID |
| `--branch` | 卷默认分支 | 挂载分支；配合 `--image` 时作为新卷默认分支 |
| `--ro` | `false` | 只读挂载（仅配合 `--volume`） |
| `--volume-name` | 空 | 新建 `rootfs` 卷名称（仅配合 `--image`） |
| `--max-bytes` / `--max-files` | 卷默认配额 | 新建 `rootfs` 卷配额（详见 [卷与版本控制](./volumes.md)） |
| `--vcpu` | `1` | vCPU 数量 |
| `--mem` | `256` | 内存大小（MiB） |
| `--egress-policy` | 空（默认拒绝） | 绑定出站策略 ID（详见 [出站网络与密钥注入](./egress-and-secrets.md)） |
| `--expose` | 无 | 暴露的 guest 端口，可重复指定（详见 [入站访问](./ingress.md)） |
| `--ingress-public` | `false` | 允许匿名公网入站访问 |
| `--ingress-max-conns` | `64` | 入站最大并发连接数 |
| `--ingress-max-bytes-per-sec` | 不额外限流 | 路由级入站带宽上限（bytes/sec） |
| `-e` / `--env` | 无 | 启动环境变量 `K=V`，可重复指定 |

列出与查看沙箱：

```bash
# 仅列出 running 状态的沙箱
bowl sandbox ls

# 包含已停止（stopped）的沙箱
bowl sandbox ls -a

# 查看详情（包含卷、分支、资源、出站策略、暴露端口等）
bowl sandbox inspect <id>
```

## 在沙箱内执行命令（`exec`）

```bash
bowl sandbox exec <id> -- sh -c "uname -a && ls /"
```

常用参数：

- `--workdir`：guest 内工作目录。
- `-e` / `--env`：追加环境变量 `K=V`（可重复）。启用出站隔离时，`HTTP_PROXY`、`HTTPS_PROXY`、`NO_PROXY` 及相关 CA 证书环境变量会被运行时强制覆盖，详见 [出站网络与密钥注入](./egress-and-secrets.md#代理与-ca-环境变量)。
- `--timeout`：超时时间，默认 `30s`。
- `-i` / `--stdin`：将标准输入传给 guest 命令；当本地 stdin 不是终端（如管道重定向）时也会自动读取 stdin。

行为约束与退出码：

- **非流式执行**：`exec` 通过同步 RPC 一次性返回 `stdout`、`stderr`、`exit_code` 和 `timed_out`，不支持交互式 TTY 或流式输出。
- **帧大小上限**：单次 RPC 帧最大 `32 MiB`，请避免在单条命令中一次性输出或传入超大二进制数据。
- **退出码透传**：非 `--json` 模式下，CLI 直接向本地 stdout/stderr 写出原始输出；若命令超时返回退出码 `124`，否则透传 guest 进程的 `exit_code`。

## 提交与分叉（`commit` / `fork`）

### 热提交（`commit`）

对运行中的**可写**沙箱执行提交时，`bowld` 会通过 guest agent 冻结 `/` 文件系统、抓取块设备快照、解冻 `/`（5 秒超时），再异步生成新的 commit。

```bash
bowl sandbox commit <id> -m "install dependencies" --author "dev" --wait
```

- 只读沙箱（`--ro`）**不能提交**，会返回错误。
- 添加 `--wait` 会等待后台缓存构建完成（`success`），详见 [卷与版本控制](./volumes.md)。

### 分叉（`fork`）

基于源沙箱所在卷创建新分支并启动子沙箱：

```bash
# 先提交源沙箱当前修改，再基于新提交分叉
bowl sandbox fork <id> --branch exp-1 --commit -m "checkpoint" --vcpu 2 --mem 512

# 不提交，直接基于源分支当前的 success head 分叉
bowl sandbox fork <id> --branch exp-2 --ro
```

- `--branch` 为必填项；若子沙箱启动失败，新建的分支会自动回滚删除。
- 支持重新指定 `--id`、`--ro`、`--vcpu`、`--mem`、`--egress-policy`、`--expose`、`--ingress-*` 和 `-e`/`--env`。

## 销毁（`rm`）

```bash
bowl sandbox rm <id>
```

销毁会尝试冻结可写沙箱的 `/`（最佳努力，**不会提交**）、停止 MicroVM、卸载块设备与网络设备、释放挂载租约，并将状态更新为 `stopped`。

## 平台与隔离要求

| 组件 | 要求 | 说明 |
| --- | --- | --- |
| 生产 MicroVM 运行时 | Linux + Firecracker | 依赖 `vhost-user-blk`、`AF_VSOCK` 与 guest 内 `FIFREEZE`/`FITHAW`；非 Linux 平台不支持真实驱动 |
| 可选 Jailer 加固 | `--jailer-bin` + 非 root UID/GID | 在 `bowld` 启动时或 `bowl.yaml` 中配置 `firecracker.jailer_bin`、`chroot_base_dir`（默认 `/run/bowl/j`）、`jailer_uid`、`jailer_gid`，也可启用 `require_jailer` 及 cgroup v2 限制（`cgroup_cpu_quota` / `cgroup_memory_max` / `cgroup_pids_max`）与默认网卡/块设备限速（`firecracker.default_net_*_rate`、`vhostblk.*`），详见 [部署与配置](../deployment.md) |
| 开发回退 | `--driver mock` | 非 Linux 或无 Firecracker 环境可用，但**不提供**真实 VM、文件系统冻结或网络隔离 |

:::note

以下字段仅在 HTTP API（`POST /v1/sandboxes` 及 `fork`）中开放，未暴露为 `bowl` CLI 参数：`inline_egress`、`inline_secrets`、`kernel_image`、`kernel_boot_args`、`agent_port`、`ingress.auth_secret` 以及 `new_volume.message`/`author`。完整说明见 [HTTP API 参考](../reference/http-api.md)。

:::

## 相关页面

- [卷挂载与文件操作](./volume-mounts-and-fs.md)
- [出站网络与密钥注入](./egress-and-secrets.md)
- [入站访问](./ingress.md)
- [命令参考](../reference/cli.md)
