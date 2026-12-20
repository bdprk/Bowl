# 镜像管理

Bowl 内置了 OCI 镜像拉取、解包、引用管理与垃圾回收能力，用于为 `rootfs` 类型的[卷](./volumes.md)提供只读基础文件系统层。所有镜像命令都位于 `bowl image`（别名 `bowl img`）下。

## 核心概念

- **内容寻址与层去重**：镜像按 Manifest `sha256:` 摘要（digest）存储，多层文件系统按 OCI `chain_id` 做引用计数去重。多个镜像共享的基础层只会存储和解包一次。
- **引用与标签（Tag）**：`ref` 可以是带标签的镜像引用（如 `docker.io/library/alpine:3.20`）或摘要引用（`repo@sha256:...`）。本地也支持通过 `bowl image tag` 给已有摘要绑定新标签。
- **多架构解析**：支持解析多架构 Image Index（最大嵌套深度为 `4`），并按目标平台选择对应的 Manifest。

## 常见操作

### 拉取镜像

```bash
bowl image pull docker.io/library/alpine:3.20
bowl image pull --platform linux/amd64 --policy always docker.io/library/alpine:3.20
```

| 参数 | 说明 |
| --- | --- |
| `--platform` | 目标平台，如 `linux/amd64`、`linux/arm64`；留空时使用 `bowld` 的 `oci.default_platform`，若也未配置则默认 `linux/<arch>`。 |
| `--policy` | 拉取策略：支持 `if_not_present`（默认，亦接受 `if-not-present`）和 `always`。 |

:::note

- **平台别名归一化**：Bowl 会自动归一化常见架构别名：`x86_64` → `amd64`、`aarch64` / `arm64/v8` → `arm64`、`armhf` → `arm/v7`、`armel` → `arm/v6`、`i386` → `386`。
- **拉取策略差异**：`bowl image pull` 只接受 `if_not_present` 与 `always`。如果要在创建卷时严格禁止联网拉取，请在 `bowl volume create` 中使用 `--pull-policy never`（见[卷与版本控制](./volumes.md)）。
- **层压缩格式**：支持未压缩 `tar`、`gzip` 和 `zstd` 压缩的镜像层。

:::

### 查看镜像与标签

```bash
# 列出本地已缓存的镜像
bowl image ls

# 查看指定引用或摘要的详情（含 config、layer_id、字节数与文件数）
bowl image inspect docker.io/library/alpine:3.20
bowl image inspect --platform linux/arm64 docker.io/library/alpine:3.20

# 列出所有本地标签
bowl image tags
```

`ls` 的别名是 `list`。需要脚本处理时可加上全局参数 `--json` 或 `-q`（`-q` 输出摘要列表或标签引用列表），详见[命令参考](../reference/cli.md)。

### 给镜像打标签

```bash
bowl image tag sha256:<64位十六进制摘要> my-registry.local/app:v1
bowl image tag --platform linux/amd64 sha256:<64位十六进制摘要> my-registry.local/app:v1
```

该操作只会在本地为已缓存的摘要绑定标签，不会推送到远端仓库。目标 `<ref>` 必须是普通标签引用，不能是摘要引用。

### 删除与清理

```bash
# 按标签删除：移除标签；仅当该镜像再无其他标签时才会删除镜像本体
bowl image rm docker.io/library/alpine:3.20

# 按摘要删除：若存在多个标签，默认报错并拒绝；加 -f/--force 会强制移除全部标签并删除镜像
bowl image rm sha256:<64位十六进制摘要>
bowl image rm -f sha256:<64位十六进制摘要>

# 清理所有无标签（dangling）且未被占用的镜像及其孤立层
bowl image prune
```

`rm` 的别名包括 `remove` 和 `delete`。系统级命令 `bowl gc` 当前也会执行相同的镜像 `prune` 操作，具体范围说明请参考[运维与后台任务](../reference/operations-and-tasks.md)。

## 兼容性与限制

:::warning

- **仅支持匿名拉取**：当前版本拉取远端镜像时固定使用匿名认证，**不支持私有镜像仓库的用户名/密码或 Token 登录**。
- **HTTP / 不安全仓库**：若需从内网 HTTP 仓库拉取，可在启动 `bowld` 时通过 `oci.insecure: true`、`BOWL_OCI_INSECURE=true` 或 `--oci-insecure` 开启（默认关闭，详见[部署与配置](../deployment.md)）。

:::

### 解包支持范围

从镜像层解包为 Bowl 文件系统层时：

- **支持**：目录、普通文件、符号链接、非目录硬链接、字符设备、块设备、FIFO、PAX 扩展属性（`SCHILY.xattr.*`），以及 OCI whiteout（`.wh.<name>` 和目录清空标记 `.wh..wh..opq`）。
- **拒绝**：越出根目录的异常路径、根目录非目录条目，以及不支持的 `tar` 条目类型（如 `socket`）。

## 常见错误

| 场景 | 表现 / 原因 |
| --- | --- |
| 镜像或标签不存在 | 返回 `not_found`（CLI 退出码 `3`）。 |
| 镜像引用格式非法或 `tag` 目标是摘要 | 返回 `invalid_input`（CLI 退出码 `2`）。 |
| 目标平台在多架构 Index 中不存在 | 找不到匹配的平台 Manifest。 |
| 摘要校验不匹配或层内容异常 | 拒绝写入本地缓存，避免产生损坏镜像。 |
| 按摘要删除但仍绑定多个标签 | 拒绝删除（`image in use`），确认无误后可使用 `-f/--force`。 |

## 下一步

- 使用已拉取的镜像创建 `rootfs` 卷：[卷与版本控制](./volumes.md)
- 通过沙箱运行镜像环境：[沙箱](./sandboxes.md)
- 查看完整子命令与参数：[命令参考](../reference/cli.md)
