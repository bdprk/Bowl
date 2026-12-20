---
title: HTTP API 参考
---

# HTTP API 参考

`bowld` 在 `/v1/` 前缀下暴露 87 个 REST/JSON 路由（文件与扩展属性读写部分接口使用原始二进制流）。`bowl` CLI 内部直接调用同一套 API。

## 通用约定

- **监听方式**：默认监听 Unix Domain Socket（`/tmp/bowl/bowld.sock`，权限 `0600`），可选通过 `--listen-addr` 监听 TCP。详见 [部署与配置](../deployment.md)。
- **请求体限制**：JSON 请求体上限为 `16 MiB`，且必须为单个 JSON 对象；`GET`/`PUT /v1/volumes/{id}/fs/file`、`GET`/`PUT /v1/volumes/{id}/mounts/{mount_id}/fs/data` 与 `GET`/`PUT /v1/volumes/{id}/mounts/{mount_id}/fs/xattr` 传输原始字节流（`application/octet-stream`）。
- **认证模型**：控制面 HTTP API 本身**不包含认证中间件**。本地部署依赖 Unix Socket `0600` 文件权限；若开启 `--listen-addr`，请务必仅绑定内网/回环地址或置于受控反向代理之后。

:::warning 生产安全提示

不要将未受保护的 `--listen-addr` 直接暴露到公网。`bowld` 对控制面 API 既无 Bearer Token 也无 mTLS 校验。

:::

## 错误响应格式

所有 `4xx`/`5xx` 响应返回统一 JSON 结构（合并冲突时额外携带 `conflicts`；挂载文件系统操作遇到 POSIX 错误时可选携带 `errno`，如 `"ENOENT"`、`"ENODATA"`、`"EEXIST"`、`"ENOTDIR"`、`"EISDIR"`、`"ENOTEMPTY"`、`"ELOOP"`、`"ENAMETOOLONG"`、`"EROFS"`、`"EDQUOT"`、`"EINVAL"`）：

```json
{
  "error": {
    "code": "conflict",
    "message": "descriptive error message",
    "errno": "ENOTEMPTY",
    "conflicts": [
      {
        "path": "/app/config.yaml",
        "reason": "both_modified"
      }
    ]
  }
}
```

全部 14 个错误码及对应 HTTP 状态码：

| `code` | HTTP 状态码 | 说明 |
| --- | --- | --- |
| `invalid_input` | `400` | 参数、引用格式、JSON 或配置无效 |
| `forbidden` | `403` | 只读限制、保护分支、出站策略拒绝、私网 IP 阻断或入站未授权 |
| `not_found` | `404` | 资源或目标平台不存在 |
| `conflict` | `409` | 通用冲突（如合并冲突、分支存在未提交 `upper`、镜像正在使用、租约丢失） |
| `already_exists` | `409` | 资源 ID/名称已存在或重复绑定 |
| `mount_active` | `409` | 分支存在冲突的活跃挂载租约（如已有活跃 `rw` 挂载，或沙箱与 FUSE 挂载互斥） |
| `commit_not_ready` | `409` | 提交仍在构建缓存中（`processing`） |
| `not_running` | `409` | 沙箱或底层 VM 未处于运行态 |
| `quota_exceeded` | `413` | 超过卷的字节数或文件数配额 |
| `commit_failed` | `422` | 提交缓存构建失败 |
| `integrity_mismatch` | `422` | 摘要或校验和不匹配 |
| `unsupported` | `501` | 当前平台或配置不支持该操作（如非 Linux 运行 Firecracker/TAP/vhost-user-blk，或组件未启用） |
| `upstream_error` | `502` | OCI Registry、VMM API、Guest Agent 握手或入站桥接失败 |
| `internal` | `500` | 未分类内部错误（`GET /v1/health` 在数据库探活失败时返回 `503` 与 `internal`） |

---

## 路由总览（共 87 个）

### 系统（2）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `GET /v1/health` | `200` / `503` | 返回 `status`、`driver`、`database`、`egress_enabled`、`ingress_enabled`、`sandbox_domain` |
| `POST /v1/gc` | `200` | 执行垃圾回收（当前仅调用镜像 `Prune`） |

### 镜像（7）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `POST /v1/images/pull` | `200` | 请求体：`ref`、`platform`、`policy`（`if_not_present`/`if-not-present`、`always`） |
| `GET /v1/images` | `200` | 列出已缓存镜像 |
| `GET /v1/images/inspect` | `200` | 查询参数：`ref`（必填）、`platform` |
| `POST /v1/images/tag` | `200` | 请求体：`digest`、`ref`、`platform` |
| `GET /v1/images/tags` | `200` | 列出全部镜像标签 |
| `DELETE /v1/images` | `200` | 查询参数：`ref`（必填）、`platform`、`force` |
| `POST /v1/images/prune` | `200` | 清理未引用镜像 |

### 卷（53）

#### 卷 CRUD 与配额（5）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `POST /v1/volumes` | `201` | 查询参数：`wait`（布尔）；`pull_policy` 支持 `if_not_present`/`if-not-present`、`always`、`never` |
| `GET /v1/volumes` | `200` | 列出所有卷 |
| `GET /v1/volumes/{id}` | `200` | 获取卷详情 |
| `PATCH /v1/volumes/{id}/quota` | `200` | 请求体：`max_bytes`、`max_files` |
| `DELETE /v1/volumes/{id}` | `204` | 删除卷 |

#### 分支（6）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `POST /v1/volumes/{id}/branches` | `201` | 请求体：`name`、`from_ref` |
| `GET /v1/volumes/{id}/branches` | `200` | 列出分支 |
| `GET /v1/volumes/{id}/branch` | `200` | 查询参数：`name` |
| `DELETE /v1/volumes/{id}/branch` | `204` | 查询参数：`name` |
| `POST /v1/volumes/{id}/branch/reset` | `200` | 请求体：`name`、`target_ref`、`prune` |
| `POST /v1/volumes/{id}/branch/discard` | `200` | 请求体：`name` |

#### 提交与历史（6）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `POST /v1/volumes/{id}/commit` | `201` | 查询参数：`wait`；若目标分支存在活跃 RW 挂载则返回 `409 mount_active` |
| `GET /v1/volumes/{id}/commits/{commit_id}` | `200` | 获取单个提交详情（无对应 CLI 子命令） |
| `POST /v1/volumes/{id}/commits/{commit_id}/wait` | `200` | 阻塞等待提交缓存就绪 |
| `POST /v1/volumes/{id}/commits/{commit_id}/retry-cache` | `200` | 请求体（可选）：`bypass_dependency`、`reset_attempts` |
| `GET /v1/volumes/{id}/log` | `200` | 查询参数：`ref`、`limit`、`offset` |
| `GET /v1/volumes/{id}/resolve` | `200` | 查询参数：`ref` |

#### 标签（4）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `POST /v1/volumes/{id}/tags` | `201` | 请求体：`name`、`target_ref`、`message` |
| `GET /v1/volumes/{id}/tags` | `200` | 列出标签 |
| `GET /v1/volumes/{id}/tag` | `200` | 查询参数：`name` |
| `DELETE /v1/volumes/{id}/tag` | `204` | 查询参数：`name` |

#### 差异与合并（2）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `GET /v1/volumes/{id}/diff` | `200` | 查询参数：`base`、`target`、`subpath` |
| `POST /v1/volumes/{id}/merge` | `200` | 查询参数：`wait`；请求体：`target_branch`、`source_ref`、`subpath`、`strategy`、`no_fast_forward`、`message`、`author` |

#### 卷内文件操作（5）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `GET /v1/volumes/{id}/fs/stat` | `200` | 查询参数：`ref`、`path` |
| `GET /v1/volumes/{id}/fs/ls` | `200` | 查询参数：`ref`、`path` |
| `GET /v1/volumes/{id}/fs/file` | `200` | 查询参数：`ref`、`path`；响应为 `application/octet-stream` |
| `PUT /v1/volumes/{id}/fs/file` | `204` | 查询参数：`branch`、`path`、`mode`；请求体为原始文件字节 |
| `DELETE /v1/volumes/{id}/fs/path` | `204` | 查询参数：`branch`、`path` |

#### 挂载租约（4）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `GET /v1/volumes/{id}/mounts` | `200` | 列出活跃挂载租约（每条记录包含 `subpath` 及有效时的 `root_ino`） |
| `POST /v1/volumes/{id}/mounts` | `201` | 申请挂载租约；请求体：`branch`（可选，默认卷默认分支 / `main`）、`subpath`（默认 `/`）、`mode`（`ro`/`rw`）、`holder_kind`（默认 `fuse`）、`holder_id`、`ttl_seconds`（默认 `60`）；返回含 `subpath` 与 `root_ino` 的 `MountInfo` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/heartbeat` | `200` | 续租（同时刷新 `rw` FUSE 会话上层）；请求体（可选）：`ttl_seconds`（默认 `60`） |
| `DELETE /v1/volumes/{id}/mounts/{mount_id}` | `204` | 释放挂载租约（`rw` FUSE 会话会先关闭共享 `Upper` 再删除租约） |

#### 挂载同步文件系统操作（21）

以下接口作用于活跃的 `fuse` 挂载会话，提供同步、零缓存的 inode 级 POSIX 操作；服务端强制执行租约有效性与 `--subpath` 子树边界校验，并在发生 POSIX 错误时通过 `error.errno` 返回标准错误名。

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/statfs` | `200` | 返回卷配额与用量：`quota`、`usage`、`block_size`、`max_name_len` |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/lookup` | `200` | 查询参数：`dir_ino`、`name`；返回子项 `FileAttrInfo` |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/attr` | `200` | 查询参数：`ino`；返回 `FileAttrInfo` |
| `PATCH /v1/volumes/{id}/mounts/{mount_id}/fs/attr` | `200` | 请求体：`ino` 及可选 `mode`、`uid`、`gid`、`rdev`、`size`（截断/扩展）、`atime`、`mtime`、`ctime`；返回更新后的 `FileAttrInfo` |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/readdir` | `200` | 查询参数：`dir_ino`；返回目录项列表（`DirEntryInfo[]`） |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/readlink` | `200` | 查询参数：`ino`；返回 `{ "target": "..." }` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/create` | `201` | 创建普通文件；请求体：`dir_ino`、`name`、`mode`、`uid`、`gid`；返回 `FileAttrInfo` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/mkdir` | `201` | 创建目录；请求体：`dir_ino`、`name`、`mode`、`uid`、`gid`；返回 `FileAttrInfo` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/symlink` | `201` | 创建符号链接；请求体：`dir_ino`、`name`、`target`、`mode`、`uid`、`gid`；返回 `FileAttrInfo` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/mknod` | `201` | 创建特殊节点；请求体：`dir_ino`、`name`、`kind`、`mode`、`uid`、`gid`、`rdev`；返回 `FileAttrInfo` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/link` | `201` | 创建硬链接；请求体：`dir_ino`、`name`、`target_ino`；返回 `FileAttrInfo` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/unlink` | `204` | 删除非目录项；请求体：`dir_ino`、`name` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/rmdir` | `204` | 删除空目录；请求体：`dir_ino`、`name` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/rename` | `204` | 重命名或移动项；请求体：`old_dir_ino`、`old_name`、`new_dir_ino`、`new_name` |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/data` | `200` | 查询参数：`ino`、`offset`（默认 `0`）、`size`（单次上限 `32 MiB`）；响应为 `application/octet-stream` 原始字节流 |
| `PUT /v1/volumes/{id}/mounts/{mount_id}/fs/data` | `200` | 查询参数：`ino`、`offset`（默认 `0`）；请求体为 `application/octet-stream`，返回 `{ "written": <n> }` |
| `POST /v1/volumes/{id}/mounts/{mount_id}/fs/sync` | `204` | 同步刷盘 `rw` 挂载的 `Upper` 层 |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattr` | `200` | 查询参数：`ino`、`name`；响应为 `application/octet-stream` 扩展属性原始值 |
| `PUT /v1/volumes/{id}/mounts/{mount_id}/fs/xattr` | `204` | 查询参数：`ino`、`name`、`flags`（默认 `0` 写入/覆盖、`1` 仅创建、`2` 仅替换）；请求体为 `application/octet-stream`（上限 `1 MiB`） |
| `DELETE /v1/volumes/{id}/mounts/{mount_id}/fs/xattr` | `204` | 查询参数：`ino`、`name`；删除扩展属性 |
| `GET /v1/volumes/{id}/mounts/{mount_id}/fs/xattrs` | `200` | 查询参数：`ino`；返回 `{ "names": [...] }` |

### 沙箱（8）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `POST /v1/sandboxes` | `201` | 创建并启动沙箱（`existing` 与 `new_volume` 二选一） |
| `GET /v1/sandboxes` | `200` | 查询参数：`all`（布尔，包含已停止沙箱） |
| `GET /v1/sandboxes/{id}` | `200` | 获取沙箱详情 |
| `DELETE /v1/sandboxes/{id}` | `204` | 销毁沙箱（不自动提交未保存写入） |
| `POST /v1/sandboxes/{id}/exec` | `200` | 同步执行命令（返回 `exit_code`、`stdout`、`stderr`、`timed_out`） |
| `POST /v1/sandboxes/{id}/commit` | `201` | 查询参数：`wait`；热提交运行中沙箱更改 |
| `POST /v1/sandboxes/{id}/fork` | `201` | 基于源沙箱创建新分支与子沙箱 |
| `POST /v1/sandboxes/{id}/ingress-token` | `200` | 请求体（可选）：`ttl_seconds`；签发短期入站访问令牌与带 token 的 URL |

### 出站网络（13）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `POST /v1/egress/policies` | `201` | 创建出站策略 |
| `GET /v1/egress/policies` | `200` | 列出出站策略 |
| `GET /v1/egress/policies/{id}` | `200` | 获取策略详情 |
| `PUT /v1/egress/policies/{id}` | `200` | 更新策略规则 |
| `DELETE /v1/egress/policies/{id}` | `204` | 删除策略 |
| `POST /v1/egress/policies/{id}/secrets/{secret_id}` | `204` | 绑定密钥到策略 |
| `DELETE /v1/egress/policies/{id}/secrets/{secret_id}` | `204` | 从策略解绑密钥 |
| `POST /v1/egress/secrets` | `201` | 创建密钥 |
| `GET /v1/egress/secrets` | `200` | 列出密钥元数据 |
| `GET /v1/egress/secrets/{id}` | `200` | 获取密钥元数据 |
| `PUT /v1/egress/secrets/{id}` | `200` | 更新密钥（`value` 可省略） |
| `DELETE /v1/egress/secrets/{id}` | `204` | 删除密钥 |
| `GET /v1/egress/audit` | `200` | 查询参数：`sandbox_id`、`decision`、`limit`、`offset` |

### 后台任务（4）

| 方法与路径 | 成功状态 | 查询参数 / 说明 |
| --- | --- | --- |
| `GET /v1/tasks` | `200` | 查询参数：`module`、`kind`、`status`、`limit`、`offset` |
| `GET /v1/tasks/{id}` | `200` | 获取任务详情 |
| `GET /v1/tasks/{id}/logs` | `200` | 查询参数：`limit` |
| `POST /v1/tasks/{id}/retry` | `200` | 请求体（可选）：`bypass_dependency`、`reset_attempts` |

---

## 仅通过 HTTP API 暴露的能力

以下接口或字段目前**没有**对应的 `bowl` CLI 标志，需直接调用 HTTP API 使用：

- `GET /v1/volumes/{id}/commits/{commit_id}`：按 ID 直接查询单个提交。
- `POST /v1/volumes` 的 `pull_policy: "never"`（`POST /v1/images/pull` 本身不支持 `never`）。
- `POST /v1/sandboxes` 与 `POST /v1/sandboxes/{id}/fork` 中的字段：
  - `inline_egress`：内联临时出站策略（不创建持久化策略对象，不可与 `egress_policy_id` 同时设置）。
  - `inline_secrets`：内联密钥列表。
  - `kernel_image`、`kernel_boot_args`、`agent_port`：按沙箱覆盖内核、启动参数或 vsock Agent 端口。
  - `ingress.auth_secret`：自定义入站 HMAC 签名密钥。
  - `new_volume.message`、`new_volume.author`（仅 `create`）：自定义自动创建 rootfs 卷时的初始提交信息与作者。
