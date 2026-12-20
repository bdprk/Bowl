---
sidebar_label: 出站网络与密钥注入
title: 出站网络与密钥注入（Egress & Secrets）
---

Bowl 通过宿主机侧代理和 TAP 隔离控制沙箱的出站网络访问（Egress），并支持在不把真实凭证写入沙箱的情况下，通过占位符（Placeholder）向目标 HTTPS 请求注入密钥（Secrets）。命令行使用 `bowl egress`。

## 安全模型与网络约束

```text
+-------------+     TAP (IPv4 /30, 无 IPv6/转发)     +------------------+
|   Sandbox   | -----------------------------------> | Host EgressProxy | ---> 目标站点
|  (MicroVM)  |   仅放行 ARP + 宿主机代理端口 TCP    | (策略 + MITM 注入)|
+-------------+                                      +------------------+
```

- **默认拒绝（Fail-closed）**：未指定 `--egress-policy` 且未提供内联策略时，默认 `default_action` 为 `deny`，拒绝所有出站请求。
- **Linux 专属隔离**：真实网络隔离仅支持 Linux。每个沙箱分配独立的持久化 TAP 设备（默认从 `10.200.0.0/16` 划分 `/30` 子网），禁用 IPv6 与 IPv4 转发，并在宿主机侧强制过滤流量——仅允许 ARP 与发往本沙箱代理端口的 IPv4 TCP 流量，**不支持直连出站、UDP、ICMP 或 IPv6**。
- **内网与特殊 IP 默认拦截**：`allow_private_ips` 默认为 `false`，会拦截私有网段（RFC1918）、回环、链路本地、多播、CGNAT（`100.64.0.0/10`）、云元数据地址（`169.254.0.0/16`）等，并在 DNS 解析后二次校验目标 IP 以防 DNS Rebinding。

:::warning

在 `bowld` 启用 `--disable-egress` 或非 Linux 开发模式下运行 `mock` 驱动时，不会提供上述真实 TAP 与 L7 代理隔离。

:::

## 管理出站策略（`egress policy`）

子命令组 `bowl egress policy`（别名 `pol`）：

```bash
# 创建仅允许访问 PyPI 与 GitHub 的策略
bowl egress policy create \
  --id py-dev \
  --name "Python dev" \
  --default-action deny \
  --allow-domain pypi.org \
  --allow-domain "*.pythonhosted.org" \
  --allow-domain api.github.com \
  --allowed-port 443

# 列表与详情
bowl egress policy ls
bowl egress policy inspect py-dev
```

创建沙箱或分叉时通过 `--egress-policy py-dev` 绑定：

```bash
bowl sandbox create --image docker.io/library/alpine:3.20 --egress-policy py-dev
```

### 规则语义

| 字段 / 参数 | 说明 |
| --- | --- |
| `--default-action` | 默认动作：`deny`（默认）或 `allow` |
| `--allow-domain` / `--deny-domain` | 域名匹配，支持精确域名、`*`、或 `*.example.com` 通配子域；`deny` 优先于 `allow` |
| `--allow-cidr` / `--deny-cidr` | IP 或 CIDR 列表（IPv4/IPv6）；`deny` 优先于 `allow` |
| `--allowed-port` | 允许的目标端口；未指定时默认 HTTP 仅放行 `80`、HTTPS CONNECT 仅放行 `443` |
| `--allow-private-ips` | 默认 `false`；设为 `true` 才允许访问内网/特殊 IP |
| `--secret` | 创建时直接绑定的 Secret ID，可重复 |

### 热更新与故障关闭

- **热更新**：执行 `bowl egress policy update`、`bind`、`unbind`，或更新/删除 Secret 后，已挂载该策略的运行中沙箱会自动刷新规则快照。
- **全量替换注意**：`bowl egress policy update <id>` 会**全量替换**策略字段（未传的字段会被清空或回到默认 `deny`），更新前请先 `inspect` 并带上完整参数。
- **策略删除 / 加载失败**：删除仍在使用的策略（`bowl egress policy rm <id>`）或刷新失败时，对应运行中沙箱会立即切到 fail-closed（全拒绝并断开现有隧道）。

```bash
# 绑定 / 解绑密钥
bowl egress policy bind py-dev <secret-id>
bowl egress policy unbind py-dev <secret-id>

# 更新与删除
bowl egress policy update py-dev --default-action deny --allow-domain api.openai.com
bowl egress policy rm py-dev
```

## 密钥占位符注入（`egress secret`）

真实密钥使用 `bowld` 的 32 字节主密钥（`egress.master_key` / `--egress-master-key` / `BOWL_EGRESS_MASTER_KEY`）以 AES-256-GCM 加密保存在 PostgreSQL 中。沙箱内只持有无害的占位符字符串，请求经过宿主机代理时由代理在内存中替换为真实值。

子命令组 `bowl egress secret`（别名 `sec`）：

```bash
# 推荐通过 stdin 传入真实密钥，避免出现在 shell 历史中
printf '%s' 'sk-real-secret-value' | bowl egress secret create \
  --id openai-key \
  --name "OpenAI API Key" \
  --placeholder "BOWL_PLACEHOLDER_OPENAI" \
  --allowed-host api.openai.com \
  --header Authorization \
  --value-stdin

# 绑定到策略
bowl egress policy bind py-dev openai-key
```

约束与防护机制：

- `--value` 与 `--value-stdin` 互斥，且至少需要提供非空值。
- `--placeholder` 去除空白后长度**至少 8 个字符**。
- `--allowed-host` 与 `--header` 均为必填（支持域名通配符 `*.example.com`）。
- **禁止明文 HTTP 泄露**：在明文 HTTP 请求头中出现占位符会被代理拦截（审计原因 `placeholder_over_plaintext_http`）。
- **禁止跨域名泄露**：将占位符发送到不在 `--allowed-host` 内的 HTTPS 主机会被代理拦截（审计原因 `placeholder_host_mismatch`）。
- **更新密钥**：`bowl egress secret update <id>` 也会全量替换名称、占位符、`allowed-host` 和 `header`；若未传 `--value` / `--value-stdin`，原有密文会保持不变。

其他命令：

```bash
bowl egress secret ls
bowl egress secret inspect openai-key
bowl egress secret rm openai-key
```

:::tip

HTTP API 创建或分叉沙箱时还支持单次内联策略和内联密钥（`inline_egress` / `inline_secrets`），无需提前落库，详见 [HTTP API 参考](../reference/http-api.md)。

:::

## 代理与 CA 环境变量

沙箱挂载出站代理后，启动环境与每次 `bowl sandbox exec` 都会自动注入并**强制覆盖**以下受保护环境变量（用户通过 `-e` 传入的同名值会被忽略）：

- `HTTP_PROXY` / `http_proxy`
- `HTTPS_PROXY` / `https_proxy`
- `NO_PROXY` / `no_proxy`（默认 `localhost,127.0.0.1`）
- 启用 HTTPS MITM 临时 CA 证书时，自动写入 guest 路径 `/run/bowl-egress-ca.pem` 并强制设置：
  - `SSL_CERT_FILE`
  - `NODE_EXTRA_CA_CERTS`
  - `REQUESTS_CA_BUNDLE`

临时 CA 根证书有效期为 24 小时，代理按域名动态签发的叶子证书有效期为 12 小时（最多缓存 256 个域名）。

## 代理默认限制

| 项目 | 默认值 |
| --- | --- |
| 上游拨号超时 | `15s`（可通过 `egress.dial_timeout` 配置） |
| TLS 握手超时 | `10s` |
| CONNECT 探测超时 / 大小 | `5s` / `16 KiB` |
| 请求头上限 | `64 KiB` |
| 单沙箱最大并发隧道数 | `128` |
| 隧道空闲超时 | `5m` |
| 隧道最长存活时间 | `1h` |

## 审计日志（`egress audit`）

代理会记录每次出站请求的决策、目标主机、端口、状态码、是否注入密钥、流量字节数和耗时：

```bash
bowl egress audit --sandbox <sandbox-id> --decision deny --limit 50 --offset 0
```

- 默认单页返回 `100` 条记录。
- 记录写入前会剥离 URL query string，并将已知密钥值脱敏为 `[REDACTED]`。
- 使用 PostgreSQL 存储时，**没有内置的自动清理/保留策略**，生产环境需按容量规划外部归档或清理（见 [运维与后台任务](../reference/operations-and-tasks.md)）。

## 相关页面

- [沙箱](./sandboxes.md)
- [入站访问](./ingress.md)
- [部署与配置](../deployment.md)
- [故障排查与 FAQ](../reference/troubleshooting-and-faq.md)
