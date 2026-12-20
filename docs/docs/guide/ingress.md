---
sidebar_label: 入站访问
title: 入站访问（Ingress）
---

Ingress 允许外部通过 HTTP/HTTPS 子域名代理访问运行中沙箱暴露的端口，流量经由宿主机 vsock 桥接转发至 guest 内的 `127.0.0.1:<port>`。

## 启用与前置条件

在 `bowld` 启动时配置入站监听地址、基础域名与 TLS 证书（完整配置项见 [部署与配置](../deployment.md)）：

```bash
bowld \
  --ingress-addr :8443 \
  --sandbox-domain sandbox.example.com \
  --ingress-tls-cert /path/to/fullchain.pem \
  --ingress-tls-key /path/to/privkey.pem
```

- **默认强制 TLS**：未配置 TLS 证书且未显式开启 `--ingress-allow-insecure` 时，代理会拒绝明文 HTTP 请求。
- 启用 TLS 时，代理强制校验 `SNI == Host`，不匹配时返回 `421 Misdirected Request`。

## 暴露端口与路由规则

访问地址格式为：

```text
https://<port>-<sandbox-id>.<sandbox-domain>
```

在创建或分叉沙箱时使用 `--expose` 声明要暴露的端口（可重复）：

```bash
# 私有入站（默认，需鉴权）
bowl sandbox create \
  --id web-app \
  --image docker.io/library/alpine:3.20 \
  --expose 8080

# 公开入站（无需鉴权）
bowl sandbox create \
  --id public-demo \
  --image docker.io/library/alpine:3.20 \
  --expose 8080 \
  --ingress-public
```

### 端口限制

- 端口 `0` 和控制面保留端口 `5200`（以及通过 HTTP API 自定义的 `agent_port`）**禁止暴露**。
- 访问未暴露的端口或不存在/已停止的沙箱会返回 `404 Not Found`。

### Sandbox ID 与子域名约束

:::warning

`sandbox` 本身允许最长 128 字符、包含大写字母、`.` 和 `_` 的 ID，但 **Ingress 路由要求 DNS 标签格式**：

- 仅允许小写字母、数字和 `-`，且不能以 `-` 开头或结尾（`[a-z0-9]` / `[a-z0-9][a-z0-9-]*[a-z0-9]`）。
- 单标签长度限制：`<port>-<sandbox-id>` 整体长度**不得超过 63 个字符**。

启用 `--expose` 时请主动传入合规的小写 `--id`（自动生成的 UUIDv7 亦符合要求）。

:::

## 鉴权模型：私有 vs 公开

### 公开路由（`--ingress-public`）

所有发往暴露端口的请求均直接转发给 guest 进程，不进行令牌校验。

### 私有路由（默认）

每个私有沙箱在创建时都会分配一段至少 32 字节的 HMAC-SHA256 签名密钥（CLI 下自动生成；HTTP API 可自定义 `ingress.auth_secret`）。

签发短期访问令牌：

```bash
bowl sandbox ingress-token web-app --ttl 15m
```

- `--ttl` 默认 `15m`（传入正数但不足 1 秒时按 `1s` 处理）。
- 若沙箱未配置入站或设置为 `--ingress-public`，签发令牌会返回错误。

客户端可通过两种方式携带令牌：

1. **请求头（适合 API / 脚本调用）**：

```bash
curl -H "X-Bowl-Ingress-Token: <token>" \
  https://8080-web-app.sandbox.example.com/api/health
```

2. **浏览器 Cookie 兑换（`/_bowl/auth`）**：

```text
GET/POST https://8080-web-app.sandbox.example.com/_bowl/auth?token=<token>&next=/
```

兑换成功后代理会设置 `__Host-bowl_ingress` Cookie（`HttpOnly`、`Secure`、`SameSite=Lax`）并 `303` 重定向到 `next` 路径：

- 同一令牌只能用于 `/_bowl/auth` 兑换**一次**（防重放保护）。
- `next` 仅允许站内相对路径（防止开放重定向）。
- 使用 Cookie 鉴权的 WebSocket / Upgrade 请求会额外校验 `Origin` 头必须等于 `https://<host>`，否则返回 `403 Forbidden`。
- 代理转发请求到 guest 前会自动**剥离** `X-Bowl-Ingress-Token` 头与 `__Host-bowl_ingress` Cookie，避免凭证透传给沙箱内应用。

## 连接与带宽限制

| 项目 | 默认值 | 超限/说明 |
| --- | --- | --- |
| 最大并发连接数（`--ingress-max-conns`） | `64` | 超出返回 `429 Too Many Requests` |
| 路由级带宽上限（`--ingress-max-bytes-per-sec`） | `0`（不额外限流） | 读写双向令牌桶限流 |
| 宿主机拨号默认限速 | `50 MiB/s` | 单沙箱默认上限（可通过 `sandbox.ingress_rate_bytes_per_sec` 配置） |
| 上游响应头超时 | `15s` | 超时返回 `504 Gateway Timeout`（可通过 `ingress.response_header_timeout` 配置） |
| 空闲连接超时 | `60s` | 可通过 `ingress.idle_conn_timeout` 配置 |
| 请求 / 上游响应头大小上限 | `64 KiB` | 上游响应头上限可通过 `ingress.max_response_header_bytes` 配置；客户端请求头固定 `64 KiB` |

:::warning

当前 `bowld` 中的 Ingress 路由表保存在**进程内存**中，不随 PostgreSQL 持久化（而且沙箱本身重启后也会变成 `stopped`）。`bowld` 重启后需重新创建沙箱以恢复入站路由。

:::

## 相关页面

- [沙箱](./sandboxes.md)
- [出站网络与密钥注入](./egress-and-secrets.md)
- [部署与配置](../deployment.md)
- [HTTP API 参考](../reference/http-api.md)
