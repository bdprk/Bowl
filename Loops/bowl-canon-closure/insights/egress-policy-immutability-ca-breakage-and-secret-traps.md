---
insight_key: egress-policy-immutability-ca-breakage-and-secret-traps
title: 出站策略不可变死胡同、瞬态 CA 破坏直通与凭证绑定断点
priority: P1
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# 出站策略不可变死胡同、瞬态 CA 破坏直通与凭证绑定断点

## Summary

沙箱出站网络策略在创建后完全不可变更（即使 STOPPED 态），使 Default-Deny 下按 net-log 放行域名的核心旅程沦为销毁重建死胡同；CLI 快捷标志 --secret <ENV=ref> 缺失 SecretBinding 必填字段，egress 注入的替换式 CA 环境变量会破坏 passthroughDomains 与自定义镜像 CA 验证，且 secret set 缺少尾换行校验、net-log TSV 隐去了 REASON 与 SNI。

## Evidence & Citations

Happy-Paths/Network-Secrets.md (Architecture/Happy-Paths/Network-Secrets.md, rev 3): HP-NET-1..7;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 16): Intention 5, Intention 6;
Server/egress.md (Architecture/Modules/Server/egress.md, rev 2): SecretBinding, NetAttachment, SecretCatalog, NetworkEnforcer, AuditReader;
Server/sandbox.md (Architecture/Modules/Server/sandbox.md, rev 6): SandboxLifecycle;
Server/control.md (Architecture/Modules/Server/control.md, rev 24): NetworkGovernanceControl.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **出站策略不可变锁死 Default-Deny 调试闭环（HP-NET-2..6）**：开发者或 Agent 在默认拒绝的 `sbx-net` 内运行 `pip`/`npm`/`git` 被拦截后通过 `net-log` 查明域名，但因 `sandbox`/`control` 零策略更新接口（连 `STOPPED` 态也不可修改），每新增一个白名单或 Passthrough 域名都必须 `stop -> rm -> 重建 -> start`，销毁 `/tmp`、进程上下文和动态挂载。同一限制也导致已停机沙箱引用的废弃凭证永久被 `ErrSecretInUse` 锁死，除非销毁沙箱（且 `egress.md` 规定仅拦活跃绑定，与 `control.md` 拦截全部未销毁沙箱相矛盾，同时 `sandbox ls` 无 `--secret` 过滤器无法定位阻塞者）。
2. **CLI `--secret <ENV=ref>` 不可用与替换式 CA 环境变量破坏 Passthrough（HP-NET-2, 3, 4）**：`bowl sandbox create --network egress --allow-domain api.openai.com --secret OPENAI_API_KEY=openai-key` 未提供 `SecretBinding` 必需的 `Header`、`Format`、`Domains`，与 `egress.ValidatePolicy` 域绑定校验脱节；同时 `egress.Bind` 注入 `SSL_CERT_FILE`、`CURL_CA_BUNDLE`、`REQUESTS_CA_BUNDLE`、`CARGO_HTTP_CAINFO`、`GIT_SSL_CAINFO` 指向瞬态 `TrustBundle`（替换而非追加系统信任库），导致同时启用代理与 `passthroughDomains`（如 HP-NET-2/4）或镜像自带自定义 CA 时 TLS 校验直接失败。
3. **凭证换行陷阱与 `net-log` 诊断盲区（HP-NET-1, 4, 5, 7）**：常见的 `echo "$KEY" | bowl secret set ...` 或编辑器保存的 `--value-file` 携带末尾 `\n`，未经校验直接存入导致后续 HTTP Header 注入静默失败，且 `SecretMeta` 无不可逆指纹/版本难以确认轮换；`bowl sandbox net-log` 非 TTY TSV 仅含 `EVENT_ID TIMESTAMP KIND DECISION METHOD HOST PATH STATUS RULE`，缺失 `REASON`（无法看拦截原因）、`SNI`（Passthrough/TLS 握手事件看不见域名）与 `SECRET_INJECTED`，缺少 `--follow`/`--since`/`--host`，且 `sandbox rm` 后审计历史立即报 `ErrSandboxNotFound`。

## 根因
`SandboxSpec.Network` 为创建期只写一次模型；`egress` 作为叶模块无法合并客体镜像 CA 却声明了替换式 CA 环境变量；CLI 快捷参数、TSV 列集与跨模块 `ErrSecretInUse` 边界未做端到端闭环校验。

## Dismiss / Resolution Note

Merged via /canon (incorporating user architectural decisions: hot-reload network policy & secret bindings without VM restart via egress.ReloadPolicy + sandbox.UpdateNetwork + control.UpdateSandboxNetwork + bowl sandbox policy update with mutually exclusive full --network-policy <file|-> and incremental --add-*/--remove-* flags, restricting none<->egress mode switch to stopped states and clarifying new-exec scope for EnvVar placeholder changes; merged transient read-only CA trust bundle in sandbox/bowl-guest preserving system & custom CAs for passthroughDomains; removed broken --secret <ENV=ref> shortcut in favor of declarative --network-policy <file|->; clarified EnvVar+Format/ExclusiveHeader matching & non-SSE Content-Length/chunked scrubbing; default single trailing newline trim with --raw opt-out, control-char rejection, 12-char hex SHA-256 Fingerprint, formatHint preservation on update & live rotation refresh; enriched net-log TSV with SNI/SECRET_INJECTED/REASON, added --host/--since/-f/--follow & post-rm retention queries; unified ErrSecretInUse across all non-destroyed sandboxes + bowl sandbox ls --secret <name>). Updated revisions: Root@rev41, Happy-Paths@rev7, Network&Secrets@rev4, Multi-Volume-Sandbox@rev11, egress@rev3, sandbox@rev10, control@rev33, Bowl-CLI@rev27, Tech-Stack@rev37.
