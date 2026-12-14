---
solution_key: egress-policy-immutability-ca-breakage-and-secret-traps__opt1
insight_key: egress-policy-immutability-ca-breakage-and-secret-traps
title: 支持沙箱网络策略更新与热重载、合并 CA 信任包及全链路凭证/审计闭环
option_rank: 1
value: High
scope: Large
risk: Medium
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Network-Secrets.md
---

# 支持沙箱网络策略更新与热重载、合并 CA 信任包及全链路凭证/审计闭环

## Summary & Tradeoffs

推荐方案：彻底打通 Default-Deny 调试闭环（允许原地更新并热重载出站策略）、修复替换式 CA 环境变量破坏 Passthrough 的隐患、规范 --secret 绑定语法与换行校验，并补齐 net-log TSV 诊断列与 sandbox ls --secret 反查。需要 egress 新增 ReloadPolicy 契约，但消除全部安全与可用性断点。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `egress` (Architecture/Modules/Server/egress.md)
- `sandbox` (Architecture/Modules/Server/sandbox.md)
- `control` (Architecture/Modules/Server/control.md)

## 具体契约修订清单
1. **可演进的沙箱网络策略（闭合 Default-Deny 迭代闭环）**：
   - 新增 `egress.ReloadPolicy(sandboxID, policy)`、`sandbox.UpdateNetwork(sandboxID, spec)`、`control.UpdateSandboxNetwork` 与 CLI `bowl sandbox policy update <id> [--network-policy <file>] [--allow-domain ...] [--deny-domain ...] [--passthrough-domain ...]`。
   - `CREATED`/`STOPPED`/`ERROR` 态直接原子更新持久化 `NetworkSpec`；`RUNNING`/`PAUSED` 态经 `egress.ReloadPolicy` 无重启热生效于后续新建出站连接（无需销毁沙箱或丢失 `/tmp`），凭证绑定变更同步触发热替换或提示仅新建连接生效。
2. **合并瞬态 CA 信任包（修复 Passthrough 与镜像自定义 CA 破坏）**：
   - 修订 `sandbox.md` 与 `egress.md`：`egress.Bind` 仅产出瞬态代理根 CA 证书片段 `TrustBundle` 与需覆写的占位符环境变量；由 `sandbox` 在启动期将客体根卷原有系统 CA 信任包与 `NetAttachment.TrustBundle` 合并为瞬态只读组合信任包（不污染持久根卷），再将 `SSL_CERT_FILE`/`CURL_CA_BUNDLE`/`REQUESTS_CA_BUNDLE`/`CARGO_HTTP_CAINFO`/`GIT_SSL_CAINFO` 指向该合并包，确保 `passthroughDomains` 公网证书与镜像自带企业 CA 均正常通过校验。
3. **规范 `--secret` 绑定语法、换行校验、指纹与 `net-log` 诊断闭环**：
   - 修订 `Bowl-CLI.md` 与 `HP-NET-2`：将失效的 `--secret <ENV=ref>` 升级为完整声明语法 `--secret <ENV=ref:header@domain[,domain]>`（如 `OPENAI_API_KEY=openai-key:Authorization@api.openai.com`，可选 `;prefix=Bearer ` 模板，缺域或头即在解析期明确报错提示或引导使用 `--network-policy`），并明确 `EnvVar` 模式下 `Format` 仅定义替换前后包装模板、代理精确识别并替换占位符而不与 `ExclusiveHeader` 冲突；明文要求非 SSE 响应擦除后同步修正 `Content-Length` 或切换分块编码。
   - 修订 `HP-NET-1` 与 `egress.PutSecret`：默认去除 `--value-stdin`/`--value-file` 尾部单行 `\r\n`（提供 `--raw` 禁用），拒绝内嵌非法 HTTP Header 控制字符（`\r`/`\n`/`\0`），并在 `SecretMeta` 增加不可逆短指纹 `Fingerprint`（如 `sha256` 前 12 位）便于轮换核验；原地更新省略 `--format-hint` 时明确保留原值。
   - 修订 `HP-NET-4/5/6`、`Bowl-CLI.md` 与 `control.md`：`bowl sandbox net-log` 非 TTY TSV 补充 `SNI`、`REASON`、`SECRET_INJECTED` 列，新增 `--follow`、`--since`、`--host` 过滤并支持沙箱 `rm` 后按滚动保留期继续查询历史审计；统一 `egress.md` 与 `control.md` 的 `ErrSecretInUse` 拦截范围（均保护全部未销毁沙箱），同时为 `bowl sandbox ls` 新增 `--secret <name>` 过滤器定位阻塞者。

## Delivery Notes

Merged via /canon (incorporating user architectural decisions: hot-reload network policy & secret bindings without VM restart via egress.ReloadPolicy + sandbox.UpdateNetwork + control.UpdateSandboxNetwork + bowl sandbox policy update with mutually exclusive full --network-policy <file|-> and incremental --add-*/--remove-* flags, restricting none<->egress mode switch to stopped states and clarifying new-exec scope for EnvVar placeholder changes; merged transient read-only CA trust bundle in sandbox/bowl-guest preserving system & custom CAs for passthroughDomains; removed broken --secret <ENV=ref> shortcut in favor of declarative --network-policy <file|->; clarified EnvVar+Format/ExclusiveHeader matching & non-SSE Content-Length/chunked scrubbing; default single trailing newline trim with --raw opt-out, control-char rejection, 12-char hex SHA-256 Fingerprint, formatHint preservation on update & live rotation refresh; enriched net-log TSV with SNI/SECRET_INJECTED/REASON, added --host/--since/-f/--follow & post-rm retention queries; unified ErrSecretInUse across all non-destroyed sandboxes + bowl sandbox ls --secret <name>). Updated revisions: Root@rev41, Happy-Paths@rev7, Network&Secrets@rev4, Multi-Volume-Sandbox@rev11, egress@rev3, sandbox@rev10, control@rev33, Bowl-CLI@rev27, Tech-Stack@rev37.
