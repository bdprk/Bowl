---
insight_key: egress-exclusive-header-env-pollution-and-policy-race
title: 凭证排他零值陷阱、默认环境残留与策略更新并发覆盖
priority: P1
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261213-163800
---

# 凭证排他零值陷阱、默认环境残留与策略更新并发覆盖

## Summary

网络出站与凭证治理存在三项安全与一致性隐患：egress.SecretBinding.ExclusiveHeader 使用非指针 bool 却承诺默认 true，JSON 省略该字段时将静默降级为 false 绕过 EGRESS-INV-2；sandbox.Start 与 UpdateNetwork 将瞬态占位符与 CA 环境变量直接并入持久化 ExecDefaults.Env 且停机不清理，导致删凭证或切换 egress->none 后残留失效占位符与死 CA 路径；bowl sandbox policy update 采用客户端 Get->Update 读改写，缺乏服务端原子补丁或乐观锁，并发更新会静默覆盖丢失安全规则且多域增量与切模式语义缺失。

## Evidence & Citations

Happy-Paths/Network-Secrets.md (Architecture/Happy-Paths/Network-Secrets.md, rev 5): HP-NET-2, HP-NET-3, HP-NET-9;
Server/egress.md (Architecture/Modules/Server/egress.md, rev 3): Shared Core Types (SecretBinding), EGRESS-INV-2;
Server/sandbox.md (Architecture/Modules/Server/sandbox.md, rev 20): Shared Core Types (ExecDefaults), Intention 1 (Start/UpdateNetwork/Stop);
Server/control.md (Architecture/Modules/Server/control.md, rev 46): Intention 4 (UpdateSandboxNetwork);
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 42): Intention 5 (sandbox policy update).

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **`SecretBinding.ExclusiveHeader bool` 零值安全降级（HP-NET-2, 3）**：`egress.md` 声明 `ExclusiveHeader bool // true by default: rejects unmanaged third-party credentials in Header`。但在 Go 结构体与 `--network-policy ./policy.json` 反序列化语义下，非指针 `bool` 省略时的零值恒为 `false`，且无法区分「用户省略（应默认 true）」与「用户显式设为 false」。任何按文档省略 `exclusiveHeader` 的策略文件都将静默关闭 `EGRESS-INV-2` 受管鉴权头排他保护，放行陌生第三方凭据。
2. **持久化 `ExecDefaults.Env` 遭瞬态占位符与 CA 变量污染（HP-NET-2, 9）**：`sandbox.md` 规定 `Start` 与 `UpdateNetwork` 将 `NetAttachment.EnvOverrides` 占位符并入持久化的 `SandboxInfo.ExecDefaults.Env`（CA 环境变量亦在启动期注入），而 `Stop` 仅调用 `egress.Unbind` 清空内存映射，从未清理持久化 `ExecDefaults.Env`。当沙箱执行 `--remove-secret openai-key` 或停机切换 `--network egress -> none` 后，已吊销的旧占位符（如 `OPENAI_API_KEY=sk-...`）及指向不存在瞬态 CA 包的 `SSL_CERT_FILE`/`CURL_CA_BUNDLE` 仍残留在持久化默认环境中，污染后续 `Exec` 并破坏 `none` 模式下的 TLS 校验。
3. **`bowl sandbox policy update` 读改写并发丢规则与增量边界不清（HP-NET-9）**：与已升级为服务端原子 `QuotaPatch` 的 `volume.UpdateQuota` 不同，`HP-NET-9` 与 `Bowl-CLI.md` 采用客户端先 `control.GetSandbox` 计算增量、再全量 `control.UpdateSandboxNetwork(id, nextSpec)` 的读改写流程，且无 `PolicyHash` 乐观锁保护——两个并发 Agent 分别添加白名单或黑名单域名时，后者会静默覆盖并丢弃前者的安全规则（甚至悄悄撤销刚加入的黑名单）。此外，对多域 L7 规则执行 `--remove-allow-domain` 是删单域还是删整条规则、停机切换 `--network none` 是否自动清空 `Policy = nil`（否则触发 `ValidatePolicy` 报 `ErrPolicyInvalid`）、停机态 `--network egress` 能否组合 `--add-allow-domain`，以及 `--add-allow-domain` 被既有黑名单遮蔽时是否给出告警，均未明确定义。

## 关键契约摘录
- `egress.md` (rev 3, Shared Core Types): `ExclusiveHeader bool // true by default: rejects unmanaged third-party credentials in Header`
- `sandbox.md` (rev 20, Intention 1): `Start ... 并同步将 NetAttachment.EnvOverrides 中的拟真占位符并入 ExecDefaults.Env` / `UpdateNetwork ... 同步更新持久化 SandboxInfo.Network 并刷新 ExecDefaults.Env 中的占位符环境变量`
- `Network-Secrets.md` (rev 5, HP-NET-9): `├─ control.GetSandbox("sbx-net") -> SandboxInfo # 读取当前持久化 NetworkSpec 计算增量合并结果` / `└─ control.UpdateSandboxNetwork("sbx-net", nextSpec) -> SandboxInfo`

## 根因
非指针布尔字段承载了非零默认值；瞬态运行期网络注入状态混入了持久化用户配置字段；策略增量编辑逻辑下沉在无并发保护的客户端侧。

## Dismiss / Resolution Note

Merged via /canon (human-approved Option 1 with refined secure-by-default naming: replaced SecretBinding.ExclusiveHeader bool with AllowUnmanagedHeader bool [zero-value false enforces default exclusive header protection without *bool]; separated runtime egress placeholders and 6 transient CA env vars into in-memory runtime overlay [ExecDefaults.Env < runtime egress/CA overlay < ExecRequest.Env], atomically replaced on UpdateNetwork and cleared on Stop/WatchExit; upgraded sandbox.UpdateNetwork and control.UpdateSandboxNetwork to server-atomic NetworkPatch with exact domain pruning + SecretBinding reference check, Mode=none auto-clearing Policy=nil, offline egress+incremental combo, and stderr shadowing notice on deny-covered allow domains). Updated revisions: Network & Secrets@rev12, egress@rev6, sandbox@rev28, control@rev53, Bowl CLI@rev43.
