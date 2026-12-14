---
solution_key: egress-exclusive-header-env-pollution-and-policy-race__opt1
insight_key: egress-exclusive-header-env-pollution-and-policy-race
title: "*bool 排他默认 + 分离运行时注入环境 + 服务端原子策略补丁"
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Network-Secrets.md
---

# *bool 排他默认 + 分离运行时注入环境 + 服务端原子策略补丁

## Summary & Tradeoffs

推荐方案：将 SecretBinding.ExclusiveHeader 改为 *bool（nil 默认 true）根治零值安全降级；将运行期占位符与 CA 环境变量从持久化 ExecDefaults.Env 彻底剥离为运行态动态叠加层；并对标 volume.QuotaPatch 引入服务端原子 NetworkPolicyPatch，消除并发更新丢规则竞争并补齐多域删减与切模式语义。相比方案 2 并发增量更新可直接无冲突合入，运维与多 Agent 协同体验最佳。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，不改变模块依赖边）

### 目标 Architecture 文档
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md, rev 5)
- `egress` (Architecture/Modules/Server/egress.md, rev 3)
- `sandbox` (Architecture/Modules/Server/sandbox.md, rev 20)
- `control` (Architecture/Modules/Server/control.md, rev 46)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)

## 具体契约修订清单
1. **修复 `ExclusiveHeader` 零值安全陷阱（`egress.md`、`HP-NET-2/3`）**：
   - 将 `egress.SecretBinding.ExclusiveHeader` 类型修订为 `*bool`（注释：`nil defaults to true: rejects unmanaged third-party credentials in Header; set explicit false to opt out`），确保 JSON 策略文件省略 `exclusiveHeader` 时严格维持 `EGRESS-INV-2` 默认排他保护。
2. **严格分离持久化 `ExecDefaults.Env` 与瞬态运行时 Egress 注入环境（`sandbox.md`、`HP-NET-2/9`）**：
   - 修订 `sandbox.md` `ExecDefaults`、`Start`、`UpdateNetwork` 与 `Stop`：`SandboxInfo.ExecDefaults.Env` 仅持久化保存用户声明与 `ImageConfig.Env` 合并结果，绝不写入 `NetAttachment.EnvOverrides` 或 CA 环境变量；`sandbox` 仅在运行态内存单独持有当前 `NetAttachment.EnvOverrides` 与 6 个瞬态 CA 环境变量，在每次 `Exec` 启动时按「`ExecDefaults.Env` < 运行态 Egress 注入变量 < `ExecRequest.Env`」优先级动态叠加，在 `UpdateNetwork` 热重载时整体替换为新 `NetAttachment` 集合，在 `Stop`/`WatchExit` 时随 `egress.Unbind` 彻底丢弃——彻底根除删凭证或切换 `egress -> none` 后的残留污染与死 CA 路径。
3. **引入服务端原子 `NetworkPolicyPatch` 并明确增量与切模式语义（`control.md`、`sandbox.md`、`Bowl-CLI.md`、`HP-NET-9`）**：
   - 在 `sandbox.md` 与 `control.md` 对标 `volume.QuotaPatch` 定义 `NetworkPatch`（包含可选 `Mode *NetworkMode`、`ReplacePolicy *EgressPolicy` 以及增量字段 `AddAllowDomains`、`RemoveAllowDomains`、`AddDenyDomains`、`RemoveDenyDomains`、`AddPassthroughDomains`、`RemovePassthroughDomains`、`RemoveSecrets`），将 `UpdateNetwork(sandboxID, patch)` / `UpdateSandboxNetwork(sandboxID, patch)` 升级为服务端单事务原子校验与更新，彻底消除客户端 `GetSandbox -> UpdateSandboxNetwork` 并发丢规则竞争。
   - 在 `sandbox.md`、`Bowl-CLI.md` 与 `HP-NET-9` 明确细则：（a）`RemoveAllowDomains`/`RemoveDenyDomains` 从匹配 `allow` 方向规则的 `Domains` 中精准剔除指定域名，若规则 `Domains` 为空则自动移除该规则，若仍有 `SecretBinding` 引用被移除域则原子拒绝并返回 `ErrPolicyInvalid`；（b）`Mode` 设为 `"none"` 时服务端自动将 `Policy` 清空为 `nil`（与 `ReplacePolicy` 或增量加域标志互斥返回 `ErrInvalidInput`）；（c）停机态允许 `--network egress` 与 `--network-policy` 或增量 `--add-*` 组合一步完成切模式并设规则；（d）若 `--add-allow-domain` 命中的域名同时被既有 `allow=false` 拒绝规则覆盖，允许落盘并向 `stderr` 输出明确遮蔽提示（不污染 `stdout`）。

## Delivery Notes

Merged via /canon (human-approved Option 1 with refined secure-by-default naming: replaced SecretBinding.ExclusiveHeader bool with AllowUnmanagedHeader bool [zero-value false enforces default exclusive header protection without *bool]; separated runtime egress placeholders and 6 transient CA env vars into in-memory runtime overlay [ExecDefaults.Env < runtime egress/CA overlay < ExecRequest.Env], atomically replaced on UpdateNetwork and cleared on Stop/WatchExit; upgraded sandbox.UpdateNetwork and control.UpdateSandboxNetwork to server-atomic NetworkPatch with exact domain pruning + SecretBinding reference check, Mode=none auto-clearing Policy=nil, offline egress+incremental combo, and stderr shadowing notice on deny-covered allow domains). Updated revisions: Network & Secrets@rev12, egress@rev6, sandbox@rev28, control@rev53, Bowl CLI@rev43.
