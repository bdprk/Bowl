---
solution_key: egress-exclusive-header-env-pollution-and-policy-race__opt2
insight_key: egress-exclusive-header-env-pollution-and-policy-race
title: "*bool 排他默认 + 分离运行时注入环境 + PolicyHash 乐观锁 CAS"
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Network-Secrets.md
---

# *bool 排他默认 + 分离运行时注入环境 + PolicyHash 乐观锁 CAS

## Summary & Tradeoffs

轻量并发防丢方案：同样采用 ExclusiveHeader *bool 与持久化/运行时环境变量分离根治两项安全隐患，但保持 UpdateSandboxNetwork 为全量替换接口，仅增加 expectedPolicyHash 乐观并发校验（冲突返回 ErrConflict 退出码 3）并在 CLI 明确增量规则裁剪与切 none 清空 Policy 语义。服务端接口更简洁，代价是并发增量修改需由调用方重试而非服务端自动合并。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md, rev 5)
- `egress` (Architecture/Modules/Server/egress.md, rev 3)
- `sandbox` (Architecture/Modules/Server/sandbox.md, rev 20)
- `control` (Architecture/Modules/Server/control.md, rev 46)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)

## 具体契约修订清单
1. **修复 `ExclusiveHeader` 零值陷阱与分离持久化/运行时注入环境（同方案 1）**：
   - `egress.SecretBinding.ExclusiveHeader` 改为 `*bool`（`nil` 默认 `true`）。
   - `sandbox.md` 将 `NetAttachment.EnvOverrides` 与 6 个 CA 环境变量从持久化 `SandboxInfo.ExecDefaults.Env` 彻底剥离为运行态内存叠层，随 `ReloadPolicy` 整体替换、随 `Stop` 清空。
2. **`PolicyHash` 乐观锁保护与 CLI 增量语义明确化（`sandbox.md`、`control.md`、`Bowl-CLI.md`、`HP-NET-9`）**：
   - 在 `SandboxInfo.Network` 透出只读 `PolicyHash string`（与 `NetAttachment.PolicyHash` 一致），`control.UpdateSandboxNetwork(sandboxID, spec, expectedPolicyHash)` 与 `sandbox.UpdateNetwork` 在 `expectedPolicyHash != ""` 且不匹配当前持久化哈希时原子拒绝并返回 `ErrPolicyConflict`（退出码 3），防止客户端 `Get -> Update` 静默覆盖并发变更。
   - 在 `Bowl-CLI.md` 与 `HP-NET-9` 明确 CLI 增量计算携带当前 `PolicyHash`、多域规则按域剔除并清理空规则、`--network none` 自动将 `Policy` 置 `nil`、以及被既有拒绝规则遮蔽时的 `stderr` 告警。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1: AllowUnmanagedHeader bool + runtime env overlay separation + server-atomic NetworkPatch).
