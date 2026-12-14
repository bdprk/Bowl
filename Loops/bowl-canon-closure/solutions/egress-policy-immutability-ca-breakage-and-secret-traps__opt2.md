---
solution_key: egress-policy-immutability-ca-breakage-and-secret-traps__opt2
insight_key: egress-policy-immutability-ca-breakage-and-secret-traps
title: 仅支持停机态策略更新 + 移除残缺 --secret 快捷参数 + 合并 CA 与审计增强
option_rank: 2
value: Medium
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Network-Secrets.md
---

# 仅支持停机态策略更新 + 移除残缺 --secret 快捷参数 + 合并 CA 与审计增强

## Summary & Tradeoffs

更保守的安全边界方案：仅允许在 CREATED/STOPPED 态更新沙箱网络策略（避免运行期热重载 L7 代理与占位符表的状态复杂度），移除残缺的 --secret <ENV=ref> 快捷参数统一走 --network-policy 文件，同时修复合并 CA 信任包、换行校验与 net-log 诊断列。代价是运行期调整域名需重启沙箱（清空 /tmp）。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `egress` (Architecture/Modules/Server/egress.md)
- `sandbox` (Architecture/Modules/Server/sandbox.md)

## 具体契约修订清单
1. 仅在 `CREATED`/`STOPPED`/`ERROR` 态开放 `bowl sandbox policy update`（运行中返回 `ErrSandboxRunning` 提示先 `stop` 再更新，免去销毁重建）。
2. 从 `bowl sandbox create` 移除残缺的 `--secret <ENV=ref>`，统一由 `--network-policy <file>` 声明完整 `SecretBinding`。
3. 强制由 `sandbox` 合并客体原有系统 CA 与瞬态 `TrustBundle` 修复 `passthroughDomains` 校验；补齐 `secret set` 尾换行裁剪/CRLF 拒绝、`net-log` TSV `SNI`/`REASON` 列与 `bowl sandbox ls --secret <name>`。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1 with running-state policy & secret hot-reload + Option 2's removal of broken --secret shortcut) merged via /canon.
