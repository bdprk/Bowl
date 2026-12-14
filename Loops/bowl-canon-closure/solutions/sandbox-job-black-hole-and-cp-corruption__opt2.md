---
solution_key: sandbox-job-black-hole-and-cp-corruption__opt2
insight_key: sandbox-job-black-hole-and-cp-corruption
title: 最小止血：修复 cp 损坏、补齐 ExitCode 与隔离 exec 控制面退出码
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 最小止血：修复 cp 损坏、补齐 ExitCode 与隔离 exec 控制面退出码

## Summary & Tradeoffs

低范围止血方案：优先消除 P0 文件覆写损坏与退出码撞车（补齐 Truncate/SetAttr/Mkdir、在 SandboxInfo 持久化 ExitCode/ExitReason、将 exec 控制面失败码改至 125、补齐 stop --timeout 与幂等），将 logs/wait/PTY/STOPPED cp 延后至 v2 并明示停机后改用 volume 路径提取。实施快但一次性任务仍需手工重定向日志与切换命令。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `sandbox` (Architecture/Modules/Server/sandbox.md)
- `control` (Architecture/Modules/Server/control.md)

## 具体契约修订清单
1. 在 `SandboxRuntime`/`SandboxControl` 仅补齐 `TruncateFile`、`Mkdir` 与 `SetAttr`，解决 `bowl sandbox cp` 覆写尾部脏字节与丢失可执行位问题。
2. 在 `SandboxInfo` 持久化 `ExitCode`、`ExitReason` 与 `ExitedAt`（暂不引入 `sandbox logs` 与 `sandbox wait`，在 `HP-SBX-3` 明确指引停机后通过 `bowl commit --volume` 提交产物）。
3. 将 `bowl sandbox exec` 控制面错误退出码统一隔离至 `125`（`--json` 模式成功执行即退出 0），并为 `bowl sandbox stop` 增加 `-t/--timeout`（默认 10s 升级强杀）与已停机幂等语义。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1 refined with docker-cp FileTreeStream, pure keep-alive Init, and E2B-style managed background exec) merged via /canon.
