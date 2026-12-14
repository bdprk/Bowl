---
solution_key: sandbox-exec-streaming-and-run-lifecycle-gaps__opt2
insight_key: sandbox-exec-streaming-and-run-lifecycle-gaps
title: 最小收敛：v1 保持单 JSON/快照日志，强约束 run 传参并修复删序
option_rank: 2
value: Medium
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 最小收敛：v1 保持单 JSON/快照日志，强约束 run 传参并修复删序

## Summary & Tradeoffs

低复杂度收敛方案：严格守住 Bowl CLI「--json 恒输出单一文档」红线（--json 与 net-log -f 互斥，v1 移除 exec logs -f 仅保留快照拉取），exec wait 固定以 0 退出返回 ExecResult 避免退出码映射扩张，sandbox run -- <cmd> 强制要求 --rm 或显式 <id>（不改动 ExecJSONResult），同时必修 DestroySandbox 预检删序、force 参数与过时 HP 断言。改动小但牺牲了实时跟踪后台日志与匿名非 --rm run 便利性。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24)
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md, rev 5)
- `Client/Bowl-CLI.md` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)
- `Server/sandbox.md` (Architecture/Modules/Server/sandbox.md, rev 20)
- `Server/control.md` (Architecture/Modules/Server/control.md, rev 46)

## 具体契约修订清单
1. **收口流式与单 JSON 约束（`sandbox.md`、`Bowl-CLI.md`、`HP-SBX-18`、`HP-NET-5`）**：
   - 从 `ExecLogOptions` 与 `bowl sandbox exec logs` 移除 `-f/--follow`（v1 仅提供 `--tail`/`--since` 有界快照，与 `[]ExecLogEntry` 签名 100% 对齐，流式日志延至 v2）。
   - 在 `Bowl-CLI.md` 声明 `bowl sandbox net-log -f/--follow` 与 `--json`、`--cursor` 互斥（同传返回退出码 2 `ErrInvalidInput`），维持全局 `--json` 单一文档红线不变。
   - 修正 `HP-SBX-18` `--json` 移至 `--` 之前，补齐 `exec -d -q -> execId`。
2. **简化 `exec wait` 退出码与对齐 `ExecInfo`（`Bowl-CLI.md`、`HP-SBX-19/20`）**：
   - 明确 `bowl sandbox exec wait` 只要成功取回 `ExecResult` 即以退出码 `0` 退出（超时 `124`，控制面错误 `1`/`2`/`3`），客体退出码从输出或 `-q` 读取；修正 `HP-SBX-19/20` 断言对齐 `ExecInfo.result`；禁用 `ls`/`logs`/`wait`/`kill` 作为 `sandboxID`。
3. **强约束 `sandbox run` 入口与补齐基础标志（`Bowl-CLI.md`、`HP-SBX-22`）**：
   - 规定 `bowl sandbox run -- <cmd...>` 若未传 `--rm` 则必须显式提供 `<id>`（同时省略 `<id>` 与 `--rm` 返回退出码 2 `ErrInvalidInput`，无需改动 `ExecJSONResult`）；为 `run` 补齐 `-i`/`-t`/`--timeout`/`--max-output-bytes` 及启动失败 / `--rm` 异常回滚销毁。
4. **必修 `DestroySandbox` 原子预检、`force` 与过时 HP 断言（`control.md`、`HP-SBX-1/13/16`）**：
   - 同方案 1：`DestroySandbox(sandboxID, force)` 先校验 `RootOwned` 卷无 `ErrSessionActive`/`ErrSandboxAttached` 再销毁、对 `CREATED` 态跳过 `Stop`，并同步修正 `HP-SBX-1`、`HP-SBX-13`、`HP-SBX-16` 过时断言。

## Delivery Notes

_None_
