---
solution_key: sandbox-job-black-hole-and-cp-corruption__opt1
insight_key: sandbox-job-black-hole-and-cp-corruption
title: 补齐沙箱文件原语、任务日志/退出态、停机后取数与 exec 退出码隔离
option_rank: 1
value: High
scope: Large
risk: Medium
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 补齐沙箱文件原语、任务日志/退出态、停机后取数与 exec 退出码隔离

## Summary & Tradeoffs

推荐方案：端到端闭环人类与 AI Agent 的沙箱执行、排障与产物收集旅程——彻底根治 cp 覆写静默损坏、补齐 logs/wait/ExitCode 与 STOPPED 态 cp/commit，并将 exec 控制面退出码隔离至 125/126/127 同时支持 PTY 与后台运行。覆盖面较广但消除全部沙箱运行时死胡同。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，不改变模块 DAG 依赖方向）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `sandbox` (Architecture/Modules/Server/sandbox.md)
- `control` (Architecture/Modules/Server/control.md)

## 具体契约修订清单
1. **修复 `bowl sandbox cp` 静默损坏与元信息丢失（HP-SBX-9, 10）**：
   - 在 `sandbox.SandboxRuntime` 与 `control.SandboxControl` 补齐 `TruncateFile`、`Mkdir`、`SetAttr`、`Symlink`（`Stat` 已透出 `SymlinkTarget`）；`bowl sandbox cp` 覆写已有文件时必先截断或原子替换并保留权限位/软链/空目录，同时明确目标目录已存在时的 POSIX 拷贝规则（与 `cp -a` 对齐）。
2. **闭合一次性任务与故障诊断黑洞（HP-SBX-2, 3, 6, 10, 15）**：
   - 扩展 `SandboxInfo` 持久化记录 `ExitCode *int`、`ExitReason string`、`StartedAt *time.Time`、`ExitedAt *time.Time` 与 `Process ProcessSpec`（`control` 消费 `WatchExit` 后写回而非丢弃）。
   - 新增 `sandbox.ReadLogs` / `control.ReadSandboxLogs` 与 CLI `bowl sandbox logs <id> [-f|--follow] [--tail N] [--since T]`（有界环形缓冲捕获主进程 stdout/stderr），新增 `bowl sandbox wait <id> [--timeout T]` 及 `bowl sandbox start --wait`。
   - 放开 `STOPPED`/`ERROR` 态只读/提交访问：`bowl sandbox cp`（面向持久化挂载卷路径，不含已清空 `/tmp`）与 `bowl commit --sandbox <id> [--target </path>]` 在 `STOPPED`/`ERROR` 态下复用沙箱持久化挂载表路由至 `volume`（离线读取/提交），闭环任务退出后的产物提取与提交。
3. **重构 `bowl sandbox exec` 退出码与交互契约 + `stop` 超时幂等（HP-SBX-4, 11）**：
   - 采纳容器生态惯例：非 `--json` 模式下，Bowl 控制面/CLI 错误固定返回退出码 `125`（控制面或参数错误）、`126`（不可执行）、`127`（命令不存在），`0..123` 纯净保留给客体进程真实退出码，`124` 为超时，`130/143` 为信号中断；`--json` 模式下只要客体成功执行并产出 `ExecJSONResult`，CLI 退出码固定为 `0`（真实客体退出码在 `exitCode` 字段中读取），仅控制面失败时以非 0 退出并输出 `{error}` 信封。
   - `ExecRequest`/`bowl sandbox exec` 新增 `-t/--tty`（交互 PTY + 窗口缩放）、`-i/--stdin`（非 TTY 默认关闭 stdin 转发防止卡死）、`-d/--detach`（后台进程），并在 `--json` 模式定义输出截断上限（`truncated: bool`）与非 UTF-8 安全编码（`encoding` 或 base64 字段）。
   - `bowl sandbox stop` 与 `sandbox.Stop` 新增 `-t/--timeout <duration>`（默认 `10s`，到期自动升级强杀），并对已处于 `STOPPED` 态的沙箱幂等返回成功。

## Delivery Notes

Merged via /canon (incorporating user architectural decisions: replace 5 single-file sandbox ops with transport-agnostic CopyTo/CopyFrom FileTreeStream + Layer-3 PAX tar stream, RUNNING via Guest view / STOPPED+ERROR via persisted Mounts+volume with offline write-session fencing / PAUSED forbidden for cp, atomic temp-file replace + symlink containment; cut custom PID 1 Entrypoint/Cmd/StopSignal and HP-SBX-3 in favor of pure keep-alive Init + managed exec aligned with E2B/Daytona/Vercel/Sprites, keep 6 SandboxStates and add 5 persisted SandboxInfo fields ExecDefaults/StartedAt/ExitedAt/ExitReason/ExitCode, STOPPED/ERROR offline commit --sandbox with control write-session fencing; E2B-style ExecResult separation + ErrCommandNotFound/ErrCommandNotExecutable + non-JSON 125/126/127/124/130/143 & --json exit 0 with 4MiB truncation + auto UTF-8/base64, -i/-t PTY Resize + D2 managed background exec -d & exec ls/logs/wait/kill, stop --timeout 10s with Guest syncfs + auto force-kill escalation & idempotent on STOPPED/ERROR). Updated revisions: Root@rev39, Happy-Paths@rev5, Multi-Volume-Sandbox@rev10, sandbox@rev8, control@rev27, Bowl-CLI@rev21, Tech-Stack@rev33.
