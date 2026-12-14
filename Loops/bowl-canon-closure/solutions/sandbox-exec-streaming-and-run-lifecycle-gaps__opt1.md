---
solution_key: sandbox-exec-streaming-and-run-lifecycle-gaps__opt1
insight_key: sandbox-exec-streaming-and-run-lifecycle-gaps
title: 补齐流式日志与 NDJSON、完善 run/exec wait 与原子删托管卷
option_rank: 1
value: High
scope: Large
risk: Low
delivery_mode: Canon Revision
review_state: Proposed
target_ref: Architecture/Happy-Paths/Multi-Volume-Sandbox.md
---

# 补齐流式日志与 NDJSON、完善 run/exec wait 与原子删托管卷

## Summary & Tradeoffs

推荐方案：端到端闭环托管后台执行、一步 sandbox run 与派生托管根卷生命周期——对标 AuditStream 补齐 ExecLogStream 并统一 -f --json 为 NDJSON；补齐 exec wait 125 隔离与 -q、对齐 ExecInfo 嵌套结构并消解 exec 子命令冲突；为 sandbox run 补齐 sandboxId 透出、-i/-t/--timeout 与失败回滚；将 DestroySandbox 改为先校验在用再原子销毁并支持服务端 force。改动跨 CLI/control/sandbox 但彻底消除所有脚本与 Agent 断点。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，不引入新模块依赖边）

### 目标 Architecture 文档
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24)
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md, rev 5)
- `Client/Bowl-CLI.md` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)
- `Server/sandbox.md` (Architecture/Modules/Server/sandbox.md, rev 20)
- `Server/control.md` (Architecture/Modules/Server/control.md, rev 46)

## 具体契约修订清单
1. **补齐后台日志流式接口与全局 `-f --json` NDJSON 契约（`sandbox.md`、`control.md`、`Bowl-CLI.md`、`HP-SBX-18`、`HP-NET-5`）**：
   - 在 `sandbox.md` Intention 2 对标 `egress.AuditStream` 定义 `ExecLogStream` 接口（`Next() (ExecLogEntry, bool, error)`、`Close() error`），拆分 `ReadExecLogs(sandboxID, execID, opts)`（快照返回 `[]ExecLogEntry`）与 `StreamExecLogs(sandboxID, execID, opts) (ExecLogStream, error)`；在 `control.md` 同步新增 `StreamSandboxExecLogs`。
   - 在 `Bowl-CLI.md` Global Surface 明确流式追踪模式（`sandbox exec logs -f`、`sandbox net-log -f`）组合 `--json` 时输出每行一条合法 camelCase JSON 对象的 **NDJSON（JSON Lines）**（显式作为单一 JSON 文档规则的流式豁免）；明确 `sandbox net-log -f` 与 `--cursor` 互斥（退出码 2 `ErrInvalidInput`）；明确 `exec logs --json` 条目携带 `encoding: "utf-8|base64"`，非 `--json` 按 `stream` 分流至 stdout/stderr。
   - 修正 `HP-SBX-18` `When` 将 `--json` 移至 `--` 之前；在 `Bowl-CLI.md` `-q` 规则补充 `sandbox exec -d -> execId`。
2. **补齐 `exec wait` 退出码隔离、统一 `ExecInfo` 结构与消除 `exec` 子命令冲突（`Bowl-CLI.md`、`HP-SBX-18/19/20`、`sandbox.md`）**：
   - 在 `Bowl-CLI.md` 明确非 `--json` 模式下 `bowl sandbox exec wait` 同样采用 `125` 控制面错误隔离、`124` 超时并透传客体真实退出码，`--json` 模式下只要成功取得 `ExecResult` 固定退出码 `0`（`-q` 输出 `exitCode` 整数）。
   - 修正 `HP-SBX-19` 与 `HP-SBX-20` 断言，与 `sandbox.md` `ExecInfo.result` 嵌套结构（`result.exitCode`、`result.exited`、`result.status`）严格一致。
   - 在 `sandbox.md` `Create` 与 `Bowl-CLI.md` 明确保留 `ls`/`logs`/`wait`/`kill` 不得作为 `sandboxID`（否则返回 `ErrInvalidInput` 退出码 2），且 `bowl sandbox exec` 仅在首个位置参数命中保留子命令（且此前未传 `-d/-i/-t/-w/-e/-u/--timeout`）时路由至子命令，消除语法歧义。
3. **完善 `bowl sandbox run` 句柄透出、执行标志与失败清理（`Bowl-CLI.md`、`HP-SBX-22`）**：
   - 在 `ExecJSONResult` 增加 `sandboxId` 字段（`sandbox exec` 与 `sandbox run` 均填充），非 `--json` 模式不带 `--rm` 执行 `run -- <cmd>` 时于启动后向 `stderr` 输出一行 `sandbox: <id>` 便于人类与脚本定位。
   - 为 `bowl sandbox run` 开放 `-i/--stdin`、`-t/--tty`、`--timeout <T>` 与 `--max-output-bytes <N>`（解除 `-i/-t` 仅限 `sandbox exec` 的限制）。
   - 明确多步回滚：若 `CreateSandbox` 成功但 `StartSandbox` 失败，自动销毁刚创建的未启动沙箱及派生托管根卷再透传错误；传入 `--rm` 时，无论命令返回非零、触发启动前错误（`126`/`127`）、超时（`124`）还是收到 `SIGINT`/`SIGTERM`（`130`/`143`），退出前均自动执行 `Stop + Destroy` 清理。
4. **修复 `DestroySandbox` 预检删序、服务端 `force` 与过时 HP 断言（`control.md`、`Bowl-CLI.md`、`HP-SBX-1/13/16`）**：
   - 修订 `control.md` `DestroySandbox(sandboxID string, force bool) error`：当 `force == true` 且沙箱处于 `RUNNING`/`PAUSED` 时先在服务端原子执行强停（对 `CREATED`/`STOPPED`/`ERROR` 直接跳过停机步骤，消除 `rm -f` 在 `CREATED` 态报 `ErrInvalidState` 及多 RPC TOCTOU）；随后若 `RootOwned == true`，**先**预检托管根卷无活跃会话（`ErrSessionActive`）且无其他未销毁沙箱挂载引用（`ErrSandboxAttached`），全部通过后再调用 `sandbox.Destroy` 并删除托管根卷（同步在 `SandboxControl` 错误集补齐 `ErrSessionActive, ErrSandboxAttached`）。
   - 修正 `HP-SBX-1` `Then` 与 `--image python:3.12` 及 `target=/workspace/data` 对齐（断言 `rootOwned=true`、非空托管 `rootVolumeID`、挂载 `/workspace` 与 `/workspace/data`、默认 `volume ls` 隐藏而 `volume ls --all` 可见 `ownerSandboxID="sbx-1"`）；修正 `HP-SBX-13` 区分 `RootOwned==true` 自动随沙箱删除与直挂持久卷 `RootOwned==false` 完好保留，并补充 `rm -f` 对 `CREATED` 态安全生效；修正 `HP-SBX-16` Top-Down Flow 为风格 A 语法 `vol=extra,branch=main,target=/extra`。

## Delivery Notes

_None_
