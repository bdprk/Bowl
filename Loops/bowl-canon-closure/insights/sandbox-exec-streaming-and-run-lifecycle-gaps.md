---
insight_key: sandbox-exec-streaming-and-run-lifecycle-gaps
title: 沙箱流式日志断点、run 丢 ID 及托管根卷删序隐患
priority: P1
altitude: High
state: Active
substantive_update: true
last_run_id: run-20261213-163800
---

# 沙箱流式日志断点、run 丢 ID 及托管根卷删序隐患

## Summary

后台托管执行、一步 sandbox run 与派生托管根卷销毁存在四类高影响契约断点：ReadExecLogs 返回定长切片导致 exec logs -f 无法流式追踪，且 -f --json 与单一 JSON 文档规则冲突、exec wait 缺非零客体退出码隔离、ExecInfo 字段嵌套漂移且 exec 子命令与 <id> 位置冲突；bowl sandbox run 省略 <id> 与 --rm 执行 -- <cmd> 时因 ExecJSONResult 缺 sandboxId 使调用方永久丢失活跃沙箱句柄，且缺失 -i/-t/--timeout 及失败回滚；control.DestroySandbox 先删沙箱后删 RootOwned 根卷且未预检在用会话/沙箱，同时 rm -f 盲调 StopSandbox 在 CREATED 态必败，HP-SBX-1/13/16/18 亦存在过时自相矛盾断言。

## Evidence & Citations

Happy-Paths/Multi-Volume-Sandbox.md (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24): HP-SBX-1, HP-SBX-13, HP-SBX-16, HP-SBX-18, HP-SBX-19, HP-SBX-20, HP-SBX-22;
Happy-Paths/Network-Secrets.md (Architecture/Happy-Paths/Network-Secrets.md, rev 5): HP-NET-5;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 42): Global Surface, Intention 5;
Server/sandbox.md (Architecture/Modules/Server/sandbox.md, rev 20): Intention 1 (Stop/Destroy), Intention 2 (ExecInfo/ReadExecLogs);
Server/control.md (Architecture/Modules/Server/control.md, rev 46): Intention 4 (DestroySandbox/ReadSandboxExecLogs), CTRL-INV-2.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **后台托管执行流式日志不可实现与退出码/结构漂移（HP-SBX-18, 19, 20, HP-NET-5）**：
   - `sandbox.ReadExecLogs` 与 `control.ReadSandboxExecLogs` 虽接收 `ExecLogOptions{Follow: true}`，但返回值为已物化切片 `([]ExecLogEntry, error)`（未像 `egress.StreamAudit` 那样提供 `Stream` 迭代接口），无法实时流式推送运行中后台进程日志。
   - `Bowl-CLI.md` 强制要求 `--json` 退出码 0 时「`必输出单一合法 camelCase JSON 文档`」且仅声明与 `-q`/`diff -p` 互斥，导致 `bowl sandbox exec logs -f --json` 与 `bowl sandbox net-log -f --json` 既无法输出单一文档也无 NDJSON 规范（且 `net-log -f` 正序流与倒序 `--cursor`/`--limit` 的交互未定义）。
   - `Bowl-CLI.md` 仅为 `exec wait --timeout` 定义退出码 `124`，未定义非 `--json` 模式下等待到非零客体退出码时的 CLI 退出码（若透传客体退出码将与控制面错误 1/3 冲突，因 `125` 隔离仅限 `sandbox exec`；若固定返回 0 则破坏 shell `&&` 判断），且 `-q` 遗漏 `exec -d` 与 `exec wait`。
   - `sandbox.md` 中 `ExecInfo` 将终态嵌套于 `Result *ExecResult`，但 `HP-SBX-19/20` 断言顶层平铺 `exited`/`exitCode`/`status`；`HP-SBX-18` 示例将 `--json` 误置于 `--` 之后（违反全局标志必须在 `--` 之前的规则）；`bowl sandbox exec <id>` 与 `bowl sandbox exec ls|logs|wait|kill` 共用首位置槽位却未保留关键字。
2. **`bowl sandbox run` 丢 ID、缺常用执行标志与失败泄漏孤儿沙箱（HP-SBX-22）**：
   - 省略 `<id>` 与 `--rm` 并附带 `-- <cmd...>` 时，创建并保持一个持有可写卷独占锁的 `RUNNING` 沙箱，但 `ExecJSONResult` 根本不含 `sandboxId` 字段（非 JSON stdout 为纯净客体输出），编排 Agent 无法定位刚创建的沙箱以执行后续 `exec`/`commit`/`stop`/`rm`。
   - `Bowl-CLI.md` 将 `sandbox run` 限定为 `create` 同款标志并将 `-i/--stdin`、`-t/--tty` 限定「`仅 sandbox exec`」，导致开发者无法运行 `bowl sandbox run --image ... -it --rm -- bash`，Agent 也无法传 `--timeout` 与 `--max-output-bytes`。
   - 未定义 `CreateSandbox` 成功后 `StartSandbox` 失败（如 `ErrWriteSessionHeld`）时的自动回滚销毁，以及 `--rm` 遭遇启动前错误（`126`/`127`）、超时（`124`）或本机 `SIGINT`/`SIGTERM`（`130`/`143`）时的回收保障。
3. **`RootOwned` 托管根卷删序竞态、`rm -f` 在 `CREATED` 态失败与过时 HP 断言（HP-SBX-1, 13, 16）**：
   - `control.md` `DestroySandbox` 规定「`在 sandbox.Destroy(sandboxID) 完成后，若该沙箱 RootOwned==true，同步原子删除其专属托管根卷`」，未在 `sandbox.Destroy` 之前预检托管根卷是否被其他宿主机挂载（`ErrSessionActive`）或沙箱（`ErrSandboxAttached`）引用——先删沙箱后删卷一旦失败即遗留归属已不存在沙箱的隐藏孤儿卷，绕过校验则违背 `CTRL-INV-2`。
   - `control.DestroySandbox` 缺少 `force` 参数，`HP-SBX-13` 在 `rm -f` 路径无条件串联 `StopSandbox -> DestroySandbox`，但 `Stop` 对 `CREATED` 态返回 `ErrInvalidState`，导致混合状态批量清理管道（如 `sandbox ls -q | sandbox rm -f -`）失败。
   - `HP-SBX-1` `When` 使用 `--image python:3.12` 与 `target=/workspace/data`，`Then` 却仍断言 `rootVolumeID="rootfs"`、`/data` 且零变更 `rootfs`；`HP-SBX-13` 仍声称保留全部关联卷含 `rootfs`（与 `RootOwned==true` 自动删除冲突）；`HP-SBX-16` Top-Down Flow 仍残留已废止的冒号语法 `extra:main=/extra`。

## 关键契约摘录
- `sandbox.md` (rev 20, Intention 2): `ReadExecLogs(sandboxID, execID string, opts ExecLogOptions) ([]ExecLogEntry, error)`
- `Bowl-CLI.md` (rev 42, Intention 5): `bowl sandbox run [<id>] (<same root/mount/resource/network/exec flags as create>) [--rm] [-- <cmd...>]` / `-i/--stdin、-t/--tty、-d/--detach（仅 sandbox exec）`
- `control.md` (rev 46, Intention 4): `DestroySandbox 在 sandbox.Destroy(sandboxID) 完成后，若该沙箱 RootOwned==true，同步原子删除其专属托管根卷`
- `Multi-Volume-Sandbox.md` (rev 24, HP-SBX-1): `When: ... --image python:3.12 --mount ws=/workspace --mount vol=data,commit=c001,target=/workspace/data` / `Then: ... rootVolumeID 为 "rootfs" ... /data 绑定 data 提交 c001`

## 根因
后台托管执行、一步 `run` 与派生托管根卷在多轮修订中分别叠加，未就流式接口、NDJSON、跨命令退出码/结构一致性及多步生命周期原子性做全链路收敛。

## Dismiss / Resolution Note

_None_
