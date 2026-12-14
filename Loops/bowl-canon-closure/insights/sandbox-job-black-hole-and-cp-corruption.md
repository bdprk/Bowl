---
insight_key: sandbox-job-black-hole-and-cp-corruption
title: 沙箱任务退出诊断黑洞、cp 覆盖静默损坏与 exec 退出码冲突
priority: P0
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# 沙箱任务退出诊断黑洞、cp 覆盖静默损坏与 exec 退出码冲突

## Summary

bowl sandbox cp 覆盖较长已有文件时因缺少 Truncate 能力静默残留尾部旧字节并丢失可执行权限、空目录与软链；自定义入口任务退出后无 logs/wait 且 SandboxInfo 丢弃 ExitCode/ExitReason，进入 STOPPED 后无法 cp 或 commit --sandbox；同时 bowl sandbox exec 的控制面退出码 1/2/3 与客体进程退出码直接冲突且缺少 PTY 与后台运行能力。

## Evidence & Citations

Happy-Paths/Multi-Volume-Sandbox.md (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 8): HP-SBX-3, HP-SBX-4, HP-SBX-6, HP-SBX-9, HP-SBX-10, HP-SBX-11, HP-SBX-15;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 16): Exit Codes, Intention 5;
Server/sandbox.md (Architecture/Modules/Server/sandbox.md, rev 6): SandboxInfo, SandboxLifecycle, SandboxRuntime, SandboxCommitter;
Server/control.md (Architecture/Modules/Server/control.md, rev 24): SandboxControl.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **`bowl sandbox cp` 静默数据损坏与属性丢失（HP-SBX-9, 10）**：开发者用 `bowl sandbox cp ./new.conf sbx-1:/workspace/app.conf`（128B）覆盖已有 500B 文件，因 `SandboxRuntime`/`SandboxControl` 仅暴露 `Stat/ListDir/ReadFile/WriteFile/Remove` 而无 `Truncate`，文件末尾静默残留 372 字节旧内容导致配置损坏；拷贝脚本丢失 `0755` 可执行位（无 `SetAttr`）；目录拷贝无法保留空子目录与软链（无 `Mkdir`/`Symlink`/`Readlink`），且目标目录已存在时的嵌套/覆盖语义未定义。
2. **一次性自定义入口任务诊断黑洞与停机死胡同（HP-SBX-3, 6, 10, 15）**：Agent 启动 `job-1` 后无 `--wait` 或 `sandbox wait` 只能循环轮询；任务退出进入 `STOPPED`/`ERROR` 后，`control` 消费 `WatchExit` 的 `ExitEvent` 却未将 `ExitCode`/`ExitReason`/`ExitedAt` 写入 `SandboxInfo`，也无 `bowl sandbox logs` 查看主进程 stdout/stderr；即便任务已将产物写入 `/workspace/job.out`，此时调用 `bowl sandbox cp` 或 `bowl commit --sandbox` 均报 `ErrInvalidState`（仅允许 `RUNNING/PAUSED`），而重启会重新执行任务。
3. **`bowl sandbox exec` 退出码冲突、缺 PTY/detach 与 `stop` 竞态挂死（HP-SBX-4, 11）**：执行 `bowl --json sandbox exec sbx-1 -- grep TODO /workspace/main.go` 遇客体退出码 1 时，CLI 以退出码 1 返回 `ExecJSONResult`，与控制面错误 `ErrSandboxNotRunning`（退出码 1 返回 `{error}`）无法仅凭退出码区分；非 JSON 模式退出码 1/2/3 与客体退出码完全撞车，且无 `-t/--tty` 交互终端、无 `-d/--detach` 后台服务、无条件转发 stdin 易卡死、JSON 模式无界缓冲非 UTF-8 二进制输出不安全；`bowl sandbox stop` 缺 `-t/--timeout` 优雅超时上限，遇到忽略 SIGTERM 的进程会无限挂死，且对自然退出的沙箱调用 `stop` 竞态触发 `ErrInvalidState`（退出码 3）。

## 根因
`SandboxRuntime` 缺少与 `GuardedVolumeOps` 对齐的截断/属性/目录/软链原语；`control` 丢弃了 `WatchExit` 终态诊断字段且将 `cp`/`commit --sandbox` 强绑定运行态；`Bowl CLI` 复用了全局退出码 1/2/3 而未隔离 `exec` 控制面错误码。

## Dismiss / Resolution Note

Merged via /canon (incorporating user architectural decisions: replace 5 single-file sandbox ops with transport-agnostic CopyTo/CopyFrom FileTreeStream + Layer-3 PAX tar stream, RUNNING via Guest view / STOPPED+ERROR via persisted Mounts+volume with offline write-session fencing / PAUSED forbidden for cp, atomic temp-file replace + symlink containment; cut custom PID 1 Entrypoint/Cmd/StopSignal and HP-SBX-3 in favor of pure keep-alive Init + managed exec aligned with E2B/Daytona/Vercel/Sprites, keep 6 SandboxStates and add 5 persisted SandboxInfo fields ExecDefaults/StartedAt/ExitedAt/ExitReason/ExitCode, STOPPED/ERROR offline commit --sandbox with control write-session fencing; E2B-style ExecResult separation + ErrCommandNotFound/ErrCommandNotExecutable + non-JSON 125/126/127/124/130/143 & --json exit 0 with 4MiB truncation + auto UTF-8/base64, -i/-t PTY Resize + D2 managed background exec -d & exec ls/logs/wait/kill, stop --timeout 10s with Guest syncfs + auto force-kill escalation & idempotent on STOPPED/ERROR). Updated revisions: Root@rev39, Happy-Paths@rev5, Multi-Volume-Sandbox@rev10, sandbox@rev8, control@rev27, Bowl-CLI@rev21, Tech-Stack@rev33.
