---
insight_key: paused-sandbox-frozen-guest-contradiction
title: PAUSED 态冻结客体与四项需客体参与操作自相矛盾
priority: P1
altitude: High
state: Active
substantive_update: true
last_run_id: run-20261213-163800
---

# PAUSED 态冻结客体与四项需客体参与操作自相矛盾

## Summary

Canon 明确因 PAUSED 态冻结了客体计算而禁止 cp 与 exec，但同期仍承诺在 PAUSED 态执行依赖客体参与的 Commit 刷脏、优雅 Stop 刷脏关机、AttachMount/DetachMount 命名空间热挂载及续期驱动的 RefreshReadMount（且 RefreshReadMount 缺行为与错误契约，DetachMount 强制卸载嵌套父挂点后子挂点归宿未定义）。这会导致暂停态热提交静默漏提脏页、优雅停机必等 10s 超时强杀或续期循环阻塞引发租约过期。根因在于 Pause 冻结计算前未定义刷脏边界，且多组操作未按冻结态约束统一收口。

## Evidence & Citations

Happy-Paths/Multi-Volume-Sandbox.md (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 24): HP-SBX-6, HP-SBX-7, HP-SBX-11, HP-SBX-16, HP-SBX-17;
Server/sandbox.md (Architecture/Modules/Server/sandbox.md, rev 20): Intention 1 (Pause/Stop/AttachMount/DetachMount/RefreshReadMount), Intention 2 (CopyTo/CopyFrom), Intention 3 (Commit), SBX-INV-3;
Server/control.md (Architecture/Modules/Server/control.md, rev 46): Intention 4 (StartSandbox 续期与 RefreshReadMount);
Tech-Stack.md (Architecture/Tech-Stack.md, rev 42): TD-7.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **PAUSED 态热提交与优雅停机存在物理矛盾（HP-SBX-6, 7, 11）**：`HP-SBX-7` 与 `sandbox.md` 明确指出 PAUSED 态客体计算已冻结（因而禁止 `cp` 与 `exec` 返回 `ErrInvalidState`），但 `HP-SBX-7` 紧接着承诺「`PAUSED 态下 ... 定向热提交（bowl commit --sandbox）仍可执行`」，而 `sandbox.md` `Commit` 要求「`在 RUNNING/PAUSED 态下先将 Guest 内目标挂载点的 OS 页缓存脏页刷达宿主机、短暂停顿目标挂载的在途写入并补刷残余脏页`」，`Stop` 亦要求「`对 RUNNING/PAUSED 态，当 force=false 且 timeout > 0 ... 先将 Guest 内所有可写挂载点的 OS 页缓存脏页刷达持久化 Upper 并触发有序停机`」。然而 `Pause` 仅挂起计算进程、冻结前并未刷脏，导致 PAUSED 态下无法驱动客体刷脏——`commit --sandbox` 要么永久阻塞、要么跳过刷脏静默丢弃客体页缓存脏页（违背 `SBX-INV-3`）；优雅 `stop --timeout 10s` 必然等到超时升级强杀（`exitReason="killed"`）并丢失未刷脏页。
2. **PAUSED 态动态热挂载/热卸载与续期 `RefreshReadMount` 阻塞（HP-SBX-16, 17）**：`sandbox.md` 承诺 `AttachMount` 与 `DetachMount`「`在 RUNNING 或 PAUSED 态立即动态挂入沙箱命名空间（零重启实时生效）`」/「`在 RUNNING 或 PAUSED 态从沙箱命名空间卸载目标挂载`」，但客体冻结期间无法执行命名空间挂载或卸载；同时 `control.md` 在 `StartSandbox` 要求「`沙箱处于 RUNNING 或 PAUSED 态期间由 control 自动持续续期其全部会话；当任意只读分支挂载会话在续期中观测到 LatestCommitID != ResolvedCommit 时，control 严格按单向下行顺序调用 sandbox.RefreshReadMount(...)`」，而 `sandbox.md` Intention 1 甚至完全遗漏了 `RefreshReadMount` 的行为与错误契约，冻结态下调用将直接阻塞续期循环触发租约超时或报错。
3. **嵌套父挂点 `DetachMount(force=true)` 归宿未定义（HP-SBX-17）**：`sandbox.md` 仅规定「`存在进程占用或该路径下仍有活跃子嵌套挂点且 force=false 返回 ErrMountBusy；force=true 强制分离...同时从持久化 SandboxInfo.Mounts 移除该项`」，未定义强拆父挂点（如 `/workspace`）时活跃子嵌套挂点（如 `/workspace/data`）是被级联卸载、保留支架还是拒绝，极易造成运行期命名空间与持久化 `Mounts` 割裂。

## 关键契约摘录
- `Multi-Volume-Sandbox.md` (rev 24, HP-SBX-7): `PAUSED 态下 /tmp 内容与 ephemeralBytes/ephemeralEntries 保持不变，定向热提交（bowl commit --sandbox）仍可执行；由于 Guest 计算已冻结，PAUSED 态下禁止 bowl sandbox cp 与 bowl sandbox exec（返回 ErrInvalidState）。`
- `sandbox.md` (rev 20, Intention 1 & 3): `AttachMount ... 在 RUNNING 或 PAUSED 态立即动态挂入沙箱命名空间` / `Stop ... 对 RUNNING/PAUSED 态，当 force=false 且 timeout > 0 ... 先将 Guest 内所有可写挂载点的 OS 页缓存脏页刷达持久化 Upper 并触发有序停机` / `Commit ... 在 RUNNING/PAUSED 态下先将 Guest 内目标挂载点的 OS 页缓存脏页刷达宿主机`
- `control.md` (rev 46, Intention 4): `沙箱处于 RUNNING 或 PAUSED 态期间由 control 自动持续续期其全部会话；当任意只读分支挂载会话在续期中观测到 LatestCommitID != ResolvedCommit 时，control 严格按单向下行顺序调用 sandbox.RefreshReadMount(sandboxID, mountPath, latestCommitID)`

## 根因
`Pause` 冻结客体前缺少统一的脏页刷清边界，且 `Commit`、`Stop`、`AttachMount`/`DetachMount` 与 `RefreshReadMount` 未围绕「PAUSED 态客体无法响应在线控制」这一物理边界进行一致性收口。

## Dismiss / Resolution Note

_None_
