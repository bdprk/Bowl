---
insight_key: mount-stale-split-brain-and-recovery-deadlock
title: 宿主机挂载失联脑裂、恢复死锁与多硬链回写契约断层
priority: P1
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261213-163800
---

# 宿主机挂载失联脑裂、恢复死锁与多硬链回写契约断层

## Summary

客户端采用无中心缓存的持久化会话与 Fail-Closed STALE 机制后，暴露出四类高影响断层：崩溃/重启后遗留的永久 STALE 会话令 ENOTCONN 自动恢复撞上 ErrMountPathInUse 而 umount 报 ErrMountNotFound 形成恢复死锁，且 bowl session kick 直接置 CLOSED 导致本机仍挂载报错的 STALE 目录从 bowl mounts 隐身；同时 Bowl-CLI.md 仍保留与 HP-MNT-4 直接冲突的 umount -f 强踢回退规则并遗漏 session kick 规范、HP-MNT-7 承诺的 nlink>=1 多硬链解链回写在纯路径 control 接口上物理不可实现、bowl mount -q 输出无任何下游命令接收的僵尸 mountID 且可选 -b/--ttl 缺默认值、HP-MNT-9 在 lstat 层拦截越界软链导致无法查看或删除。

## Evidence & Citations

Happy-Paths/Mount-POSIX.md (Architecture/Happy-Paths/Mount-POSIX.md, revision_id: 24): HP-MNT-1, HP-MNT-2, HP-MNT-3, HP-MNT-4, HP-MNT-7, HP-MNT-8, HP-MNT-9, HP-MNT-14;
Client/mount.md (Architecture/Modules/Client/mount.md, revision_id: 23): MountAttachment, Attach, Detach, MOUNT-INV-1, MOUNT-INV-2, Native OS POSIX Surface;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, revision_id: 42): Global Surface (-q, 变参批量清单), Intention 4;
Server/control.md (Architecture/Modules/Server/control.md, revision_id: 46): SessionInfo, OpenWriteSession, OpenReadSession, ForceCloseSession, ListSessions, ResolveClientMount, GuardedVolumeOps;
Server/volume.md (Architecture/Modules/Server/volume.md, revision_id: 25): VolumeTree;
Server/git.md (Architecture/Modules/Server/git.md, revision_id: 15): TreeWriter;
Server/layer.md (Architecture/Modules/Server/layer.md, revision_id: 16): UpperSession.

## Investigation Report

## 问题陈述与真实用户/Agent 失败场景

1. **永久 `STALE` 会话引发 `ENOTCONN` 恢复死锁与 `session kick` 挂点隐身脑裂（HP-MNT-1, 2, 3, 4, 8, 14）**：
   - **恢复死锁**：`HP-MNT-1` 与 `mount.Attach` 承诺对前次挂点进程异常退出残留的 `ENOTCONN` 挂点自动清理后重新挂载；但 `control.OpenWriteSession` / `OpenReadSession` 规定“同客户端同 MountPath 已有未关闭挂点时返回 `ErrMountPathInUse`”，且租约过期或服务端重启后会话永久停留在 `STALE`（“历史记录留存不做额外定时清理”）。客户端崩溃或重启后用户执行 `bowl mount ws /mnt/ws`，`Attach` 先清掉了 `ENOTCONN` 挂点，随即被 `control` 拒返 `ErrMountPathInUse`；用户转而执行 `bowl umount /mnt/ws [-f]`，因本机已无任何挂载点而返回退出码 2 `ErrMountNotFound`，陷入 `mount`/`umount` 双向死锁，只能手工翻查 `bowl session ls` 再 `bowl session kick`。
   - **强踢隐身脑裂**：运维或 Agent 执行 `bowl session kick <sessID>`（`HP-MNT-14`）后，`control.ForceCloseSession` 立即将该会话标为 `CLOSED`；但客户端独立挂点进程遵守 `MOUNT-INV-1` 绝不自卸载，原地切入 Fail-Closed `STALE` 态并继续占用 OS 目录返回 `EIO`/`ESTALE`。由于客户端零本地缓存且 `bowl mounts`（`HP-MNT-8`）与 `ResolveClientMount` 仅查询服务端 `ACTIVE + STALE` 会话，仍被占用报错的 `/mnt/ws` 从 `bowl mounts` 彻底消失（打断 `bowl mounts -q | bowl umount -` 清理管道），`bowl -C /mnt/ws status` 亦误报 `ErrMountNotFound`；且 `ForceCloseSession` 未声明对已 `CLOSED` 会话幂等，危及后续 `bowl umount /mnt/ws -f` 清理。

2. **纯路径后端接口导致 `nlink >= 1` 多硬链 `open-unlinked` 写回契约物理不可实现（HP-MNT-7）**：
   - `HP-MNT-7` 与 `mount.md`（`MOUNT-INV-2`）承诺：已打开文件被 `unlink` 后若 `nlink >= 1`（仍有存活硬链接），既得 fd 的后续写入继续同步回写 `control` 更新共享 inode 并正常进入 `Commit`。
   - 然而 `control.GuardedVolumeOps`、`volume.VolumeTree`、`git.TreeWriter` 与 `layer.UpperSession` 的全部读写/截断/属性修改原语均严格按 `path string` 寻址，零按 `inode` 或句柄寻址接口。当文件在挂载前已存在硬链（如 OCI 基础镜像或历史提交中的 `/a.txt` 与 `/dir/b.txt`）且挂载期未访问过 `/dir/b.txt`，或剩余硬链位于 `--subpath` 之外时，打开 `/a.txt` 后执行 `unlink("/a.txt")` 导致原路径返回 `ErrPathNotFound`，`mount` 既不知道 `/dir/b.txt` 也无法通过 `control` 按 inode 回写。

3. **`Bowl-CLI.md` 与 `HP-MNT-4` / `HP-MNT-14` 直接自相矛盾（HP-MNT-4, 14）**：
   - `Mount-POSIX.md`（`HP-MNT-4`）明确规定 `bowl umount [-f]` 仅面向本机挂载路径，拼错路径即使带 `-f` 也固定返回退出码 2 `ErrMountNotFound`（绝不回退强踢远端会话），强踢统一交由 `HP-MNT-14` `bowl session kick`。
   - 但 `Bowl-CLI.md`（rev 42）Intention 4 规则段落仍保留旧契约：“当 `-f/--force` 指向非本客户端或孤立 `sessionID` 时调用 `control.ForceCloseSession` 强踢（对 sandbox 会话返回 `ErrSandboxRunning` 退出码 3）”，且 Intention 4 规则段与 Global Surface 变参批量清单均完全遗漏 `bowl session kick`。

4. **`bowl mount -q` 输出死胡同僵尸 `mountID` 且可选标志缺默认值（HP-MNT-1, 2, 3）**：
   - `bowl mount -q` 输出 `MountAttachment.MountID`，但全 Canon 无任何命令或模块接口接受 `mountID`（`umount`/`Detach`/`Switch`/`BeginCommitFlush`/`Invalidate` 全取 `mountPath`，`session kick`/`control.*` 全取 `sessionID`），且 `bowl mounts` 返回的 `[]SessionInfo` 根本没有 `mountID` 字段，导致 `M=$(bowl mount ws /mnt/ws -q)` 成为死胡同。
   - `Bowl-CLI.md` 语法将 `[-b|--branch B | --commit C]` 与 `[--ttl D]` 标为可选，但全部文档均未定义省略时的默认值，而 `control.OpenWriteSession`/`OpenReadSession` 强制校验有效分支与 `ttl > 0`（否则报 `ErrInvalidInput`）。

5. **`lstat` 层拦截越界软链破坏 `ls -la` / `stat` / `rm`（HP-MNT-9）**：
   - `HP-MNT-9` 与 `mount.md` 允许 `symlink` 原样写入目标字符串，却将越界软链 `EACCES`/`ELOOP` 拦截扩大至 POSIX `lstat`（而 `lstat` 并不跟随也不返回软链目标），导致卷内一旦存在越界软链，用户连 `ls -la`、`stat` 与依赖 `lstat` 的 `rm` 删除都无法执行。

## 根因

1. 移除客户端中心挂载守护进程改为 `Session All in ControlStore` 后，服务端 `SessionState` 将“服务端锁/租约态”与“客户端 OS 挂点占用态”混为一谈，导致 `STALE` 既锁死重挂、强踢转 `CLOSED` 又抹除本机存活 `STALE` 挂点观测，并遗留了无消费者的僵尸 `mountID`。
2. `MOUNT-INV-2` 上收 `nlink >= 1` 硬链语义与 `lstat` 软链规则时未与下层纯路径 `control` 接口及 POSIX `lstat`/`readlink` 边界对齐；拆分 `bowl session kick` 时 `Bowl-CLI.md` 未完成全段同步。

## 关键原文引证

- `Mount & POSIX` (rev 24, `HP-MNT-1` / `HP-MNT-4` / `HP-MNT-7` / `HP-MNT-9`): `若残留前次异常退出的陈旧失效挂载点 ENOTCONN 则先自动清理`；`拼错本机挂载路径时即使携带 -f 也固定返回退出码 2 ErrMountNotFound（绝不回退强踢远端会话）`；`若文件存在多条硬链接（解链后 nlink>=1），则既得 fd 写入继续同步回写 control 更新剩余硬链接并正常进入后续 Commit`；`lstat 不跟随末级软链，界内绝对软链动态转相对路径、越界软链拦截 EACCES/ELOOP`。
- `control` (rev 46, Intention 1 & 2): `同客户端同 MountPath 已有未关闭挂点时返回 ErrMountPathInUse`；`ForceCloseSession 仅允许强踢 Kind=="mount" 的 ACTIVE/STALE 会话并标为 CLOSED（记录 LastErr="force closed"）`；`ListSessions 按 SessionFilter 过滤（默认返回 ACTIVE 与 STALE，IncludeClosed=true 包含历史 CLOSED 记录）`；`WriteFile(sessionID, path string, offset uint64, payload []byte)`（全套读写均仅接受 `path string`）。
- `Bowl CLI` (rev 42, Global Surface & Intention 4): `-q/--quiet: ... mount -> mountID`；`bowl mount <volumeID> <mountPath> [-b|--branch B | --commit C] [--subpath P] [--ro] [--uid-map caller|preserve] [--ttl D]`；`当 -f/--force 指向非本客户端或孤立 sessionID 时调用 control.ForceCloseSession 强踢（对 sandbox 会话返回 ErrSandboxRunning 退出码 3）`。

## Dismiss / Resolution Note

Merged via /canon (human-approved Option 1: STALE=lock-released/local-mount-pending with ForceCloseSession(mount)->STALE(force closed), OpenWriteSession/OpenReadSession auto-archiving stale same-path sessions, Detach->CloseSession cleaning local mounts and server STALE ghosts; symmetric StatInode/ReadInode/WriteInode/TruncateInode/SetAttrInode across layer/git/volume/control for nlink>=1 open-unlinked writeback; removed MountID with mount -q->mountPath, added -b DefaultBranch & --ttl 60s defaults, removed stale umount -f kick fallback & documented bowl session kick, narrowed escaping symlink EACCES/ELOOP out of lstat to readlink/path resolution). Updated revisions: Mount&POSIX@rev32, mount@rev29, Bowl-CLI@rev45, control@rev58, volume@rev35, git@rev22, layer@rev20.
