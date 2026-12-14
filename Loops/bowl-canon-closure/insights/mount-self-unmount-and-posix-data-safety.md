---
insight_key: mount-self-unmount-and-posix-data-safety
title: 宿主机挂载失联静默写穿本机磁盘与 POSIX 写语义隐患
priority: P0
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# 宿主机挂载失联静默写穿本机磁盘与 POSIX 写语义隐患

## Summary

宿主机挂载在租约过期或服务端重启后立即自卸载，使原 MountPath 退化为普通可写本地目录，后续工作负载写入静默落入宿主机磁盘而非返回 EIO/ESTALE，且失败原因随 ERROR 挂载从 ListAttachments 中消失。同时，可写 mmap(MAP_SHARED) 与 v1 零刷脏 bowl commit 存在物理矛盾，open-unlinked 本地暂存会切断 nlink>1 硬链写入，祖先软链拦截破坏 macOS /tmp 路径，--subpath 原始软链会逃逸至宿主机文件系统。

## Evidence & Citations

Happy-Paths/Mount-POSIX.md (Architecture/Happy-Paths/Mount-POSIX.md rev 16): HP-MNT-1, HP-MNT-3, HP-MNT-5, HP-MNT-6, HP-MNT-7, HP-MNT-8;
Happy-Paths/Versioning-Git.md (Architecture/Happy-Paths/Versioning-Git.md rev 8): HP-GIT-1;
Client/mount.md (Architecture/Modules/Client/mount.md rev 20): Attach, ListAttachments, MOUNT-INV-1..3, POSIX Surface;
Server/control.md (Architecture/Modules/Server/control.md rev 24): SessionManager, GuardedVolumeOps.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **失联自卸载导致静默写穿本地磁盘（HP-MNT-1, 5, 8）**：开发者以 `--ttl 60s` 挂载 `/mnt/ws`，笔记本休眠 2 分钟或 Bowl 服务端重启后，`RenewSession` 返回 `ErrSessionExpired`/`ErrSessionNotFound`，`mount` 立即自卸载 `/mnt/ws`。此时 `/mnt/ws` 变回普通可写宿主目录，后续脚本或 Agent 写入 `/mnt/ws/output.json` 静默成功（退出码 0）并落在本机磁盘，重新执行 `bowl mount ws /mnt/ws` 又会遮蔽这些文件；而 `ListAttachments` 仅返回活跃挂载，导致 `MountAttachment.LastErr` 完全不可观测。
2. **可写 `mmap(MAP_SHARED)` 与零刷脏 `bowl commit` 物理矛盾（HP-MNT-5, HP-GIT-1）**：数据库或工具（如 SQLite/LMDB/编译器）通过 `MAP_SHARED` 修改页缓存时不会逐字节触发 syscall，而 v1 `bowl commit` 明确跳过客户端刷脏，导致提交静默封口陈旧字节；同时 `fsync`/`fdatasync` 返回 0 却在服务端重启后静默丢失全部未提交 Upper。
3. **硬链断裂、macOS `/tmp` 不可挂载、子路径软链逃逸与非 root 权限未定义（HP-MNT-1, 3, 6, 7）**：对 `nlink > 1` 的已打开硬链文件执行 `unlink` 后转入本机非持久暂存（0 回写 `control`），静默切断剩余硬链的数据更新；`Attach` 拒绝路径中任意软链导致 macOS `/tmp -> /private/tmp` 与 Linux `/var/run -> /run` 下的挂载直接报 `ErrMountPathInvalid`；`--subpath` 挂载中原始软链 `../config.yaml` 由宿主内核解析逃逸至宿主文件系统；非 root 宿主用户挂载 UID-0 OCI 卷的 DAC UID/GID 映射缺失；`mount.md` 声称 `removexattr` 返回 `ENODATA` 与 `layer.md` 幂等返回 `nil` 冲突。

## 根因
`MOUNT-INV-1` 将“失联止写”与“立即摘除 OS 挂载点”绑定且 `ListAttachments` 丢弃 `ERROR` 记录；v1 sync 契约忽视了 `MAP_SHARED` 脏页回写机制与硬链 `nlink > 1` 语义；`MountPath` 校验与原始软链透传未区分安全边界与宿主机标准符号链接目录。

## Dismiss / Resolution Note

Merged via /canon (incorporating 3-round user decisions: no global client mount daemon, Session All in SQLite ControlStore, fail-closed STALE + online umount + empty mount dir, persistent Upper across server restart + client fsync boundary + BeginCommitFlush/EndCommitFlush + Sandbox Guest syncfs, nlink==0 open-unlinked, parent-dir canonicalization + no-symlink final dir, unified client-mount symlink escape protection + dynamic relative rewrite, --uid-map caller|preserve, RemoveXattr->ErrXattrNotFound/ENODATA). Updated revisions: Root@rev38, Mount&POSIX@rev17, Versioning(Git)@rev15, Multi-Volume-Sandbox@rev9, Bowl-CLI@rev17, mount@rev21, control@rev25, sandbox@rev7, volume@rev9, git@rev7, layer@rev14, Tech-Stack@rev31.
