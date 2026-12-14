---
solution_key: mount-self-unmount-and-posix-data-safety__opt1
insight_key: mount-self-unmount-and-posix-data-safety
title: 失联进入 Fail-Closed 失效态 + 预提交页缓存同步 + 完整 POSIX 边界修复
option_rank: 1
value: High
scope: Large
risk: Medium
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Mount-POSIX.md
---

# 失联进入 Fail-Closed 失效态 + 预提交页缓存同步 + 完整 POSIX 边界修复

## Summary & Tradeoffs

推荐方案：彻底堵住失联写穿本机磁盘、MAP_SHARED 脏页漏提交与硬链断裂三大 P0 隐患，同时修复 macOS /tmp 挂载、子路径软链安全与非 root UID 映射。改动横跨 Mount & POSIX Happy Path 与 mount/Bowl CLI/control 契约，但保持 v1 同步直通心智模型完整且 0 实现栈泄漏。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，不引入新模块依赖边）

### 目标 Architecture 文档
- `Mount & POSIX` (Architecture/Happy-Paths/Mount-POSIX.md)
- `Versioning (Git)` (Architecture/Happy-Paths/Versioning-Git.md)
- `mount` (Architecture/Modules/Client/mount.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `layer` (Architecture/Modules/Server/layer.md)

## 具体契约修订清单
1. **失联 Fail-Closed 挂留态（防静默写穿本地磁盘）**：
   - 修订 `mount.md` `MOUNT-INV-1` 与 `HP-MNT-1/8`：命中 `ErrSessionExpired`/`ErrSessionNotFound` 后，不再自动摘除 OS 挂载点，而是将挂载点原地转入只报错的 `STALE`（或 `ERROR`）隔离态——所有读写与创建调用稳定返回 `EIO`/`ESTALE`，彻底阻断静默写穿宿主本地目录；仅在用户显式 `bowl umount [-f]` 或 `bowl mount --reconnect` 时摘除或重连。
   - 修订 `mount.ListAttachments` 与 `HP-MNT-8`：默认包含 `STALE`/`ERROR` 状态挂点并透出 `LastErr`（同步支持 `bowl mounts --state active|stale|all`）。
2. **`MAP_SHARED` 提交一致性与 `fsync` 契约透明化**：
   - 在 `mount.MountCoherency` 增加 `Sync(target string) error`，将可写挂载 OS 页缓存中 `MAP_SHARED` 脏页刷至 `control`；修订 `HP-GIT-1/2` 与 `Bowl-CLI.md`，本地写挂载 `bowl commit` 先调用 `mount.Sync(mountID)` 再提交，消除脏页静默漏提。
   - 在 `HP-MNT-5` 与 `mount.md` 显式声明 `fsync`/`fdatasync` 仅保障到达服务端当前易失 Upper（跨服务端重启持久化边界为 `bowl commit`）。
3. **安全路径、硬链、子路径软链与非 root UID 映射**：
   - 修订 `mount.Attach` 与 `HP-MNT-1/3`：对 `MountPath` 先规范化父目录（允许 macOS `/tmp -> /private/tmp`、Linux `/var/run -> /run` 等标准祖先符号链接），仅严格拒绝末级挂载点为符号链接，消除误杀。
   - 修订 `HP-MNT-7` 与 `mount.md` `MOUNT-INV-2`：仅当已打开文件 `nlink == 0`（真正孤儿）时才转入本机非持久暂存区；`nlink >= 1`（硬链解链其中一条路径）继续通过剩余 inode 同步写回 `control` 并进入 `Commit`。
   - 修订 `HP-MNT-3` 与 `mount.md`：在 `--subpath` 挂载中明确相对/绝对软链越出子路径钳位时的安全边界（返回 `EACCES`/`ELOOP` 或限定仅在卷视图内解析，严禁逃逸至宿主文件系统）。
   - 在 `bowl mount` 新增 `--uid-map caller|preserve`（默认 `caller`，将卷内文件属主映射为当前非 root 宿主调用者 UID/GID 以兼容 UID-0 OCI 卷），并统一 `layer.RemoveXattr` 缺失属性返回 `ErrXattrNotFound` -> `ENODATA`。

## Delivery Notes

Merged via /canon (incorporating 3-round user decisions: no global client mount daemon, Session All in SQLite ControlStore, fail-closed STALE + online umount + empty mount dir, persistent Upper across server restart + client fsync boundary + BeginCommitFlush/EndCommitFlush + Sandbox Guest syncfs, nlink==0 open-unlinked, parent-dir canonicalization + no-symlink final dir, unified client-mount symlink escape protection + dynamic relative rewrite, --uid-map caller|preserve, RemoveXattr->ErrXattrNotFound/ENODATA). Updated revisions: Root@rev38, Mount&POSIX@rev17, Versioning(Git)@rev15, Multi-Volume-Sandbox@rev9, Bowl-CLI@rev17, mount@rev21, control@rev25, sandbox@rev7, volume@rev9, git@rev7, layer@rev14, Tech-Stack@rev31.
