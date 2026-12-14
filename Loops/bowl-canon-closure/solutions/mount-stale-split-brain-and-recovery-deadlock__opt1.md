---
solution_key: mount-stale-split-brain-and-recovery-deadlock__opt1
insight_key: mount-stale-split-brain-and-recovery-deadlock
title: 修通挂载 STALE 恢复与强踢可见性、补齐 Inode 写回及 CLI 对齐
option_rank: 1
value: High
scope: Large
risk: Medium
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/Mount-POSIX.md
---

# 修通挂载 STALE 恢复与强踢可见性、补齐 Inode 写回及 CLI 对齐

## Summary & Tradeoffs

推荐方案：从架构根部打通全链路契约——服务端区分“锁已释放但挂点待清理（STALE）”与“挂点已卸载（CLOSED）”，允许重挂自动覆盖同路径旧 STALE 并让强踢挂点在 bowl mounts 中持续可见；在 layer/git/volume/control 四层补齐基于稳定 Inode 的读写原语兑现 nlink>=1 多硬链解链写回；同步对齐 Bowl-CLI.md、将 mount -q 收口为 mountPath 并补全默认值与 lstat 边界。虽然涉及四层接口扩展（Scope: Large），但零语义妥协且彻底关闭全部 8 条受损 Mount HP。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，不新增模块依赖边，严格保持现有 DAG 与三层隔离）

### 目标 Architecture 文档（附当前快照 revision_id）
- `Happy-Paths/Mount-POSIX.md` (Architecture/Happy-Paths/Mount-POSIX.md, rev 24)
- `Client/mount.md` (Architecture/Modules/Client/mount.md, rev 23)
- `Client/Bowl-CLI.md` (Architecture/Modules/Client/Bowl-CLI.md, rev 42)
- `Server/control.md` (Architecture/Modules/Server/control.md, rev 46)
- `Server/volume.md` (Architecture/Modules/Server/volume.md, rev 25)
- `Server/git.md` (Architecture/Modules/Server/git.md, rev 15)
- `Server/layer.md` (Architecture/Modules/Server/layer.md, rev 16)

## 逐文档精确修订清单

### 1. `Server/control.md` (rev 46) — 消除 STALE 恢复死锁与强踢隐身、补齐 Inode 写回接口
- **Intention 1 (`OpenWriteSession` / `OpenReadSession`)**：将 `ErrMountPathInUse` 严格限定为“同 `(ClientID, MountPath)` 存在未过期 `ACTIVE` 会话”；若同 `(ClientID, MountPath)` 仅遗留 `STALE` 会话（含租约过期、服务端重启或强踢残留），在创建新 `ACTIVE` 会话的同一事务内自动将旧 `STALE` 记录归档为 `CLOSED`（`LastErr` 保留原值或追加 `"replaced by re-attach"`），使客户端清理 `ENOTCONN` 或重启后可直接重挂。
- **Intention 1 (`ForceCloseSession` / `CloseSession`)**：
  - `ForceCloseSession` 强踢 `Kind=="mount"` 的 `ACTIVE` 会话时立即释放分支写锁并拒绝后续读写/续期，状态置为 **`STALE`**（`LastErr="force closed"`）而非 `CLOSED`，确保本机仍处于 Fail-Closed 占用的挂点继续在 `bowl mounts` 默认视图与 `ResolveClientMount` 中可见；若目标已为 `STALE`（且 `LastErr=="force closed"`）或 `CLOSED` 则幂等返回 `nil`。
  - 明确 `CloseSession` 对已 `CLOSED` 会话幂等返回 `nil`；补充供 `mount.Detach` 清理“本地已无挂点但服务端同 `(ClientID, MountPath)` 仍存 `STALE` 幽灵记录”的场景可经 `ResolveClientMount` 定位并调用 `CloseSession` 归档为 `CLOSED`。
- **Intention 2 (`GuardedVolumeOps`)**：在既有路径接口外增设基于 `FileAttr.Inode` 的守卫原语：`StatInode(sessionID string, inode uint64) (FileAttr, error)`、`ReadInode(sessionID string, inode, offset, length uint64) ([]byte, bool, error)`、`WriteInode(sessionID string, inode, offset uint64, payload []byte) (written, newSize uint64, err error)`、`TruncateInode(sessionID string, inode, size uint64) error`、`SetAttrInode(sessionID string, inode uint64, patch SetAttrPatch) error`，委托下层按稳定 inode 读写（写操作校验活跃写会话，路径不在当前 `--subpath` 内但句柄由本会话合法打开时仍受目标卷配额门控）。

### 2. `Server/layer.md` (rev 16) / `Server/git.md` (rev 15) / `Server/volume.md` (rev 25) — 透传稳定 Inode 读写原语
- 复用 `LAYER-INV-2` 已承诺的“单视图内全局唯一且跨 `SealUpper`/`StackLayers` 稳定的 `Inode`”契约，在 `layer.TreeReader` / `layer.UpperSession`、`git.TreeReader` / `git.TreeWriter`、`volume.VolumeTree` 对称暴露 `StatInode`、`ReadInode`、`WriteInode`、`TruncateInode`、`SetAttrInode`（若目标 inode 在视图中 `nlink == 0` 或不存在返回 `ErrPathNotFound`；`volume` 对写原语执行同等的原子卷级配额门控）。

### 3. `Client/mount.md` (rev 23) — 清理僵尸 `MountID`、对齐 `Detach`/`open-unlinked`/`lstat` 边界
- **Shared Core Types**：从 `MountAttachment` 移除无任何下游引用的 `MountID` 字段，以 `SessionID` 与规范化 `Spec.MountPath` 为唯一标识；在 `MountSpec` 明确 `Ref` 为空默认卷 `DefaultBranch`、`LeaseTTL <= 0` 默认 `60s`。
- **Intention 1 (`Attach` / `Detach`)**：
  - `Attach` 在清理残留 `ENOTCONN` 挂点并校验空目录后调用 `control.OpenWriteSession`/`OpenReadSession`，由服务端自动归档同路径旧 `STALE` 记录；若本机发现 `/mnt/ws` 仍为存活本地 `STALE` 挂点进程占用则返回 `ErrMountPathInUse` 并提示先 `bowl umount`。
  - `Detach` 统一按规范化 `mountPath` 定位：存在本地挂点（`ACTIVE`/`STALE`/`ENOTCONN`）时摘除 OS 挂点、终止挂点进程并调用 `control.CloseSession`（`force=true` 同步先强摘 OS 挂点再调 `CloseSession` 标为 `CLOSED`）；若本机无挂点但服务端 `ResolveClientMount` 命中同路径 `STALE` 幽灵记录，直接调用 `control.CloseSession` 归档为 `CLOSED` 返回成功；两者皆无才返回 `ErrMountNotFound`（退出码 2）。从 `Detach` 错误列表移除不属于本机卸载的 `ErrSandboxRunning`。
- **Intention 3 (`Native OS POSIX Surface`)**：
  - `open-unlinked`：明确当已打开路径被 `unlink`/`rename` 覆盖且 `nlink >= 1` 时，后续读写/截断/属性修改经 `control.*Inode(sessionID, inode, ...)` 同步回写共享 inode。
  - `stat / lstat`：明确 `lstat` 仅返回 `S_IFLNK` 元数据而不跟随或拒绝越界软链（保障 `ls -la`、`stat`、`rm` 正常执行）；越界软链 `EACCES`/`ELOOP` 拦截严格收口至 `readlink` 与路径解析。

### 4. `Client/Bowl-CLI.md` (rev 42) — 消除 `umount -f` 矛盾、补齐 `session kick` 与默认值
- **Global Surface**：
  - `-q/--quiet` 将 `mount -> mountID` 修订为 `mount -> mountPath`（规范化挂载路径，与 `bowl mounts -q` 及 `bowl umount -` 100% 管道对称）。
  - 在 `变参批量与 stdin - 契约` 适用命令清单补入 `session kick`。
- **Intention 4 (`Mount & Session Commands`)**：
  - `bowl mount` 规则补齐默认值：省略 `-b/--branch` 且未传 `--commit` 时默认取目标卷 `DefaultBranch`；省略 `--ttl` 时默认 `60s`。
  - 删除 `bowl umount` 规则段中陈旧的“当 `-f/--force` 指向非本客户端或孤立 `sessionID` 时调用 `control.ForceCloseSession` 强踢”条款，明确 `bowl umount [-f]` 仅面向本机挂载路径，拼错路径固定返回退出码 2 `ErrMountNotFound`。
  - 补齐 `bowl session kick (<sessionID>... | -)` 完整规则段：按变参/stdin `-` 逐项调用 `control.ForceCloseSession(sessionID)` 返回 `[]BatchResult`，释放 `mount` 会话写锁并将其标为 `STALE`（`LastErr="force closed"`）供原客户端在 `bowl mounts` 观测与 `bowl umount` 清理；对 `sandbox` 会话返回 `ErrSandboxRunning`（退出码 3）。

### 5. `Happy-Paths/Mount-POSIX.md` (rev 24) — 对齐 E2E 断言
- `HP-MNT-1, 2, 3`：`Then` 将 `-q` 断言更新为输出规范化 `spec.mountPath`、移除 `mountID` 字段断言，并注明省略 `-b`/`--ttl` 的默认值与 `ENOTCONN`/旧 `STALE` 自动接管恢复路径。
- `HP-MNT-4`：`Top-Down Flow` 中模式 B 统一经 `mount.Detach("/mnt/ws-stale", true)` -> `control.CloseSession(sess-stale)` 归档 `CLOSED`。
- `HP-MNT-7`：`Top-Down Flow` 补充 `nlink >= 1` 场景调用 `control.WriteInode`/`ReadInode` 更新共享 inode 的路径。
- `HP-MNT-9`：将 `Expected Outcome` 修正为 `lstat 不跟随末级软链且对越界软链仍正常返回 S_IFLNK 元数据（越界拦截 EACCES/ELOOP 仅作用于 readlink 与路径解析）`。
- `HP-MNT-14`：`Expected Outcome` 更新为目标 `mount` 会话转为 `STALE`（`LastErr="force closed"`）并立即释放写锁，原客户端仍可在 `bowl mounts` 观测并经 `bowl umount` 归档为 `CLOSED`。

## Delivery Notes

Merged via /canon (human-approved Option 1: STALE=lock-released/local-mount-pending with ForceCloseSession(mount)->STALE(force closed), OpenWriteSession/OpenReadSession auto-archiving stale same-path sessions, Detach->CloseSession cleaning local mounts and server STALE ghosts; symmetric StatInode/ReadInode/WriteInode/TruncateInode/SetAttrInode across layer/git/volume/control for nlink>=1 open-unlinked writeback; removed MountID with mount -q->mountPath, added -b DefaultBranch & --ttl 60s defaults, removed stale umount -f kick fallback & documented bowl session kick, narrowed escaping symlink EACCES/ELOOP out of lstat to readlink/path resolution). Updated revisions: Mount&POSIX@rev32, mount@rev29, Bowl-CLI@rev45, control@rev58, volume@rev35, git@rev22, layer@rev20.
