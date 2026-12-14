---
solution_key: mount-self-unmount-and-posix-data-safety__opt2
insight_key: mount-self-unmount-and-posix-data-safety
title: 最小范围止损：Fail-Closed 挂留 + v1 显式拒接可写 MAP_SHARED
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/Mount-POSIX.md
---

# 最小范围止损：Fail-Closed 挂留 + v1 显式拒接可写 MAP_SHARED

## Summary & Tradeoffs

低风险精简方案：保留 v1 零刷脏提交架构，通过显式拒绝 PROT_WRITE|MAP_SHARED（返回 EOPNOTSUPP，延至 v2 writeback）消除物理矛盾，并聚焦修复失联 Fail-Closed 挂留、祖先软链允许与硬链 nlink>1 保护。缺点是依赖可写 MAP_SHARED 的工具（如部分数据库/LMDB）在 v1 挂载盘上不可用。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Mount & POSIX` (Architecture/Happy-Paths/Mount-POSIX.md)
- `mount` (Architecture/Modules/Client/mount.md)

## 具体契约修订清单
1. **Fail-Closed 挂留**：会话失联后保持挂载点返回 `EIO`/`ESTALE` 不自卸载，并在 `ListAttachments` 保留 `STALE`/`ERROR` 记录及 `LastErr`。
2. **v1 明确拒接可写 `MAP_SHARED`**：在 `HP-MNT-5` 与 `mount.md` 规定 v1 `sync` 模式支持只读与 `MAP_PRIVATE`，对 `PROT_WRITE|MAP_SHARED` 返回 `EOPNOTSUPP`（延至 v2 `writeback` 统一支持），维持 `bowl commit` 零客户端刷脏的简洁契约。
3. **安全与正确性底线**：`MountPath` 仅校验末级非软链（兼容 macOS `/tmp`）；`open-unlinked` 仅对 `nlink == 0` 启用本地暂存；声明 `removexattr` 缺失属性统一返回 `ENODATA`。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1 + 3-round architectural decisions) merged via /canon.
