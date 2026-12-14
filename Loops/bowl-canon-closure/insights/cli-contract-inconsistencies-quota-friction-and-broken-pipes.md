---
insight_key: cli-contract-inconsistencies-quota-friction-and-broken-pipes
title: CLI 管道与 JSON 契约不一致、卷配额必填摩擦及会话筛选缺失
priority: P2
altitude: Medium
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# CLI 管道与 JSON 契约不一致、卷配额必填摩擦及会话筛选缺失

## Summary

多个跨能力域 CLI 契约存在直接自相矛盾与高频摩擦：HP-MNT-4/13 推荐管道 bowl session ls -q | bowl umount --force - 因缺少 --kind 过滤在存在沙箱时必败；reset/evict/image tag 在 --json 下输出空 nil 破坏 JSON 契约，sandbox ls/secret ls/mounts 与模块类型存在结构漂移；volume create/extract 强制双配额无默认值与前置度量，且 extract --from <branch> 静默忽略未提交 Upper。

## Evidence & Citations

Happy-Paths/Mount-POSIX.md (Architecture/Happy-Paths/Mount-POSIX.md, rev 16): HP-MNT-1, HP-MNT-4, HP-MNT-8, HP-MNT-13;
Happy-Paths/Volumes-Storage.md (Architecture/Happy-Paths/Volumes-Storage.md, rev 3): HP-VOL-1, HP-VOL-2, HP-VOL-3, HP-VOL-4, HP-VOL-5, HP-VOL-7, HP-VOL-12;
Happy-Paths/Versioning-Git.md (Architecture/Happy-Paths/Versioning-Git.md, rev 8): HP-GIT-10;
Happy-Paths/OCI-Images.md (Architecture/Happy-Paths/OCI-Images.md, rev 3): HP-IMG-2, HP-IMG-5;
Happy-Paths/Multi-Volume-Sandbox.md (Architecture/Happy-Paths/Multi-Volume-Sandbox.md, rev 8): HP-SBX-14;
Happy-Paths/Network-Secrets.md (Architecture/Happy-Paths/Network-Secrets.md, rev 3): HP-NET-7;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 16): Global Surface, Intention 1..6.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **会话清理管道断裂与 `umount --force` 语义过载（HP-MNT-4, 13）**：运维或 Agent 执行 HP-MNT-4/13 文档推荐命令 `bowl session ls --volume ws -q | bowl umount --force -` 清理陈旧挂载会话时，因 `bowl session ls` 混排 `mount` 与 `sandbox` 会话且无 `--kind` 过滤，每条活跃沙箱会话均触发 `ErrSandboxRunning`（退出码 3）。同时强踢远端控制面会话被塞入本机 `bowl umount --force`：手误输入 `bowl umount /mnt/typo -f` 会回退调用 `ForceCloseSession("/mnt/typo")` 误报退出码 1 `ErrSessionNotFound` 而非退出码 2 `ErrMountNotFound`；且 `bowl umount` 静默卸载脏分支，不提示未提交数据已悬空于易失服务端内存。
2. **`--json` 空输出与跨文档结构漂移（HP-GIT-10, HP-VOL-7, HP-IMG-2, 5, HP-MNT-1, 8, HP-SBX-14, HP-NET-7）**：`bowl reset --json`、`bowl volume/image evict --json`、`bowl image tag --json` 在 `Bowl-CLI.md` 中返回 `nil`（stdout 为空，直接打断 `jq`/`json.loads`，并与 `evict` stdin 0 行返回 `[]` 矛盾）；`bowl sandbox ls` 返回裸数组 `[]SandboxInfo` 且无分页，其余 `ls` 均返回 `{items, nextCursor}`；HP-NET-7 将 `secret ls --json` 描述为裸列表 `[]` 与 `Bowl-CLI.md` 冲突；HP-MNT-1/8 断言 `MountAttachment` 顶层含 `origin: "dynamic"` 与 `mountPath`，但 `mount.md` 结构无 `Origin` 字段且 `MountPath` 嵌套在 `Spec` 内。
3. **卷配额必填摩擦、盲猜与恢复断点（HP-VOL-1..5, 12）**：`bowl volume create` 与 `extract` 强制同时传 `--max-bytes` 与 `--max-entries`（零默认值，与 `sandbox create` 自带默认资源背离），且 CLI 无层查询/子路径用量预估命令（后端已有 `git.MeasureLayers`/`layer.StatLayer`），逼迫用户盲猜试错；`volume extract --from main` 因底层仅接受不可变层 ID 静默丢弃 `main` 未提交改动且禁止提取 `/` 做整卷克隆；`volume quota` 局部更新采用客户端 `Get + Update` 存在并发覆盖竞争，且 `VolumeInfo` 缺少基底/历史/Upper 用量拆分导致撞配额后难以诊断恢复。

## 根因
CLI 全局约定（JSON 单一文档、分页包装、默认资源、管道主键）在不同 Intention 演进中未做统一收敛，且部分后端已有能力未透出至 CLI 入口。

## Dismiss / Resolution Note

Merged via /canon (incorporating human architectural decisions: added --kind mount|sandbox and --branch filters to bowl session ls, split dedicated bowl session kick (<sessionID>...|-) / HP-MNT-14 for control.ForceCloseSession, restored bowl umount to pure local mount path unmount with dirty-branch stderr reminder; enforced non-empty single-JSON output on bowl image tag -> ImageTagResult{manifestDigest,targetRef,platform}, added pagination envelope {items,nextCursor} to bowl sandbox ls, and aligned HP-NET-7 secret ls --json envelope; added default quotas across volume create/clone/extract/sandbox derived root and removed redundant --layers, upgraded UpdateVolumeQuota/UpdateQuota to server-atomic QuotaPatch, added BaseBytes/HistoryBytes/UpperBytes breakdown to RepoInfo/VolumeInfo + volume-scoped bowl volume du / HP-VOL-16 while explicitly omitting low-level layer inspect from CLI, added zero-copy bowl volume clone / HP-VOL-15, and clarified volume extract default --from, subpath='/' support, and dirty-branch stderr warning). Updated revisions: Root@rev46, Happy-Paths@rev11, Volumes&Storage@rev14, Mount&POSIX@rev24, OCI-Images@rev7, Network&Secrets@rev5, Bowl-CLI@rev42, control@rev46, volume@rev25, git@rev15, oci@rev10.
