# Bowl — Architecture Canon

> **North Star Target Architecture Spec (READ-ONLY)** — 定义 Bowl 目标产品能力、原子 Happy Paths（E2E 验收契约）与模块边界，而非当前代码现状。请先阅读第 2 节（[Happy Paths](./Happy-Paths/README.md)）了解自顶向下的预期行为，再按需查阅第 4 节分组模块地图中的目标模块文档：**Active** 视为 Type 0 锁定外部契约，**Draft** 为非约束性草案。已锁定的 Tier A 存储与技术栈选型见独立隔离页 [Tech Stack](./Tech-Stack.md)（不污染模块黑盒契约）。仅通过 **/canon** 编辑。

## 1. 产品目标与核心原则

- **产品目标**: 面向单机开发与 Agent 工作负载的统一版本化存储与多卷沙箱平台——以 OCI 镜像与逻辑卷为统一底座，通过同步 POSIX 挂载、Git 风格分支提交与 OS 级隔离运行，实现本地热写同步解耦、确定性版本演进与不停机热提交。
- **深模块边界与严格 DAG**: 模块间严格遵循第 4 节单向公开接口依赖（零环），内部实现重构不影响外部 Happy Paths 与已锁定模块契约。
- **不可变提交边界与 Happy-Path 优先**: Commit 是不可变版本快照与远端同步边界（已封口对象、层与受保护历史绝不篡改或误回收；未提交工作区跨服务端进程重启完整保留，服务端整机硬断电持久性以显式 Commit 为准）；原子 Happy Paths 定义预期 E2E 行为，常规边缘缺陷在模块边界内直接修复。

## 2. 核心能力与 Happy Path 地图

*用户与外部编排 Agent 可通过 Bowl 完成以下 6 大能力域的全部 63 个 CLI 原子操作与 11 项 OS POSIX 挂载契约（总索引见 *[*Happy Paths*](./Happy-Paths/README.md)*）：*

| **能力域** | **原子操作数** | **Happy Path 规范与核心用户能力** | **承接主模块** |
| --- | --- | --- | --- |
| **Versioning (Git)** | 12 CLI ops | [Versioning (Git)](./Happy-Paths/Versioning-Git.md)（HP-GIT-1..16，HP-GIT-3 已废弃）— 宿主机就近/外部沙箱热提交、原地切分支/合并/回滚、分叉、内容差异与直读、整卷/子路径合并及历史/Reflog 回溯 | Bowl CLI, mount, control, sandbox, volume, git, layer, object-store |
| **Volumes & Storage** | 14 CLI ops | [Volumes & Storage](./Happy-Paths/Volumes-Storage.md)（HP-VOL-1..16）— 镜像/层/空卷创建、零拷贝克隆、用量预估、默认与原子配额、子路径提取、批量异步同步与持久化批次查询、热层保护清缓存与协调 GC | Bowl CLI, control, volume, git, oci, layer, object-store |
| **OCI Images** | 9 CLI ops | [OCI Images](./Happy-Paths/OCI-Images.md)（HP-IMG-1..10，HP-IMG-3 已废弃）— 公开镜像拉取校验、客体默认平台解析、过滤列举与摘要/标签统一管理、受保护移除、冷热同步、热层保护清缓存与回收 | Bowl CLI, control, oci, layer, object-store |
| **Mount & POSIX** | 16 ops（5 CLI + 11 POSIX） | [Mount & POSIX](./Happy-Paths/Mount-POSIX.md)（HP-MNT-1..14）— 宿主机 sync 挂载启停与列举、全局会话筛选与强踢、全同步 POSIX 读写与显式分支头快照收敛 | Bowl CLI, mount, control, volume, git, layer, object-store |
| **Multi-Volume Sandbox** | 17 CLI ops | [Multi-Volume Sandbox](./Happy-Paths/Multi-Volume-Sandbox.md)（HP-SBX-1..22，HP-SBX-3/5 已废弃）— 零拷贝派生并行根卷与纯保活 Guest 多卷沙箱启停/一步 run、外部动态热挂载/卸载、流式执行与后台托管、流式拷贝与热/离线提交 | Bowl CLI, control, sandbox, egress, volume, git, layer, object-store |
| **Network & Secrets** | 6 CLI ops + Egress 契约 | [Network & Secrets](./Happy-Paths/Network-Secrets.md)（HP-NET-1..9）— 宿主机凭证目录、不可绕过 L7 安全代理、策略运行期热重载、流式 SSE 零暴露凭证替换、合并瞬态 CA、Passthrough 与脱敏审计 | Bowl CLI, control, sandbox, egress, volume |

## 3. 系统拓扑图（Compiled View）

> **由第 4 节（分组模块地图）自动编译生成** — 请勿将下方 Excalidraw 画板作为权威源手动维护；当第 4 节变更时请通过 **/canon** 同步更新 Excalidraw 与导出图。

[Excalidraw: Bowl — System Topology](https://app.excalidraw.com/s/9MlNAXntr8I/A3wURZOStOl)

![https://app.excalidraw.com/s/9MlNAXntr8I/A3wURZOStOl](./assets/topology.png)

## 4. 分组模块地图（Grouped Module Map）

*按自顶向下调用层级分组（Client 入口 -> Server 控制与编排 -> Server 网络、版本、镜像与存储底座）；本节 Depends On 为全局唯一权威依赖边表，本地目录对应 `Modules/Client/` 与 `Modules/Server/` 两个分组。*

### Client（入口与挂载层）

| **Module** | **Summary** | **Depends On** | **State** |
| --- | --- | --- | --- |
| [Bowl CLI](./Modules/Client/Bowl-CLI.md) | 宿主机侧面向人类与编排 Agent 的命令行入口 | control（控制面 API、持久化挂载/会话与 cwd 解析）、mount（客户端独立挂点启停、预提交刷脏停顿与缓存失效） | **Draft** |
| [mount](./Modules/Client/mount.md) | 客户端每挂点独立 POSIX 同步挂载进程 | control（会话租约、分支头快照确认与守卫读写） | **Draft** |

### Server（控制与编排层）

| **Module** | **Summary** | **Depends On** | **State** |
| --- | --- | --- | --- |
| [control](./Modules/Server/control.md) | 单机中控：会话租约、沙箱编排、凭证目录与协调 GC | volume（卷与存活层）、oci（镜像与 GC）、sandbox（沙箱编排）、layer（跨模块协调 GC）、egress（宿主凭证目录与脱敏审计查询） | **Draft** |
| [sandbox](./Modules/Server/sandbox.md) | 纯 Guest 多卷隔离沙箱引擎，支持动态热挂载、执行与热提交 | volume（基准快照、直通读写与热提交）、egress（策略校验、隔离网络绑定与瞬态 CA） | **Draft** |
| [volume](./Modules/Server/volume.md) | 统一逻辑卷，管理配额、子路径读写与合并 | git（分支图谱、计量、读写与回收）、oci（离线镜像解析） | **Draft** |

### Server（网络、版本、镜像与存储层）

| **Module** | **Summary** | **Depends On** | **State** |
| --- | --- | --- | --- |
| [egress](./Modules/Server/egress.md) | 沙箱网络隔离、L7 安全代理、零暴露凭证与脱敏审计 | *None* | **Draft** |
| [git](./Modules/Server/git.md) | Git 分支图谱，支持分叉、合并与 GC | layer（层封口、叠加、差异、同步与回收） | **Draft** |
| [oci](./Modules/Server/oci.md) | OCI 镜像拉取、标签管理与冷热回收 | layer（独立层解包、遮蔽、叠加与回收） | **Draft** |
| [layer](./Modules/Server/layer.md) | 不可变文件层叠加、Upper 封口回收 | object-store（不可变对象存取、同步与回收） | **Draft** |
| [object-store](./Modules/Server/object-store.md) | 不可变对象暂存、按区间懒读与异步落云 | *None* | **Draft** |

## 5. 跨能力端到端串联（Macro End-to-End Journeys）

- **核心工作区闭环（原 SPINE-1）**: HP-IMG-1（拉取镜像）-> HP-VOL-1（基于镜像建卷）-> HP-MNT-1（同步可写挂载）-> HP-MNT-5（POSIX 同步写入）-> HP-GIT-1（就近提交）-> HP-MNT-4（卸载释放会话）。
  串联镜像物化、逻辑卷配额绑定、全同步本地挂载与唯一提交持久化边界。
- **冷热分层与协调回收（原 SPINE-2）**: HP-VOL-6（异步同步提交）-> HP-VOL-7（显式释放冷缓存）-> HP-MNT-5（POSIX 按区间懒读）-> HP-VOL-9（跨模块全仓 Mark-and-Sweep GC）。
  串联不可变层异步落云、冷读透明回源与保护存活卷/会话/沙箱的协调回收。
- **多卷沙箱运行与热提交（原 SPINE-3）**: HP-SBX-1（创建多卷沙箱）-> HP-SBX-2（启动并抢占多卷会话）-> HP-SBX-4（流式执行与 /tmp 计量）-> HP-SBX-6（不停机定向热提交）-> HP-SBX-11（信号停机并清 /tmp 与释会话）。
  串联多卷隔离保活运行、持久直通写入与不停机定向提交闭环。
