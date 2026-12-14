---
loop_slug: bowl-canon-closure
loop_name: "Bowl Happy Path UX & 行为闭环审计"
target_type: Canon Local
target_coord: Architecture/
autonomy: Suggest Only
status: Active
health: Blocked
health_reason: "闭环率升至 48.19% (40/83)，新发现 1 项 P0 跨卷毁层及 6 项 P1 契约断点"
last_run_id: run-20261213-163800
last_run_at: "2026-12-13 16:54"
---

# Bowl Happy Path UX & 行为闭环审计

> **Status**: `Active` · **Health**: `Blocked` · **Target**: `Canon Local` (`Architecture/`) · **Last Run**: `run-20261213-163800` (2026-12-13 16:54)
> **Health Reason**: 闭环率升至 48.19% (40/83)，新发现 1 项 P0 跨卷毁层及 6 项 P1 契约断点

## Objective

把 Happy Path 当作预设中的真实程序来审计：直接基于本地 `Architecture/` 目录中的 Bowl Architecture Canon 文档，从真实人类开发者与 AI Agent 使用视角审查 Happy Path 本身是否合理——(1) CLI/POSIX 调用 UX 是否自然直观、无反 UX 设计；(2) 每个功能对应的行为、状态转换与后端反应是否符合用户心智与预期；(3) 端到端旅程是否形成完整闭环（上下游顺滑衔接、无缺失关键能力、失败后可诊断自愈无死胡同）。所有方案均为可落地的 /canon 修订提案，停在 Proposed 等待人工审批。

## Product Context

Bowl 是一款面向 AI Agent 与开发者的 MicroVM 沙箱与类 Git 语义存储一体化平台。Happy Paths（Happy-Paths/*.md）直接定义了用户与编排 Agent 看到的真实程序形态、交互方式与后端行为承诺。本 Loop 只聚焦审视 Happy Path 本身的设计是否合理、有无反 UX 与断点，不纠结机械的文档字面 Lint 或预设红线教条。

## Priority Metrics

| Metric Key | Metric Name | Latest | Target | Unit | Direction | Status |
| --- | --- | --- | --- | --- | --- | --- |
| `happy-path-ux-closure-rate` | Happy Path UX & 行为闭环率 | 48.19 | 100 | % | Higher is Better | **Off Target** |

### Happy Path UX & 行为闭环率 (`happy-path-ux-closure-rate`)

#### Measurement Method

直接读取本地 `Architecture/` 目录中的 `Happy-Paths/` 及其全部子域文档（配合 `Modules/Client/`、`Modules/Server/` 与 `Tech-Stack.md`），逐条审计全部活跃 HP-*（排除明确标注已废弃的占位符）以及 6 大能力域的端到端用户/Agent 核心旅程，以真实开发者与 AI Agent 视角判断 Happy Path 本身的设计是否合理。一条 HP-* 仅在以下 3 项全部成立时计为闭环：(1) 入口与交互 UX 合理（无反 UX）：CLI/POSIX 调用方式、参数/默认值、输出与退出码符合直觉，无歧义语法或黑盒体验；(2) 功能行为与后端反应合理：操作触发的状态变化、副作用、并发/隔离/容错边界反应与用户心智一致，无反直觉副作用或状态割裂；(3) 端到端旅程闭环（无断点、无死胡同）：输出能自然衔接下一步 HP-*，且常见失败可通过现有能力诊断并恢复。公式：closed_happy_paths / total_active_happy_paths * 100。在 measurement_note 中逐一列出未闭环 HP-* ID、反 UX / 行为不合理点，以及整体旅程缺失环节。

#### Latest Note

run-20261213-163800 审计最新 Canon 快照（Root@rev46, Happy-Paths@rev11）全部 83 条活跃 HP-*（排除 4 条已废弃占位符 HP-GIT-3、HP-IMG-3、HP-SBX-3、HP-SBX-5），共 40 条三轴全部闭环，43 条存在反 UX、行为陷阱或跨文档契约冲突（总闭环率 40/83 = 48.19%，较上轮 15/71 = 21.13% 提升 +27.06 pp）。分域统计：
1) Versioning (Git) 13/15 闭环（86.67%，已闭环：HP-GIT-1,2,4,5,6,7,9,11,12,13,14,15,16；未闭环：HP-GIT-8,10）——原地 merge/reset 接受活跃 --subpath 挂载却缺失 ErrDirtyOutsideSubpath 护栏与变更后 Subpath 目录存活校验；跨文档 bowl commit --sandbox 输出信封漂移。
2) Volumes & Storage 3/16 闭环（18.75%，已闭环：HP-VOL-4,13,14；未闭环：HP-VOL-1,2,3,5,6,7,8,9,10,11,12,15,16）——P0 跨模块 LayerID 归属分裂（CloneFromRef/ExtractSubpath("/") 复用源层致 DeleteRepo/git.GC 毁层或 ErrLayerInUse；CreateFromImage 新铸 LayerID 致 oci.Remove/GC 误删存活卷镜像）；hasLocal 语义三方矛盾；HP-VOL-1/2/11 残留已删字段 ephemeralBytes/ephemeralEntries；volume du 脏分支语义与默认参数/-q 缺失、volume clone 缺脏分支 stderr 警告；volume sync - 空输入 [] 与对象契约矛盾、MeasureLayers 经 StatLayer 无法跨层去重。
3) OCI Images 5/9 闭环（55.56%，已闭环：HP-IMG-1,2,4,8,9；未闭环：HP-IMG-5,6,7,10）——CreateFromImage 新铸 LayerID 令 image rm（无 -f）不触发 ErrImageInUse 且 image gc --all 误删存活卷/沙箱依赖镜像；hasLocal 与 image ls --local（LocalCachedBytes > 0）三方冲突致 --local 列出 LOCAL=false。
4) Mount & POSIX 6/14 闭环（42.86%，已闭环：HP-MNT-5,6,10,11,12,13；未闭环：HP-MNT-1,2,3,4,7,8,9,14）——永久 STALE 会话阻断 ENOTCONN 自动恢复与重挂（ErrMountPathInUse vs ErrMountNotFound 死锁）；session kick 标 CLOSED 致本机 Fail-Closed STALE 挂点从 bowl mounts 隐身；Bowl-CLI.md 仍残留旧版 umount -f 强踢回退并漏写 session kick；多硬链（nlink>=1）open-unlinked 回写在纯路径 API 下不可实现；lstat 拦越界软链破坏 ls/stat/rm；mount -q 产出孤儿 mountID 且 -b/--ttl 缺默认值。
5) Multi-Volume Sandbox 8/20 闭环（40.00%，已闭环：HP-SBX-2,4,8,9,10,12,14,15；未闭环：HP-SBX-1,6,7,11,13,16,17,18,19,20,21,22）——PAUSED 态冻结 vCPU 却要求热提交/优雅停机/动态挂载/RefreshReadMount 依赖存活 bowl-guest；ReadExecLogs 返回切片无法支撑 -f 流式、-f --json 与单 JSON 规则冲突、exec wait 缺 125 隔离与 -q、ExecInfo 结构分裂；sandbox run 省 <id> 丢 sandboxId 且缺 -i/-t/--timeout/失败回滚；DestroySandbox 先删沙箱再删 RootOwned 卷缺预检、rm -f 遇 CREATED 报 ErrInvalidState、HP-SBX-1/13 残留旧断言；CommitSandboxAllMounts 引用未定义 CommitResult 且缺 subpath 护栏与离线嵌套拷贝路由。
6) Network & Secrets 5/9 闭环（55.56%，已闭环：HP-NET-1,4,6,7,8；未闭环：HP-NET-2,3,5,9）——SecretBinding.ExclusiveHeader bool 零值陷阱致省略时静默降级为 false；Start/UpdateNetwork 将瞬态占位符与 CA 写入持久化 ExecDefaults.Env 且停机/删凭证/切模式不清；policy update 客户端读改写无原子补丁或 PolicyHash CAS 存在并发丢规则竞争；net-log -f --json 与单 JSON 规则冲突。

## Metric Trend

| Run ID | Measured At | Metric | Value | Delta | Ratio | Target |
| --- | --- | --- | --- | --- | --- | --- |
| `run-20261212-160900` | 2026-12-12 16:21 | `happy-path-ux-closure-rate` | 21.13 | — | 15/71 | 100 |
| `run-20261213-163800` | 2026-12-13 16:53 | `happy-path-ux-closure-rate` | 48.19 | +27.06 | 40/83 | 100 |

Full per-run measurement notes: [runs.md](./runs.md).

## Insights (4 Active · 11 Resolved · 0 Dismissed)

### Active / In Progress

| Priority | Altitude | State | Insight | Last Run |
| --- | --- | --- | --- | --- |
| **P1** | High | `Active` | [PAUSED 态冻结客体与四项需客体参与操作自相矛盾](./insights/paused-sandbox-frozen-guest-contradiction.md) | `run-20261213-163800` |
| **P1** | High | `Active` | [沙箱流式日志断点、run 丢 ID 及托管根卷删序隐患](./insights/sandbox-exec-streaming-and-run-lifecycle-gaps.md) | `run-20261213-163800` |
| **P1** | Medium | `Active` | [存储观测、du/clone 语义与卷契约多处漂移冲突](./insights/storage-haslocal-volume-du-clone-and-stale-contract-drift.md) | `run-20261213-163800` |
| **P1** | Medium | `Active` | [子路径原地演进护栏缺失与沙箱提交/观测/离线拷贝契约分裂](./insights/subpath-and-sandbox-commit-observe-copy-asymmetries.md) | `run-20261213-163800` |

### Resolved

| Priority | Altitude | Insight | Last Run |
| --- | --- | --- | --- |
| P0 | High | [跨模块 LayerID 归属分裂致删卷毁层与镜像在用保护失效](./insights/cross-module-layerid-ownership-paradox.md) | `run-20261213-163800` |
| P0 | High | [宿主机挂载失联静默写穿本机磁盘与 POSIX 写语义隐患](./insights/mount-self-unmount-and-posix-data-safety.md) | `run-20261212-160900` |
| P0 | High | [沙箱任务退出诊断黑洞、cp 覆盖静默损坏与 exec 退出码冲突](./insights/sandbox-job-black-hole-and-cp-corruption.md) | `run-20261212-160900` |
| P1 | High | [冷热清缓存误伤热卷、异步同步断点与全仓 GC 语义错位](./insights/cold-tier-eviction-blast-radius-sync-and-gc-hazards.md) | `run-20261212-160900` |
| P1 | High | [凭证排他零值陷阱、默认环境残留与策略更新并发覆盖](./insights/egress-exclusive-header-env-pollution-and-policy-race.md) | `run-20261213-163800` |
| P1 | High | [出站策略不可变死胡同、瞬态 CA 破坏直通与凭证绑定断点](./insights/egress-policy-immutability-ca-breakage-and-secret-traps.md) | `run-20261212-160900` |
| P1 | High | [活跃挂载下 merge/reset 自锁、冲突无解与误删脏数据风险](./insights/git-cwd-merge-reset-paradox-and-conflict-dead-end.md) | `run-20261212-160900` |
| P1 | High | [镜像摘要管道断裂、私有仓库零鉴权与宿主机默认平台陷阱](./insights/image-digest-addressing-auth-and-platform-traps.md) | `run-20261212-160900` |
| P1 | High | [宿主机挂载失联脑裂、恢复死锁与多硬链回写契约断层](./insights/mount-stale-split-brain-and-recovery-deadlock.md) | `run-20261213-163800` |
| P1 | Medium | [沙箱根卷强占互斥与共享 /tmp 配额阻塞多沙箱并行及挂载语法歧义](./insights/sandbox-parallelism-root-lock-and-mount-ergonomics.md) | `run-20261212-160900` |
| P2 | Medium | [CLI 管道与 JSON 契约不一致、卷配额必填摩擦及会话筛选缺失](./insights/cli-contract-inconsistencies-quota-friction-and-broken-pipes.md) | `run-20261212-160900` |

## Solutions (0 Approved · 0 PR Open · 8 Proposed · 11 Merged · 11 Rejected)

*To approve or reject a solution, set `review_state: Approved` or `review_state: Rejected` in its Markdown frontmatter, then run `/loop apply`.*

| Review State | Insight | Rank | Solution | Value / Scope / Risk | Mode |
| --- | --- | --- | --- | --- | --- |
| **Proposed** | [`paused-sandbox-frozen-guest-contradiction`](./insights/paused-sandbox-frozen-guest-contradiction.md) | #1 | [Pause 冻结前预刷脏保提交 + 收敛 PAUSED 禁挂载与延迟刷新](./solutions/paused-sandbox-frozen-guest-contradiction__opt1.md) | High/Medium/Low | Canon Revision |
| **Proposed** | [`paused-sandbox-frozen-guest-contradiction`](./insights/paused-sandbox-frozen-guest-contradiction.md) | #2 | [PAUSED 态全面只保留冻结恢复与强停，统一禁提交/挂载/刷新](./solutions/paused-sandbox-frozen-guest-contradiction__opt2.md) | Medium/Small/Low | Canon Revision |
| **Proposed** | [`sandbox-exec-streaming-and-run-lifecycle-gaps`](./insights/sandbox-exec-streaming-and-run-lifecycle-gaps.md) | #1 | [补齐流式日志与 NDJSON、完善 run/exec wait 与原子删托管卷](./solutions/sandbox-exec-streaming-and-run-lifecycle-gaps__opt1.md) | High/Large/Low | Canon Revision |
| **Proposed** | [`sandbox-exec-streaming-and-run-lifecycle-gaps`](./insights/sandbox-exec-streaming-and-run-lifecycle-gaps.md) | #2 | [最小收敛：v1 保持单 JSON/快照日志，强约束 run 传参并修复删序](./solutions/sandbox-exec-streaming-and-run-lifecycle-gaps__opt2.md) | Medium/Medium/Low | Canon Revision |
| **Proposed** | [`storage-haslocal-volume-du-clone-and-stale-contract-drift`](./insights/storage-haslocal-volume-du-clone-and-stale-contract-drift.md) | #1 | [统一 HasLocal 存在语义并补齐 du/clone/sync - 与多层预估契约](./solutions/storage-haslocal-volume-du-clone-and-stale-contract-drift__opt1.md) | High/Medium/Low | Canon Revision |
| **Proposed** | [`storage-haslocal-volume-du-clone-and-stale-contract-drift`](./insights/storage-haslocal-volume-du-clone-and-stale-contract-drift.md) | #2 | [最小契约收敛：保留全量 HasLocal、删 MeasureLayers 改叠后回滚并收紧 du/sync -](./solutions/storage-haslocal-volume-du-clone-and-stale-contract-drift__opt2.md) | Medium/Small/Low | Canon Revision |
| **Proposed** | [`subpath-and-sandbox-commit-observe-copy-asymmetries`](./insights/subpath-and-sandbox-commit-observe-copy-asymmetries.md) | #1 | [补齐子路径原地演进护栏、统一 CommitResult 与离线嵌套拷贝路由](./solutions/subpath-and-sandbox-commit-observe-copy-asymmetries__opt1.md) | High/Medium/Low | Canon Revision |
| **Proposed** | [`subpath-and-sandbox-commit-observe-copy-asymmetries`](./insights/subpath-and-sandbox-commit-observe-copy-asymmetries.md) | #2 | [收缩子路径原地变更与离线单挂点拷贝边界，统一 CommitResult 契约](./solutions/subpath-and-sandbox-commit-observe-copy-asymmetries__opt2.md) | Medium/Small/Low | Canon Revision |
| **Merged** | [`cli-contract-inconsistencies-quota-friction-and-broken-pipes`](./insights/cli-contract-inconsistencies-quota-friction-and-broken-pipes.md) | #1 | [统一全局 JSON/分页/会话命令契约 + 卷默认配额、用量预估与原子调额](./solutions/cli-contract-inconsistencies-quota-friction-and-broken-pipes__opt1.md) | High/Medium/Low | Canon Revision |
| **Merged** | [`cold-tier-eviction-blast-radius-sync-and-gc-hazards`](./insights/cold-tier-eviction-blast-radius-sync-and-gc-hazards.md) | #1 | [热层保护驱逐 + 同步 --wait 与持久化批次 + 统一协调 GC 与 liveUpperIDs 根集](./solutions/cold-tier-eviction-blast-radius-sync-and-gc-hazards__opt1.md) | High/Large/Medium | Canon Revision |
| **Merged** | [`cross-module-layerid-ownership-paradox`](./insights/cross-module-layerid-ownership-paradox.md) | #1 | [确立单主 LayerID 隔离并引入显式镜像摘要保护集](./solutions/cross-module-layerid-ownership-paradox__opt1.md) | High/Medium/Low | Canon Revision |
| **Merged** | [`egress-exclusive-header-env-pollution-and-policy-race`](./insights/egress-exclusive-header-env-pollution-and-policy-race.md) | #1 | [*bool 排他默认 + 分离运行时注入环境 + 服务端原子策略补丁](./solutions/egress-exclusive-header-env-pollution-and-policy-race__opt1.md) | High/Medium/Low | Canon Revision |
| **Merged** | [`egress-policy-immutability-ca-breakage-and-secret-traps`](./insights/egress-policy-immutability-ca-breakage-and-secret-traps.md) | #1 | [支持沙箱网络策略更新与热重载、合并 CA 信任包及全链路凭证/审计闭环](./solutions/egress-policy-immutability-ca-breakage-and-secret-traps__opt1.md) | High/Large/Medium | Canon Revision |
| **Merged** | [`git-cwd-merge-reset-paradox-and-conflict-dead-end`](./insights/git-cwd-merge-reset-paradox-and-conflict-dead-end.md) | #1 | [支持持锁写挂载原地 merge/reset、内容级 diff/show、增量 subpath 合并与安全守卫](./solutions/git-cwd-merge-reset-paradox-and-conflict-dead-end__opt1.md) | High/Large/Medium | Canon Revision |
| **Merged** | [`image-digest-addressing-auth-and-platform-traps`](./insights/image-digest-addressing-auth-and-platform-traps.md) | #1 | [全镜像链统一 <ref\|digest> 寻址 + 复用凭证库私仓鉴权 + linux 客体默认平台](./solutions/image-digest-addressing-auth-and-platform-traps__opt1.md) | High/Medium/Low | Canon Revision |
| **Merged** | [`mount-self-unmount-and-posix-data-safety`](./insights/mount-self-unmount-and-posix-data-safety.md) | #1 | [失联进入 Fail-Closed 失效态 + 预提交页缓存同步 + 完整 POSIX 边界修复](./solutions/mount-self-unmount-and-posix-data-safety__opt1.md) | High/Large/Medium | Canon Revision |
| **Merged** | [`mount-stale-split-brain-and-recovery-deadlock`](./insights/mount-stale-split-brain-and-recovery-deadlock.md) | #1 | [修通挂载 STALE 恢复与强踢可见性、补齐 Inode 写回及 CLI 对齐](./solutions/mount-stale-split-brain-and-recovery-deadlock__opt1.md) | High/Large/Medium | Canon Revision |
| **Merged** | [`sandbox-job-black-hole-and-cp-corruption`](./insights/sandbox-job-black-hole-and-cp-corruption.md) | #1 | [补齐沙箱文件原语、任务日志/退出态、停机后取数与 exec 退出码隔离](./solutions/sandbox-job-black-hole-and-cp-corruption__opt1.md) | High/Large/Medium | Canon Revision |
| **Merged** | [`sandbox-parallelism-root-lock-and-mount-ergonomics`](./insights/sandbox-parallelism-root-lock-and-mount-ergonomics.md) | #1 | [支持瞬态/只读根卷并行模式、独立 /tmp 预算、结构化 --mount 与 status/diff --sandbox](./solutions/sandbox-parallelism-root-lock-and-mount-ergonomics__opt1.md) | High/Medium/Low | Canon Revision |
| **Rejected** | [`cli-contract-inconsistencies-quota-friction-and-broken-pipes`](./insights/cli-contract-inconsistencies-quota-friction-and-broken-pipes.md) | #2 | [最小契约校准：仅修复断裂管道、JSON 漂移、原子调额与 extract 警告](./solutions/cli-contract-inconsistencies-quota-friction-and-broken-pipes__opt2.md) | Medium/Small/Low | Canon Revision |
| **Rejected** | [`cold-tier-eviction-blast-radius-sync-and-gc-hazards`](./insights/cold-tier-eviction-blast-radius-sync-and-gc-hazards.md) | #2 | [安全底线方案：修复 liveUpperIDs 与热层驱逐保护 + --wait 同步与过滤标志](./solutions/cold-tier-eviction-blast-radius-sync-and-gc-hazards__opt2.md) | Medium/Medium/Low | Canon Revision |
| **Rejected** | [`cross-module-layerid-ownership-paradox`](./insights/cross-module-layerid-ownership-paradox.md) | #2 | [允许跨仓与镜像直接共享 LayerID 并补齐跨模块保护集删层](./solutions/cross-module-layerid-ownership-paradox__opt2.md) | Medium/Medium/Medium | Canon Revision |
| **Rejected** | [`egress-exclusive-header-env-pollution-and-policy-race`](./insights/egress-exclusive-header-env-pollution-and-policy-race.md) | #2 | [*bool 排他默认 + 分离运行时注入环境 + PolicyHash 乐观锁 CAS](./solutions/egress-exclusive-header-env-pollution-and-policy-race__opt2.md) | Medium/Small/Low | Canon Revision |
| **Rejected** | [`egress-policy-immutability-ca-breakage-and-secret-traps`](./insights/egress-policy-immutability-ca-breakage-and-secret-traps.md) | #2 | [仅支持停机态策略更新 + 移除残缺 --secret 快捷参数 + 合并 CA 与审计增强](./solutions/egress-policy-immutability-ca-breakage-and-secret-traps__opt2.md) | Medium/Medium/Low | Canon Revision |
| **Rejected** | [`git-cwd-merge-reset-paradox-and-conflict-dead-end`](./insights/git-cwd-merge-reset-paradox-and-conflict-dead-end.md) | #2 | [保持离线 merge/reset 栅栏，聚焦修复冲突检查、subpath LCA 与脏数据保护](./solutions/git-cwd-merge-reset-paradox-and-conflict-dead-end__opt2.md) | Medium/Medium/Low | Canon Revision |
| **Rejected** | [`image-digest-addressing-auth-and-platform-traps`](./insights/image-digest-addressing-auth-and-platform-traps.md) | #2 | [最小适配：补齐 GetImage 摘要查询 + 仅支持标准凭据文件 + linux 默认平台](./solutions/image-digest-addressing-auth-and-platform-traps__opt2.md) | Medium/Small/Low | Canon Revision |
| **Rejected** | [`mount-self-unmount-and-posix-data-safety`](./insights/mount-self-unmount-and-posix-data-safety.md) | #2 | [最小范围止损：Fail-Closed 挂留 + v1 显式拒接可写 MAP_SHARED](./solutions/mount-self-unmount-and-posix-data-safety__opt2.md) | Medium/Small/Low | Canon Revision |
| **Rejected** | [`mount-stale-split-brain-and-recovery-deadlock`](./insights/mount-stale-split-brain-and-recovery-deadlock.md) | #2 | [放行 STALE 覆盖与本机探针合并展示，收窄多硬链解链写回边界](./solutions/mount-stale-split-brain-and-recovery-deadlock__opt2.md) | Medium/Medium/Low | Canon Revision |
| **Rejected** | [`sandbox-job-black-hole-and-cp-corruption`](./insights/sandbox-job-black-hole-and-cp-corruption.md) | #2 | [最小止血：修复 cp 损坏、补齐 ExitCode 与隔离 exec 控制面退出码](./solutions/sandbox-job-black-hole-and-cp-corruption__opt2.md) | Medium/Small/Low | Canon Revision |
| **Rejected** | [`sandbox-parallelism-root-lock-and-mount-ergonomics`](./insights/sandbox-parallelism-root-lock-and-mount-ergonomics.md) | #2 | [轻量增强：--auto-fork-root 自动分叉 + @commit 挂载消歧 + status/diff --sandbox](./solutions/sandbox-parallelism-root-lock-and-mount-ergonomics__opt2.md) | Medium/Small/Low | Canon Revision |
