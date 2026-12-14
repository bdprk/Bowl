# Bowl Happy Path UX & 行为闭环审计 — Metric Runs

> Append-only time-series log for loop `bowl-canon-closure`. Back to [Loop Overview](./README.md).

## `run-20261212-160900` · `happy-path-ux-closure-rate`

- **Metric Name**: Happy Path UX & 行为闭环率
- **Measured At**: 2026-12-12 16:21
- **Value**: 21.13
- **Delta**: null
- **Target**: 100
- **Numerator**: 15
- **Denominator**: 71

### Measurement Note

run-20261212-160900 审计全部 71 条活跃 HP-*（排除已废弃占位符 HP-GIT-3、HP-SBX-5），共 15 条三轴全部闭环，56 条存在反 UX、行为陷阱或端到端断点（总闭环率 15/71 = 21.13%）。分域统计：
1) Versioning (Git) 2/12 闭环（已闭环：HP-GIT-11,12；未闭环：HP-GIT-1,2,4,5,6,7,8,9,10,13）——活跃 RW 挂载下 merge/reset 必触发 ErrSessionActive 违背 -C/--cwd 约定；diff 仅返回路径且无 show/cat 导致冲突无解；merge --subpath 单父提交导致二次合并 LCA 漂移；reset/branch rm 无 -f 守卫静默销毁脏 Upper 且 reset --json 返回空 nil；无 reflog/log --all 恢复入口；commit 空工作区退出码 2 且不刷本机 RO 挂载。
2) Volumes & Storage 2/13 闭环（已闭环：HP-VOL-10,11；未闭环：HP-VOL-1,2,3,4,5,6,7,8,9,12,13）——volume create/extract 强制双配额无默认值且缺层/子路径预估；volume create --image 拒绝 image pull -q 产出的 manifestDigest；extract --from <branch> 静默忽略未提交 Upper 且禁 /；sync 无 --wait、sync-status -q 回显 batchID 且冗余 <volumeID>、batchID 重启丢失；evict 误伤热卷共享底层且缺 hasLocal 观测；bowl gc 漏调 volume.GC 且 layer.GC 缺 liveUpperIDs 根集。
3) OCI Images 1/9 闭环（已闭环：HP-IMG-6；未闭环：HP-IMG-1,2,3,4,5,7,8,9）——image ls -q / pull -q 输出 manifestDigest 但 inspect/tag/untag/volume create 均拒收裸摘要（control 缺 GetImage）；image pull 零私有仓库鉴权入口；默认 --platform 取宿主机 OS 导致 macOS (darwin/*) 直接失败；HP-IMG-5 推荐管道 image ls -q | image evict - 遇任意 LOCAL 镜像整体原子失败。
4) Mount & POSIX 4/13 闭环（已闭环：HP-MNT-9,10,11,12；未闭环：HP-MNT-1,2,3,4,5,6,7,8,13）——租约过期/重启自卸载留普通可写宿主目录导致静默写穿本机磁盘且 ERROR 挂载从 mounts 消失；可写 mmap(MAP_SHARED) 与零刷脏 commit 物理矛盾；open-unlinked 切断 nlink>1 硬链；祖先软链拒绝破坏 macOS /tmp；--subpath 原始软链逃逸宿主；HP-MNT-4/13 推荐管道 session ls -q | umount --force - 因无 --kind 过滤必撞 ErrSandboxRunning。
5) Multi-Volume Sandbox 5/16 闭环（已闭环：HP-SBX-7,8,12,13,17；未闭环：HP-SBX-1,2,3,4,6,9,10,11,14,15,16）——sandbox cp 缺 Truncate/SetAttr/Mkdir/Symlink 导致覆写短文件静默残留尾部脏字节并丢可执行位；自定义入口任务缺 logs/wait 且 SandboxInfo 丢弃 ExitCode/ExitReason，STOPPED 后禁 cp/commit --sandbox；exec 控制面退出码 1/2/3 与客体退出码冲突且缺 PTY/detach；RootBranch 强独占写锁阻断多沙箱并行且 /tmp 计入共享 RootFS 配额；--mount 冒号语法歧义且缺 status/diff --sandbox。
6) Network & Secrets 1/8 闭环（已闭环：HP-NET-8；未闭环：HP-NET-1,2,3,4,5,6,7）——出站策略创建后完全不可变（STOPPED 亦不可改）致 Default-Deny 调试陷入销毁重建死胡同；CLI --secret <ENV=ref> 缺失 Header/Format/Domains；替换式 CA 环境变量破坏 passthroughDomains 与镜像自定义 CA；secret set 无尾换行/CRLF 校验与指纹；net-log TSV 缺失 REASON/SNI/SECRET_INJECTED；secret rm 遇 ErrSecretInUse 无 sandbox ls --secret 定位且 egress.md 与 control.md 拦截范围冲突。

## `run-20261213-163800` · `happy-path-ux-closure-rate`

- **Metric Name**: Happy Path UX & 行为闭环率
- **Measured At**: 2026-12-13 16:53
- **Value**: 48.19
- **Delta**: 27.06
- **Target**: 100
- **Numerator**: 40
- **Denominator**: 83

### Measurement Note

run-20261213-163800 审计最新 Canon 快照（Root@rev46, Happy-Paths@rev11）全部 83 条活跃 HP-*（排除 4 条已废弃占位符 HP-GIT-3、HP-IMG-3、HP-SBX-3、HP-SBX-5），共 40 条三轴全部闭环，43 条存在反 UX、行为陷阱或跨文档契约冲突（总闭环率 40/83 = 48.19%，较上轮 15/71 = 21.13% 提升 +27.06 pp）。分域统计：
1) Versioning (Git) 13/15 闭环（86.67%，已闭环：HP-GIT-1,2,4,5,6,7,9,11,12,13,14,15,16；未闭环：HP-GIT-8,10）——原地 merge/reset 接受活跃 --subpath 挂载却缺失 ErrDirtyOutsideSubpath 护栏与变更后 Subpath 目录存活校验；跨文档 bowl commit --sandbox 输出信封漂移。
2) Volumes & Storage 3/16 闭环（18.75%，已闭环：HP-VOL-4,13,14；未闭环：HP-VOL-1,2,3,5,6,7,8,9,10,11,12,15,16）——P0 跨模块 LayerID 归属分裂（CloneFromRef/ExtractSubpath("/") 复用源层致 DeleteRepo/git.GC 毁层或 ErrLayerInUse；CreateFromImage 新铸 LayerID 致 oci.Remove/GC 误删存活卷镜像）；hasLocal 语义三方矛盾；HP-VOL-1/2/11 残留已删字段 ephemeralBytes/ephemeralEntries；volume du 脏分支语义与默认参数/-q 缺失、volume clone 缺脏分支 stderr 警告；volume sync - 空输入 [] 与对象契约矛盾、MeasureLayers 经 StatLayer 无法跨层去重。
3) OCI Images 5/9 闭环（55.56%，已闭环：HP-IMG-1,2,4,8,9；未闭环：HP-IMG-5,6,7,10）——CreateFromImage 新铸 LayerID 令 image rm（无 -f）不触发 ErrImageInUse 且 image gc --all 误删存活卷/沙箱依赖镜像；hasLocal 与 image ls --local（LocalCachedBytes > 0）三方冲突致 --local 列出 LOCAL=false。
4) Mount & POSIX 6/14 闭环（42.86%，已闭环：HP-MNT-5,6,10,11,12,13；未闭环：HP-MNT-1,2,3,4,7,8,9,14）——永久 STALE 会话阻断 ENOTCONN 自动恢复与重挂（ErrMountPathInUse vs ErrMountNotFound 死锁）；session kick 标 CLOSED 致本机 Fail-Closed STALE 挂点从 bowl mounts 隐身；Bowl-CLI.md 仍残留旧版 umount -f 强踢回退并漏写 session kick；多硬链（nlink>=1）open-unlinked 回写在纯路径 API 下不可实现；lstat 拦越界软链破坏 ls/stat/rm；mount -q 产出孤儿 mountID 且 -b/--ttl 缺默认值。
5) Multi-Volume Sandbox 8/20 闭环（40.00%，已闭环：HP-SBX-2,4,8,9,10,12,14,15；未闭环：HP-SBX-1,6,7,11,13,16,17,18,19,20,21,22）——PAUSED 态冻结 vCPU 却要求热提交/优雅停机/动态挂载/RefreshReadMount 依赖存活 bowl-guest；ReadExecLogs 返回切片无法支撑 -f 流式、-f --json 与单 JSON 规则冲突、exec wait 缺 125 隔离与 -q、ExecInfo 结构分裂；sandbox run 省 <id> 丢 sandboxId 且缺 -i/-t/--timeout/失败回滚；DestroySandbox 先删沙箱再删 RootOwned 卷缺预检、rm -f 遇 CREATED 报 ErrInvalidState、HP-SBX-1/13 残留旧断言；CommitSandboxAllMounts 引用未定义 CommitResult 且缺 subpath 护栏与离线嵌套拷贝路由。
6) Network & Secrets 5/9 闭环（55.56%，已闭环：HP-NET-1,4,6,7,8；未闭环：HP-NET-2,3,5,9）——SecretBinding.ExclusiveHeader bool 零值陷阱致省略时静默降级为 false；Start/UpdateNetwork 将瞬态占位符与 CA 写入持久化 ExecDefaults.Env 且停机/删凭证/切模式不清；policy update 客户端读改写无原子补丁或 PolicyHash CAS 存在并发丢规则竞争；net-log -f --json 与单 JSON 规则冲突。
