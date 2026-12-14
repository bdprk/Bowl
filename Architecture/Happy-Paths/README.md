# Happy Paths

> **Bowl Canon Happy Paths — 权威原子能力索引（READ-ONLY）** · Parent Index: [Bowl — Architecture Canon](../README.md) · 按 6 大能力域组织全部 **63 个 CLI 原子命令 + 11 项 OS POSIX 挂载契约（共 74 项，83 条活跃原子 Happy Path，另有 4 条已废弃历史 ID 原地占位）**。每条 Happy Path 均为严格线性成功路径并附可证伪黑盒 E2E 验收条件，可直接指导产品能力走查与 /tdd、/probe 自动化测试；语义错误详见对应模块文档第 2 节。仅通过 **/canon** 编辑。

## 能力域索引（Capability Domain Index）

| **能力域** | **编号范围** | **覆盖原子操作** | **承接主模块** | **子文档** |
| --- | --- | --- | --- | --- |
| **Versioning (Git)** | HP-GIT-1..16（HP-GIT-3 已废弃） | 12 个 CLI 操作（status、commit [含 --sandbox 热提交]、reset、fork、switch、branch ls/rm、diff [含 -p]、show、merge、log、reflog） | Bowl CLI, mount, control, sandbox, volume, git, layer, object-store | [Versioning (Git)](./Versioning-Git.md) |
| **Volumes & Storage** | HP-VOL-1..16 | 14 个 CLI 操作（volume create/clone/du/ls/inspect/quota/extract/sync/sync-status/evict/gc/rm、sync ls、gc） | Bowl CLI, control, volume, git, oci, layer, object-store | [Volumes & Storage](./Volumes-Storage.md) |
| **OCI Images** | HP-IMG-1..10（HP-IMG-3 已废弃） | 9 个 CLI 操作（image pull/ls/inspect/tag/rm/sync/sync-status/evict/gc） | Bowl CLI, control, oci, layer, object-store | [OCI Images](./OCI-Images.md) |
| **Mount & POSIX** | HP-MNT-1..14 | 5 个 CLI 操作（mount、umount/unmount、mounts、session ls、session kick）+ 11 项 OS POSIX 挂载与恢复契约（共 16 项） | Bowl CLI, mount, control, volume, git, layer, object-store | [Mount & POSIX](./Mount-POSIX.md) |
| **Multi-Volume Sandbox** | HP-SBX-1..22（HP-SBX-3、HP-SBX-5 已废弃） | 17 个 CLI 操作（sandbox create/run/start/pause/resume/stop/rm/ls/inspect/exec/exec ls/exec logs/exec wait/exec kill/cp/mount/umount；热/离线提交与观测统一归口 bowl commit/status/diff/log --sandbox） | Bowl CLI, control, sandbox, egress, volume, git, layer, object-store | [Multi-Volume Sandbox](./Multi-Volume-Sandbox.md) |
| **Network & Secrets** | HP-NET-1..9 | 6 个 CLI 操作（secret set/ls/inspect/rm、sandbox policy update、sandbox net-log）+ 不可绕过 L7 安全代理、策略热重载、零暴露凭证替换、合并瞬态 CA 与 Passthrough 契约 | Bowl CLI, control, sandbox, egress, volume | [Network & Secrets](./Network-Secrets.md) |

- [Versioning (Git)](./Versioning-Git.md)
- [Volumes & Storage](./Volumes-Storage.md)
- [OCI Images](./OCI-Images.md)
- [Mount & POSIX](./Mount-POSIX.md)
- [Multi-Volume Sandbox](./Multi-Volume-Sandbox.md)
- [Network & Secrets](./Network-Secrets.md)
