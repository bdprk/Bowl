---
solution_key: cli-contract-inconsistencies-quota-friction-and-broken-pipes__opt1
insight_key: cli-contract-inconsistencies-quota-friction-and-broken-pipes
title: 统一全局 JSON/分页/会话命令契约 + 卷默认配额、用量预估与原子调额
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Modules/Client/Bowl-CLI.md
---

# 统一全局 JSON/分页/会话命令契约 + 卷默认配额、用量预估与原子调额

## Summary & Tradeoffs

推荐方案：全面拉齐跨能力域 CLI 契约——拆分独立的 bowl session kick 并在 session ls 补齐 --kind/--branch 过滤修复管道，消灭所有 --json 空输出与结构漂移，并为卷创建提供默认配额、用量明细/预估及服务端原子局部调额。大幅降低人类与 AI Agent 的心智负担与脚本脆弱性。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `Mount & POSIX` (Architecture/Happy-Paths/Mount-POSIX.md)
- `Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md)
- `Versioning (Git)` (Architecture/Happy-Paths/Versioning-Git.md)
- `OCI Images` (Architecture/Happy-Paths/OCI-Images.md)
- `Multi-Volume Sandbox` (Architecture/Happy-Paths/Multi-Volume-Sandbox.md)
- `Network & Secrets` (Architecture/Happy-Paths/Network-Secrets.md)
- `volume` (Architecture/Modules/Server/volume.md)
- `control` (Architecture/Modules/Server/control.md)

## 具体契约修订清单
1. **修复会话筛选管道与拆分远端强踢命令（HP-MNT-4, 13）**：
   - 在 `bowl session ls` 新增 `--kind mount|sandbox` 与 `--branch <name>` 过滤，修订 `HP-MNT-4/13` 推荐管道为 `bowl session ls --kind mount -q | bowl session kick -`。
   - 新增独立的 `bowl session kick (<sessionID>... | -)` 专责调用 `control.ForceCloseSession`，从 `bowl umount --force` 移除远端 sessionID 回退逻辑（彻底消除拼错路径被误报 `ErrSessionNotFound` 的陷阱）；`bowl umount` 在检测到目标分支 `dirty=true` 时向 stderr 输出未提交数据易失提醒。
2. **消除所有 `--json` 空输出与跨文档 Schema 漂移（HP-GIT-10, HP-VOL-7, HP-IMG-2/5, HP-MNT-1/8, HP-SBX-14, HP-NET-7）**：
   - 强制全局红线：任意命令携带 `--json` 且退出码为 0 时，stdout 必输出单一合法 JSON 文档——`bowl reset --json` 返回 `{volumeID, branch, headCommitID}`，`bowl image tag --json` 返回 `{manifestDigest, targetRef, platform}`，`bowl volume/image evict --json` 统一返回 `[]EvictResult`（见 Insight 6）。
   - 统一全 CLI 列表命令分页与信封：`bowl sandbox ls` 补齐 `-n/--limit`、`--cursor` 并返回 `{items: []SandboxInfo, nextCursor}`，全列表命令新增 `--all-pages`（或明确默认页上限并在管道截断时以约定提示）；修正 `HP-NET-7` 对齐 `Bowl-CLI.md` 的 `{items: []SecretMeta, nextCursor}`；修正 `HP-MNT-1/8` 删除 `mount.md` 不存在的 `origin` 字段并统一 `spec.mountPath`（或在 `mount.md` 显式补全且对齐 TSV 的 `SUBPATH` 列）。
3. **卷配额默认值、前置度量、服务端原子局部调额与 `extract` 语义澄清（HP-VOL-1..5, 12）**：
   - `bowl volume create` 与 `extract` 为 `--max-bytes`（如默认 `10Gi`）与 `--max-entries`（如默认 `1000000`）提供服务端可配置默认值，合并冗余的 `--layers` 为单一可重复 `--layer <id>`。
   - 新增 `bowl volume du <vol> [--from <ref>] [--subpath <p>]` 与 `bowl layer inspect <layerID>`（透出已有 `git.MeasureLayers`/`layer.StatLayer`），并在 `VolumeInfo` 增加用量构成拆分（`baseBytes`/`historyBytes`/`upperBytes`）支撑撞配额排障；将 `control.UpdateVolumeQuota` / `volume.UpdateQuota` 改为可选字段 `QuotaPatch{MaxBytes *uint64, MaxEntries *uint64}`，根除客户端 `Get + Update` 并发覆盖竞争。
   - 修订 `HP-VOL-5` 与 `git.CreateRepoFromSubpath`：允许 `subpath="/"` 实现整卷压平克隆，明确 `--from` 省略时默认取 `defaultBranch` 已提交头，并规定传入脏分支名时要么经 `--include-uncommitted` 纳入 Upper、要么在 stderr 明确警告仅提取已提交快照（拒绝静默丢弃）。

## Delivery Notes

Merged via /canon (incorporating human architectural decisions: added --kind mount|sandbox and --branch filters to bowl session ls, split dedicated bowl session kick (<sessionID>...|-) / HP-MNT-14 for control.ForceCloseSession, restored bowl umount to pure local mount path unmount with dirty-branch stderr reminder; enforced non-empty single-JSON output on bowl image tag -> ImageTagResult{manifestDigest,targetRef,platform}, added pagination envelope {items,nextCursor} to bowl sandbox ls, and aligned HP-NET-7 secret ls --json envelope; added default quotas across volume create/clone/extract/sandbox derived root and removed redundant --layers, upgraded UpdateVolumeQuota/UpdateQuota to server-atomic QuotaPatch, added BaseBytes/HistoryBytes/UpperBytes breakdown to RepoInfo/VolumeInfo + volume-scoped bowl volume du / HP-VOL-16 while explicitly omitting low-level layer inspect from CLI, added zero-copy bowl volume clone / HP-VOL-15, and clarified volume extract default --from, subpath='/' support, and dirty-branch stderr warning). Updated revisions: Root@rev46, Happy-Paths@rev11, Volumes&Storage@rev14, Mount&POSIX@rev24, OCI-Images@rev7, Network&Secrets@rev5, Bowl-CLI@rev42, control@rev46, volume@rev25, git@rev15, oci@rev10.
