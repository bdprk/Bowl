---
solution_key: image-digest-addressing-auth-and-platform-traps__opt1
insight_key: image-digest-addressing-auth-and-platform-traps
title: "全镜像链统一 <ref|digest> 寻址 + 复用凭证库私仓鉴权 + linux 客体默认平台"
option_rank: 1
value: High
scope: Medium
risk: Low
delivery_mode: Canon Revision
review_state: Merged
target_ref: Architecture/Happy-Paths/OCI-Images.md
---

# 全镜像链统一 <ref|digest> 寻址 + 复用凭证库私仓鉴权 + linux 客体默认平台

## Summary & Tradeoffs

推荐方案：一次性修通 OCI Images 与 Volumes 间的全部主键管道——在 control 暴露 GetImage 并全链路支持 <ref|digest>，通过复用宿主机 Secret Vault（--auth-secret）或只读文件解决私仓鉴权且保持零明文命令行红线，并将默认 --platform 收口为客体 OS linux/<hostArch> 附带单平台自动回退。改动精干且体验立竿见影。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]，仅在 control 代理既有 oci.GetImage 并复用已存在 egress 依赖）

### 目标 Architecture 文档
- `OCI Images` (Architecture/Happy-Paths/OCI-Images.md)
- `Volumes & Storage` (Architecture/Happy-Paths/Volumes-Storage.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `control` (Architecture/Modules/Server/control.md)
- `oci` (Architecture/Modules/Server/oci.md)
- `volume` (Architecture/Modules/Server/volume.md)

## 具体契约修订清单
1. **全链路统一 `<ref|digest>` 寻址与管道闭环（HP-IMG-1, 2, 3, 7, 8, HP-VOL-1, 12）**：
   - 在 `control.ControlPlane` 补齐 `GetImage(manifestDigest string) (ImageRecord, error)`（直接委托已存在的 `oci.GetImage`），并允许 `volume.CreateFromImage` / `oci.Tag` / `oci.Resolve` 同时接受 `imageRef` 或裸 `manifestDigest`（`sha256:...`）。
   - `bowl image inspect`、`bowl image tag`、`bowl volume create --image` 统一接受 `<ref|digest>`；`bowl image untag` 接受 `<ref|digest>`（传入摘要时解绑该镜像全部本地标签或提供 `--all-tags`），并新增 `bowl image rm (<ref|digest>... | -)` 一步完成解绑与受保护清理，彻底打通 `image pull -q` / `image ls -q` / `VolumeInfo.imageDigest` 全链路。
2. **私有镜像仓库零明文鉴权（HP-IMG-1）**：
   - 在 `bowl image pull` 新增互斥可选鉴权标志：`--auth-secret <secretName>`（由 `control` 经既有 `egress` 宿主机凭证目录安全解析 `RegistryAuth`，严禁命令行明文传密码）或 `--auth-file <path>`（读取标准镜像仓库凭据配置文件，未传时默认按匿名拉取）。
3. **修正默认 `--platform` 为客体 OS 与单平台本地回退（HP-IMG-1..5, 8, HP-VOL-1）**：
   - 修订 `oci.md` 与 `Bowl-CLI.md`：`--platform` 省略时默认面向沙箱客体架构 `linux/<hostArch>`（macOS Apple Silicon 默认 `linux/arm64`，消除 `darwin/*` 必撞 `ErrPlatformNotFound`）；对于离线本地查询/引用操作（`inspect`/`tag`/`untag`/`sync`/`evict`/`volume create --image`），当给定标签在本地仅存在唯一平台镜像时自动选中该平台（仅在多平台并存产生歧义时才按默认 `linux/<hostArch>` 匹配或提示指定 `--platform`）。

## Delivery Notes

Merged via /canon (incorporating human architectural decisions: expose control.GetImage(manifestDigest) and unify <ref|digest> addressing across oci.Resolve/oci.Tag/volume.CreateFromImage/control/CLI including image inspect/tag/rm/sync/evict & volume create --image; remove bowl image untag / oci.Untag / HP-IMG-3 [Deprecated] in favor of Docker-aligned bowl image rm (<ref|digest>... | -) [-f|--force] via control.RemoveImage + oci.Remove with ErrImageInUse protection for multi-tag digests and live volumes/sessions/sandboxes while keeping pinned layers strictly intact even under --force; keep bowl image gc name aligned with prune semantics via GCOptions{All} cleaning dangling images by default and all unpinned images under --all; explicitly cut private registry authentication as v1 Non-Goal by removing unused RegistryAuth, PullOptions.Auth & ErrAuthFailed; default zero Platform{} on pull to guest linux/<hostArch> with local offline single-platform auto-fallback and ErrPlatformAmbiguous). Updated revisions: Root@rev42, Happy-Paths@rev8, OCI-Images@rev4, Volumes&Storage@rev5, oci@rev6, volume@rev12, control@rev35, Bowl-CLI@rev29.
