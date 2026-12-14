---
insight_key: image-digest-addressing-auth-and-platform-traps
title: 镜像摘要管道断裂、私有仓库零鉴权与宿主机默认平台陷阱
priority: P1
altitude: High
state: Resolved
substantive_update: false
last_run_id: run-20261212-160900
---

# 镜像摘要管道断裂、私有仓库零鉴权与宿主机默认平台陷阱

## Summary

bowl image pull -q 与 bowl image ls -q 输出的主键 manifestDigest 被 image inspect、image tag、image untag 及 volume create --image 全部拒收，导致悬空无标签镜像与 VolumeInfo.imageDigest 成为不可查询死胡同；同时 bowl image pull 暴露零私有镜像仓库鉴权入口，且省略 --platform 时默认取宿主机 OS/Arch 导致 macOS (darwin/*) 直接拉取失败。

## Evidence & Citations

Happy-Paths/OCI-Images.md (Architecture/Happy-Paths/OCI-Images.md, rev 3): HP-IMG-1, HP-IMG-2, HP-IMG-3, HP-IMG-4, HP-IMG-5, HP-IMG-7, HP-IMG-8;
Happy-Paths/Volumes-Storage.md (Architecture/Happy-Paths/Volumes-Storage.md, rev 3): HP-VOL-1, HP-VOL-12;
Client/Bowl-CLI.md (Architecture/Modules/Client/Bowl-CLI.md, rev 16): Intention 2, Intention 3;
Server/control.md (Architecture/Modules/Server/control.md, rev 24): ControlPlane;
Server/oci.md (Architecture/Modules/Server/oci.md, rev 5): PullOptions, ImageCatalog.

## Investigation Report

## 影响与真实用户/Agent 失败场景
1. **主键摘要寻址断裂与悬空镜像黑洞（HP-IMG-1, 2, 3, 7, 8, HP-VOL-1, 12）**：AI Agent 执行 `IMG=$(bowl image pull alpine:3.20 -q)` 或 `bowl image ls -q` 获得 `sha256:...` 摘要后，传给 `bowl image inspect "$IMG"`、`bowl image tag "$IMG" app:v1`、`bowl image untag -` 或 `bowl volume create ws --image "$IMG"` 全部报 `ErrInvalidRef`/`ErrImageNotFound`。`bowl image untag` 解绑最后一个标签后，镜像在 `bowl image ls` 中显示 `REFS=-`，但因 `control` 未暴露 `oci.GetImage(manifestDigest)`，用户既无法 `inspect` 也无法重新 `tag` 挽救；同理 `VolumeInfo.imageDigest` 无法回溯镜像详情。
2. **私有镜像仓库彻底死胡同（HP-IMG-1）**：`oci.Pull` 与 `control.PullImage` 明确定义了 `PullOptions.Auth` 与 `ErrAuthFailed`，但 `Bowl CLI` Intention 3 既无鉴权参数、也无 `image login` 或与宿主机 `bowl secret` 联动机制，导致拉取 GHCR/ECR/Harbor/私有 Docker Hub 镜像必然失败且无解。
3. **宿主机 OS 默认 `--platform` 破坏 macOS 与跨架构体验（HP-IMG-1..5, 8, HP-VOL-1）**：`oci` 将零值 `Platform{}` 解析为宿主机 OS/Arch。在 macOS（`darwin/arm64`）上执行 `bowl image pull alpine:3.20` 立即报 `ErrPlatformNotFound`（容器镜像均为 `linux/*`）；即便显式拉取了单个 `linux/amd64` 镜像，后续每次 `inspect`/`tag`/`untag`/`sync`/`evict`/`volume create --image` 只要漏传 `--platform` 就会再次失败。

## 根因
`control` 遗漏 `oci.GetImage` 代理且下游接口强依赖 `(imageRef, platform)` 解析；`PullOptions.Auth` 未映射至 CLI；默认平台策略将宿主机 OS 等同于沙箱客体 OS。

## Dismiss / Resolution Note

Merged via /canon (incorporating human architectural decisions: expose control.GetImage(manifestDigest) and unify <ref|digest> addressing across oci.Resolve/oci.Tag/volume.CreateFromImage/control/CLI including image inspect/tag/rm/sync/evict & volume create --image; remove bowl image untag / oci.Untag / HP-IMG-3 [Deprecated] in favor of Docker-aligned bowl image rm (<ref|digest>... | -) [-f|--force] via control.RemoveImage + oci.Remove with ErrImageInUse protection for multi-tag digests and live volumes/sessions/sandboxes while keeping pinned layers strictly intact even under --force; keep bowl image gc name aligned with prune semantics via GCOptions{All} cleaning dangling images by default and all unpinned images under --all; explicitly cut private registry authentication as v1 Non-Goal by removing unused RegistryAuth, PullOptions.Auth & ErrAuthFailed; default zero Platform{} on pull to guest linux/<hostArch> with local offline single-platform auto-fallback and ErrPlatformAmbiguous). Updated revisions: Root@rev42, Happy-Paths@rev8, OCI-Images@rev4, Volumes&Storage@rev5, oci@rev6, volume@rev12, control@rev35, Bowl-CLI@rev29.
