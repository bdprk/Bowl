---
solution_key: image-digest-addressing-auth-and-platform-traps__opt2
insight_key: image-digest-addressing-auth-and-platform-traps
title: 最小适配：补齐 GetImage 摘要查询 + 仅支持标准凭据文件 + linux 默认平台
option_rank: 2
value: Medium
scope: Small
risk: Low
delivery_mode: Canon Revision
review_state: Rejected
target_ref: Architecture/Happy-Paths/OCI-Images.md
---

# 最小适配：补齐 GetImage 摘要查询 + 仅支持标准凭据文件 + linux 默认平台

## Summary & Tradeoffs

最小改动方案：仅暴露 control.GetImage 并在 inspect/tag/volume create 支持 <ref|digest>（保留 untag 仅接受标签引用并增加 image ls --refs 供管道解绑），私仓鉴权仅通过 --auth-file 凭据文件而不耦合宿主机 Secret Vault，默认平台改为 linux/<hostArch>。改动小但私仓凭据管理与 Bowl 凭证库割裂。

## Spec / Revision Proposal

## Change Scope
Module + Happy-Path（0 [LEAK]）

### 目标 Architecture 文档
- `OCI Images` (Architecture/Happy-Paths/OCI-Images.md)
- `Bowl CLI` (Architecture/Modules/Client/Bowl-CLI.md)
- `control` (Architecture/Modules/Server/control.md)
- `oci` (Architecture/Modules/Server/oci.md)

## 具体契约修订清单
1. `control` 补齐 `GetImage(manifestDigest)`，支持 `image inspect`/`image tag`/`volume create --image` 接受 `<ref|digest>`；`image untag` 保持仅接受标签，新增 `bowl image ls --refs` 输出标签列供解绑管道使用。
2. `bowl image pull` 仅新增 `--auth-file <path>` 读取外部标准凭据文件，不与 `egress` Secret Vault 联动。
3. 零值 `Platform{}` 改为默认 `linux/<hostArch>`。

## Delivery Notes

Superseded by human-approved Canon revision (Option 1 refined with Docker-aligned bowl image rm replacing untag, bowl image gc [--all], explicit v1 Non-Goal cutting private registry auth, and linux/<hostArch> default + single-platform auto-fallback) merged via /canon.
