# Network & Secrets

> **Canon Happy Paths — Network & Secrets（READ-ONLY）** · Root Index: [Bowl — Architecture Canon](../README.md) · Happy Paths Index: [Happy Paths](./README.md) · 覆盖宿主机逻辑凭证管理（secret set/ls/inspect/rm）、沙箱出站策略更新与热重载（sandbox policy update）、沙箱出站审计日志（sandbox net-log）以及不可绕过 L7 安全代理、零暴露凭证替换、流式 SSE、合并瞬态只读 CA 注入与 Passthrough 直通契约（HP-NET-1..9）。严格线性成功路径，完整语义错误请查阅 [egress](../Modules/Server/egress.md)、[sandbox](../Modules/Server/sandbox.md)、[control](../Modules/Server/control.md) 与 [Bowl CLI](../Modules/Client/Bowl-CLI.md) 第 2 节。仅通过 **/canon** 编辑。

## 1. 核心原子操作（Core Atomic Operations）

### HP-NET-1 · 录入或更新宿主机逻辑凭证（零明文回显与防换行污染）

- **Given**: 宿主机已就绪，调用方通过标准输入（或只读文件）提供有效凭证明文（不含内嵌控制字符），待录入或原地更新名为 openai-key 的逻辑凭证。

**When**:

```bash
$ printf '%s\n' "$RAW_OPENAI_KEY" | bowl secret set openai-key --value-stdin --format-hint sk- --json
# 亦可经 --value-file ./openai.key 录入（默认裁剪单行末尾 \r\n 或 \n，传入 --raw 禁用）；严禁提供明文命令行参数 --value；原地更新省略 --format-hint 时保留原值
```

**Top-Down Flow**:

```text
Bowl CLI: bowl secret set openai-key --value-stdin --format-hint sk- --json
└─ control.PutSecret("openai-key", trimmedBytes, ptr("sk-"))                -> SecretMeta       # 仅控制面元数据代理，永不回显明文
   └─ egress.PutSecret("openai-key", trimmedBytes, ptr("sk-"))              -> SecretMeta       # 拒收 \r/\n/\0 控制字符、算不可逆指纹并刷新活跃绑定真值
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一合法 camelCase JSON（-q 仅输出 openai-key），包含 name="openai-key"、formatHint="sk-"、12 位小写十六进制不可逆短指纹 fingerprint、createdAt 与 updatedAt，且响应体与 stderr 均不包含任何明文凭证字节。
- 随后执行 bowl secret inspect openai-key --json 返回相同元数据与 fingerprint 且无明文字段；原地更新密钥值时，已绑定该凭证的运行中沙箱后续新建连接立即使用新真值（旧真值字节立即清零），所有逻辑卷零变更。

### HP-NET-2 · 创建并启动带声明式黑白名单、L7 策略与凭证绑定的出站沙箱

- **Given**: 逻辑卷 rootfs（默认分支 main）与宿主机凭证 openai-key 已存在；策略文件 ./policy.json 声明白名单（allow=true）、高优先级黑名单（allow=false，Explicit Deny > Explicit Allow > Default Deny）、Passthrough 域名、凭证绑定与限额。

**When**:

```json
// ./policy.json（声明式黑白名单、Method/Path 与凭证引用，绝不含凭证明文）
{
  "rules": [
    { "name": "allow-openai", "allow": true, "scheme": "https", "domains": ["api.openai.com"], "methods": ["POST"], "pathPrefixes": ["/v1/*"] },
    { "name": "allow-github", "allow": true, "scheme": "https", "domains": ["github.com", "*.githubusercontent.com"] },
    { "name": "deny-gist",    "allow": false, "domains": ["gist.github.com"] }
  ],
  "passthroughDomains": ["pinned.example.com"],
  "secrets": [
    { "secretRef": "openai-key", "envVar": "OPENAI_API_KEY", "header": "Authorization", "format": "Bearer ${SECRET}", "domains": ["api.openai.com"] }
  ],
  "limits": { "maxConns": 256, "rateBytesPerSec": 10485760, "maxDNSQPS": 50 },
  "defaultAudit": "metadata"
}
```

```bash
# 方式 A：声明式策略文件或 stdin '-'（凭证绑定统一经此声明，且可叠加快捷域名标志）
$ bowl sandbox create sbx-net --volume rootfs --network egress --network-policy ./policy.json --json
$ bowl sandbox start sbx-net --json

# 方式 B：高频简单场景一行快捷黑白名单（可重复传入，默认放行 HTTPS 443，黑名单优先于白名单）
# $ bowl sandbox create sbx-quick --volume rootfs --network egress \
#     --allow-domain pypi.org --allow-domain '*.github.com' --deny-domain gist.github.com --json
```

**Top-Down Flow**:

```text
[1] Bowl CLI: bowl sandbox create sbx-net --volume rootfs --network egress --network-policy ./policy.json --json
    └─ control.CreateSandbox("sbx-net", opts)                               -> SandboxInfo
       ├─ volume.GetVolume("rootfs")                                        -> VolumeInfo       # 读取固化 ImageConfig 快照
       └─ sandbox.Create(spec)                                              -> SandboxInfo
          └─ egress.ValidatePolicy("egress", policy)                        -> nil              # 校验规则、SecretRef 存在且仅限 HTTPS

[2] Bowl CLI: bowl sandbox start sbx-net --json
    └─ control.StartSandbox("sbx-net")                                      -> SandboxInfo      # 原子抢占 rootfs:main 沙箱写会话
       ├─ sandbox.Start("sbx-net")                                          -> SandboxInfo      # RUNNING，合并客体系统 CA 与代理根 CA 为瞬态只读组合包
       │  └─ egress.Bind("sbx-net", "egress", policy)                       -> NetAttachment    # 分配隔离网络，产出代理根 CA 片段与拟真占位符
       └─ sandbox.WatchExit("sbx-net")                                      -> ExitEvent
```

**Then (E2E Observable Outcomes)**:

- 两次调用退出码均为 0；SandboxInfo 显示 state="RUNNING"、network.mode="egress"，包含合并后的完整黑白名单与策略摘要（仅含 secretRef="openai-key"，绝不含真凭证明文）。
- 在沙箱内执行 bowl sandbox exec sbx-net -- printenv OPENAI_API_KEY 输出以 sk- 开头的拟真高熵占位符（与真凭证完全不同）；SSL_CERT_FILE / CURL_CA_BUNDLE / REQUESTS_CA_BUNDLE / CARGO_HTTP_CAINFO / GIT_SSL_CAINFO 指向客体原系统 CA 与代理根 CA 合并后的瞬态只读组合信任包（NODE_EXTRA_CA_CERTS 指向代理 CA 片段）；同时持久化 SandboxInfo.ExecDefaults.Env 仅保留镜像与用户声明的默认环境变量，绝不写入占位符或瞬态 CA 路径（停机或切 --network none 后自动清零无残留）。
- 策略严格按 Explicit Deny > Explicit Allow > Default Deny 生效（如 gist.github.com 及未列域名均被阻断）；执行 bowl status --volume rootfs --branch main --json 显示 dirty=false（合并瞬态 CA 覆挂与占位符注入零污染底层持久化根卷）。

### HP-NET-3 · 透明安全代理执行流式 HTTPS/SSE 调用并完成零暴露凭证替换

- **Given**: 沙箱 sbx-net 处于 RUNNING 态（见 HP-NET-2），策略允许 POST https://api.openai.com/v1/* 并绑定 openai-key 占位符于 Authorization 头（Format="Bearer ${SECRET}"，AllowUnmanagedHeader=false 默认排他）。

**When**:

```bash
$ bowl sandbox exec sbx-net -- sh -c 'curl -sS -N https://api.openai.com/v1/responses -H "Authorization: Bearer $OPENAI_API_KEY" -d "{\"stream\":true}"'
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox exec sbx-net -- sh -c 'curl -sS -N https://api.openai.com/v1/responses ...'
└─ control.ExecSandbox("sbx-net", req)                                      -> ExecSession
   └─ sandbox.Exec("sbx-net", req)                                          -> ExecSession      # 客体发出的 HTTPS 流经不可绕过 egress 边界
      └─ [egress 策略与流式代理数据面]                                      -> HTTPS 200 SSE    # 验 SNI==Host、防 SSRF Pin-IP、按 Format 精准替换占位符、流式擦除回显并写脱敏审计
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；代理按 Format 模板识别合法占位符并替换为真实 Authorization: Bearer <rawKey>（不重复套前缀、不被默认受管鉴权头排他校验（AllowUnmanagedHeader=false）误拦），上游返回 SSE 事件流，调用方在连接结束前即逐块实时收到输出（零全量缓冲阻塞）。
- 响应体若回显真实凭证字符串，沙箱侧收到的字节流中该明文已被擦除替换（非 SSE 定长响应若字节数变化则同步修正 Content-Length 或切换分块传输编码）；沙箱内进程与 rootfs 持久化卷均从未接触真凭证明文。
- 执行 bowl status --volume rootfs --branch main --json 仍显示 dirty=false。

### HP-NET-4 · 显式 Passthrough 域名放行证书锁定 / mTLS 加密直通

- **Given**: 沙箱 sbx-pin 处于 RUNNING 态（同时启用 L7 代理与 Passthrough），其 EgressPolicy 显式将 pinned.example.com 声明于 PassthroughDomains（且未对该域名绑定任何 L7 路径规则或 SecretBinding）。

**When**:

```bash
$ bowl sandbox exec sbx-pin -- curl -sS https://pinned.example.com/health
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox exec sbx-pin -- curl -sS https://pinned.example.com/health
└─ control.ExecSandbox("sbx-pin", req)                                      -> ExecSession
   └─ sandbox.Exec("sbx-pin", req)                                          -> ExecSession      # 合并瞬态 CA 完整保留客体原系统与镜像自定义 CA，TLS 直达远端（不解密）
      └─ [egress Passthrough 数据面]                                        -> TLS Passthrough  # 校验 SNI 白名单与双栈 SSRF Pin-IP 后透传，记录连接级元数据审计
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；客体客户端基于合并瞬态信任包验证上游原始公网证书或镜像自带 CA（证书锁定或双向 mTLS 正常通过，未经代理重签）。
- 执行 bowl sandbox net-log sbx-pin --decision passthrough --host pinned.example.com --json 可查到对应 sni="pinned.example.com" 与 decision="passthrough" 的连接元数据审计事件（非 TTY TSV 明确输出 SNI 列）；未列于策略的其他域名仍保持默认拒绝。

### HP-NET-5 · 查询与流式追踪沙箱脱敏结构化出站审计日志（含 rm 后保留期续查）

- **Given**: 沙箱 sbx-net 已完成至少一次放行与一次拦截的出站请求（含凭证替换事件）。

**When**:

```bash
$ bowl sandbox net-log sbx-net --host api.openai.com --since 2026-12-12T00:00:00Z --limit 20 --json
# 实时排障支持 -f/--follow 流式追踪（与 exec logs -f 一致）；沙箱 rm 后在滚动保留期内仍可按同 id 查询历史审计
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox net-log sbx-net --host api.openai.com --since 2026-12-12T00:00:00Z --limit 20 --json
└─ control.QuerySandboxNetAudit("sbx-net", opts)                            -> (events, nextCursor) # 控制面只读查询（-f 时委托 StreamSandboxNetAudit）
   └─ egress.QueryAudit("sbx-net", opts)                                    -> (events, nextCursor) # 按时间倒序返回脱敏结构化事件（支持 rm 后滚动期查询）
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一合法 camelCase JSON {items: []NetAuditEvent, nextCursor}（非 TTY 默认输出无表头 TSV：EVENT_ID TIMESTAMP KIND DECISION METHOD HOST SNI PATH STATUS RULE SECRET_INJECTED REASON），每条记录包含 eventID、timestamp、kind（http_request / security_event / tls_handshake）、decision、host、sni、matchedRule、secretInjected 与 reason。
- 全部审计记录中严格不包含任何真实凭证明文；查询与流式追踪对沙箱与策略零状态变更。

### HP-NET-6 · 批量删除无引用的宿主机逻辑凭证（支持变参 / stdin -）

- **Given**: 宿主机凭证库中存在逻辑凭证 openai-key 与 old-key，且均未被任何未销毁沙箱的 EgressPolicy.Secrets 引用（若存在占用可先经 bowl sandbox ls --secret <name> 定位并通过 bowl sandbox policy update --remove-secret 解绑）。

**When**:

```bash
$ bowl secret rm openai-key old-key --json
# 支持多位置参数 <name>... 或 stdin '-' 顺序批量删除（如 bowl secret ls -q | bowl secret rm - --json）
```

**Top-Down Flow**:

```text
Bowl CLI: bowl secret rm openai-key old-key --json
└─ control.DeleteSecret("openai-key")                                       -> nil              # 预检无任何未销毁沙箱引用（否则 ErrSecretInUse）
   └─ egress.DeleteSecret("openai-key")                                     -> nil              # 校验无活跃绑定、原子移除宿主机凭证并立即清零内存
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出 2 项 []BatchResult 数组（每项 {target, ok: true}；存在引用冲突项时返回 error.code="ErrSecretInUse" 并以退出码 3 退出；stdin '-' 空输入返回 [] 且退出码 0）。
- 随后执行 bowl secret ls --json 不再包含 openai-key 与 old-key；其余未提及凭证与所有逻辑卷、沙箱均不受影响。

### HP-NET-9 · 不停机热更新或离线更新沙箱出站网络策略（增量增删 / 全量声明式替换）

- **Given**: 沙箱 sbx-net 处于 RUNNING 态（network.mode="egress"，见 HP-NET-2），白名单尚不含 pypi.org，且 /tmp 中存有瞬态工作文件与活跃后台 exec 进程。

**When**:

```bash
# 方式 A：服务端原子增量热更新（与 --network-policy 互斥，完整保留既有规则、无并发覆盖；亦支持 --remove-allow-domain / --add-deny-domain / --remove-deny-domain / --add-passthrough-domain / --remove-passthrough-domain / --remove-secret）
$ bowl sandbox policy update sbx-net --add-allow-domain pypi.org --json

# 方式 B：全量声明式替换（支持文件路径或 stdin '-'；停机态支持 --network none 自动清空 Policy，或 --network egress 组合 --network-policy / --add-* 一步切换）
# $ bowl sandbox policy update sbx-net --network-policy ./policy-v2.json --json
```

**Top-Down Flow**:

```text
Bowl CLI: bowl sandbox policy update sbx-net --add-allow-domain pypi.org --json
└─ control.UpdateSandboxNetwork("sbx-net", patch)                           -> SandboxInfo      # 服务端单事务原子合入 NetworkPatch（无并发覆盖；运行态切模式返回 ErrSandboxRunning）
   └─ sandbox.UpdateNetwork("sbx-net", patch)                               -> SandboxInfo      # 原子校验并持久化新策略，整体替换运行态内存 Egress 占位符（不污染 ExecDefaults.Env）
      └─ egress.ReloadPolicy("sbx-net", nextPolicy)                         -> NetAttachment    # 原子校验并热替换运行期 L7 策略与占位符映射
```

**Then (E2E Observable Outcomes)**:

- 退出码为 0；stdout 输出单一合法 camelCase SandboxInfo JSON（-q 仅输出 sbx-net），state 保持 "RUNNING"，network.policy.rules 已包含 pypi.org 且原有规则（如 api.openai.com）完整保留。
- 立即在 sbx-net 内执行 bowl sandbox exec sbx-net -- curl -sSI https://pypi.org/ 放行成功，无需重启沙箱；/tmp 原有瞬态文件与已有后台 exec 进程均零中断；若变更涉及凭证绑定调整，运行态内存占位符整体替换（已解绑旧占位符立即清除、新占位符对后续新发起的 exec 立即生效，绝不改写更新前已启动进程的 environ 且绝不残留于持久化 ExecDefaults.Env）；若新增允许域名被既有拒绝规则遮蔽，stderr 输出明确告警且不污染 stdout JSON。
- 执行 bowl status --volume rootfs --branch main --json 仍显示 dirty=false。

## 2. 快速路径表（只读列举与查询操作）

| **ID** | **操作** | **When** | **Top-Down Call** | **Expected Outcome** |
| --- | --- | --- | --- | --- |
| **HP-NET-7** | 列举宿主机逻辑凭证元数据 | bowl secret ls --json | Bowl CLI -> control.ListSecrets("", limit) -> egress.ListSecrets("", limit) -> ([]SecretMeta, nextCursor) | 退出码 0；JSON 返回统一分页信封 `{"items":[...],"nextCursor":"..."}`（每项含 name、formatHint、fingerprint、createdAt、updatedAt，绝不含明文，空列表返回 `{"items":[],"nextCursor":""}`）；非 TTY 默认输出无表头 TSV（NAME FORMAT_HINT FINGERPRINT UPDATED_AT，-q 仅输出 NAME）；零状态变更。 |
| **HP-NET-8** | 查询单个逻辑凭证元数据 | bowl secret inspect openai-key --json | Bowl CLI -> control.GetSecretMeta("openai-key") -> egress.GetSecretMeta("openai-key") -> SecretMeta | 退出码 0；返回 openai-key 的 SecretMeta JSON（含不可逆短指纹 fingerprint，绝不含明文）；零状态变更。 |
