# egress

> **Canon Module Spec [Draft] — READ-ONLY** · Parent Index: [Bowl — Architecture Canon](../../README.md) · Happy Paths: [Network & Secrets](../../Happy-Paths/Network-Secrets.md) · 理想目标契约（非当前代码），仅通过 **/canon** 演进。

## 1. Purpose, Non-Goals & Allowed Dependencies

- **Owns**: 作为与具体内核拦截或代理实现解耦的单机沙箱网络安全与凭证治理引擎，提供：（1）宿主机侧逻辑凭证目录（Secret Vault，支持凭证明文录入/更新、控制字符校验、不可逆短指纹与元数据查询、防在用删除与内存即时清零，永不回显明文）；（2）按沙箱生命周期绑定、运行期热重载与解绑的不可绕过网络隔离与 L7 透明安全代理（默认拒绝且空策略 Fail-Closed、东西向沙箱硬隔离、双栈私网/宿主机/云元数据防 SSRF、非受控 DNS 的 UDP/QUIC 阻断与 Alt-Svc 剥离、Explicit Deny > Explicit Allow > Default Deny 规则裁决、HTTP/1.1 与 HTTP/2 含 gRPC 及 SSE 零全量缓冲流式转发、显式授权 WebSocket、强制 SNI == Host 一致性校验、显式 Passthrough 域名处理证书锁定/mTLS 直通、拟真占位符限定 Header 凭证替换与兼容静态头注入、受管鉴权头排他校验、流式滑动窗口响应回显擦除与定长响应头修正，以及产出供 sandbox 与客体系统 CA 合并的瞬态代理根 CA 片段与占位符环境变量）；（3）默认 metadata 级、双层脱敏的三类结构化出站审计事件查询与实时流式追踪（支持沙箱销毁后滚动保留期内续查）。
- **Does Not Own**: 沙箱计算进程生命周期、挂盘命名空间与瞬态合并 CA 信任包构建/覆挂执行（由 sandbox 负责将客体根卷原有系统 CA 与本模块产出的代理根 CA 片段合并为瞬态只读组合包并注入客体且不污染 volume）；逻辑卷、Git 版本图谱、OCI 镜像与对象存储；宿主机 POSIX 挂载代理（由 mount 负责）；入站公网端口暴露与 Preview 网关、异步 HITL 人工审批流、协议级动态签名/令牌交换（如 AWS SigV4、OAuth2 JWT）、Canary 泄露自动停机熔断、按规则全量 Body 捕获及自定义外部内容审查脚本扩展（均延至 v2）。
- **Allowed Dependencies**: *None（叶模块）*。

## 2. Public Interfaces

*按调用方意图（Intention Group）组织 Go 风格接口、局部领域类型、可观察处理规则与语义错误，不暴露任何内核数据面机制、防火墙规则、虚拟网卡、代理引擎、加密库或进程隔离细节。*

### Shared Core Types

*NetworkMode 声明沙箱离线或受控出站模式；EgressPolicy 描述声明式 L7 过滤、Passthrough 直通域名、逻辑凭证绑定与连接/带宽/DNS 限额；NetAttachment 承载产出给 sandbox 的代理根 CA PEM 片段与占位符环境变量覆写（不直接覆盖客体系统 CA 信任库）；NetAuditEvent 与 AuditQueryOptions 描述脱敏结构化出站审计记录及过滤/追踪条件。*

```go
type NetworkMode string    // "none" (default) | "egress"
type AuditLevel string     // "none" | "metadata"
type AuditEventKind string // "http_request" | "security_event" | "tls_handshake"

type SecretMeta struct {
    Name        string
    FormatHint  string    // optional placeholder prefix hint (e.g. "sk-", "ghp_")
    Fingerprint string    // irreversible short digest (12-char lowercase hex SHA-256) for rotation verification
    CreatedAt   time.Time
    UpdatedAt   time.Time
}

type L7Rule struct {
    Name           string
    Allow          bool       // Explicit Deny overrides Explicit Allow; unmatched defaults to Deny
    Scheme         string     // "http" | "https" (empty matches both for deny; allow defaults to "https")
    Port           uint16     // 0 defaults to 80 (http) / 443 (https)
    Domains        []string   // exact host or leading "*.domain" wildcard; NUL/CIDR rejected
    Methods        []string   // empty matches any HTTP method
    PathPrefixes   []string   // exact path or trailing "*" prefix match
    AllowWebSocket bool       // false by default; explicit opt-in for validated WebSocket upgrade
    Audit          AuditLevel // empty inherits DefaultAudit
}

type SecretBinding struct {
    SecretRef       string   // references a SecretMeta.Name in host SecretCatalog (never plaintext)
    EnvVar          string   // non-empty injects high-entropy format-preserving placeholder; empty uses static header injection
    Header          string   // target HTTP header (e.g. "Authorization", "x-api-key"); body/URL substitution strictly forbidden
    Format          string   // header template containing "${SECRET}" (default "${SECRET}")
    Domains         []string // HTTPS-only allowed destination hosts; plaintext HTTP strictly rejected
    AllowUnmanagedHeader bool     // false by default (secure-by-default): rejects unmanaged third-party credentials in Header; set true to opt out
}

type NetLimits struct {
    MaxConns        uint32 // 0 uses platform default cap
    RateBytesPerSec uint64 // 0 uses platform default cap
    MaxDNSQPS       uint32 // 0 uses platform default cap
}

type EgressPolicy struct {
    Rules              []L7Rule
    PassthroughDomains []string        // explicit TLS passthrough for cert-pinning/mTLS (no L7 rules or SecretBindings)
    Secrets            []SecretBinding
    Limits             NetLimits
    DefaultAudit       AuditLevel      // empty defaults to "metadata"
}

type NetAttachment struct {
    SandboxID    string
    Mode         NetworkMode
    PolicyHash   string
    TrustBundle  []byte            // transient proxy root CA PEM fragment (merged with guest system CAs by sandbox)
    EnvOverrides map[string]string // placeholder env vars only; runtime CA env vars are wired by sandbox to merged bundle
    BoundAt      time.Time
}

type NetAuditEvent struct {
    EventID        string
    Timestamp      time.Time
    SandboxID      string
    Kind           AuditEventKind
    Method         string
    Host           string
    SNI            string
    Path           string
    Port           uint16
    Status         int
    Decision       string // "allow" | "deny" | "passthrough"
    MatchedRule    string
    Reason         string
    SecretInjected bool
    DurationUs     uint64
    ReqBytes       uint64
    RespBytes      uint64
}

type AuditQueryOptions struct {
    Kind     *AuditEventKind
    Decision string     // "allow" | "deny" | "passthrough"
    Host     string     // exact or wildcard match against Host or SNI
    Since    *time.Time // optional inclusive lower timestamp bound
    Follow   bool       // used by StreamAudit to follow newly appended events
    Cursor   string
    Limit    uint32
}
```

### Intention 1：宿主机逻辑凭证目录（Secret Vault Catalog）

*托管宿主机侧逻辑凭证的录入、原地轮换、短指纹元数据查询与受保护删除，确保明文永不回显且不被在用沙箱误删。*

```go
type SecretCatalog interface {
    PutSecret(name string, value []byte, formatHint *string) (SecretMeta, error)
    GetSecretMeta(name string) (SecretMeta, error)
    ListSecrets(cursor string, limit uint32) (items []SecretMeta, nextCursor string, err error)
    DeleteSecret(name string) error
}
```

- **PutSecret / GetSecretMeta / ListSecrets / DeleteSecret**: PutSecret 校验合法凭证名与非空明文字节，硬拒绝内嵌非法 HTTP Header 控制字符（\r、\n、\0，返回 ErrInvalidInput），计算 12 位小写十六进制不可逆短指纹 Fingerprint 并持久化保存；原地更新时若 formatHint == nil 则保留原有 FormatHint（显式传入空串则清空），并同步原子刷新已绑定活跃沙箱内存中的凭证真值（旧真值字节立即清零），使后续新建连接即时生效；全部返回值与查询接口仅暴露 SecretMeta 绝不回显明文。DeleteSecret 配合上层 control 的全部未销毁沙箱引用校验（保护 CREATED/STOPPED/ERROR/RUNNING/PAUSED 态），并在本层二次守卫活跃网络绑定（仍被引用返回 ErrSecretInUse），删除时立即清零内存中的凭证字节。**Errors**: ErrSecretNotFound, ErrSecretInUse, ErrInvalidInput。

### Intention 2：沙箱隔离网络绑定、策略热重载与透明执行（Sandbox Network Binding, Hot Reload & Enforcement）

*在沙箱创建期静态校验策略，于运行期原子绑定、不重启热重载或解绑不可绕过的网络隔离、L7 透明安全代理、零暴露凭证替换与代理根 CA 片段。*

```go
type NetworkEnforcer interface {
    ValidatePolicy(mode NetworkMode, policy *EgressPolicy) error
    Bind(sandboxID string, mode NetworkMode, policy *EgressPolicy) (NetAttachment, error)
    ReloadPolicy(sandboxID string, policy *EgressPolicy) (NetAttachment, error)
    Unbind(sandboxID string) error
    GetAttachment(sandboxID string) (NetAttachment, error)
}
```

- **ValidatePolicy（静态校验）**: 校验 mode 为 "none" 或 "egress"（"none" 不得附带非空 policy）；"egress" 允许空规则（严格执行 Default-Deny）；校验全部域名合法且不含空字节或网段 CIDR、全部 SecretRef 存在且仅绑定 HTTPS 目标、严禁 PassthroughDomains 与 L7 规则或 SecretBinding 目标域重叠，以及严禁对非允许规则绑定凭证。**Errors**: ErrSecretNotFound, ErrPolicyInvalid, ErrInvalidInput。
- **Bind / ReloadPolicy / Unbind / GetAttachment（运行期隔离、热重载、代理与凭证边界）**: Bind 为 sandboxID 原子建立不可绕过网络隔离上下文——"none" 仅保留环回并阻断一切外联；"egress" 强制执行东西向隔离、双栈私网/宿主机/云元数据 SSRF 阻断（宿主机独立解析域名并校验目标地址后固定地址建连，防 DNS Rebinding）、非受控 DNS UDP/QUIC 阻断并剥离 Alt-Svc、Explicit Deny > Explicit Allow > Default Deny（空策略 Fail-Closed）、HTTP/1.1 与 HTTP/2（含 gRPC）及 SSE 零全量缓冲流式转发、显式授权且校验握手的 WebSocket、强制 SNI == Host/:authority 一致性校验，以及 PassthroughDomains 经 SNI 白名单与 SSRF 校验后的加密直通。Bind 同步生成每沙箱高熵拟真占位符及瞬态代理根 CA PEM 片段（NetAttachment.TrustBundle）与占位符环境变量（NetAttachment.EnvOverrides），由 sandbox 与客体系统 CA 合并后瞬态只读覆挂。ReloadPolicy 仅对已处于 "egress" 绑定态的 sandboxID 生效（未绑定返回 ErrNotBound，"none" 模式返回 ErrInvalidState），校验新策略后原子替换内存中的 L7 规则、PassthroughDomains、限额与占位符映射表（保留未变更 SecretRef+EnvVar 的既有占位符、立即清零已解绑凭证字节），对后续全部新建出站连接即时生效并返回最新 NetAttachment。凭证替换严格限定声明 Header（禁明文 HTTP 注入、禁 Request Body/URL 盲替、发往未授权域阻断告警、防 302 跨域泄露）；在 EnvVar 非空模式下，Format 定义占位符/真值外层包装模板（如 "Bearer ${SECRET}"），代理精确匹配并替换目标 Header 中的合法占位符而不重复套前缀、不被默认受管鉴权头排他校验（AllowUnmanagedHeader=false）误拦，仅在 AllowUnmanagedHeader=false 时阻断同 Header 中出现的陌生第三方凭据；仅对发生真实注入的请求启用响应头扫描与流式滑动窗口响应体回显擦除，非 SSE 定长响应若擦除导致字节数变化须同步修正 Content-Length 或切换为分块传输编码。Unbind 原子回收隔离网络、吊销并清零内存占位符映射。**Errors**: ErrAlreadyBound, ErrNotBound, ErrInvalidState, ErrSecretNotFound, ErrPolicyInvalid, ErrResourceExhausted, ErrInvalidInput。

### Intention 3：脱敏结构化出站审计查询与实时流式追踪（Redacted Egress Audit）

*按沙箱、事件类型、决策、目标主机/SNI 与时间范围分页查询或实时流式追踪默认 metadata 级的结构化出站审计记录，严格保证零明文凭证落盘与返回。*

```go
type AuditStream interface {
    Next() (NetAuditEvent, bool, error)
    Close() error
}

type AuditReader interface {
    QueryAudit(sandboxID string, opts AuditQueryOptions) (events []NetAuditEvent, nextCursor string, err error)
    StreamAudit(sandboxID string, opts AuditQueryOptions) (AuditStream, error)
}
```

- **QueryAudit / StreamAudit**: QueryAudit 按时间倒序分页返回匹配 Kind、Decision、Host（匹配 Host 或 SNI）与 Since 的 http_request、security_event（默认拒绝、SSRF 阻断、SNI/Host 不一致、非法协议升级、占位符外泄未授权域或陌生第三方凭据拦截）与 tls_handshake 失败事件；审计存储按容量滚动保留且与沙箱活跃态解耦（沙箱 Unbind/销毁后在滚动保留期内仍可按 sandboxID 续查，超出保留期或无记录时返回空列表），全部字段与错误信息强制脱敏绝不含真实凭证字节。StreamAudit 以传输无关流接口按时间正序推送自 Since 起的匹配事件，当 Follow=true 且沙箱处于绑定态时持续追踪新事件直至调用方关闭或沙箱解绑，未绑定时刷完历史匹配事件后干净结束（eof）。**Errors**: ErrInvalidInput。

## 3. 生命周期与核心红线

**生命周期**: 未绑定 ─Bind（校验策略并建立不可绕过隔离与占位符映射）→ BOUND（强制隔离、L7 代理、ReloadPolicy 运行期热重载与脱敏审计）─Unbind（原子回收并清零内存映射；审计按滚动期保留可查）→ UNBOUND

- **EGRESS-INV-1（不可绕过隔离与 Fail-Closed 默认拒绝）**: 所有沙箱出站流量强制经由不可绕过的策略与域名解析边界（严格东西向隔离、双栈私网/宿主机/云元数据防 SSRF、非受控 DNS 的 UDP/QUIC 阻断），且空策略、策略未就绪、SNI 与 HTTP Host 不一致或协议畸形一律 Fail-Closed 阻断。
- **EGRESS-INV-2（零暴露凭证、受限 Header 注入与流式脱敏边界）**: 真实凭证绝不进入沙箱内存、环境变量、文件系统、持久化卷或明文审计日志，严禁经明文 HTTP 注入或向请求正文/URL 盲替；默认对已绑定凭证的受管鉴权头强制执行排他校验（AllowUnmanagedHeader=false 拒绝陌生第三方凭据）、防跨域重定向泄露及不阻塞 SSE 流式传输的响应回显擦除。
