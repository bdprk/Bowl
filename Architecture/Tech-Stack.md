# Tech Stack

> **Canon Tech Stack [Active] — READ-ONLY** · Parent: [Bowl — Architecture Canon](./README.md) · 记录已锁定的 Tier A 存储引擎、驱动、工具链与核心数据结构选型，用于满足各模块黑盒契约与红线。所有具体技术栈绑定严格隔离在本页，绝不泄漏至 Happy Paths 或模块契约文档。仅通过 **/canon** 编辑。

## 1. 运行时与构建硬约束

- **单模块与静态编译**: 单一根 Go 模块（GOWORK=off），bowld / bowl / bowl-guest 全量强制 GOOS=linux CGO_ENABLED=0 静态交叉编译且禁止 -s -w 剥离符号表；所有强依赖 CGO 或动态 dlopen 原生库的嵌入式引擎（如 mattn/go-sqlite3、sqlite3mc、duckdb-go、Turso/Limbo）均不可嵌入 bowld。
- **裸机 Linux 最小权限运行基线**: 单一静态编译（CGO_ENABLED=0）bowld 二进制直接部署于裸机 Linux（不依赖 Docker/Alpine 容器封装），按三层 OS 隔离边界强制最小权限：（1）bowld serve（控制面与存储引擎）以专用非 root OS 用户（UID/GID 10001）运行，读写权限严格限定于 /var/lib/bowl/data 与 /run/bowl，无需 CAP_NET_ADMIN，并在非 root RLIMIT_MEMLOCK 受限时对 mlock 做优雅降级；（2）bowld egress（L7 代理与凭证注入器）作为由 systemd 独立托管的零权限进程运行于 UID/GID 65532，配置空能力边界集（CapabilityBoundingSet 为空）、NoNewPrivileges=yes、InaccessiblePaths=/var/lib/bowl/data 及进程内 Landlock 与 seccomp 约束，并由 systemd 自动重启以避免父子进程自愈死锁；（3）Firecracker MicroVM 经 Firecracker jailer 按单 VM 隔离（每 VM 独立 chroot、专用 UID/GID、cgroup v2 与官方 seccomp 过滤器）访问 /dev/kvm，与 /var/lib/bowl/data（secrets.db、control.db、Pebble 存储、逻辑卷与 egress-logs/ 审计日志）物理隔离。
- **双进程 Egress 隔离边界**: bowld serve（UID/GID 10001）与独立 systemd 托管的 bowld egress（UID/GID 65532）通过受严格目录权限与 SO_PEERCRED 校验（严格限定 UID 10001 ↔ UID 65532）的本地 Unix 域套接字交互——控制面经 /run/bowl/egress-ctl.sock 下发出口策略绑定与运行时占位符映射，审计事件经 /run/bowl/egress-audit.sock 流向 bowld serve 异步批量落盘；控制/审计 IPC 套接字与每 VM 独立的 vsock 套接字目录（/run/bowl/egress-vms/<sandboxID>.sock）严格分离，确保 bowld egress 绝不打开任何嵌入式数据库文件或竞争文件锁。
- **支持的两套后端部署组合**: 组合 A 为单机零运维裸机默认 **pebble + sqlite**（单机裸机零外部数据库依赖启动，支持完全离线模式）；组合 B 为外部关系库模式 **pebble + pgsql**（用于外部托管数据库与多节点演进）。

## 2. 模块与技术栈映射表

| **模块 / 有状态域** | **已锁定引擎与落盘形态** | **承接契约与红线** | **物理隔离与关键约束** |
| --- | --- | --- | --- |
| [object-store](./Modules/Server/object-store.md)（不可变对象块） | 本地原始 CAS / Pack 文件 + 可选 S3 / MinIO 冷层；对象状态元数据与有界同步批次历史（sync_batches）持久化归控制面 ControlStore | OBJ-INV-1/2/3（不可变、ReadRange、仅 SYNCED 后显式 EvictLocal、禁自动 LRU） | 原始大对象绝不入 Pebble 或 SQLite；高频冷读局部范围位图单独批处理，避免争用控制面写锁 |
| [layer](./Modules/Server/layer.md)（已封存不可变层） | **Pebble v2**（宿主机本地全局节点存储：分层 Merkle 目录树 + 大目录有序 B-Tree 分块） | LAYER-INV-1/2/3（叠层结合律、深度无关 Stat/ReadFile、前缀内增量 Diff） | 所有部署组合下热数据面均驻留宿主机本地，切勿远程化；共享堆外块缓存与文件句柄缓存 |
| [layer](./Modules/Server/layer.md)（可写 Upper 工作区） | **Pebble v2（Upper 元数据）+ 服务端本地 SSD 文件（Upper 数据）** | LAYER-INV-3、GIT-INV-2（服务端进程重启完整保留未提交工作区，整机硬断电安全依赖服务端内核刷盘或 bowl commit） | 写入服务端 Linux 页缓存与 Pebble（不额外施加 pebble.Sync 或同步物理盘 fsync 开销，交由服务端 Linux 内核异步刷盘）；客户端 fsync 刷达服务端页缓存与 Pebble 即返回 0 |
| [git](./Modules/Server/git.md)、[oci](./Modules/Server/oci.md)、[volume](./Modules/Server/volume.md)、[sandbox](./Modules/Server/sandbox.md) | **双后端 ControlStore**：默认 **SQLite WAL**（modernc.org/sqlite，control.db）；外部模式 **PostgreSQL**（jackc/pgx/v5）；均由 **sqlc** 双目标生成 | GIT-INV-1/2、OCI-INV-1/2、VOL-INV-1/2/3、CTRL-INV-2/3、SBX-INV-1/2/3 | 规范化 volumes（含 owner_sandbox_id 托管归属）、sandbox_mounts（含 resolved_commit 只读分支收敛快照）与 sandbox_secret_refs 子表；git 分支头（HeadCommitID）单行原子推进，提交元数据持久化 subpath_source 并在同事务追加 git_reflog 流水账；高频配额校验走内存原子计数 |
| [control](./Modules/Server/control.md)（活跃 Session、Lease 与分支头缓存） | **Session & Lease All in ControlStore**（SQLite control.db / PostgreSQL 持久化 sessions 表，含 client_id、mount_path、state、expires_at、last_err）；仅 per-(volumeID, branch) latestHeadCommitID 保留纯内存缓存 | CTRL-INV-1/2/3（单写者互斥、持久化挂点与失联 LastErr 可观测、分支只读快照一致性、重启批量标 STALE） | 取消纯内存会话表与内存/DB 混合复杂度，全部会话与续期直落 SQLite/PG；bowld 启动单条 SQL 将遗留 ACTIVE 批量标为 STALE（last_err="server restarted"），历史记录留存不做额外定时清理 |
| [sandbox](./Modules/Server/sandbox.md)（VMM 计算运行时） | **多态 VMM Go 接口** + 首个实现 **Firecracker**（Linux KVM MicroVM，jailer 隔离）+ VMM 无关的 bowl-guest / vsock 协议 | SBX-INV-1/2/3、EGRESS-INV-1（绝对 OS/控制面隔离、不可绕过出站、持久直通与 /tmp 瞬态配额、不停机热提交） | 严禁向 sandbox 编排层泄漏 Firecracker API / jailer / KVM 细节；零 virtio-net/TAP/CAP_NET_ADMIN，动态热挂载与出站隧道统一走每 VM 独立 vsock UDS（/run/bowl/egress-vms/<sandboxID>.sock）+ bowl-guest |
| [egress](./Modules/Server/egress.md)（SecretCatalog 密库） | **物理隔离密库**：SQLite 模式独立 **secrets.db**（0600，secure_delete=ON）；PG 模式独立 secrets Schema / 库；应用层信封加密 | EGRESS-INV-2（静态加密、零泄露、删除与解绑立即内存清零） | 仅由 bowld serve（UID 10001）访问，对 bowld egress 与 MicroVM 不可见；严禁与 control.db 混放或随 control.db 同步 S3；KEK 绝不入库；运行时占位符经 SO_PEERCRED 校验的 /run/bowl/egress-ctl.sock 下发，仅存 RAM 且用 []byte 清零 |
| [egress](./Modules/Server/egress.md)（AuditReader / net-log） | **统一宿主机本地按容量轮转 SQLite WAL 分段**（egress-logs/egress_<seq>.db，modernc.org/sqlite） | HP-NET-5（sandboxID 逆序游标分页 + kind/decision 过滤）、EGRESS-INV-2、容量滚动保留 | 独立 systemd 托管的 UID/GID 65532 bowld egress 进程经 SO_PEERCRED 校验的本地 UDS（/run/bowl/egress-audit.sock）向 bowld serve 流式上报，绝不直接打开 SQLite 文件；无论 sqlite 还是 pgsql 模式均统一走本地 SQLite 分段，不污染 PG IOPS；封存段 O(1) os.Remove() 淘汰 |
| [mount](./Modules/Client/mount.md) & [Bowl CLI](./Modules/Client/Bowl-CLI.md) | **无全局守护进程：每挂点独立轻薄 FUSE 后台进程**（单挂点本地控制 UDS + 本机非持久暂存文件，零 DB 引擎） | MOUNT-INV-1/2/3（失联 Fail-Closed STALE、仅 nlink==0 暂存、软链防逃逸、预提交刷脏写停顿） | 客户端零全局常驻代理（mounts/cwd 直拉服务端 ControlStore）；预提交刷脏 Linux 客户端走 syncfs、macOS 客户端对追踪到的可写打开/映射文件逐个 fsync；强制禁止 cmd/bowl 与 cmd/bowl-guest 传递依赖 Pebble 或 SQLite |

## 3. 已锁定技术决策（TD-*）

### TD-1 · 双后端存储组合（pebble + sqlite 与 pebble + pgsql）

- **Scope**: object-store、layer、git、oci、volume、control、sandbox、egress 全部 12 个有状态域。
- **Decision**: 收敛为两套官方支持的持久化组合——单机默认 **pebble + sqlite**（零外部依赖）与外部关系库 **pebble + pgsql**（多节点与托管 HA 演进路径）；热数据面（Pebble v2 + 本地 CAS/Pack）在两种模式下均保持宿主机本地嵌入。
- **Ruled Out & Why**: 淘汰“全量单押 Pebble”（已暴露控制面全量载入内存、缺二级索引、多实体跨表原子性缺失与审计日志删除写放大问题）；淘汰嵌入式 Raft/etcd 与 LiteFS（运维复杂度高于托管 PostgreSQL，且 LiteFS 叠加 FUSE 层与单写上限不适于宿主守护进程）。
- **Guardrails & Evolution Trigger**: 单机默认走 SQLite（可选 Litestream v0.5 / VACUUM INTO 同步 S3 灾备）；当出现多宿主机共享可变控制面、RTO < 15s 自动故障切换、持续非批量控制面写事务 > 1,000–2,000 tx/s 或控制面数据 > 50–100 GB 时切换至 PostgreSQL 组合。

### TD-2 · 纯 Go SQLite 驱动统一锁定 modernc.org/sqlite

- **Scope**: bowld 内全部 SQLite 存储区（control.db、secrets.db、egress-logs/egress_<seq>.db）。
- **Decision**: 全仓唯一标准 SQLite 驱动锁定为纯 Go 的 **modernc.org/sqlite**；连接基线采用读写分离池（写池 SetMaxOpenConns(1) + 显式 BEGIN IMMEDIATE；读池 mode=ro 并发读），统一启用 PRAGMA journal_mode=WAL、synchronous=NORMAL（密库用 FULL）、busy_timeout=5000、foreign_keys=ON、cache_size=-16000。
- **Ruled Out & Why**: 淘汰 mattn/go-sqlite3（破坏 CGO_ENABLED=0 静态交叉编译）；淘汰 ncruces/go-sqlite3（v0.34+ 切换 wasm2go 后二进制更大、多连接 Wasm 内存开销更高且无法与嵌入式 Litestream v0.5 同进程共存）；淘汰 bbolt/badger（无 SQL 索引且存在文件不收缩或 vlog GC 抖动）。
- **Guardrails & Evolution Trigger**: 严禁同一进程混用两套 SQLite 驱动（Linux POSIX fcntl 锁按进程生效，双驱动锁表分离会导致静默 WAL 损坏）；CI 守门校验 cmd/bowl 与 cmd/bowl-guest 零传递依赖 modernc.org/sqlite。

### TD-3 · 控制面接口多态、sqlc 双目标代码生成与双后端锁语义对齐

- **Scope**: object-store（对象状态与持久化 sync_batches）、git、oci、volume、control（sessions/leases）、sandbox（含持久化 Mounts、ExecDefaults、StartedAt/ExitedAt/ExitReason/ExitCode）、egress（SecretCatalog），承接 OBJ-INV-3、CTRL-INV-1/2/3 及跨实体删除引用保护。
- **Decision**: 通过窄 Go 接口（ControlStore、SecretStore，严禁泄漏 *pebble.Metrics 或 *sql.DB 等底层类型）实现多态；使用 **sqlc** 在 sqlc.yaml 中配置双目标——sqlite（生成 database/sql 代码对接 modernc.org/sqlite）与 postgresql（生成原生 pgx/v5 代码），配合 //go:embed 独立维护 migrations/sqlite/ 与 migrations/postgres/。
- **Ruled Out & Why**: 淘汰“手写跨库可移植 SQL”与 ORM（放弃各库原生原语且引入脆弱方言转换）；sqlc 生成代码自带 // Code generated 头，天然兼容仓库零注释 ast-grep 守门。
- **Guardrails & Evolution Trigger**: 严禁假设 SQLite 与 PostgreSQL 事务并发语义等价——SQLite 靠 BEGIN IMMEDIATE 全局串行写，PostgreSQL 默认 READ COMMITTED 下必须在 DeleteVolume / DeleteBranch / DeleteSecret、git 分支头推进（含提交元数据 subpath_source 落盘与同事务追加 git_reflog 流水账）与 control sessions 单写端抢占及 SwitchSessionBranch 原子切分支路径上显式使用 SELECT ... FOR UPDATE 配合部分唯一索引/外键约束（SQLite 借助 BEGIN IMMEDIATE + 部分唯一索引保证同分支单 ACTIVE 写会话，bowld 启动单条 SQL 将遗留 ACTIVE 批量置为 STALE）；统一由应用侧生成 string ID 与领域错误码（ErrNotFound / ErrConflict / ErrInUse），两套后端在 CI 共享同一套 Contract Tests。

### TD-4 · Egress 审计日志统一采用本地按容量轮转 SQLite WAL 分段

- **Scope**: egress AuditReader（HP-NET-5 net-log、EGRESS-INV-2、容量滚动保留）。
- **Decision**: 无论 pebble + sqlite 还是 pebble + pgsql 模式，审计日志统一落盘在宿主机本地 **egress-logs/egress_<seq>.db**：按容量优先轮转（默认单段 32–64 MiB，总上限预留 1 段余量），封存段经 wal_checkpoint(TRUNCATE) 后以 mode=ro&immutable=1 供查询，淘汰时经引用计数安全关闭后直接 O(1) os.Remove()；仅建 2 个索引——主索引 (sandbox_id, event_seq DESC) 与局部告警索引 (sandbox_id, kind, decision, event_seq DESC) WHERE kind != 1 OR decision != 1；QueryAudit 与 StreamAudit 按 sandbox_id 跨存活分段查询（支持 Host/SNI 与 Since 过滤及 -f/--follow 实时订阅通知），且沙箱 rm 后在滚动分段淘汰前仍可续查历史事件。
- **Ruled Out & Why**: 淘汰 Pebble（过滤稀有 deny 需全扫或承受多索引写放大，DeleteRange 存在压缩滞后与快照阻塞）；淘汰 PG 分区表（避免高频代理日志污染控制面 PG IOPS 与分区维护）；淘汰 Grafana Loki（高基数 sandbox_id/host/sni 触发标签爆炸与 6–7 GB 内存开销）；淘汰内置 JSONL + DuckDB（duckdb-go 破坏 CGO_ENABLED=0、外部 CLI 存在 发行版/libc 兼容与 fork 开销、JSONL 缺索引不适配高频单沙箱逆序点查且边写边读存在半行/未封口 Zstd 风险）。
- **Guardrails & Evolution Trigger**: 由独立的 systemd 托管 UID/GID 65532 bowld egress 进程通过经 SO_PEERCRED 严格校验（限定 UID 65532 → UID 10001）的独立本地 Unix 域套接字（/run/bowl/egress-audit.sock）向 bowld serve 异步批量写（500–1k 行/批或 250ms），落盘前双层脱敏；洪峰缓冲满时绝不阻塞代理转发，优先丢弃 allow 请求、保全 security_event 与 deny 并注入限频溢出事件。离线复杂分析可直接用外部 DuckDB 只读挂载 egress_*.db 或后续增加纯 Go parquet-go 刷 S3；仅在多机实时集中全文检索或单机持续 > 10k–25k EPS 交互查询时，再在 AuditStore 后接入 VictoriaLogs / ClickHouse。

### TD-5 · 宿主机密库物理隔离与信封加密

- **Scope**: egress SecretCatalog，严格承接红线 EGRESS-INV-2。
- **Decision**: SQLite 模式下密库物理独立为 **secrets.db**（权限 0600，启用 PRAGMA secure_delete=ON）；PG 模式下使用独立 secrets Schema / 库；应用层采用每条密钥独立随机 256-bit DEK（由外部 KEK 包裹）的 AES-256-GCM 信封加密（零新增加密依赖且规避单密钥 2^32 nonce 上限），强制绑定 AAD（密钥身份 + 版本 + 用途），内存全程使用 []byte 并在删除/解绑/轮换替换/使用后执行 clear(buf) + runtime.KeepAlive(buf)；入库前硬拒含 \r/\n/\0 的控制字符明文并计算 12 位小写 hex SHA-256 不可逆短指纹 Fingerprint；原地轮换真值时同步经 /run/bowl/egress-ctl.sock 向 bowld egress 原子热推送新密钥字节并立即清零旧值。
- **Ruled Out & Why**: 淘汰将 secrets 表混入 control.db（防止 control.db 开启 Litestream / S3 备份时连带外泄密钥）；淘汰现有单文件 JSON 全量重写且使用不可变 Go string 存明文的 vault 实现（无法清零内存且缺游标分页）。
- **Guardrails & Evolution Trigger**: KEK 绝不落入数据库或与备份同桶存放；受非 root 进程 RLIMIT_MEMLOCK 限制时仅对极小 KEK 尝试 mlock 并允许优雅降级；多节点或合规托管时通过 KeyUnwrapper 接入 Cloud KMS / OpenBao Transit。

### TD-6 · layer 持久化树结构与跨存储引擎崩溃一致性协议

- **Scope**: layer（LAYER-INV-1/2/3）与 object-store（OBJ-INV-1/2/3）及控制面协调 GC。
- **Decision**: 已封存不可变层在 Pebble v2 中采用**「分层 Merkle 目录树 + 大目录有序 B-Tree 分块（>128 项分块，扇出 64–128）」**的内容寻址节点存储，每个 LayerID 仅指向 RootNodeHash；未封存 Upper 元数据持久化写入 Pebble v2（不施加同步 pebble.Sync 物理盘刷盘开销，交由服务端 Linux 内核异步刷盘）、文件数据落地于服务端本地 SSD 文件，从而保证 bowld 进程重启后未提交工作区 0 丢失；客户端 fsync/fdatasync 刷达服务端 Linux 页缓存与 Pebble 即返回 0（服务端整机硬断电安全依赖服务端内核刷盘或显式 bowl commit）；SealUpper 时原地冻结/封存为不可变增量层 Merkle 树节点并提交控制面事务，随后重置分支工作区为空；跨存储引擎（SQLite/PG ↔ Pebble ↔ CAS 文件）严禁实现 2PC，统一采用**「数据先行 + createdBefore 宽限期 GC」**崩溃一致协议。
- **Ruled Out & Why**: 淘汰沿用按层平铺键值（增量存法违反深度无关 Stat，全量复制违反前缀增量 Diff 与写放大）；淘汰扁平路径 Prolly 树（目录 mv 重命名与 OCI opaque 清空含 5 万文件目录时需重写 5 万条路径键，而 Merkle 目录树仅需 O(1) 替换子树哈希指针且实现显著更简）。
- **Guardrails & Evolution Trigger**: 未改动文件永久复用原 NodeHash 与单调分配的 InodeID；whiteout 与 opaque 作为一等节点标记进入增量层确保 StackLayers 结合律；写入顺序严格遵循“先落盘 fsync 不可变对象与 Pebble 树节点 → 再提交控制面事务”，删除顺序严格遵循“先提交控制面摘除引用 → 再异步宽限期 GC 回收”，且协调 GC 必须同时向 layer.GC 传入 liveLayerIDs 与活跃分支持久化 liveUpperIDs 根集防误扫；sync_batches 在 ControlStore 按容量/保留期滚动清理过旧终态记录，bowld 重启时将中断的 SYNCING 对象复位为 LOCAL 并将对应运行中批次标记为 SYNC_ERROR 供追溯与幂等重跑。

### TD-7 · 多态 VMM 运行时接口与首个实现 Firecracker

- **Scope**: sandbox 模块（SBX-INV-1/2/3、HP-SBX-1..21）与 egress 沙箱出站传输边界（EGRESS-INV-1、HP-NET-2..4, 9）。
- **Decision**: 在 sandbox 内定义与具体虚拟化后端解耦的窄 Go 多态 VMM 接口（仅覆盖 VM 生命周期 Start / Pause / Resume / Stop / Destroy / WaitExit、宿主-Guest 传输通道如 vsock、出站隔离绑定与 CPU/内存配额），首个生产实现锁定裸机 **Firecracker（Linux KVM MicroVM）**并强制经由 Firecracker **jailer** 运行（每 VM 独立 chroot、专用 UID/GID、cgroup v2 与官方 seccomp 过滤器）；Firecracker 零配置 virtio-net 网卡、零宿主机 TAP 设备、零宿主机 netns/eBPF 编排且零 CAP_NET_ADMIN 权限，从构造上彻底消除 L2 东西向连通性。当 NetworkMode == "none" 时，Guest 仅保留环回接口且宿主机不创建任何出站 vsock 监听器；当 NetworkMode == "egress" 时，每台 VM 绑定独立的宿主机 virtio-vsock Unix 域套接字（/run/bowl/egress-vms/<sandboxID>.sock），由宿主机侧套接字归属关系强绑定 sandboxID 身份（绝不信任 Guest 自报身份）；运行期 ReloadPolicy 由 bowld serve 经 /run/bowl/egress-ctl.sock 下发至 bowld egress 原子切换该 sandboxID 的内存策略与占位符指针（零 VM 重启，none <-> egress 模式切换因 none 不创建出站 vsock 监听器而限定停机态）；启动期 bowl-guest 读取客体根卷原系统 CA 信任包并与 NetAttachment.TrustBundle 代理根 CA 片段合并为 tmpfs 瞬态只读组合包再指向 SSL_CERT_FILE 等 5 个替换式环境变量（零持久根卷污染，确保 Passthrough 与镜像自定义 CA 正常校验）。bowl-guest 在 Guest 内创建本地 TUN 设备与轻量纯 Go 用户态 TCP/IP 桥接，将全部出站 TCP 流与 DNS 查询透明封装经 vsock 转发至 bowld egress；bowld egress 在协议层完全不提供任意 UDP 转发能力，使非受控 DNS 的 UDP/QUIC 阻断即使面对 Guest root 亦不可绕过。Guest 内代理（bowl-guest）固定担任纯保活 PID 1，与宿主-Guest 控制/流式执行（含 PTY 分配与窗口缩放、受托管后台进程有界日志缓冲，随沙箱 Stop/Destroy 清理）/流式文件树拷贝/出站隧道协议严格保持 VMM 无关，供后续所有 VMM 后端 100% 复用；FileTreeStream（CopyTo/CopyFrom）在 CLI ↔ bowld ↔ bowl-guest 线上传输统一锁定标准 PAX tar 流编码（支持精确文件长度、权限位、mtime、空目录与软链字面传输，RUNNING 态由 bowl-guest 在 Guest 挂载视图内原子临时文件替换落盘，STOPPED/ERROR 态由 bowld 直接面向 volume 持久化工作区打包/解包）。
- **Ruled Out & Why**: 不将 sandbox 编排层直接硬绑定到 Firecracker（确保未来接入其他 VMM 无需重写上层状态机与挂载逻辑）；v1 不选共享宿主机内核的纯容器运行时（runc / cgroup 对不受信 Agent 负载的隔离强度弱于硬件虚拟化 MicroVM，难以强保障 SBX-INV-1）；淘汰基于宿主机 TAP / 网桥 / netns / eBPF 的 virtio-net 方案（强依赖 CAP_NET_ADMIN、引入宿主机 L2/L3 网络面攻击与东西向隔离复杂度，且破坏 Guest 侧 VMM 无关网络抽象）。
- **Guardrails & Evolution Trigger**: 原生 Firecracker 不支持运行期动态热插拔新的 virtio-blk / virtio-fs PCI 设备，因此 AttachMount / DetachMount、持久路径直通（SBX-INV-2）、/tmp 瞬态配额由 sandbox 就地按 ResourceLimits.EphemeralBytes/EphemeralEntries 硬限额计量（零跨层上报 volume）、只读分支挂载缓存失效刷新（RefreshReadMount + AckBranchHead）、热提交写停顿与优雅停机刷脏（SBX-INV-3，期间同步由 bowl-guest 在 Guest 内对目标挂载点执行 syncfs 刷清 OS 页缓存脏页，与客户端挂载预提交刷脏语义完全对齐；超时到期由宿主机 VMM 强杀）与出站流量隧道（EGRESS-INV-1）统一通过宿主-Guest 传输通道（vsock + bowl-guest）完成，既规避 Firecracker 限制又天然跨未来全部 VMM 通用；每 VM vsock 套接字（/run/bowl/egress-vms/<sandboxID>.sock）须与控制/审计 IPC 套接字（/run/bowl/egress-ctl.sock、/run/bowl/egress-audit.sock）严格分目录与权限隔离，且 jailer 物理阻断任何 MicroVM 访问 /var/lib/bowl/data；sandbox 编排层严禁引用 Firecracker REST API 结构体、jailer 参数或 /dev/kvm ioctl；单测与无 KVM CI 使用 Fake/Mock VMM 完整覆盖状态机，真机 Firecracker E2E 在缺少 /dev/kvm 时按 AGENTS.md 执行 t.Skipf。后续演进路径：需要原生 virtio-fs / GPU 透传 / 大内存热插拔时接入 **Cloud Hypervisor**，需要 macOS 本地原生沙箱时接入 **Apple Virtualization.framework / libkrun**，无 KVM 嵌套虚拟化环境兜底时接入 **gVisor / QEMU**，上述后端均直接复用同一套 vsock + bowl-guest 控制与出站隧道传输。
