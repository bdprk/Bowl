# Bowl Module DAG

Single-direction module dependency graph (strict DAG, zero cycles). Each module should be built as a self-contained deep module with a minimal public interface.

```mermaid
flowchart TD
    subgraph Client
        cli["bowl-cli"]
        mount["mount"]
    end

    subgraph Server
        control["control"]
        sandbox["sandbox"]
        volume["volume"]
        egress["egress"]
        ingress["ingress"]
        oci["oci"]
        layer["layer"]
        objstore["object-store"]
        task["task"]
    end

    cli --> control
    cli --> mount
    mount --> control

    control --> volume
    control --> oci
    control --> sandbox
    control --> layer
    control --> task
    control --> egress
    control --> ingress

    sandbox --> volume
    sandbox --> egress

    volume --> layer
    volume --> objstore
    volume --> task

    oci --> layer
    layer --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Stateless zero-lock immutable local object store (sharded FS as metadata), atomic chunked Put, key-grouped ReadBatch & idempotent Delete |
| `egress` | *(none)* | Sandbox network isolation, L7 proxy, AES-GCM secret vault, on-demand TLS MITM & redacted audit |
| `ingress` | *(none)* | Subdomain-isolated vsock reverse proxy, HMAC/cookie auth & per-sandbox transport/bandwidth isolation |
| `task` | *(none)* | Transactional Outbox async task engine, 4-state lifecycle, fenced lease runner, dependencies & audit logs |
| `layer` | `object-store` | Pure CoW POSIX snapshots, O(1) clone, persistent upper, batch writes, tree/delta export, pack & seal, diff, refcounted reclaim |
| `oci` | `layer` | Multi-arch OCI image pull, ChainID layer materialization, digest verification, reference catalog, refcounted synchronous Remove & Prune |
| `volume` | `layer`, `object-store`, `task` | Logical volumes (`data`/`rootfs`), commit DAG & async ready state machine, branches with persistent `base + upper`, tags, mount leases, incremental zstd raw & pre-synthesized ext4 metadata caching with independent object refcounting, `ext4blk` CoW block mounts & host `.delta` persistence, real-time quotas, diff, merge & durable reclaim |
| `sandbox` | `volume`, `egress` | Stateless isolated sandbox runtime (`vhost-user-blk`, `vmm`, `agentproto`), exec, zero-blocking hot-commit & fork |
| `control` | `volume`, `oci`, `sandbox`, `layer`, `task`, `egress`, `ingress` | Sessions/leases, sandbox orchestration, coordinated GC & API |
| `mount` | `control` | Per-mount POSIX sync filesystem process |
| `bowl-cli` | `control`, `mount` | Host CLI entrypoint |
