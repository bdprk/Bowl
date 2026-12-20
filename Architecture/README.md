# Bowl Module DAG

Single-direction module dependency graph (strict DAG, zero cycles). Each module should be built as a self-contained deep module with a minimal public interface.

```mermaid
flowchart TD
    subgraph Client
        cli["bowl-cli"]
        mount["mount"]
    end

    subgraph Server
        subgraph ControlPlane["control"]
            control["control (API & Scheduler)"]
            task["control/task"]
            control --> task
        end
        sandbox["sandbox"]
        volume["volume"]
        oci["oci"]
        layer["layer"]
        objstore["object-store"]
    end

    cli --> control
    cli --> mount
    mount --> control

    control --> volume
    control --> oci
    control --> sandbox
    control --> layer

    sandbox --> volume

    volume --> layer
    volume --> objstore

    oci --> layer
    layer --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Stateless zero-lock immutable local object store (sharded FS as metadata), atomic chunked Put, key-grouped ReadBatch & idempotent Delete |
| `layer` | `object-store` | Pure CoW POSIX snapshots, O(1) clone, persistent upper, batch writes, tree/delta export, pack & seal, diff, refcounted reclaim |
| `oci` | `layer` | Multi-arch OCI image pull, ChainID layer materialization, digest verification, reference catalog, refcounted synchronous Remove & Prune |
| `volume` | `layer`, `object-store` | Logical volumes (`data`/`rootfs`), commit DAG & async ready state machine, branches with persistent `base + upper`, tags, mount leases, incremental zstd raw & pre-synthesized ext4 metadata caching with independent object refcounting, `ext4blk` CoW block mounts & host `.delta` persistence, real-time quotas, diff, merge, domain `Outbox` hook & pure cache/reclaim primitives (zero `task` dependency) |
| `sandbox` | `volume` | Stateless isolated sandbox runtime (`vmm`, `vhost-user-blk`, `agentproto`), exec, zero-blocking hot-commit & fork, plus integrated `egress` (TAP/eBPF network isolation, L7 proxy, AES-GCM secret vault, on-demand TLS MITM & redacted audit) and `ingress` (subdomain-isolated vsock reverse proxy, HMAC/cookie auth & per-sandbox transport/bandwidth isolation) |
| `control/task` | *(none)* | Internal subpackage of `control`: Transactional Outbox async task engine, 4-state lifecycle, fenced lease runner, dependencies & audit logs |
| `control` | `volume`, `oci`, `sandbox`, `layer`, `control/task` | Sessions/leases, sandbox orchestration, centralized background task scheduling (`control.Scheduler` + `volume.Outbox` implementation), coordinated GC & `/v1/` HTTP API |
| `mount` | `control` | Per-mount POSIX sync filesystem process |
| `bowl-cli` | `control`, `mount` | Host CLI entrypoint |
