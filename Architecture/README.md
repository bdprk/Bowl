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
    control --> egress

    sandbox --> volume
    sandbox --> egress

    volume --> layer
    oci --> layer

    layer --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Immutable object local staging, range lazy-read, async cloud sync, evict/delete/GC |
| `egress` | *(none)* | Sandbox network isolation, L7 proxy, secret vault & redacted audit |
| `layer` | `object-store` | Full-tree CoW POSIX snapshots, O(1) clone, persistent upper, pack & seal, diff, refcounted reclaim |
| `oci` | `layer` | Multi-arch OCI image pull, ChainID layer materialization, digest verification, tag catalog & GC |
| `volume` | `layer` | Logical volumes, commit DAG, branches, tags, real-time quotas, diff, merge, subpath read/write & merge, async layer reclaim |
| `sandbox` | `volume`, `egress` | Multi-volume isolated sandbox runtime, hot-mount, exec & hot-commit |
| `control` | `volume`, `oci`, `sandbox`, `layer`, `egress` | Sessions/leases, sandbox orchestration, coordinated GC & API |
| `mount` | `control` | Per-mount POSIX sync filesystem process |
| `bowl-cli` | `control`, `mount` | Host CLI entrypoint |
