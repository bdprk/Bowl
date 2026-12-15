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
        git["git"]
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

    volume --> git
    volume --> oci

    git --> layer
    oci --> layer

    layer --> objstore
```

| Module | Depends On | Role |
| --- | --- | --- |
| `object-store` | *(none)* | Immutable object local staging, range lazy-read, async cloud sync, evict/delete/GC |
| `egress` | *(none)* | Sandbox network isolation, L7 proxy, secret vault & redacted audit |
| `layer` | `object-store` | Immutable file layers, stacking, whiteout/opaque, persistent upper & seal |
| `oci` | `layer` | OCI image pull, digest verification, tag catalog & GC |
| `git` | `layer` | Commit DAG, branches, diff, merge, subpath merge & GC |
| `volume` | `git`, `oci` | Logical volumes, quotas, subpath read/write & merge |
| `sandbox` | `volume`, `egress` | Multi-volume isolated sandbox runtime, hot-mount, exec & hot-commit |
| `control` | `volume`, `oci`, `sandbox`, `layer`, `egress` | Sessions/leases, sandbox orchestration, coordinated GC & API |
| `mount` | `control` | Per-mount POSIX sync filesystem process |
| `bowl-cli` | `control`, `mount` | Host CLI entrypoint |
