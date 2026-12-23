<p align="center">
  <a href="https://github.com/starsrc/Bowl">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="./.github/media/logo-dark.png">
      <img src="./.github/media/logo-light.png" alt="Bowl.dev" height="68">
    </picture>
  </a>
</p>

<p align="center">
  <strong>Sandboxes and durable disks for AI.</strong><br/>
  Run code on demand, keep files between calls, and share data across your stack.
</p>

<p align="center">
  English · <a href="./README_ZH.md">中文</a> &nbsp;|&nbsp;
  <a href="#install">Install</a> ·
  <a href="#the-four-primitives">Primitives</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#performance">Performance</a> ·
  <a href="#the-programs">Programs</a> ·
  <a href="#further-reading">Further reading</a> ·
  <a href="#community">Community</a>
</p>

## Why Bowl

AI agents, code runners, and automated workflows need isolated environments they can spin up on demand. Isolation is only half the problem, though: real work needs files that survive across calls, snapshots before trying a risky change, parallel branches for concurrent experiments, and tight control over outbound traffic and exposed services.

Today that usually forces an awkward trade-off. Containers share a kernel and give you thin isolation; traditional VMs are heavy and treat disks as opaque blobs you cannot branch or merge; wiring together a VM runner, network storage, egress proxy, and secret vault yourself turns into a brittle system fast.

Bowl brings those pieces into one self-contained control plane and CLI. Four primitives cover the entire workflow—from pulling an image and booting a sandbox to snapshotting disks, forking branches, injecting secrets at the proxy, and exposing ports.

## The four primitives

Understand these four primitives and you understand the whole system:

| Primitive | What it is | What you do with it |
| --- | --- | --- |
| **Image** | A standard OCI container image, stored with layer deduplication as the read-only starting point for a sandbox root filesystem. | `bowl image pull / ls / tag / prune` |
| **Volume** | A durable disk that outlives any sandbox, with branches, commits, tags, diffs, three-way merges, and quotas—readable from the host or mounted to a local directory. | `bowl volume create / branch / commit / diff / merge / fs / mount` |
| **Sandbox** | An isolated runtime booted from a volume. Destroy and recreate it freely without losing files, snapshot changes live, or fork a child sandbox onto a new branch. | `bowl sandbox create / exec / commit / fork / rm` |
| **Egress & Ingress** | Default-deny outbound policies with proxy-side secret injection (real credentials never enter the sandbox), plus subdomain routing to exposed ports inside the sandbox. | `bowl egress policy / secret / audit`, `bowl sandbox ingress-token` |

Images set the baseline, volumes hold durable state and history, sandboxes run the work, and egress/ingress control everything crossing the boundary.

## Performance

On a self-hosted nested-KVM baseline (`vm3`, Xeon Gold 6530, `ext4` over virtio-blk, `8 vCPU / 16 GiB RAM` sandboxes, Bowl `94f41bfa`), Bowl passes `8,799 / 8,799` POSIX assertions in `pjdfstest` with zero failures and zero regressions (`248.63 s` vs. `246.14 s` on raw disk, `1.01×`). Booting `100` concurrent writable sandboxes from a `656.63 MiB` workspace (`66.32 GiB` logical) adds only `6.90 MiB` of disk delta (`72.2 KiB` per sandbox, a `99.93×` zero-copy ratio; `1.8 KiB` / `100.97×` read-only and `0.1 KiB` / `101.00×` for branches at rest), while sub-file extent replay on `50`-way committed mutations achieves `42.72×–45.10×` zero-copy efficiency (`30×–45×` smaller than whole-file CoW) and branch pruning reclaims `87.3%` of `objects/` and `84.3%` of `branch-deltas/` in `0.86 s`. With strict host `O_DIRECT` (`--volume-block-direct-io`) enabled in `fio`, peak 4K random writes reach `93.4k IOPS` (`52.3%` of raw disk) and cold 1M reads directly from committed layers hit `1,975.88 MiB/s`; in `mdtest` (`np=8`), guest ext4 reaches `5.3M–6.0M stat/s` and `9,320.6 ops/s` on durable 4 KiB sync small-file creation (`155.2%` of raw disk). Lifecycle operations scale O(1) across `50` commits of history and `200` branches (`~17–19 ms` branch create, `~22 ms` `exec true`, `211–384 ms` teardown, and `14.0×` parallel fork fan-out to `7.71 sandboxes/s` at `K=16` on nested KVM). See the full benchmark suite and report in [English](./tests/benchmark/README.md) or [中文](./tests/benchmark/README_ZH.md).

## Install

On a 64-bit Linux host (`x86_64` or `aarch64`), install Bowl and the `bowl` CLI with a single command:

```bash
curl -fsSL https://raw.githubusercontent.com/starsrc/Bowl/main/install.sh | bash
```

What [`install.sh`](./install.sh) does:

- **Checks hardware & OS compatibility first** — verifies Linux (`>= 4.14`), CPU architecture (`x86_64` / `aarch64`), KVM (`/dev/kvm`), TUN/TAP (`/dev/net/tun`), FUSE (`/dev/fuse`), and eBPF support, failing fast with actionable diagnostics before making any changes.
- **Auto-installs missing dependencies** — uses `apt-get`, `dnf`, or `yum` and official releases to install missing packages (`fuse3`, `openssl`, etc.), Go `1.26.5+`, Firecracker `v1.11.0` + Jailer, a guest `vmlinux` kernel, and local PostgreSQL (skipped if `BOWL_DATABASE_URL` is set).
- **Installs Bowl and the `bowl` CLI** — builds and installs `bowld`, `bowl`, and `bowl-agent` into `/usr/local/bin`, places the guest kernel at `/var/lib/bowl/vmlinux`, prepares `/var/lib/bowl/data`, and writes `/etc/bowl/bowl.yaml` (preserving any existing config).

Pass `--check-only` (`... | bash -s -- --check-only`) to run compatibility checks without installing, or set `BOWL_DATABASE_URL` to use an existing PostgreSQL instance (see [`install.sh`](./install.sh) for all environment overrides).

### Build from source (or mock mode on macOS)

If you prefer building from a local checkout—or want to develop against `--driver mock` on macOS or hosts without KVM:

```bash
go build -o ./bin/bowld ./cmd/bowld
go build -o ./bin/bowl ./cmd/bowl
export BOWL_DATABASE_URL="postgres://bowl:bowl@127.0.0.1:5432/bowl?sslmode=disable"
export BOWL_EGRESS_MASTER_KEY="$(openssl rand -hex 32)"
./bin/bowld --data-dir ./data --driver mock
```

## Quick start

After running the installer, start the daemon (`bowld` automatically loads `/etc/bowl/bowl.yaml`; see [bowl.example.yaml](./bowl.example.yaml) for the full unified configuration):

```bash
sudo bowld
```

In another terminal, verify the daemon is healthy and pull a base image (run `bowl` with `sudo` or as the same user running `bowld`, since `/tmp/bowl/bowld.sock` is `0600`):

```bash
sudo bowl health
sudo bowl image pull alpine:latest
```

Create a durable volume from the image, boot a sandbox, and run a command inside it:

```bash
sudo bowl sandbox create --id demo --image alpine:latest
sudo bowl sandbox exec demo -- uname -a
```

Snapshot the running sandbox into an immutable commit, then fork a parallel sandbox onto a new branch `exp` without interrupting `demo`:

```bash
sudo bowl sandbox commit demo -m "initial change" --wait
sudo bowl sandbox fork demo --branch exp --id demo-exp
```

Inspect or edit files on a volume directly from the host without entering a sandbox (on Linux you can also mount a branch locally with `bowl volume mount`):

```bash
sudo bowl volume ls
sudo bowl volume fs ls <vol-id> /etc --ref main
```

Clean up when finished. Removing a sandbox does not auto-commit unsaved writes—run `sandbox commit` first if you want to keep them:

```bash
sudo bowl sandbox rm demo-exp
sudo bowl sandbox rm demo
```

## The programs

| Program | Where it runs | Directory |
| --- | --- | --- |
| `bowld` | Host daemon (control API, background tasks, sandbox runtime, egress/ingress proxies) | `cmd/bowld` |
| `bowl` | Host CLI (shares `bowl.yaml` with `bowld`, includes Linux host volume mounting) | `cmd/bowl` |
| `bowl-agent` | Inside each sandbox guest (command execution, live snapshot coordination, ingress bridge) | `cmd/bowl-agent` |

Building from source requires Go `1.26.5` (build the guest agent for Linux rootfs images with `CGO_ENABLED=0 GOOS=linux go build -o ./bin/bowl-agent ./cmd/bowl-agent`). `bowld` uses **PostgreSQL** for metadata (migrations run automatically on startup) and a local `--data-dir` directory for object and block data; SQLite and S3 backends are not built in. Real sandboxes, outbound isolation, and `bowl volume mount` require **Linux** with KVM (`/dev/kvm`), Firecracker (optional Jailer), a guest `vmlinux` kernel, and `/dev/fuse` + `fusermount3`. On non-Linux hosts, `--driver auto` falls back to `mock` for development, and `bowl volume fs` provides cross-platform file access. The `/v1/` API defaults to a local Unix socket (`/tmp/bowl/bowld.sock`) with no built-in authentication—keep any TCP listener behind a private network or auth proxy. Ingress routes live in memory (restarting `bowld` stops running sandboxes and clears routes), and OCI pulls currently support anonymous registries only.

## Further reading

- [bowl.example.yaml](./bowl.example.yaml) — Full unified configuration template for `bowld` and `bowl`
- [Architecture/README.md](./Architecture/README.md) — Internal module dependency graph and boundaries
- [tests/benchmark/README.md](./tests/benchmark/README.md) — Reproducible benchmark suite and full report ([中文版](./tests/benchmark/README_ZH.md))

## Community

Join the [Telegram group](https://t.me/ai_infra_bowl) to discuss design and usage, or open an issue on [GitHub Issues](https://github.com/starsrc/Bowl/issues).

## License

Bowl is open source under the [MIT License](./LICENSE).
