# Bowl Filesystem & Storage Benchmark Suite (`tests/benchmark/`)

> Language: **English** | [简体中文](./README_ZH.md)

Reproducible benchmark suite comparing **Bowl Sandbox (`volume` mounted as Firecracker `vhost-user-blk` ext4 rootfs)** against **Raw Disk (Host `ext4` on the exact same cloud disk)**, plus Bowl-native workspace lifecycle (`L1`–`L6`) and zero-copy physical storage efficiency (`S0`–`S4`) suites.

---

## 1. Directory Structure

```text
tests/benchmark/
├── README.md                  # Standard baseline environment spec, runbook & captured results
├── run_all.sh                 # Top-level sequential orchestrator -> SUMMARY.md
├── infra/
│   └── aliyun_bench.sh        # Zero-leak Alibaba Cloud EBM + ESSD provisioning, sync, pull & audit
├── common/
│   ├── lib.sh                 # Shared helpers (bowld, dual drop_caches, sandbox wrappers, machine_spec)
│   ├── bowl-init.sh           # Guest PID 1 init (tmpfs /tmp & /dev/shm, lo up, bowl-agent)
│   ├── setup_host.sh          # Host bootstrap (ext4 disk, Go, PG, Firecracker, Guest vmlinux, tools)
│   └── prepare_volumes.sh     # Pre-bakes bench-base (W-Clean) & bench-repo (W-Repo) volumes
├── pjdfstest/                 # Suite 1: POSIX compliance & duration (Sandbox vs Raw Disk)
├── fio/                       # Suite 2: Throughput, Peak IOPS & QD1 latency (Sandbox vs Raw Disk)
├── mdtest/                    # Suite 3: Parallel & serial metadata ops/s (Sandbox vs Raw Disk)
├── juicefs-bench/             # Suite 4: Big/small file & stat synthesis (Sandbox vs Raw Disk)
├── lifecycle/                 # Suite 5: Bowl workspace/volume lifecycle (L1-L6)
└── storage/                   # Suite 6: Bowl zero-copy & CoW physical storage efficiency (S0-S4)
```

---

## 2. Standard Baseline Test Machine & Cloud Disk Specification

All future regression runs should target this locked **Tier A Bare Metal + 2,000 GiB ESSD PL2** baseline (captured `2026-12-20T11:07:31Z`):

> **Why Elastic Bare Metal (`ecs.ebm*`)?** Production Bowl Sandboxes (`--driver firecracker`) boot real KVM MicroVMs via `vhost-user-blk` and require `/dev/kvm`. Standard multi-tenant Alibaba Cloud VMs do not expose nested KVM; Elastic Bare Metal exposes `/dev/kvm` natively, attaches standard ESSD Cloud Disks over CIPU/NVMe, eliminates hypervisor noisy-neighbor jitter, and removes small-VM storage bandwidth caps.

| Parameter | Locked Baseline Value (`2026-12-20`) |
| :--- | :--- |
| **Cloud Provider / Region / Zone** | Alibaba Cloud (`PostPaid`) / `ap-southeast-1` / `ap-southeast-1c` |
| **Instance Type (Bare Metal)** | `ecs.ebmc9i.48xlarge` (Elastic Bare Metal, `/dev/kvm` `crw-rw---- root kvm`) |
| **CPU / NUMA / Governor** | `Intel(R) Xeon(R) 6982P-C`, `192` vCPUs, `3` NUMA nodes, governor `performance` |
| **Host Memory** | `377.13 GiB` RAM |
| **Host OS / Kernel / Arch** | `Ubuntu 24.04.5 LTS` / `6.8.0-151-generic` / `x86_64` |
| **System Disk** | `200 GiB` ESSD PL1 (`cloud_essd`) — OS + PostgreSQL `PGDATA` |
| **Dedicated Data Cloud Disk** | `/dev/nvme1n1` — **`2,000 GiB` ESSD PL2** (`cloud_essd`, `100,000 IOPS / 750 MB/s` cap) |
| **Data Disk FS & Block Queue** | `ext4` (`mkfs.ext4 -F -E lazy_itable_init=0,lazy_journal_init=0`, `rw,relatime` at `/mnt/bench-data`); `scheduler=[none]`, `nr_requests=127`, `read_ahead_kb=4096`, `lbs/pbs=512`, `rotational=0` |
| **Sandbox vs Raw Disk Parity** | Bowl Sandbox **`8 vCPU / 16,384 MiB RAM`** (`64 GiB` volume, `vhost-user-blk` queues=`1`, qsize=`256`) vs Raw Disk pinned via **`taskset -c 0-7`** |
| **Hypervisor / Guest Kernel** | `Firecracker v1.11.0` / `Linux 6.1.102` (uncompressed `vmlinux`, built-in `virtio_mmio/blk/vsock`, `ext4`+ACL, `io_uring`, `aio`, `sysvipc`) |
| **Bowl / Go / PostgreSQL** | Bowl commit `916679ea` (`--driver firecracker --disable-egress --task-poll-interval 10ms`) / `go1.26.5 linux/amd64` / PostgreSQL `16.16` |
| **Benchmark Tool Versions** | `pjdfstest@85a8aea9e685`, `fio-3.38`, `ior-4.0.0` (`mdtest`), `juicefs 1.2.1+2024-08-30.cd871d1` |

---

## 3. Fairness & Hygiene Protocol

1. **Same Physical Cloud Disk, Disjoint Paths, Sequential Execution**: Raw Disk runs under `/mnt/bench-data/raw-work` and Bowl stores `objects/` + `blocks/` under `/mnt/bench-data/bowl-data`. PostgreSQL (`PGDATA`) stays on the System Disk so metadata WAL writes never contend with data-disk I/O. All arms run strictly sequentially with full cleanup between suites.
2. **Pre-Baked Base Volumes (`prepare_volumes.sh`)**: `bench-base` (`W-Clean`) pre-installs `bowl-agent` and all 4 tools at exact version parity with the Host; `bench-repo` (`W-Repo`, `654.96 MiB` logical) adds a deterministic `/workspace` (`10,000` `.py` files `~60 MiB` + `64 MiB` `/workspace/big.bin`). Zero download/compile time enters measurements.
3. **Ordered Dual Page-Cache Dropping**: Raw Disk drops Host cache (`sync && echo 3 > /proc/sys/vm/drop_caches && sleep 1`). Bowl Sandbox drops **Guest cache FIRST** (`bowl sandbox exec ...`), then **Host cache SECOND**, ensuring Guest `sync` never re-warms Host page cache.
4. **True Physical Disk Accounting (`storage/run.py`)**: Uses `sync` + PG `CHECKPOINT;` + `du -B1 -s` (`st_blocks * 512`, never apparent `du -sb`) across `objects/`, `blocks/branch-deltas/`, `blocks/image-cache/` (reported separately as bounded LRU cache), and `pg_database_size()`.

---

## 4. Zero-Leak Alibaba Cloud Execution Workflow

```bash
# 1. Read-only preflight: verify OAuth & live Bare Metal + ESSD stock across overseas regions
./tests/benchmark/infra/aliyun_bench.sh preflight

# 2. Provision Pay-As-You-Go EBM + 2,000 GiB ESSD PL2 (AutoReleaseTime +3h UTC, DeleteWithInstance=true, no standalone EIP)
./tests/benchmark/infra/aliyun_bench.sh up

# 3. Sync repository & bootstrap host + base volumes
./tests/benchmark/infra/aliyun_bench.sh sync
./tests/benchmark/infra/aliyun_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_volumes.sh"

# 4. Run full benchmark suite (or subset via SUITES="mdtest")
./tests/benchmark/infra/aliyun_bench.sh run-remote "./tests/benchmark/run_all.sh"

# 5. Pull raw JSON + Markdown reports back to ignored tests/benchmark/runs/<timestamp>/
./tests/benchmark/infra/aliyun_bench.sh pull

# 6. Destroy instance & verify ZERO leaked cloud resources across all 4 regions
./tests/benchmark/infra/aliyun_bench.sh down
./tests/benchmark/infra/aliyun_bench.sh audit
```

---

## 5. Captured Benchmark Results (`2026-12-20`, `ecs.ebmc9i.48xlarge` + `2,000 GiB ESSD PL2`)

### Suite 1: POSIX Compliance (`pjdfstest`)

| Metric | Raw Disk (ext4) | Bowl Sandbox (rootfs) | Ratio / Delta |
| :--- | ---: | ---: | ---: |
| Total Scripts | 238 | 238 | +0 |
| Assertions Passed | **8,799** | **8,799** | +0 |
| Assertions Failed | **0** | **0** | +0 |
| Bowl-Only Regressions | — | **0** | `sandbox_fail - raw_fail` |
| Total Duration (s) | 171.15 | 166.20 | **0.97×** |

- **Takeaway**: **100% POSIX compliance parity** across all 17 test groups (`chflags`, `chmod`, `chown`, `ftruncate`, `granular`, `link`, `mkdir`, `mkfifo`, `mknod`, `open`, `posix_fallocate`, `rename`, `rmdir`, `symlink`, `truncate`, `unlink`, `utimensat`) with **0 failures** and slightly faster wall time (`0.97×`) than Raw Disk.

---

### Suite 2: Filesystem Performance Ceiling (`fio`)

> **Cache & Durability Note**: Raw Disk `O_DIRECT` hits physical ESSD directly. Bowl Sandbox `O_DIRECT` bypasses Guest page cache via `vhost-user-blk`, while `bowld` opens host `active.delta` with buffered `os.O_RDWR` and flushes to disk on `VIRTIO_BLK_T_FLUSH` (`end_fsync=1` / `fdatasync=1`). All read and mixed jobs drop **both** Guest and Host page caches prior to execution.

#### Throughput & Peak IOPS

| Workload | Raw MiB/s | Sandbox MiB/s | Sandbox/Raw | Raw IOPS | Sandbox IOPS | Sandbox/Raw | Raw P99 (µs) | Sandbox P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Seq Write 1M (`O_DIRECT`, QD32×8, `end_fsync`) | 758.58 | 2,433.33 | 320.8% | 748.4 | 2,423.1 | 323.8% | 459,276.3 | 164,626.4 |
| Seq Read 1M (`O_DIRECT`, QD32×8, cold) | 758.88 | 3,916.49 | 516.1% | 748.7 | 3,906.3 | 521.7% | 480,247.8 | 421,527.5 |
| Seq Write 128K (`O_DIRECT`, QD32×8, `end_fsync`) | 750.59 | 2,438.77 | 324.9% | 5,994.5 | 19,499.9 | 325.3% | 108,527.6 | 22,675.5 |
| Seq Read 128K (`O_DIRECT`, QD32×8, cold) | 750.59 | 3,183.11 | 424.1% | 5,994.5 | 25,454.7 | 424.6% | 107,479.0 | 70,778.9 |
| Rand Write 4K Peak (`O_DIRECT`, QD64×8, `end_fsync`) | 390.61 | 998.49 | 255.6% | 99,975.8 | 255,591.7 | 255.7% | 9,895.9 | 4,079.6 |
| Rand Read 4K Peak (`O_DIRECT`, QD64×8, cold) | 390.65 | 169.06 | **43.3%** | 99,986.1 | 43,258.0 | **43.3%** | 9,764.9 | 18,481.2 |
| Rand RW 4K 70/30 (`O_DIRECT`, QD64×8, `end_fsync`) | 390.63 | 79.45 | **20.3%** | 99,981.7 | 20,320.5 | **20.3%** | 9,764.9 | 41,156.6 |
| Rand Read 4K Peak `io_uring` (`O_DIRECT`, QD64×8) | 390.67 | 172.24 | **44.1%** | 99,989.9 | 44,072.1 | **44.1%** | 9,502.7 | 18,481.2 |
| Seq Write 1M Buffered 32 GiB (`psync`, 8j, `end_fsync`) | 750.49 | 1,646.01 | 219.3% | 750.5 | 1,646.0 | 219.3% | 317.4 | 33,816.6 |
| Seq Read 1M Buffered 32 GiB (`psync`, 8j, cold) | 750.76 | **749.56** | **99.8%** | 750.8 | **749.6** | **99.8%** | 139,460.6 | 43,778.1 |

#### Single-Stream QD1 4K Latency (`iodepth=1, numjobs=1`)

| Workload | Raw IOPS | Sandbox IOPS | Raw Mean (µs) | Sandbox Mean (µs) | Overhead | Raw P50 / P95 / P99 (µs) | Sandbox P50 / P95 / P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rand Read 4K (`O_DIRECT`, QD1×1, cold) | 5,414.1 | 4,751.0 | 182.14 | **202.31** | **1.11×** | 164.9 / 292.9 / 569.3 | 193.5 / 284.7 / 553.0 |
| Rand Read 4K `io_uring` (`O_DIRECT`, QD1×1) | 5,467.4 | 4,855.5 | 180.23 | **198.41** | **1.10×** | 162.8 / 276.5 / 561.1 | 189.4 / 284.7 / 577.5 |
| Rand Write 4K (`O_DIRECT`, QD1×1, `end_fsync`) | 10,968.1 | 25,107.4 | 85.53 | 29.84 | 0.35× | 82.4 / 102.9 / 146.4 | 30.3 / 33.5 / 37.1 |
| Rand Write 4K Durable (`O_DIRECT`, QD1×1, `fdatasync=1`) | 4,209.1 | 20,801.2 | 320.63 | 68.43 | 0.21× | 261.1 / 313.3 / 407.6 (sync) | 29.1 / 63.7 / 68.1 (sync) |

- **Takeaways**:
  - Raw Disk verified exact ESSD PL2 hardware limits (**`758.9 MiB/s`**, **`99,986 IOPS`**).
  - Bowl delivers **`99.8%` of Raw Disk sequential read bandwidth** (`749.56` vs `750.76 MiB/s` on cold 32 GiB buffered read) and adds only **`+18–20 µs` (`1.10–1.11×`)** to QD1 cold 4K random read latency (`202.31` vs `182.14 µs`).
  - Peak cold 4K random read (`43.3k–44.1k IOPS`, `43–44%` of Raw) and 70/30 `randrw` (`20.3k IOPS`, `20.3%`) reflect `bowld`'s default single `vhost-user-blk` queue (`--vhostblk-num-queues 1`) plus `CoWDevice` mutex contention under 8-job QD64 saturation.
  - Guest `O_DIRECT` write throughput/latency exceeds Raw ESSD PL2 caps (`2,433 MiB/s`, `255.6k IOPS`, `29.8 µs` QD1) because `bowld` serves `active.delta` via host buffered I/O (absorbing writes in host RAM until `FLUSH`), whereas Raw Disk `O_DIRECT` bypasses host page cache completely.

---

### Suite 3: Parallel & Serial Metadata (`mdtest` / OpenMPI)

- **Status Note**: In the `2026-12-20` cloud run, all 5 OpenMPI `mdtest` cases (`flat_serial_np1`, `flat_parallel_np8`, `flat_shared_np8`, `tree_parallel_np8`, `small_4k_sync_np8`) executed cleanly to completion on both Raw Disk and Bowl Sandbox (`384s`, `exit 0`), but `mdtest/parse_mdtest.py` emitted empty tables because its regex did not match `ior-4.0.0`'s exact `SUMMARY rate` output formatting. `tests/benchmark/mdtest/parse_mdtest.py` and raw stdout log retention in `tests/benchmark/mdtest/run.sh` have since been fixed and unit-tested; a quick `SUITES="mdtest"` re-run will populate the comparison tables below.

---

### Suite 4: Synthesized Big/Small File & Stat Suite (`juicefs bench`)

> **Intra-Run Cache Note**: `juicefs bench` runs `echo 3 > /proc/sys/vm/drop_caches` between Write and Read. On Raw Disk this flushes Host page cache (cold ESSD reads); inside Sandbox it flushes Guest page cache while `bowld`'s `active.delta` remains warm in Host RAM.

#### Single-Thread (`-p 1`) vs 8-Thread (`-p 8`) (`--block-size 1M --big-file-size 1G --small-file-size 128K --small-file-count 100`)

| Concurrency | Item | Raw Value | Sandbox Value | Sandbox / Raw |
| :--- | :--- | ---: | ---: | ---: |
| `-p 1` | Write big file | 3,415.38 MiB/s | 790.54 MiB/s | 23.1% |
| `-p 1` | Read big file | 246.21 MiB/s | 1,338.42 MiB/s | 543.6% |
| `-p 1` | Write small file | 2,766.10 files/s | 1,802.20 files/s | **65.2%** |
| `-p 1` | Read small file | 22,188.60 files/s | 9,638.60 files/s | 43.4% |
| `-p 1` | Stat file | 129,532.00 files/s | **180,649.90 files/s** | **139.5%** |
| `-p 8` | Write big file | 21,979.33 MiB/s | 2,208.24 MiB/s | 10.0% |
| `-p 8` | Read big file | 1,885.83 MiB/s | 5,271.36 MiB/s | 279.5% |
| `-p 8` | Write small file | 18,829.90 files/s | 11,413.40 files/s | **60.6%** |
| `-p 8` | Read small file | 75,081.10 files/s | 28,395.40 files/s | 37.8% |
| `-p 8` | Stat file | 469,521.90 files/s | 28,060.00 files/s | 6.0% |

- **Takeaways**: Single-thread Sandbox stat (`180.6k files/s`, `139.5%`) and small-file writes (`65.2%` at `-p 1`, `60.6%` at `-p 8`) are strong; 8-thread parallel stat (`6.0%`) and big-file buffered writes (`10.0%` vs Host 377 GiB RAM cache) highlight guest-to-host virtqueue serialization under high thread counts.

---

### Suite 5: Bowl Workspace / Volume Lifecycle (`lifecycle/run.py`)

Single-sandbox latency spec: `8 vCPU / 16 GiB RAM` (`samples=10`, `cycles=20`). Concurrent fan-out spec (`L5`/`L6`): `2 vCPU / 512 MiB RAM`.

#### L1. Volume Create & Sandbox Boot / Exec / Teardown (ms)

- `volume create --kind rootfs --pull-policy never --wait` (`ubuntu:24.04`): **P50 `82.56 ms`**, P95 `83.30 ms`, Mean `82.14 ms`.

| Profile | Cold Boot (ms) | Branch Create P50 / P95 | Warm Boot P50 / P95 / Mean | Exec `true` P50 / P95 | Teardown (`rm`) P50 / P95 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `W-Clean-rw` | 453.84 | 8.14 / 9.64 | 408.53 / 412.33 / 409.17 | 7.69 / 9.21 | 1,155.16 / 1,169.60 |
| `W-Clean-ro` | 452.65 | 8.22 / 9.29 | 406.06 / 409.05 / 406.23 | 7.41 / 9.06 | 1,058.57 / 1,064.97 |
| `W-Repo-rw` | 495.58 | 8.82 / 9.86 | 409.84 / 411.81 / 409.49 | 7.67 / 8.19 | 1,177.57 / 1,201.26 |
| `W-Repo-ro` | 496.90 | 8.59 / 9.62 | 408.51 / 410.33 / 408.00 | 7.66 / 9.01 | 1,058.56 / 1,063.04 |

#### L2. Hot Commit Latency by Dirty Diff Size (ms)

| Workload | Exec P50 / P95 | Commit API Sync P50 / P95 | Cache Wait P50 / P95 | End-to-End (`--wait`) P50 / P95 / Mean |
| :--- | ---: | ---: | ---: | ---: |
| `small_diff_32k` (5 files) | 57.72 / 88.24 | 146.90 / 198.17 | 160.72 / 162.19 | **307.68** / 359.33 / 313.86 |
| `medium_diff_500files_16m` | 69.70 / 79.39 | 951.15 / 982.77 | 158.59 / 159.45 | **1,110.65** / 1,141.85 / 1,111.88 |

#### L3. Repeat Checkpoint & Serial Fork Cycles (20 iterations, ms)

| Mode | Primary Op | P50 | P95 | Mean | Cycle 2 | Final Cycle (20) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `L3a` Kept-Open | `sandbox commit --wait` | **307.20** | 343.75 | 319.76 | 308.96 | 317.36 |
| `L3b` Serial Fork Chain | `sandbox fork --commit` | **744.23** | 769.66 | 747.99 | 753.78 | 766.64 |

#### L4. Scaling with History Depth (`D`) & Branch Count (`B`) (ms)

| Axis | Scale | Branch Create P50 | Sandbox Boot P50 / P95 | Hot Commit (`--wait`) P50 / P95 |
| :--- | :--- | ---: | ---: | ---: |
| History Depth | `D=1` | — | 410.16 / 432.75 | 304.88 / 325.70 |
| History Depth | `D=25` | — | 409.97 / 429.85 | 303.70 / 326.37 |
| History Depth | `D=50` | — | 410.55 / 442.70 | 303.85 / 305.71 |
| Branch Count | `B=1` | 8.35 | 409.65 / 415.32 | 368.14 / 378.24 |
| Branch Count | `B=50` | 7.99 | 411.60 / 413.78 | 371.75 / 383.09 |
| Branch Count | `B=200` | 8.39 | 412.42 / 428.01 | 377.77 / 382.51 |

#### L5 & L6. Parallel Fan-Out Fork Throughput & Concurrent Hot Commits

| Suite | Mode / Concurrency | Wall Time (ms) | Throughput | Worker P50 (ms) | Worker P95 (ms) | Slowest / Extra Wait |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `L5` Fork Fan-Out | `rw`, `K=1` | 225.82 | 4.43 sandboxes/s | 225.61 | 225.61 | 225.61 ms |
| `L5` Fork Fan-Out | `rw`, `K=4` | 229.45 | 17.43 sandboxes/s | 227.62 | 228.73 | 228.86 ms |
| `L5` Fork Fan-Out | `rw`, `K=8` | 236.20 | 33.87 sandboxes/s | 232.82 | 234.79 | 234.91 ms |
| `L5` Fork Fan-Out | `rw`, `K=16` | 254.43 | **62.89 sandboxes/s** | 239.00 | 250.68 | 252.67 ms |
| `L5` Fork Fan-Out | `ro`, `K=16` | 257.05 | **62.25 sandboxes/s** | 239.73 | 252.32 | 255.33 ms |
| `L6` Concurrent Commits | `K=1` | 376.10 | 2.66 commits/s | 375.95 | 375.95 | 0.00× extra |
| `L6` Concurrent Commits | `K=2` | 563.45 | 3.55 commits/s | 483.42 | 555.11 | 0.50× extra |
| `L6` Concurrent Commits | `K=4` | 449.82 | 8.89 commits/s | 444.35 | 449.31 | 0.20× extra |
| `L6` Concurrent Commits | `K=8` | 709.40 | **11.28 commits/s** | 666.98 | 703.02 | 0.88× extra |

- **Takeaways**:
  - **Strict O(1) scaling**: Branch creation (`~8.3 ms`), 8C/16G Firecracker warm boot (`~409 ms`), and hot commit (`~304–378 ms`) show **zero degradation** across `D=1..50` history depth, `B=1..200` branches, and 20 sequential checkpoint/fork cycles.
  - **Near-linear fan-out**: Parallel `sandbox fork` scales `14.2×` from `K=1` to `K=16` (**`62.89 sandboxes/s`** at `239 ms` P50).

---

### Suite 6: Bowl Storage & Zero-Copy Efficiency (`storage/run.py`)

Base `W-Repo` volume logical size: **`654.96 MiB`** (`686,773,886 B`). Empirical ext4 `cp -a` anchor (`S0`) for the `137.65 MiB` workspace subdir: `335.4 ms`/copy (`1,376.53 MiB` allocated and `3,275.0 ms` wall time for `N=10`).

#### S1. 1-to-N Pure Zero-Copy Fan-Out (0% User Mutation)

| Arm | Forks (N) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ `branch-deltas/` (MiB) | Δ PG (MiB) | Marginal / Fork (KiB) | Zero-Copy Ratio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `branch_only` | 10 | 7,204.54 | 0.00 | 0.00 | 0.00 | 0.0 | **11.00×** |
| `branch_only` | 50 | 33,402.89 | 0.00 | 0.00 | 0.00 | 0.0 | **51.00×** |
| `branch_only` | 100 | 66,150.82 | 0.00 | 0.00 | 0.02 | **0.2** | **101.00×** |
| `sandbox_ro` | 100 | 66,150.82 | 0.00 | 0.00 | 0.15 | **1.5** | **100.98×** |
| `sandbox_rw` | 10 | 7,204.54 | 0.00 | 0.55 | 0.01 | 56.8 | **10.99×** |
| `sandbox_rw` | 50 | 33,402.89 | 0.00 | 2.73 | 0.11 | 58.2 | **50.78×** |
| `sandbox_rw` | 100 | 66,150.82 | 0.00 | **5.47** | 0.16 | **57.6** | **100.14×** |

#### S2. 1-to-N Fan-Out with Partial Mutations (Live Uncommitted vs Committed at Rest)

| Pattern | N | User Mutated (MiB) | Whole-File CoW Baseline (MiB) | Live Uncommitted Δ Phys (MiB) | Live WAR | Committed Δ `objects/` (MiB) | Committed Δ Phys (MiB) | Committed Zero-Copy Ratio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `append` (`1 MiB` to `64 MiB`) | 10 | 10.00 | 1,304.96 | 10.94 | **1.09×** | 665.06 | 752.77 | **5.12×** |
| `append` (`1 MiB` to `64 MiB`) | 50 | 50.00 | 3,904.96 | 54.71 | **1.09×** | 3,325.29 | 3,764.28 | **7.57×** |
| `partial_overwrite` (`4 KiB` + 20 files) | 10 | 0.06 | 1,296.20 | 2.98 | 51.20× | 656.47 | 736.25 | **5.18×** |
| `partial_overwrite` (`4 KiB` + 20 files) | 50 | 0.29 | 3,861.16 | 14.96 | 51.46× | 3,282.29 | 3,681.19 | **7.70×** |
| `new_small_files` (`100 × 4 KiB`) | 10 | 3.91 | 658.86 | 5.23 | **1.34×** | 18.97 | 101.44 | **9.53×** |
| `new_small_files` (`100 × 4 KiB`) | 50 | 19.53 | 674.49 | 26.24 | **1.34×** | 94.88 | 509.02 | **28.71×** |
| `delete_recreate` (50 files) | 10 | 2.93 | 657.89 | 5.39 | **1.84×** | 17.96 | 102.58 | **9.51×** |
| `delete_recreate` (50 files) | 50 | 14.65 | 669.61 | 26.99 | **1.84×** | 89.80 | 505.91 | **28.77×** |

#### S3 & S4. Deep Agent Checkpoint Chain (`G = 50`) & Branch Pruning Reclamation

| Generation | Cumulative Mutated (MiB) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ `branch-deltas/` (MiB) | Δ PG (MiB) | Avg Phys / Checkpoint (MiB) | Zero-Copy Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0.70 | 7,205.25 | 18.88 | 78.69 | 1.17 | 9.87 | **9.56×** |
| 20 | 1.41 | 13,755.54 | 44.07 | 157.35 | 0.41 | 10.09 | **16.05×** |
| 30 | 2.11 | 20,305.83 | 75.52 | 236.04 | 0.48 | 10.40 | **21.00×** |
| 40 | 2.82 | 26,856.12 | 113.24 | 314.81 | 0.49 | 10.71 | **24.79×** |
| **50** | **3.52** | **33,406.41** | **157.28** | **393.59** | **0.41** | **11.03** | **27.69×** |

| S4 Reclaim Metric | Before Prune (51 branches) | After Prune (6 surviving) | Reclaimed | Drain Time |
| :--- | ---: | ---: | ---: | ---: |
| Δ `objects/` (MiB) | 157.28 | 11.23 | **146.05 MiB (92.9%)** | **0.01 s** |
| Δ `branch-deltas/` (MiB) | 402.39 | 47.19 | **355.20 MiB (88.3%)** | **0.01 s** |

- **Takeaways**:
  - **True zero-copy fan-out**: 100 live writable Firecracker sandboxes (`66.15 GiB` logical) consume only **`5.47 MiB`** in `branch-deltas/` + `0.16 MiB` PG (**`57.6 KiB/fork`**, **`100.14×`** space ratio); `--ro` sandboxes take `1.5 KiB/fork` (`100.98×`) and branches at rest take `0.2 KiB/fork` (`101.00×`).
  - **4 KiB block CoW live vs file-level replay on commit**: While uncommitted, `append` (`1.09×` WAR) and `partial_overwrite` (`14.96 MiB` across 50 forks) remain block-granular in `branch-deltas/`. Upon `sandbox commit`, `ext4blk.ReplayDiffToUpper` keeps untouched files 100% zero-copy (`28.7×` on `new_small_files` / `delete_recreate`) while replacing modified regular files whole (`64 MiB` `big.bin` → `7.57–7.70×`, tracking the Whole-File CoW baseline).
  - **Fast reclamation & optimization insight**: Pruning 45/50 descendant checkpoints immediately reclaims **`92.9%` of `objects/` (`146.05 MiB`)** and **`88.3%` of `branch-deltas/` (`355.20 MiB`)** in **`0.01s`**. Note that `S2`/`S3` also surfaced a clean future optimization: `BlockMount.Close` currently persists `committed.delta` (`~8 MiB`/branch) on `sandbox rm` after a hot commit; discarding already-committed `committed.delta` when `active` is clean would cut per-checkpoint at-rest disk footprint from `11.0 MiB` down to `~3.2 MiB` (`>40×` at 50 generations).
