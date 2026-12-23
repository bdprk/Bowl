# Bowl Filesystem & Storage Benchmark Suite (`tests/benchmark/`)

> Language: **English** | [简体中文](./README_ZH.md)

Reproducible benchmark suite comparing **Bowl Sandbox (`volume` mounted as Firecracker `vhost-user-blk` ext4 rootfs)** against **Raw Disk (Host `ext4` on the exact same disk)**, plus Bowl-native workspace lifecycle (`L1`–`L6`) and zero-copy physical storage efficiency (`S0`–`S4`) suites.

---

## 1. Directory Structure

```text
tests/benchmark/
├── README.md                  # Benchmark environment spec, runbook & captured results
├── README_ZH.md               # Simplified Chinese version of this document
├── run_all.sh                 # Top-level sequential orchestrator -> SUMMARY.md
├── infra/
│   ├── ssh_bench.sh           # SSH runner for self-hosted Linux hosts (default: vm3)
│   └── aliyun_bench.sh        # Zero-leak Alibaba Cloud EBM + ESSD provisioning, sync, pull & audit
├── common/
│   ├── lib.sh                 # Shared helpers (bowld, dual drop_caches, sandbox wrappers, machine_spec)
│   ├── bowl-init.sh           # Guest PID 1 init (tmpfs /tmp & /dev/shm, lo up, bowl-agent)
│   ├── metrics_diff.py        # Per-suite Prometheus metrics delta collector & reporter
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

## 2. Test Machine & Storage Specification (`vm3`)

Latest full-suite capture on self-hosted host **`vm3` (`vm-worker-11`)** (collected `2026-12-20T15:19:25Z`, summary generated `2026-12-20T16:06:05Z`):

> **Nested KVM Note**: `vm3` (`vm-worker-11`) is a KVM virtual machine exposing nested `/dev/kvm` (`crw-rw-rw- root kvm`) backed by a virtio-blk disk (`/dev/vda1`). Because Firecracker boots MicroVMs inside nested KVM on this host, absolute VM boot times and single-stream QD1 VM-exit latencies are higher than on bare metal, while Sandbox vs. Raw Disk comparisons still execute on the exact same disk and CPU budget.

| Parameter | Captured Value (`2026-12-20`, `vm3`) |
| :--- | :--- |
| **Host / Provider / Region** | Self-Hosted (`vm3` / `vm-worker-11`) / `local` |
| **Instance Type / KVM** | `kvm` (nested KVM, `/dev/kvm` `crw-rw-rw- root kvm`) |
| **CPU / NUMA / Governor** | `INTEL(R) XEON(R) GOLD 6530`, `120` vCPUs, `2` NUMA nodes, governor `n/a` |
| **Host Memory** | `905.48 GiB` RAM |
| **Host OS / Kernel / Arch** | `Debian GNU/Linux 13 (trixie)` / `6.12.122+deb13-cloud-amd64` / `x86_64` |
| **Data Disk & Mount** | `/dev/vda1` (`1,768.37 GiB`), `ext4` (`rw,relatime,discard,errors=remount-ro` at `/mnt/bench-data`) |
| **Block Queue** | `scheduler=[none]`, `nr_requests=256`, `read_ahead_kb=128`, `lbs/pbs=512`, `rotational=1` |
| **Sandbox vs Raw Disk Parity** | Bowl Sandbox **`8 vCPU / 16,384 MiB RAM`** (`64 GiB` volume, `vhost-user-blk` queues=`1`, qsize=`256`) vs Raw Disk pinned via **`taskset -c 0-7`** (`bowld` pinned to NUMA node `0`) |
| **Hypervisor / Guest Kernel** | `Firecracker v1.11.0` / `Linux 6.1.102` (uncompressed `vmlinux`, built-in `virtio_mmio/blk/vsock`, `ext4`+ACL, `io_uring`, `aio`, `sysvipc`) |
| **Base Rootfs Image** | `docker.io/library/debian:13-slim` (`W-Repo` logical size `656.63 MiB`) |
| **Bowl / Go / PostgreSQL** | Bowl commit `94f41bfa` (`--driver firecracker --disable-egress --task-poll-interval 10ms`; `fio` enables `--volume-block-direct-io`) / `go1.26.5 linux/amd64` / PostgreSQL `17.12 (Debian 17.12-0+deb13u1)` |
| **Benchmark Tool Versions** | `pjdfstest@85a8aea9e685`, `fio-3.38`, `ior-4.0.0` (`mdtest`), `juicefs 1.2.1+2024-08-30.cd871d1` |

---

## 3. Fairness & Hygiene Protocol

1. **Same Physical Disk, Disjoint Paths, Sequential Execution**: Raw Disk runs under `/mnt/bench-data/raw-work` and Bowl stores `objects/` + `blocks/` under `/mnt/bench-data/bowl-data`. All arms run strictly sequentially with full cleanup between suites.
2. **Pre-Baked Base Volumes (`prepare_volumes.sh`)**: `bench-base` (`W-Clean`) pre-installs `bowl-agent` and all 4 tools at exact version parity with the Host; `bench-repo` (`W-Repo`, `656.63 MiB` logical) adds a deterministic `/workspace` (`10,000` `.py` files `~60 MiB` + `64 MiB` `/workspace/big.bin`). Zero download/compile time enters measurements.
3. **Ordered Dual Page-Cache Dropping & Strict Direct I/O**: Raw Disk drops Host cache (`sync && echo 3 > /proc/sys/vm/drop_caches && sleep 1`). Bowl Sandbox drops **Guest cache FIRST** (`bowl sandbox exec ...`), then **Host cache SECOND**, ensuring Guest `sync` never re-warms Host page cache. The `fio` suite additionally runs `bowld` with `--volume-block-direct-io` (`BOWL_VOLUME_BLOCK_DIRECT_IO=true`) so host `active.delta` I/O bypasses Host page cache for apples-to-apples physical disk parity.
4. **True Physical Disk Accounting (`storage/run.py`)**: Uses `sync` + PG `CHECKPOINT;` + `du -B1 -s` (`st_blocks * 512`, never apparent `du -sb`) across `objects/`, `blocks/branch-deltas/`, `blocks/image-cache/` (reported separately as bounded LRU cache), and `pg_database_size()`.

---

## 4. Execution Workflows

### Self-Hosted SSH Host (`vm3`)

```bash
# 1. Sync repository to remote host (default BENCH_HOST=vm3)
./tests/benchmark/infra/ssh_bench.sh sync

# 2. Bootstrap host environment & pre-bake base volumes (set BENCH_PROXY_PORT=7897 if needed)
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_volumes.sh"

# 3. Run full benchmark suite (or subset via SUITES="fio mdtest")
./tests/benchmark/infra/ssh_bench.sh run-remote "./tests/benchmark/run_all.sh"

# 4. Pull raw JSON + Markdown reports back to ignored tests/benchmark/runs/<timestamp>-vm3/
./tests/benchmark/infra/ssh_bench.sh pull
```

### Zero-Leak Alibaba Cloud EBM Workflow

```bash
./tests/benchmark/infra/aliyun_bench.sh preflight
./tests/benchmark/infra/aliyun_bench.sh up
./tests/benchmark/infra/aliyun_bench.sh sync
./tests/benchmark/infra/aliyun_bench.sh run-remote "./tests/benchmark/common/setup_host.sh && ./tests/benchmark/common/prepare_volumes.sh"
./tests/benchmark/infra/aliyun_bench.sh run-remote "./tests/benchmark/run_all.sh"
./tests/benchmark/infra/aliyun_bench.sh pull
./tests/benchmark/infra/aliyun_bench.sh down
./tests/benchmark/infra/aliyun_bench.sh audit
```

---

## 5. Captured Benchmark Results (`2026-12-20`, `vm3` / `vm-worker-11`, Bowl `94f41bfa`)

### Suite Execution Overview

| Suite | Status | Duration (s) |
| :--- | :--- | ---: |
| `pjdfstest` | PASS | 502 |
| `fio` | PASS | 1,037 |
| `mdtest` | PASS | 172 |
| `juicefs-bench` | PASS | 44 |
| `lifecycle` | PASS | 652 |
| `storage` | PASS | 393 |

---

### Suite 1: POSIX Compliance (`pjdfstest`)

| Metric | Raw Disk (ext4) | Bowl Sandbox (rootfs) | Ratio / Delta |
| :--- | ---: | ---: | ---: |
| Total Scripts | 238 | 238 | +0 |
| Assertions Passed | **8,799** | **8,799** | +0 |
| Assertions Failed | **0** | **0** | +0 |
| Assertions Skipped | **0** | **0** | +0 |
| Bowl-Only Regressions | — | **0** | `sandbox_fail - raw_fail` |
| Total Duration (s) | 246.14 | 248.63 | **1.01×** |

- **Takeaway**: **100% POSIX compliance parity** across all 17 test groups (`chflags`, `chmod`, `chown`, `ftruncate`, `granular`, `link`, `mkdir`, `mkfifo`, `mknod`, `open`, `posix_fallocate`, `rename`, `rmdir`, `symlink`, `truncate`, `unlink`, `utimensat`) with **0 failures, 0 skips, and 0 regressions**, at virtually identical wall time (`1.01×`) to Raw Disk.

---

### Suite 2: Filesystem Performance Ceiling (`fio`)

> **Cache & Durability Note**: Raw Disk `O_DIRECT` hits the host block device directly. For fair physical-disk parity, the `fio` suite starts `bowld` with `--volume-block-direct-io` (`BOWL_VOLUME_BLOCK_DIRECT_IO=true`, production default `false`) so `CoWDevice` `active.delta` bypasses Host page cache via `O_DIRECT` and flushes on `VIRTIO_BLK_T_FLUSH` (`end_fsync=1` / `fdatasync=1`). Sequential throughput jobs run single-pass without `--time_based=1` to eliminate wrap-around cache hits and in-RAM overwrite coalescing; QD1 write jobs overwrite pre-written 1 GiB files (`--overwrite=1`) to isolate pure block overwrite + `fdatasync` latency from ext4 unwritten-extent journaling. Committed Layer read jobs run on a freshly booted `--ro` sandbox directly against `SharedImage` (`image-cache/*.meta` + `objectstore/*.data`). All read/mixed jobs drop **both** Guest and Host page caches prior to execution.

#### Throughput & Peak IOPS

| Workload | Raw MiB/s | Sandbox MiB/s | Sandbox/Raw | Raw IOPS | Sandbox IOPS | Sandbox/Raw | Raw P99 (µs) | Sandbox P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Seq Write 1M (`O_DIRECT`, QD32×8, 32 GiB 1-pass, `end_fsync`) | 2,606.84 | 710.40 | 27.3% | 2,606.8 | 710.4 | 27.3% | 168,820.7 | 541,065.2 |
| Seq Read 1M (`O_DIRECT`, QD32×8, 32 GiB 1-pass, cold) | 6,366.43 | 1,460.84 | 22.9% | 6,366.4 | 1,460.8 | 22.9% | 51,118.1 | 258,998.3 |
| Seq Write 128K (`O_DIRECT`, QD32×8, 32 GiB 1-pass, `end_fsync`) | 2,604.56 | 655.18 | 25.2% | 20,836.5 | 5,241.4 | 25.2% | 30,015.5 | 110,624.8 |
| Seq Read 128K (`O_DIRECT`, QD32×8, 32 GiB 1-pass, cold) | 6,255.82 | 1,081.95 | 17.3% | 50,046.6 | 8,655.6 | 17.3% | 9,895.9 | 52,690.9 |
| Rand Write 4K Peak (`O_DIRECT`, QD64×8, `end_fsync`) | 697.48 | 364.75 | **52.3%** | 178,534.2 | **93,355.8** | **52.3%** | 5,799.9 | 10,944.5 |
| Rand Read 4K Peak (`O_DIRECT`, QD64×8, cold) | 878.84 | 189.66 | 21.6% | 224,962.0 | 48,532.0 | 21.6% | 4,292.6 | 20,840.5 |
| Rand RW 4K 70/30 (`O_DIRECT`, QD64×8, `end_fsync`) | 820.40 | 185.98 | 22.7% | 210,002.4 | 47,589.9 | 22.7% | 5,734.4 | 21,889.0 |
| Rand Read 4K Peak `io_uring` (`O_DIRECT`, QD64×8) | 888.52 | 175.02 | 19.7% | 227,440.6 | 44,785.5 | 19.7% | 4,227.1 | 22,413.3 |
| Seq Write 1M Buffered 32 GiB (`psync`, 8j, 1-pass, `end_fsync`) | 2,065.30 | 617.86 | 29.9% | 2,065.3 | 617.9 | 29.9% | 1,155.1 | 42,729.5 |
| Seq Read 1M Buffered 32 GiB (`psync`, 8j, 1-pass, cold) | 5,734.69 | 1,043.50 | 18.2% | 5,734.7 | 1,043.5 | 18.2% | 2,703.4 | 20,316.2 |
| Committed Layer Seq Read 1M (`O_DIRECT`, QD32×8, 8 GiB 1-pass, cold) | 6,330.76 | **1,975.88** | **31.2%** | 6,330.8 | **1,975.9** | **31.2%** | 61,079.6 | 235,929.6 |
| Committed Layer Rand Read 4K Peak (`O_DIRECT`, QD64×8, cold) | 663.37 | 148.27 | 22.4% | 169,789.6 | 37,923.4 | 22.3% | 5,668.9 | 26,607.6 |

#### Single-Stream QD1 4K Latency (`iodepth=1, numjobs=1`)

| Workload | Raw IOPS | Sandbox IOPS | Raw Mean (µs) | Sandbox Mean (µs) | Overhead | Raw P50 / P95 / P99 (µs) | Sandbox P50 / P95 / P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rand Read 4K (`O_DIRECT`, QD1×1, cold) | 6,439.8 | 1,518.7 | 146.35 | 595.30 | 4.07× | 144.4 / 162.8 / 175.1 | 593.9 / 675.8 / 815.1 |
| Rand Read 4K `io_uring` (`O_DIRECT`, QD1×1) | 7,117.3 | 1,553.3 | 132.74 | 577.53 | 4.35× | 132.1 / 146.4 / 156.7 | 585.7 / 667.6 / 782.3 |
| Rand Write 4K (`O_DIRECT`, QD1×1, prealloc, `end_fsync`) | 31,384.7 | 6,261.6 | 27.45 | 136.52 | 4.97× | 26.8 / 32.1 / 48.4 | 132.1 / 166.9 / 214.0 |
| Rand Write 4K Durable (`O_DIRECT`, QD1×1, prealloc, `fdatasync=1`) | 14,291.2 | 6,545.2 | 93.28 | 254.72 | **2.73×** | 60.2 / 105.0 / 134.1 (sync) | 127.5 / 154.6 / 197.6 (sync) |

- **Takeaways**:
  - With `--volume-block-direct-io` enabled on `bowld` and single-pass 32 GiB workloads, all `O_DIRECT` numbers reflect true physical block-device I/O with zero host page-cache inflation.
  - Peak 4K random writes achieve **`93.4k IOPS`** (**`52.3%`** of Raw Disk's `178.5k IOPS`), while 4K random reads (`44.8k–48.5k IOPS`, `19.7–21.6%`) and 70/30 `randrw` (`47.6k IOPS`, `22.7%`) scale cleanly up to the default single `vhost-user-blk` virtqueue (`queues=1`, `qsize=256`).
  - Direct reads from the immutable **Committed Layer** (`SharedImage`) reach **`1,975.88 MiB/s`** (`31.2%` of Raw Disk) on cold 1M sequential reads—outperforming `active.delta` sequential reads (`1,460.84 MiB/s`)—and **`37.9k IOPS`** on 4K random reads.
  - QD1 4K latencies (`578–595 µs` cold read, `255 µs` durable overwrite) include nested-KVM VM-exit overhead on `vm3` plus strict host `O_DIRECT` dispatch.

---

### Suite 3: Parallel & Serial Metadata (`mdtest` / OpenMPI)

> Values show `SUMMARY rate` **mean ops/sec** across 3 iterations (higher is better). OpenMPI is pinned to loopback + shared memory (`--mca btl self,sm,tcp` / `self,vader,tcp`, loopback `lo`).

#### Flat Dir Empty Files (`np=1, -n 20000 -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 32,481.8 | 1,604.7 | 18,528.3 | 6,195.0 | 57.0% |
| Directory stat | 560,307.9 | 40,299.5 | **655,559.2** | 49,673.3 | **117.0%** |
| Directory rename | 52,255.4 | 4,421.9 | **87,421.1** | 2,168.2 | **167.3%** |
| Directory removal | 80,253.5 | 2,937.1 | **125,913.0** | 21,264.4 | **156.9%** |
| File creation | 79,603.8 | 2,891.2 | 33,726.2 | 51,173.2 | 42.4% |
| File stat | 588,551.2 | 16,417.5 | **674,001.1** | 6,523.2 | **114.5%** |
| File read | 346,938.0 | 10,467.6 | 326,923.3 | 88,255.8 | 94.2% |
| File removal | 151,678.9 | 3,878.2 | **226,689.9** | 7,406.1 | **149.5%** |
| Tree creation | 33,031.1 | 18,593.0 | **55,519.8** | 42,698.1 | **168.1%** |
| Tree removal | 68.8 | 1.1 | **76.5** | 3.8 | **111.3%** |

#### Flat Dir Per-Rank Empty Files (`np=8, -n 10000 -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 45,001.3 | 9,719.3 | 22,381.0 | 8,132.1 | 49.7% |
| Directory stat | 1,936,004.4 | 361,426.2 | **5,333,233.7** | 669,273.5 | **275.5%** |
| Directory rename | 205,777.1 | 30,174.1 | **514,269.8** | 87,173.2 | **249.9%** |
| Directory removal | 177,565.2 | 5,493.4 | **525,004.9** | 113,812.1 | **295.7%** |
| File creation | 168,189.0 | 95,163.9 | 12,187.9 | 2,249.0 | 7.2% |
| File stat | 2,646,897.1 | 545,366.9 | **5,393,617.8** | 583,802.8 | **203.8%** |
| File read | 1,581,723.0 | 47,517.5 | **2,323,718.8** | 331,362.0 | **146.9%** |
| File removal | 376,616.5 | 6,172.0 | **1,297,142.4** | 333,386.6 | **344.4%** |
| Tree creation | 2,080.2 | 921.9 | **3,086.8** | 2,333.8 | **148.4%** |
| Tree removal | 10.3 | 0.1 | **18.2** | 4.5 | **177.4%** |

#### Flat Shared Dir Contention (`np=8, -n 4000`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 23,329.3 | 267.3 | **33,673.3** | 20,867.4 | **144.3%** |
| Directory stat | 2,938,830.2 | 55,324.5 | **5,255,613.0** | 1,468,184.8 | **178.8%** |
| Directory rename | 37,713.6 | 388.0 | **93,053.8** | 3,782.9 | **246.7%** |
| Directory removal | 45,973.8 | 497.6 | **148,537.2** | 1,731.3 | **323.1%** |
| File creation | 56,312.8 | 766.6 | 50,746.1 | 72,141.6 | 90.1% |
| File stat | 3,003,146.1 | 42,304.4 | **6,014,667.8** | 116,255.3 | **200.3%** |
| File read | 1,654,212.4 | 8,402.6 | **3,109,193.6** | 107,233.1 | **188.0%** |
| File removal | 112,165.2 | 1,065.0 | **350,845.2** | 8,147.7 | **312.8%** |
| Tree creation | 19,285.2 | 19,003.9 | **56,859.9** | 40,386.8 | **294.8%** |
| Tree removal | 29.5 | 0.7 | **64.6** | 6.8 | **219.2%** |

#### Hierarchical Tree (`np=8, -z 3 -b 4 -I 50 -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Directory creation | 54,176.7 | 5,126.0 | 14,455.4 | 5,213.7 | 26.7% |
| Directory stat | 1,215,871.4 | 182,563.8 | **4,310,073.2** | 109,961.0 | **354.5%** |
| Directory rename | 267,930.4 | 82,838.1 | **776,259.3** | 9,637.0 | **289.7%** |
| Directory removal | 256,423.1 | 9,256.7 | **714,379.4** | 6,186.2 | **278.6%** |
| File creation | 349,051.9 | 10,735.6 | 21,597.6 | 1,201.3 | 6.2% |
| File stat | 2,296,301.2 | 29,128.5 | **4,442,231.5** | 60,004.9 | **193.5%** |
| File read | 1,409,546.4 | 25,820.6 | **2,847,641.7** | 49,004.3 | **202.0%** |
| File removal | 530,798.7 | 7,409.1 | **1,665,362.7** | 63,207.4 | **313.7%** |
| Tree creation | 13,181.0 | 7,973.5 | **28,278.8** | 23,542.3 | **214.5%** |
| Tree removal | 2,038.0 | 15.4 | **2,859.8** | 17.7 | **140.3%** |

#### Small 4 KiB Sync Files (`np=8, -F -n 4000 -w 4096 -e 4096 -y -u`)

| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |
| :--- | ---: | ---: | ---: | ---: | ---: |
| File creation | 6,005.8 | 293.1 | **9,320.6** | 626.2 | **155.2%** |
| File stat | 2,469,578.8 | 832,067.8 | **3,506,736.3** | 1,341,374.5 | **142.0%** |
| File read | 688,407.6 | 35,383.6 | **1,263,259.4** | 309,984.3 | **183.5%** |
| File removal | 249,096.5 | 1,326.9 | **595,655.3** | 166,028.2 | **239.1%** |
| Tree creation | 1,856.6 | 770.4 | **4,066.2** | 2,549.3 | **219.0%** |
| Tree removal | 54.2 | 1.3 | **105.2** | 2.2 | **194.1%** |

- **Takeaways**:
  - Guest ext4 (with `FeatureCompatDirIndex` HTree enabled in synthesized superblocks) excels at metadata stat, read, rename, and unlink—reaching **`5.3M–6.0M stat/s`** and **`1.3M–1.67M unlink/s`** at `np=8` (`1.15×–3.55×` Raw Disk).
  - Durable 4 KiB sync small-file creation (`-y`, `np=8`) achieves **`9,320.6 ops/s`** (**`155.2%`** of Raw Disk).
  - High-concurrency empty-file creation bursts (`File creation` in per-rank flat `np=8` at `7.2%` and hierarchical tree `np=8` at `6.2%`, `Directory creation` at `26.7–57.0%`) show the cost of heavy inode/block allocation traffic hitting single-queue `vhost-user-blk`.

---

### Suite 4: Synthesized Big/Small File & Stat Suite (`juicefs bench`)

> **Symmetric Warm-VFS Benchmark Note**: Both Raw Disk and Bowl Sandbox run with `SKIP_DROP_CACHES=true` (and Bowl's production default buffered `active.delta`, `BOWL_VOLUME_BLOCK_DIRECT_IO=false`) as a symmetric warm-VFS application-level throughput reference. `juicefs bench` writes without `fsync()` and its built-in `drop_caches` omits a preceding `sync` and cannot drop Host caches from inside a Guest VM, which otherwise causes asymmetric dirty-page retention. For strict cold physical-disk I/O and durable small-file `fsync` (`-y`) comparisons, refer to the `fio` and `mdtest` suites.

#### Single-Thread (`-p 1`) vs 8-Thread (`-p 8`) (`--block-size 1M --big-file-size 1G --small-file-size 128K --small-file-count 1000`, `SKIP_DROP_CACHES=true`)

| Concurrency | Item | Raw Value | Raw Cost | Sandbox Value | Sandbox Cost | Sandbox / Raw |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `-p 1` | Write big file | 1,922.88 MiB/s | 0.53 s/file | 185.64 MiB/s | 5.52 s/file | 9.7% |
| `-p 1` | Read big file | 5,041.74 MiB/s | 0.20 s/file | 3,347.02 MiB/s | 0.31 s/file | **66.4%** |
| `-p 1` | Write small file | 1,755.90 files/s | 0.57 ms/file | 779.30 files/s | 1.28 ms/file | 44.4% |
| `-p 1` | Read small file | 10,308.90 files/s | 0.10 ms/file | 7,579.90 files/s | 0.13 ms/file | **73.5%** |
| `-p 1` | Stat file | 77,330.70 files/s | 0.01 ms/file | 67,506.20 files/s | 0.01 ms/file | **87.3%** |
| `-p 8` | Write big file | 9,503.02 MiB/s | 0.86 s/file | 872.18 MiB/s | 9.39 s/file | 9.2% |
| `-p 8` | Read big file | 30,488.60 MiB/s | 0.27 s/file | 17,509.99 MiB/s | 0.47 s/file | **57.4%** |
| `-p 8` | Write small file | 9,155.90 files/s | 0.87 ms/file | 4,141.70 files/s | 1.93 ms/file | 45.2% |
| `-p 8` | Read small file | 52,498.50 files/s | 0.15 ms/file | 26,367.20 files/s | 0.30 ms/file | **50.2%** |
| `-p 8` | Stat file | 435,367.10 files/s | 0.02 ms/file | 207,623.50 files/s | 0.04 ms/file | **47.7%** |

- **Takeaways**: Under symmetric warm-VFS execution, Sandbox reads and `stat` deliver **`66.4–87.3%`** of Raw Disk at `-p 1` and **`47.7–57.4%`** at `-p 8` (`17.5 GiB/s` big-file read, `207.6k files/s` stat). Small-file writes hold at `44.4–45.2%`, whereas big-file buffered writes (`9.2–9.7%`, `185.6` / `872.2 MiB/s`) reflect guest writeback over single-queue `vhost-user-blk` compared to the host's `905 GiB` RAM page cache.

---

### Suite 5: Bowl Workspace / Volume Lifecycle (`lifecycle/run.py`)

Single-sandbox latency spec: `8 vCPU / 16 GiB RAM` (`samples=10`, `cycles=20`). Concurrent fan-out spec (`L5`/`L6`): `2 vCPU / 512 MiB RAM`.

#### L1. Volume Create & Sandbox Boot / Exec / Teardown (ms)

- `volume create --kind rootfs --pull-policy never --wait` (`docker.io/library/debian:13-slim`): **P50 `346.09 ms`**, P95 `348.39 ms`, Mean `315.88 ms`.

| Profile | Cold Boot (ms) | Branch Create P50 / P95 | Warm Boot P50 / P95 / Mean | Exec `true` P50 / P95 | Teardown (`rm`) P50 / P95 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `W-Clean-rw` | 3,628.19 | 19.60 / 21.98 | 3,651.65 / 3,735.23 / 3,630.52 | 21.79 / 26.69 | 337.86 / 371.23 |
| `W-Clean-ro` | 3,660.94 | 19.32 / 21.21 | 3,630.99 / 3,754.09 / 3,636.69 | 22.44 / 24.50 | 211.60 / 235.16 |
| `W-Repo-rw` | 3,715.56 | 18.89 / 20.66 | 3,702.29 / 3,801.75 / 3,680.33 | 22.04 / 26.33 | 383.63 / 455.25 |
| `W-Repo-ro` | 3,972.77 | 18.68 / 20.43 | 3,664.05 / 3,752.40 / 3,665.00 | 21.92 / 24.48 | 211.09 / 236.19 |

#### L2. Hot Commit Latency by Dirty Diff Size (ms)

| Workload | Exec P50 / P95 | Commit API Sync P50 / P95 | Cache Ready Wait P50 / P95 | End-to-End (`--wait`) P50 / P95 / Mean |
| :--- | ---: | ---: | ---: | ---: |
| `small_diff_32k` (5 files) | 173.54 / 305.80 | 411.57 / 619.78 | 328.74 / 438.95 | **739.85** / 1,058.30 / 788.08 |
| `medium_diff_500files_16m` | 279.79 / 397.83 | 3,897.88 / 4,146.34 | 329.74 / 331.53 | **4,225.87** / 4,476.00 / 4,234.91 |

#### L3. Repeat Checkpoint & Serial Fork Cycles (20 iterations, ms)

| Mode | Primary Op | P50 | P95 | Mean | Cycle 2 | Final Cycle (20) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `L3a` Kept-Open | `sandbox commit --wait` | **707.13** | 943.10 | 757.58 | 719.27 | 924.10 |
| `L3b` Serial Fork Chain | `sandbox fork --commit` | **4,457.68** | 4,708.45 | 4,482.27 | 4,367.51 | 4,473.54 |

#### L4. Scaling with History Depth (`D`) & Branch Count (`B`) (ms)

| Axis | Scale | Branch Create P50 | Sandbox Boot P50 / P95 | Hot Commit (`--wait`) P50 / P95 |
| :--- | :--- | ---: | ---: | ---: |
| History Depth | `D=1` | — | 3,707.13 / 3,782.94 | 695.93 / 747.92 |
| History Depth | `D=25` | — | 3,643.08 / 3,754.16 | 699.06 / 718.36 |
| History Depth | `D=50` | — | 3,677.74 / 3,858.97 | 704.81 / 733.40 |
| Branch Count | `B=1` | 19.02 | 3,572.87 / 3,684.68 | 1,208.16 / 1,257.92 |
| Branch Count | `B=50` | 17.07 | 3,658.53 / 3,723.75 | 1,184.03 / 1,215.15 |
| Branch Count | `B=200` | 17.69 | 3,662.09 / 3,765.08 | 1,194.93 / 1,243.78 |

#### L5 & L6. Parallel Fan-Out Fork Throughput & Concurrent Hot Commits

| Suite | Mode / Concurrency | Wall Time (ms) | Throughput | Worker P50 (ms) | Worker P95 (ms) | Slowest / Extra Wait |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `L5` Fork Fan-Out | `rw`, `K=1` | 1,811.84 | 0.55 sandboxes/s | 1,811.05 | 1,811.05 | 1,811.05 ms |
| `L5` Fork Fan-Out | `rw`, `K=4` | 1,943.26 | 2.06 sandboxes/s | 1,880.56 | 1,935.20 | 1,940.80 ms |
| `L5` Fork Fan-Out | `rw`, `K=8` | 2,038.15 | 3.93 sandboxes/s | 1,978.95 | 2,026.13 | 2,035.18 ms |
| `L5` Fork Fan-Out | `rw`, `K=16` | 2,075.12 | **7.71 sandboxes/s** | 1,957.35 | 2,043.00 | 2,061.78 ms |
| `L5` Fork Fan-Out | `ro`, `K=1` | 1,639.30 | 0.61 sandboxes/s | 1,638.74 | 1,638.74 | 1,638.74 ms |
| `L5` Fork Fan-Out | `ro`, `K=4` | 1,904.53 | 2.10 sandboxes/s | 1,826.29 | 1,902.17 | 1,903.07 ms |
| `L5` Fork Fan-Out | `ro`, `K=8` | 2,007.70 | 3.98 sandboxes/s | 1,943.18 | 1,998.06 | 2,003.78 ms |
| `L5` Fork Fan-Out | `ro`, `K=16` | 2,102.70 | **7.61 sandboxes/s** | 1,943.08 | 2,082.36 | 2,095.25 ms |
| `L6` Concurrent Commits | `K=1` | 1,094.12 | 0.91 commits/s | 1,093.51 | 1,093.51 | 0.00× extra |
| `L6` Concurrent Commits | `K=2` | 1,320.94 | 1.51 commits/s | 1,301.80 | 1,317.93 | 0.21× extra |
| `L6` Concurrent Commits | `K=4` | 1,407.06 | 2.84 commits/s | 1,374.23 | 1,402.15 | 0.29× extra |
| `L6` Concurrent Commits | `K=8` | 1,813.60 | **4.41 commits/s** | 1,728.82 | 1,801.20 | 0.65× extra |

- **Takeaways**:
  - **Strict O(1) scaling**: Branch creation (`~17–19 ms`), warm boot (`~3.63–3.70 s` on nested KVM), `exec true` (`~22 ms`), and hot commit (`~696–705 ms` at `D=1..50`, `~1,184–1,208 ms` at `B=1..200`) show **zero degradation** across `D=1..50` history depth, `B=1..200` branches, and 20 sequential checkpoint/fork cycles.
  - **Fast teardown**: Skipping `SendCtrlAltDel` on stop keeps `sandbox rm` P50 down to **`211 ms` (`ro`) / `338–384 ms` (`rw`)**.
  - **Near-linear parallel fan-out**: Parallel `sandbox fork` scales **`14.0×`** from `K=1` to `K=16` (`0.55` → **`7.71 sandboxes/s`**, only `+146 ms` P50 increase), and concurrent hot commits scale **`4.8×`** from `K=1` to `K=8` (**`4.41 commits/s`**, `0.65×` extra wait).

---

### Suite 6: Bowl Storage & Zero-Copy Efficiency (`storage/run.py`)

Base `W-Repo` volume logical size: **`656.63 MiB`** (`688,521,838 B`). Empirical ext4 `cp -a` anchor (`S0`) for the `137.65 MiB` workspace subdir: `661.9 ms` for `N=1` and `603.2 ms`/copy (`1,376.53 MiB` allocated, `6,031.9 ms` wall time) for `N=10`.

#### S1. 1-to-N Pure Zero-Copy Fan-Out (0% User Mutation)

| Arm | Forks (N) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ `branch-deltas/` (MiB) | Δ PG (MiB) | Marginal / Fork (KiB) | Zero-Copy Ratio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `branch_only` | 10 | 7,222.88 | 0.00 | 0.00 | 0.00 | 0.0 | **11.00×** |
| `branch_only` | 50 | 33,487.91 | 0.00 | 0.00 | 0.00 | 0.0 | **51.00×** |
| `branch_only` | 100 | 66,319.18 | 0.00 | 0.00 | 0.01 | **0.1** | **101.00×** |
| `sandbox_ro` | 10 | 7,222.88 | 0.00 | 0.00 | 0.00 | 0.0 | **11.00×** |
| `sandbox_ro` | 50 | 33,487.91 | 0.00 | 0.00 | 0.07 | 1.4 | **50.99×** |
| `sandbox_ro` | 100 | 66,319.18 | 0.00 | 0.00 | 0.18 | **1.8** | **100.97×** |
| `sandbox_rw` | 10 | 7,222.88 | 0.00 | 0.55 | 0.01 | 56.8 | **10.99×** |
| `sandbox_rw` | 50 | 33,487.91 | 0.00 | 3.09 | 0.12 | 65.8 | **50.75×** |
| `sandbox_rw` | 100 | 66,319.18 | 0.00 | **6.90** | 0.15 | **72.2** | **99.93×** |

#### S2. 1-to-N Fan-Out with Partial Mutations (Live Uncommitted vs Committed at Rest)

| Pattern | N | User Mutated (MiB) | Whole-File CoW Baseline (MiB) | Live Uncommitted Δ Phys (MiB) | Live WAR | Committed Δ `objects/` (MiB) | Committed Δ Phys (MiB) | Committed Zero-Copy Ratio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `append` (`1 MiB` to `64 MiB`) | 10 | 10.00 | 1,306.63 | 10.76 | **1.08×** | 25.65 | 35.66 | **10.45×** |
| `append` (`1 MiB` to `64 MiB`) | 50 | 50.00 | 3,906.63 | 53.77 | **1.08×** | 128.27 | **128.52** | **42.72×** |
| `partial_overwrite` (`4 KiB` + 20 files) | 10 | 0.06 | 1,297.87 | 2.86 | 49.12× | 17.10 | 72.11 | **9.91×** |
| `partial_overwrite` (`4 KiB` + 20 files) | 50 | 0.29 | 3,862.82 | 14.23 | 48.96× | 85.50 | **85.93** | **45.10×** |
| `new_small_files` (`100 × 4 KiB`) | 10 | 3.91 | 660.53 | 5.06 | **1.30×** | 19.64 | 49.13 | **10.24×** |
| `new_small_files` (`100 × 4 KiB`) | 50 | 19.53 | 676.16 | 25.27 | **1.29×** | 98.18 | **102.90** | **44.12×** |
| `delete_recreate` (50 files) | 10 | 2.93 | 659.56 | 5.21 | **1.78×** | 18.66 | 47.05 | **10.26×** |
| `delete_recreate` (50 files) | 50 | 14.65 | 671.27 | 26.08 | **1.78×** | 93.32 | **95.30** | **44.54×** |

#### S3 & S4. Deep Agent Checkpoint Chain (`G = 50`) & Branch Pruning Reclamation

| Generation | Cumulative Mutated (MiB) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ `branch-deltas/` (MiB) | Δ PG (MiB) | Avg Phys / Checkpoint (MiB) | Zero-Copy Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0.70 | 7,223.59 | 16.58 | 45.53 | 0.05 | 6.22 | **10.05×** |
| 20 | 1.41 | 13,790.55 | 33.23 | 91.03 | -0.23 | 6.20 | **17.67×** |
| 30 | 2.11 | 20,357.51 | 49.88 | 127.46 | -0.05 | 5.91 | **24.41×** |
| 40 | 2.82 | 26,924.47 | 66.57 | 136.58 | -0.35 | 5.07 | **31.33×** |
| **50** | **3.52** | **33,491.43** | **83.32** | **163.93** | **-0.23** | **4.94** | **37.06×** |

| S4 Reclaim Metric | Before Prune (51 branches) | After Prune (6 surviving) | Reclaimed | Drain Time |
| :--- | ---: | ---: | ---: | ---: |
| Δ `objects/` (MiB) | 83.32 | 10.59 | **72.73 MiB (87.3%)** | **0.86 s** |
| Δ `branch-deltas/` (MiB) | 173.97 | 27.29 | **146.69 MiB (84.3%)** | **0.86 s** |

- **Takeaways**:
  - **True zero-copy fan-out (`S1`)**: 100 live writable Firecracker sandboxes (`66.32 GiB` logical) consume only **`6.90 MiB`** in `branch-deltas/` + `0.15 MiB` PG (**`72.2 KiB/fork`**, **`99.93×`** space ratio); `--ro` sandboxes take `1.8 KiB/fork` (`100.97×`) and branches at rest take `0.1 KiB/fork` (`101.00×`).
  - **Sub-file extent replay & clean delta removal (`S2`)**: With commit `94f41bfa` replaying only dirty sub-file extents on commit and cleaning superblock-only deltas on stop, `N=50` committed workloads reach **`42.72×–45.10×`** zero-copy efficiency with **`0.00 MiB`** residual `branch-deltas/`—beating the Whole-File CoW baseline by **`30×`** on `append` (`128.52 MiB` vs `3,906.63 MiB`) and **`45×`** on `partial_overwrite` (`85.93 MiB` vs `3,862.82 MiB`).
  - **Compact checkpoint chains & fast reclamation (`S3`/`S4`)**: 50 chained checkpoints (`33.49 GiB` logical) average only **`4.94 MiB`/checkpoint** (`1.67 MiB` in `objects/`, **`37.06×`** overall ratio). Pruning 45/50 descendant checkpoints immediately reclaims **`87.3%` of `objects/` (`72.73 MiB`)** and **`84.3%` of `branch-deltas/` (`146.69 MiB`)** in **`0.86 s`**.
