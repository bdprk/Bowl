#!/usr/bin/env python3
"""Bowl Storage & Zero-Copy Efficiency Benchmark (S0-S4).

Measures true physical host disk consumption (`du -B1 -s` allocated blocks +
PostgreSQL `pg_database_size`) vs logical aggregate workspace size across:
  S0: Empirical ext4 `cp -a` baseline anchor (N=1, 10) on Raw Disk
  S1: 1-to-N zero-copy fan-out (N=10, 50, 100) for branches, --ro & rw sandboxes
  S2: 1-to-N fan-out with partial mutations (append, partial overwrite, new small
      files, delete+recreate) measured both live uncommitted & committed at rest
  S3: Deep agent checkpoint chain (G=50 generations of commit->fork->mutate)
  S4: Branch pruning (delete 45/50 checkpoints) & background reclaim verification
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import random
import shlex
import shutil
import subprocess
import sys
import threading
import time
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[3]
MIB = 1024 * 1024


@dataclass
class Config:
    bench_data_dir: Path
    raw_dir: Path
    bowl_data_dir: Path
    results_dir: Path
    volumes_env: Path
    bowl_bin: str
    bowl_sock: str
    database_url: str
    repo_vol_id: str
    sb_vcpu: int
    sb_mem_mib: int
    generations: int
    max_workers: int
    run_tag: str


def load_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k:
            values[k] = v
    return values


def resolve_config(args: argparse.Namespace) -> Config:
    bench_data_dir = Path(os.environ.get("BENCH_DATA_DIR", "/mnt/bench-data"))
    volumes_env = Path(
        os.environ.get("BENCH_VOLUMES_ENV", str(bench_data_dir / "volumes.env"))
    )
    file_env = load_env_file(volumes_env)

    def get_var(key: str, default: str = "") -> str:
        val = os.environ.get(key)
        if val is not None and val != "":
            return val
        return file_env.get(key, default)

    default_bowl_bin = str(REPO_ROOT / "bin" / "bowl")
    if not Path(default_bowl_bin).exists():
        default_bowl_bin = "bowl"

    return Config(
        bench_data_dir=bench_data_dir,
        raw_dir=Path(get_var("BENCH_RAW_DIR", str(bench_data_dir / "raw-work"))),
        bowl_data_dir=Path(get_var("BOWL_DATA_DIR", str(bench_data_dir / "bowl-data"))),
        results_dir=Path(get_var("BENCH_RESULTS_DIR", str(bench_data_dir / "results"))),
        volumes_env=volumes_env,
        bowl_bin=get_var("BOWL_BIN", default_bowl_bin),
        bowl_sock=get_var("BOWL_SOCK", "/tmp/bowl/bowld.sock"),
        database_url=get_var(
            "BOWL_DATABASE_URL",
            "postgres://postgres:postgres@127.0.0.1:5432/bowl?sslmode=disable",
        ),
        repo_vol_id=args.repo_vol or get_var("BENCH_REPO_VOL_ID", ""),
        sb_vcpu=int(get_var("BENCH_STORAGE_SB_VCPU", "1")),
        sb_mem_mib=int(get_var("BENCH_STORAGE_SB_MEM_MIB", "256")),
        generations=args.generations,
        max_workers=int(get_var("BENCH_STORAGE_WORKERS", "8")),
        run_tag=f"st-{int(time.time())}-{os.getpid()}",
    )


class BowlClient:
    def __init__(self, bowl_bin: str, socket_path: str) -> None:
        self.bowl_bin = bowl_bin
        self.socket_path = socket_path

    def _base_cmd(self, json_out: bool = True) -> list[str]:
        cmd = [self.bowl_bin, "--config", "", "--socket", self.socket_path]
        if json_out:
            cmd.append("--json")
        return cmd

    def call(
        self,
        args: list[str],
        *,
        json_out: bool = True,
        timeout_s: float = 600.0,
        check: bool = True,
    ) -> tuple[Any, float]:
        cmd = self._base_cmd(json_out=json_out) + args
        t0 = time.perf_counter()
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
        ms = (time.perf_counter() - t0) * 1000.0
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"command failed (rc={proc.returncode}): {' '.join(cmd)}\n"
                f"stdout: {proc.stdout.strip()}\nstderr: {proc.stderr.strip()}"
            )
        parsed: Any = proc.stdout
        if json_out and proc.returncode == 0 and proc.stdout.strip():
            parsed = json.loads(proc.stdout)
        return parsed, ms

    def health(self) -> dict[str, Any]:
        data, _ = self.call(["health"])
        return data

    def resolve_ref(self, vol_id: str, ref: str) -> dict[str, Any]:
        data, _ = self.call(["volume", "resolve", vol_id, ref])
        return data

    def branch_create(self, vol_id: str, branch: str, from_ref: str = "main") -> dict[str, Any]:
        data, _ = self.call(["volume", "branch", "create", vol_id, branch, from_ref])
        return data

    def branch_rm(self, vol_id: str, branch: str, *, check: bool = False) -> None:
        self.call(["volume", "branch", "rm", vol_id, branch], check=check)

    def sandbox_create(
        self,
        vol_id: str,
        branch: str,
        *,
        vcpu: int,
        mem_mib: int,
        read_only: bool = False,
    ) -> dict[str, Any]:
        args = [
            "sandbox",
            "create",
            "--volume",
            vol_id,
            "--branch",
            branch,
            "--vcpu",
            str(vcpu),
            "--mem",
            str(mem_mib),
        ]
        if read_only:
            args.append("--ro")
        data, _ = self.call(args)
        return data

    def sandbox_exec(self, sb_id: str, shell_script: str) -> str:
        out, _ = self.call(
            ["sandbox", "exec", sb_id, "--timeout", "0", "--", "sh", "-c", shell_script],
            json_out=False,
        )
        return out

    def sandbox_commit(self, sb_id: str, message: str, *, wait: bool = True) -> dict[str, Any]:
        args = ["sandbox", "commit", sb_id, "-m", message]
        if wait:
            args.append("--wait")
        data, _ = self.call(args)
        return data

    def sandbox_fork(
        self,
        sb_id: str,
        new_branch: str,
        *,
        vcpu: int,
        mem_mib: int,
        commit: bool = False,
        message: str = "",
        read_only: bool = False,
    ) -> dict[str, Any]:
        args = [
            "sandbox",
            "fork",
            sb_id,
            "--branch",
            new_branch,
            "--vcpu",
            str(vcpu),
            "--mem",
            str(mem_mib),
        ]
        if commit:
            args.append("--commit")
            if message:
                args += ["-m", message]
        if read_only:
            args.append("--ro")
        data, _ = self.call(args)
        return data

    def sandbox_rm(self, sb_id: str, *, check: bool = False) -> None:
        self.call(["sandbox", "rm", sb_id], check=check)

    def wait_tasks_idle(self, timeout_s: float = 120.0) -> tuple[bool, float]:
        t0 = time.perf_counter()
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            pending, _ = self.call(["task", "ls", "--status", "pending", "--limit", "100"])
            processing, _ = self.call(["task", "ls", "--status", "processing", "--limit", "100"])
            if not pending and not processing:
                return True, round(time.perf_counter() - t0, 2)
            time.sleep(0.25)
        return False, round(time.perf_counter() - t0, 2)


class ResourceGuard:
    def __init__(self, client: BowlClient, max_workers: int = 8) -> None:
        self.client = client
        self.max_workers = max_workers
        self._lock = threading.Lock()
        self.sandboxes: list[str] = []
        self.branches: list[tuple[str, str]] = []

    def add_sandbox(self, sb_id: str) -> None:
        with self._lock:
            self.sandboxes.append(sb_id)

    def remove_sandbox(self, sb_id: str) -> None:
        with self._lock:
            if sb_id in self.sandboxes:
                self.sandboxes.remove(sb_id)

    def add_branch(self, vol_id: str, branch: str) -> None:
        with self._lock:
            self.branches.append((vol_id, branch))

    def remove_branch(self, vol_id: str, branch: str) -> None:
        with self._lock:
            if (vol_id, branch) in self.branches:
                self.branches.remove((vol_id, branch))

    def cleanup_all(self) -> None:
        with self._lock:
            sbs = list(reversed(self.sandboxes))
            brs = list(reversed(self.branches))
            self.sandboxes.clear()
            self.branches.clear()

        if sbs:
            with ThreadPoolExecutor(max_workers=min(self.max_workers, len(sbs))) as pool:
                list(pool.map(lambda s: self.client.sandbox_rm(s, check=False), sbs))
        for vol_id, br in brs:
            self.client.branch_rm(vol_id, br, check=False)


def du_allocated_bytes(path: Path) -> int:
    """Measure true physical disk bytes (`st_blocks * 512`) via `du -B1 -s`."""
    if not path.exists():
        return 0
    proc = subprocess.run(
        ["du", "-B1", "-s", str(path)],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        return int(proc.stdout.strip().split()[0])
    # Fallback for BSD/macOS dry testing
    total = 0
    for root, _, files in os.walk(path):
        for fn in files:
            try:
                st = os.lstat(os.path.join(root, fn))
                total += st.st_blocks * 512
            except OSError:
                pass
    return total


def du_apparent_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    proc = subprocess.run(
        ["du", "-sb", str(path)],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        return int(proc.stdout.strip().split()[0])
    total = 0
    for root, _, files in os.walk(path):
        for fn in files:
            try:
                total += os.lstat(os.path.join(root, fn)).st_size
            except OSError:
                pass
    return total


def pg_database_size(database_url: str) -> int:
    subprocess.run(
        ["psql", database_url, "-v", "ON_ERROR_STOP=1", "-Atqc", "CHECKPOINT;"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    proc = subprocess.run(
        [
            "psql",
            database_url,
            "-v",
            "ON_ERROR_STOP=1",
            "-Atqc",
            "SELECT pg_database_size(current_database());",
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    )
    return int(proc.stdout.strip().splitlines()[-1])


def probe_storage(cfg: Config) -> dict[str, int]:
    subprocess.run(["sync"], stdin=subprocess.DEVNULL, check=False)
    obj_b = du_allocated_bytes(cfg.bowl_data_dir / "objects")
    deltas_b = du_allocated_bytes(cfg.bowl_data_dir / "blocks" / "branch-deltas")
    imgcache_b = du_allocated_bytes(cfg.bowl_data_dir / "blocks" / "image-cache")
    pg_b = pg_database_size(cfg.database_url)
    return {
        "objects_bytes": obj_b,
        "branch_deltas_bytes": deltas_b,
        "image_cache_bytes": imgcache_b,
        "pg_bytes": pg_b,
        "persistent_plus_delta_bytes": obj_b + deltas_b + pg_b,
    }


def delta_probe(after: dict[str, int], base: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - base[k] for k in base}


def host_mem_available_mib() -> int:
    meminfo = Path("/proc/meminfo")
    if not meminfo.is_file():
        return 65536
    for line in meminfo.read_text(encoding="utf-8").splitlines():
        if line.startswith("MemAvailable:"):
            parts = line.split()
            return int(parts[1]) // 1024
    return 65536


def run_s0_cp_anchor(cfg: Config) -> dict[str, Any]:
    """Empirical ext4 `cp -a` baseline anchor (N=1, 10) on Raw Disk."""
    print("[storage] S0: empirical ext4 cp -a baseline anchor (N=1, 10)...", flush=True)
    work = cfg.raw_dir / f"{cfg.run_tag}-cp-anchor"
    src = work / "src"
    try:
        src.mkdir(parents=True, exist_ok=True)
        # Match W-Repo /workspace payload: 10,000 .py files (~60 MiB) + 64 MiB big.bin
        rng = random.Random(1)
        for d in range(100):
            (src / f"d{d:03d}").mkdir(exist_ok=True)
        for i in range(10_000):
            target = rng.randint(1024, 12 * 1024)
            body = (f"val_{i} = {(i * 31) & 0xffff}\n" * (target // 20 + 1))[:target]
            (src / f"d{i // 100:03d}" / f"f{i % 100:03d}.py").write_text(body, encoding="utf-8")
        big_path = src / "big.bin"
        chunk = bytes(rng.getrandbits(8) for _ in range(MIB))
        with big_path.open("wb") as fh:
            for _ in range(64):
                fh.write(chunk)
        subprocess.run(["sync"], stdin=subprocess.DEVNULL, check=False)

        src_alloc = du_allocated_bytes(src)
        src_app = du_apparent_bytes(src)

        results: dict[str, Any] = {
            "src_allocated_bytes": src_alloc,
            "src_apparent_bytes": src_app,
            "copies": {},
        }
        for n in (1, 10):
            dst_root = work / f"copies-{n}"
            dst_root.mkdir(parents=True, exist_ok=True)
            t0 = time.perf_counter()
            for i in range(n):
                subprocess.run(
                    ["cp", "-a", str(src), str(dst_root / f"c{i}")],
                    stdin=subprocess.DEVNULL,
                    check=True,
                )
            subprocess.run(["sync"], stdin=subprocess.DEVNULL, check=False)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            alloc_b = du_allocated_bytes(dst_root)
            results["copies"][f"N={n}"] = {
                "n": n,
                "elapsed_ms": round(elapsed_ms, 2),
                "allocated_bytes": alloc_b,
                "allocated_mib": round(alloc_b / MIB, 2),
                "per_copy_ms": round(elapsed_ms / n, 2),
            }
            shutil.rmtree(dst_root, ignore_errors=True)
        return results
    finally:
        shutil.rmtree(work, ignore_errors=True)


def run_s1_zero_copy_fanout(
    client: BowlClient, cfg: Config, base_logical_bytes: int
) -> dict[str, Any]:
    print("[storage] S1: 1-to-N zero-copy fan-out (N=10, 50, 100)...", flush=True)
    out: dict[str, Any] = {"base_logical_bytes": base_logical_bytes}
    targets = (10, 50, 100)

    # S1a: Control-plane volume branch forks at rest
    guard = ResourceGuard(client, cfg.max_workers)
    try:
        client.wait_tasks_idle()
        base_p = probe_storage(cfg)
        s1_branch: dict[str, Any] = {}
        created = 0
        for n in targets:
            while created < n:
                created += 1
                br = f"{cfg.run_tag}-s1-br-{created}"
                client.branch_create(cfg.repo_vol_id, br, "main")
                guard.add_branch(cfg.repo_vol_id, br)
            after_p = probe_storage(cfg)
            dp = delta_probe(after_p, base_p)
            logical_agg = (n + 1) * base_logical_bytes
            total_phys = base_logical_bytes + max(0, dp["persistent_plus_delta_bytes"])
            s1_branch[f"N={n}"] = {
                "n": n,
                "logical_aggregate_bytes": logical_agg,
                "delta": dp,
                "marginal_bytes_per_fork": round(dp["persistent_plus_delta_bytes"] / n, 1),
                "zero_copy_ratio": round(logical_agg / total_phys, 2) if total_phys > 0 else 0.0,
            }
        out["branch_only"] = s1_branch
    finally:
        guard.cleanup_all()
        client.wait_tasks_idle()

    # S1b & S1c: Live booted sandboxes (--ro and rw), 0% user mutation
    avail_mib = host_mem_available_mib()
    max_live_sbs = max(10, int((avail_mib * 0.70) // max(128, cfg.sb_mem_mib)))
    live_targets = tuple(n for n in targets if n <= max_live_sbs)
    if not live_targets:
        live_targets = (10,)
    out["host_mem_available_mib"] = avail_mib
    out["live_sandbox_targets"] = list(live_targets)

    for mode_label, ro in (("sandbox_ro", True), ("sandbox_rw", False)):
        guard = ResourceGuard(client, cfg.max_workers)
        try:
            client.wait_tasks_idle()
            base_p = probe_storage(cfg)
            mode_res: dict[str, Any] = {}
            live_count = 0

            def boot_one(idx: int) -> None:
                br = f"{cfg.run_tag}-s1-{mode_label}-{idx}"
                client.branch_create(cfg.repo_vol_id, br, "main")
                guard.add_branch(cfg.repo_vol_id, br)
                sb = client.sandbox_create(
                    cfg.repo_vol_id,
                    br,
                    vcpu=cfg.sb_vcpu,
                    mem_mib=cfg.sb_mem_mib,
                    read_only=ro,
                )
                guard.add_sandbox(sb["id"])

            for n in live_targets:
                idxs = list(range(live_count + 1, n + 1))
                with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                    list(pool.map(boot_one, idxs))
                live_count = n
                after_p = probe_storage(cfg)
                dp = delta_probe(after_p, base_p)
                logical_agg = (n + 1) * base_logical_bytes
                total_phys = base_logical_bytes + max(0, dp["persistent_plus_delta_bytes"])
                mode_res[f"N={n}"] = {
                    "n": n,
                    "logical_aggregate_bytes": logical_agg,
                    "delta": dp,
                    "marginal_bytes_per_fork": round(dp["persistent_plus_delta_bytes"] / n, 1),
                    "zero_copy_ratio": round(logical_agg / total_phys, 2) if total_phys > 0 else 0.0,
                }
            out[mode_label] = mode_res
        finally:
            guard.cleanup_all()
            client.wait_tasks_idle()
    return out


def mutation_cmd(pattern: str, idx: int) -> tuple[str, int, int]:
    """Return (guest shell script, logical_mutated_bytes, whole_file_copyup_bytes)."""
    if pattern == "append":
        # Append 1 MiB deterministic random data to 64 MiB /workspace/big.bin
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "p = pathlib.Path('/workspace/big.bin')\n"
            "rng = random.Random(10000 + idx)\n"
            "data = rng.randbytes(1024 * 1024)\n"
            "with p.open('ab') as f:\n"
            "    f.write(data)\n"
        )
        return (
            f"python3 -c {shlex.quote(py)} {idx} && sync",
            1 * MIB,
            65 * MIB,
        )
    if pattern == "partial_overwrite":
        # 4 KiB mid-file overwrite on 64 MiB big.bin + 1% edit on 20 text files
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "rng = random.Random(20000 + idx)\n"
            "p = pathlib.Path('/workspace/big.bin')\n"
            "if p.exists():\n"
            "    with p.open('r+b') as f:\n"
            "        f.seek(32 * 1024 * 1024)\n"
            "        f.write(rng.randbytes(4096))\n"
            "files = sorted(pathlib.Path('/workspace').glob('d*/*.py'))[:20]\n"
            "for fp in files:\n"
            "    lines = fp.read_text(encoding='utf-8').splitlines()\n"
            "    if lines:\n"
            "        lines[0] = lines[0] + f' # ov_{idx}'\n"
            "        fp.write_text('\\n'.join(lines) + '\\n', encoding='utf-8')\n"
        )
        return (
            f"python3 -c {shlex.quote(py)} {idx} && sync",
            4096 + 20 * 100,
            64 * MIB + 20 * 6500,
        )
    if pattern == "new_small_files":
        # 100 new 4 KiB files = 400 KiB
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "rng = random.Random(30000 + idx)\n"
            "d = pathlib.Path(f'/workspace/new_s2c_{idx}')\n"
            "d.mkdir(parents=True, exist_ok=True)\n"
            "for i in range(100):\n"
            "    (d / f'f_{i:03d}.bin').write_bytes(rng.randbytes(4096))\n"
        )
        return (
            f"python3 -c {shlex.quote(py)} {idx} && sync",
            100 * 4096,
            100 * 4096,
        )
    if pattern == "delete_recreate":
        # Delete 50 files (~300 KiB) and create 50 new 6 KiB files (~300 KiB)
        py = (
            "import pathlib, random, sys\n"
            "idx = int(sys.argv[1])\n"
            "rng = random.Random(40000 + idx)\n"
            "files = sorted(pathlib.Path('/workspace').glob('d000/*.py'))[:50]\n"
            "for fp in files:\n"
            "    fp.unlink(missing_ok=True)\n"
            "d = pathlib.Path(f'/workspace/recreated_{idx}')\n"
            "d.mkdir(parents=True, exist_ok=True)\n"
            "for i in range(50):\n"
            "    (d / f'r_{i:03d}.bin').write_bytes(rng.randbytes(6144))\n"
        )
        return (
            f"python3 -c {shlex.quote(py)} {idx} && sync",
            50 * 6144,
            50 * 6144,
        )
    raise ValueError(f"unknown pattern: {pattern}")


def run_s2_partial_mutations(
    client: BowlClient, cfg: Config, base_logical_bytes: int
) -> dict[str, Any]:
    print("[storage] S2: 1-to-N fan-out with partial mutations (N=10, 50)...", flush=True)
    patterns = ("append", "partial_overwrite", "new_small_files", "delete_recreate")
    out: dict[str, Any] = {}

    for pat in patterns:
        out[pat] = {}
        for n in (10, 50):
            print(f"[storage] S2 {pat} N={n}...", flush=True)
            guard = ResourceGuard(client, cfg.max_workers)
            try:
                client.wait_tasks_idle()
                base_p = probe_storage(cfg)

                brs = [f"{cfg.run_tag}-s2-{pat}-n{n}-{i}" for i in range(1, n + 1)]
                sb_ids: list[str] = [""] * n
                _, mut_per_fork, wfu_per_fork = mutation_cmd(pat, 1)

                def boot_and_mutate(idx: int) -> None:
                    br = brs[idx]
                    client.branch_create(cfg.repo_vol_id, br, "main")
                    guard.add_branch(cfg.repo_vol_id, br)
                    sb = client.sandbox_create(
                        cfg.repo_vol_id,
                        br,
                        vcpu=cfg.sb_vcpu,
                        mem_mib=cfg.sb_mem_mib,
                        read_only=False,
                    )
                    sb_ids[idx] = sb["id"]
                    guard.add_sandbox(sb["id"])
                    cmd, _, _ = mutation_cmd(pat, idx + 1)
                    client.sandbox_exec(sb["id"], cmd)

                with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                    list(pool.map(boot_and_mutate, range(n)))

                live_p = probe_storage(cfg)
                live_delta = delta_probe(live_p, base_p)

                def commit_and_rm(idx: int) -> None:
                    sid = sb_ids[idx]
                    client.sandbox_commit(sid, f"s2 {pat} {idx}", wait=True)
                    client.sandbox_rm(sid, check=True)
                    guard.remove_sandbox(sid)

                with ThreadPoolExecutor(max_workers=cfg.max_workers) as pool:
                    list(pool.map(commit_and_rm, range(n)))

                client.wait_tasks_idle()
                committed_p = probe_storage(cfg)
                committed_delta = delta_probe(committed_p, base_p)

                total_mutated = n * mut_per_fork
                logical_agg = (n + 1) * base_logical_bytes + (total_mutated if pat in ("append", "new_small_files") else 0)
                wfu_total = base_logical_bytes + n * wfu_per_fork
                live_total_phys = base_logical_bytes + max(0, live_delta["persistent_plus_delta_bytes"])
                comm_total_phys = base_logical_bytes + max(0, committed_delta["persistent_plus_delta_bytes"])

                out[pat][f"N={n}"] = {
                    "n": n,
                    "mutated_bytes_total": total_mutated,
                    "logical_aggregate_bytes": logical_agg,
                    "whole_file_cow_baseline_bytes": wfu_total,
                    "live_uncommitted": {
                        "delta": live_delta,
                        "war": round(live_delta["persistent_plus_delta_bytes"] / total_mutated, 2)
                        if total_mutated > 0
                        else 0.0,
                        "zero_copy_ratio": round(logical_agg / live_total_phys, 2)
                        if live_total_phys > 0
                        else 0.0,
                    },
                    "committed_at_rest": {
                        "delta": committed_delta,
                        "war": round(committed_delta["persistent_plus_delta_bytes"] / total_mutated, 2)
                        if total_mutated > 0
                        else 0.0,
                        "zero_copy_ratio": round(logical_agg / comm_total_phys, 2)
                        if comm_total_phys > 0
                        else 0.0,
                    },
                }
            finally:
                guard.cleanup_all()
                client.wait_tasks_idle()
    return out


def agent_step_cmd(gen: int) -> tuple[str, int]:
    """One realistic agent checkpoint step: 5 edits + 2 new 4KiB files + 1 delete + 64KiB log append."""
    py = (
        "import pathlib, random, sys\n"
        "g = int(sys.argv[1])\n"
        "rng = random.Random(50000 + g)\n"
        "root = pathlib.Path('/workspace')\n"
        "files = sorted(root.glob('d*/*.py'))\n"
        "if files:\n"
        "    for i in range(5):\n"
        "        fp = files[(g * 7 + i) % len(files)]\n"
        "        with fp.open('a', encoding='utf-8') as f:\n"
        "            f.write(f'# agent gen {g} edit {i}\\n')\n"
        "ad = root / 'agent_gen'\n"
        "ad.mkdir(parents=True, exist_ok=True)\n"
        "for j in range(2):\n"
        "    (ad / f'g{g:03d}_{j}.py').write_bytes(rng.randbytes(4096))\n"
        "if g > 1:\n"
        "    (ad / f'g{g-1:03d}_0.py').unlink(missing_ok=True)\n"
        "with (root / 'agent.log').open('ab') as f:\n"
        "    f.write(rng.randbytes(64 * 1024))\n"
    )
    return f"python3 -c {shlex.quote(py)} {gen} && sync", 5 * 24 + 2 * 4096 + 64 * 1024


def run_s3_and_s4_chain_and_reclaim(
    client: BowlClient, cfg: Config, base_logical_bytes: int
) -> tuple[dict[str, Any], dict[str, Any]]:
    print(f"[storage] S3/S4: deep checkpoint chain (G={cfg.generations}) + branch prune reclaim...", flush=True)
    guard = ResourceGuard(client, cfg.max_workers)
    checkpoints: list[dict[str, Any]] = []
    s4_res: dict[str, Any] = {}
    try:
        client.wait_tasks_idle()
        base_p = probe_storage(cfg)

        br0 = f"{cfg.run_tag}-s3-ckpt-0"
        client.branch_create(cfg.repo_vol_id, br0, "main")
        guard.add_branch(cfg.repo_vol_id, br0)
        cur_sb = client.sandbox_create(
            cfg.repo_vol_id, br0, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=False
        )
        guard.add_sandbox(cur_sb["id"])

        chain_branches = [br0]
        cum_mutated = 0

        for g in range(1, cfg.generations + 1):
            cmd, step_mut = agent_step_cmd(g)
            cum_mutated += step_mut
            client.sandbox_exec(cur_sb["id"], cmd)

            next_br = f"{cfg.run_tag}-s3-ckpt-{g}"
            child_sb = client.sandbox_fork(
                cur_sb["id"],
                next_br,
                vcpu=cfg.sb_vcpu,
                mem_mib=cfg.sb_mem_mib,
                commit=True,
                message=f"s3 checkpoint {g}",
            )
            guard.add_branch(cfg.repo_vol_id, next_br)
            guard.add_sandbox(child_sb["id"])
            chain_branches.append(next_br)

            client.sandbox_rm(cur_sb["id"], check=True)
            guard.remove_sandbox(cur_sb["id"])
            cur_sb = child_sb

            if g % 5 == 0 or g == cfg.generations:
                p = probe_storage(cfg)
                dp = delta_probe(p, base_p)
                logical_agg = (g + 1) * base_logical_bytes + cum_mutated
                total_phys = base_logical_bytes + max(0, dp["persistent_plus_delta_bytes"])
                checkpoints.append(
                    {
                        "generation": g,
                        "cumulative_mutated_bytes": cum_mutated,
                        "logical_aggregate_bytes": logical_agg,
                        "delta": dp,
                        "avg_bytes_per_checkpoint": round(dp["persistent_plus_delta_bytes"] / g, 1),
                        "zero_copy_ratio": round(logical_agg / total_phys, 2) if total_phys > 0 else 0.0,
                    }
                )

        # Stop tip sandbox for clean at-rest measurement before S4
        client.sandbox_rm(cur_sb["id"], check=True)
        guard.remove_sandbox(cur_sb["id"])
        client.wait_tasks_idle()
        before_prune = probe_storage(cfg)
        before_delta = delta_probe(before_prune, base_p)

        # S4: Prune the newest/descendant ~90% of checkpoint branches (keep earliest anchor branches)
        # so descendant commits become unreachable in the commit DAG and physically reclaim in objects/.
        prune_count = max(1, int(len(chain_branches) * 0.90))
        to_prune = list(reversed(chain_branches[len(chain_branches) - prune_count :]))
        for br in to_prune:
            client.branch_rm(cfg.repo_vol_id, br, check=True)
            guard.remove_branch(cfg.repo_vol_id, br)

        drained, drain_s = client.wait_tasks_idle(timeout_s=180.0)
        after_prune = probe_storage(cfg)
        after_delta = delta_probe(after_prune, base_p)

        obj_before = max(0, before_delta["objects_bytes"])
        obj_after = max(0, after_delta["objects_bytes"])
        obj_reclaimed = max(0, before_prune["objects_bytes"] - after_prune["objects_bytes"])
        reclaim_pct = round((obj_reclaimed / obj_before) * 100.0, 2) if obj_before > 0 else 0.0

        s3_res = {
            "generations": cfg.generations,
            "checkpoints": checkpoints,
            "at_rest_before_prune_delta": before_delta,
        }
        s4_res = {
            "total_branches_before": len(chain_branches),
            "pruned_branches": prune_count,
            "surviving_branches": len(chain_branches) - prune_count,
            "reclaim_drained": drained,
            "reclaim_drain_s": drain_s,
            "before_delta": before_delta,
            "after_delta": after_delta,
            "objects_reclaimed_bytes": obj_reclaimed,
            "objects_reclaimed_pct": reclaim_pct,
            "objects_remaining_delta_bytes": obj_after,
        }
    finally:
        guard.cleanup_all()
        client.wait_tasks_idle()
    return s3_res, s4_res


def fmt_mib(b: int | float | None) -> str:
    if b is None:
        return "—"
    return f"{b / MIB:.2f}"


def fmt_kib(b: int | float | None) -> str:
    if b is None:
        return "—"
    return f"{b / 1024:.1f}"


def render_markdown(data: dict[str, Any]) -> str:
    lines: list[str] = [
        "## Bowl Storage & Zero-Copy Efficiency Benchmark (`storage`)",
        "",
        f"- **Timestamp (UTC)**: `{data['timestamp_utc']}`",
        f"- **Base Workspace (`W-Repo`) Logical Size**: `{fmt_mib(data['base_logical_bytes'])} MiB` (`{data['base_logical_bytes']:,} B`)",
        "- **Physical Disk Measurement**: `sync` + PG `CHECKPOINT;` + `du -B1 -s` (`st_blocks * 512`) on `objects/`, `blocks/branch-deltas/`, `blocks/image-cache/` + `pg_database_size()`",
        "",
    ]

    s0 = data["S0_cp_anchor"]
    lines += [
        "### S0. Empirical `cp -a` Baseline Anchor (Raw Disk ext4)",
        "",
        "| Copies (N) | Source Allocated (MiB) | Total Allocated (MiB) | Wall Time (ms) | Time / Copy (ms) |",
        "| ---: | ---: | ---: | ---: | ---: |",
    ]
    for _, st in s0["copies"].items():
        lines.append(
            f"| {st['n']} | {fmt_mib(s0['src_allocated_bytes'])} | {st['allocated_mib']:.2f} | "
            f"{st['elapsed_ms']:.1f} | {st['per_copy_ms']:.1f} |"
        )
    lines.append("")

    s1 = data["S1_zero_copy_fanout"]
    lines += [
        "### S1. 1-to-N Pure Zero-Copy Fan-Out (0% User Mutation)",
        "",
        "| Arm | Forks (N) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ `branch-deltas/` (MiB) | Δ PG (MiB) | Marginal / Fork (KiB) | Zero-Copy Ratio |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for arm in ("branch_only", "sandbox_ro", "sandbox_rw"):
        for _, st in s1.get(arm, {}).items():
            d = st["delta"]
            lines.append(
                f"| `{arm}` | {st['n']} | {fmt_mib(st['logical_aggregate_bytes'])} | "
                f"{fmt_mib(d['objects_bytes'])} | {fmt_mib(d['branch_deltas_bytes'])} | {fmt_mib(d['pg_bytes'])} | "
                f"{fmt_kib(st['marginal_bytes_per_fork'])} | **{st['zero_copy_ratio']:.2f}×** |"
            )
    lines.append("")

    s2 = data["S2_partial_mutations"]
    lines += [
        "### S2. 1-to-N Fan-Out with Partial Mutations (Live Uncommitted vs Committed at Rest)",
        "",
        "| Pattern | N | User Mutated (MiB) | Whole-File CoW Baseline (MiB) | Live Uncommitted Δ Phys (MiB) | Live WAR | Committed Δ `objects/` (MiB) | Committed Δ Phys (MiB) | Committed Zero-Copy Ratio |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pat, n_map in s2.items():
        for _, st in n_map.items():
            lu = st["live_uncommitted"]
            cm = st["committed_at_rest"]
            lines.append(
                f"| `{pat}` | {st['n']} | {fmt_mib(st['mutated_bytes_total'])} | "
                f"{fmt_mib(st['whole_file_cow_baseline_bytes'])} | "
                f"{fmt_mib(lu['delta']['persistent_plus_delta_bytes'])} | {lu['war']:.2f}× | "
                f"{fmt_mib(cm['delta']['objects_bytes'])} | {fmt_mib(cm['delta']['persistent_plus_delta_bytes'])} | "
                f"**{cm['zero_copy_ratio']:.2f}×** |"
            )
    lines.append("")

    s3 = data["S3_checkpoint_chain"]
    lines += [
        f"### S3. Deep Agent Checkpoint Chain (`G = {s3['generations']}` Generations)",
        "",
        "| Generation | Cumulative Mutated (MiB) | Logical Aggregate (MiB) | Δ `objects/` (MiB) | Δ PG (MiB) | Avg Phys / Checkpoint (MiB) | Zero-Copy Ratio |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for cp in s3["checkpoints"]:
        d = cp["delta"]
        lines.append(
            f"| {cp['generation']} | {fmt_mib(cp['cumulative_mutated_bytes'])} | "
            f"{fmt_mib(cp['logical_aggregate_bytes'])} | {fmt_mib(d['objects_bytes'])} | "
            f"{fmt_mib(d['pg_bytes'])} | {fmt_mib(cp['avg_bytes_per_checkpoint'])} | **{cp['zero_copy_ratio']:.2f}×** |"
        )
    lines.append("")

    s4 = data["S4_reclaim"]
    lines += [
        "### S4. Checkpoint Branch Pruning & Physical Reclamation",
        "",
        "| Branches Before | Pruned | Surviving | Drain Time (s) | Δ `objects/` Before (MiB) | Δ `objects/` After (MiB) | Reclaimed `objects/` (MiB / %) |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        f"| {s4['total_branches_before']} | {s4['pruned_branches']} | {s4['surviving_branches']} | "
        f"{s4['reclaim_drain_s']:.2f} | {fmt_mib(s4['before_delta']['objects_bytes'])} | "
        f"{fmt_mib(s4['after_delta']['objects_bytes'])} | {fmt_mib(s4['objects_reclaimed_bytes'])} ({s4['objects_reclaimed_pct']:.1f}%) |",
        "",
    ]
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bowl Storage & Zero-Copy Efficiency Benchmark (S0-S4)")
    p.add_argument("--repo-vol", default="", help="Repo rootfs volume ID (overrides BENCH_REPO_VOL_ID)")
    p.add_argument(
        "--generations",
        type=int,
        default=int(os.environ.get("BENCH_STORAGE_GENERATIONS", "50")),
        help="Checkpoint generations for S3 (default: 50)",
    )
    p.add_argument("--dry-run", action="store_true", help="Print resolved config and exit without executing")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = resolve_config(args)

    if args.dry_run:
        print(
            json.dumps(
                {
                    "bowl_bin": cfg.bowl_bin,
                    "bowl_sock": cfg.bowl_sock,
                    "bowl_data_dir": str(cfg.bowl_data_dir),
                    "raw_dir": str(cfg.raw_dir),
                    "results_dir": str(cfg.results_dir),
                    "volumes_env": str(cfg.volumes_env),
                    "repo_vol_id": cfg.repo_vol_id,
                    "sb_vcpu": cfg.sb_vcpu,
                    "sb_mem_mib": cfg.sb_mem_mib,
                    "generations": cfg.generations,
                },
                indent=2,
            )
        )
        return 0

    if not cfg.repo_vol_id:
        print(
            f"error: BENCH_REPO_VOL_ID is required (env or {cfg.volumes_env})",
            file=sys.stderr,
        )
        return 2

    client = BowlClient(cfg.bowl_bin, cfg.bowl_sock)
    health = client.health()
    base_commit = client.resolve_ref(cfg.repo_vol_id, "main")
    base_logical_bytes = int((base_commit.get("usage") or {}).get("bytes") or 0)
    if base_logical_bytes <= 0:
        base_logical_bytes = 350 * MIB

    t_start = time.perf_counter()
    s0 = run_s0_cp_anchor(cfg)
    s1 = run_s1_zero_copy_fanout(client, cfg, base_logical_bytes)
    s2 = run_s2_partial_mutations(client, cfg, base_logical_bytes)
    s3, s4 = run_s3_and_s4_chain_and_reclaim(client, cfg, base_logical_bytes)

    results = {
        "suite": "storage",
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "health": health,
        "base_logical_bytes": base_logical_bytes,
        "config": {
            "repo_vol_id": cfg.repo_vol_id,
            "sb_vcpu": cfg.sb_vcpu,
            "sb_mem_mib": cfg.sb_mem_mib,
            "generations": cfg.generations,
        },
        "S0_cp_anchor": s0,
        "S1_zero_copy_fanout": s1,
        "S2_partial_mutations": s2,
        "S3_checkpoint_chain": s3,
        "S4_reclaim": s4,
        "wall_time_s": round(time.perf_counter() - t_start, 2),
    }

    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    json_path = cfg.results_dir / "storage.json"
    md_path = cfg.results_dir / "storage.md"
    json_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(results), encoding="utf-8")
    print(f"[storage] done in {results['wall_time_s']}s -> {json_path}, {md_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
