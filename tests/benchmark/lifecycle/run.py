#!/usr/bin/env python3
"""Bowl Workspace/Volume Lifecycle Benchmark (L1-L6).

Measures Bowl control-plane & MicroVM lifecycle latency (P50/P95/Mean/Max ms)
and concurrent throughput (ops/sec) across volume creation, branching, sandbox
boot/exec/teardown, hot commits, checkpoint loops, scaling, and concurrency.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import shlex
import subprocess
import sys
import threading
import time
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[3]


@dataclass
class Config:
    bench_data_dir: Path
    bowl_data_dir: Path
    results_dir: Path
    volumes_env: Path
    bowl_bin: str
    bowl_sock: str
    base_vol_id: str
    repo_vol_id: str
    samples: int
    cycles: int
    sb_vcpu: int
    sb_mem_mib: int
    conc_vcpu: int
    conc_mem_mib: int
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
        bowl_data_dir=Path(get_var("BOWL_DATA_DIR", str(bench_data_dir / "bowl-data"))),
        results_dir=Path(get_var("BENCH_RESULTS_DIR", str(bench_data_dir / "results"))),
        volumes_env=volumes_env,
        bowl_bin=get_var("BOWL_BIN", default_bowl_bin),
        bowl_sock=get_var("BOWL_SOCK", "/tmp/bowl/bowld.sock"),
        base_vol_id=args.base_vol or get_var("BENCH_BASE_VOL_ID", ""),
        repo_vol_id=args.repo_vol or get_var("BENCH_REPO_VOL_ID", ""),
        samples=args.samples,
        cycles=args.cycles,
        sb_vcpu=int(get_var("BENCH_SB_VCPU", "8")),
        sb_mem_mib=int(get_var("BENCH_SB_MEM_MIB", "16384")),
        conc_vcpu=int(get_var("BENCH_CONC_VCPU", "2")),
        conc_mem_mib=int(get_var("BENCH_CONC_MEM_MIB", "512")),
        run_tag=f"lc-{int(time.time())}-{os.getpid()}",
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
    ) -> tuple[Any, float, int, str]:
        cmd = self._base_cmd(json_out=json_out) + args
        t0 = time.perf_counter()
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"command failed (rc={proc.returncode}): {' '.join(cmd)}\n"
                f"stdout: {proc.stdout.strip()}\nstderr: {proc.stderr.strip()}"
            )
        parsed: Any = proc.stdout
        if json_out and proc.returncode == 0 and proc.stdout.strip():
            parsed = json.loads(proc.stdout)
        return parsed, elapsed_ms, proc.returncode, proc.stderr.strip()

    def health(self) -> dict[str, Any]:
        data, _, _, _ = self.call(["health"])
        return data

    def volume_inspect(self, vol_id: str) -> dict[str, Any]:
        data, _, _, _ = self.call(["volume", "inspect", vol_id])
        return data

    def volume_create_rootfs(
        self,
        name: str,
        image_ref: str,
        max_bytes: int,
        *,
        wait: bool = True,
    ) -> tuple[dict[str, Any], float]:
        args = [
            "volume",
            "create",
            "--name",
            name,
            "--kind",
            "rootfs",
            "--image",
            image_ref,
            "--pull-policy",
            "never",
        ]
        if max_bytes > 0:
            args += ["--max-bytes", str(max_bytes)]
        if wait:
            args.append("--wait")
        data, ms, _, _ = self.call(args)
        return data, ms

    def volume_rm(self, vol_id: str, *, check: bool = False) -> float:
        _, ms, _, _ = self.call(["volume", "rm", vol_id], check=check)
        return ms

    def branch_create(
        self, vol_id: str, branch: str, from_ref: str = "main"
    ) -> tuple[dict[str, Any], float]:
        data, ms, _, _ = self.call(["volume", "branch", "create", vol_id, branch, from_ref])
        return data, ms

    def branch_rm(self, vol_id: str, branch: str, *, check: bool = False) -> float:
        _, ms, _, _ = self.call(["volume", "branch", "rm", vol_id, branch], check=check)
        return ms

    def wait_commit(self, vol_id: str, commit_id: str) -> tuple[dict[str, Any], float]:
        data, ms, _, _ = self.call(["volume", "wait", vol_id, commit_id])
        return data, ms

    def sandbox_create(
        self,
        vol_id: str,
        branch: str,
        *,
        vcpu: int,
        mem_mib: int,
        read_only: bool = False,
        sb_id: str | None = None,
    ) -> tuple[dict[str, Any], float]:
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
        if sb_id:
            args += ["--id", sb_id]
        data, ms, _, _ = self.call(args)
        return data, ms

    def sandbox_exec(
        self,
        sb_id: str,
        shell_script: str,
        *,
        timeout_arg: str = "0",
    ) -> tuple[str, float]:
        out, ms, _, _ = self.call(
            ["sandbox", "exec", sb_id, "--timeout", timeout_arg, "--", "sh", "-c", shell_script],
            json_out=False,
        )
        return out, ms

    def sandbox_commit(
        self,
        sb_id: str,
        message: str,
        *,
        wait: bool = True,
    ) -> tuple[dict[str, Any], float]:
        args = ["sandbox", "commit", sb_id, "-m", message]
        if wait:
            args.append("--wait")
        data, ms, _, _ = self.call(args)
        return data, ms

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
    ) -> tuple[dict[str, Any], float]:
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
        data, ms, _, _ = self.call(args)
        return data, ms

    def sandbox_rm(self, sb_id: str, *, check: bool = False) -> float:
        _, ms, _, _ = self.call(["sandbox", "rm", sb_id], check=check)
        return ms

    def wait_reclaim_idle(self, timeout_s: float = 60.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            pending, _, _, _ = self.call(["task", "ls", "--status", "pending", "--limit", "100"])
            processing, _, _, _ = self.call(["task", "ls", "--status", "processing", "--limit", "100"])
            if not pending and not processing:
                return
            time.sleep(0.2)


class ResourceGuard:
    """Tracks temporary sandboxes, branches, and volumes for guaranteed reverse cleanup."""

    def __init__(self, client: BowlClient) -> None:
        self.client = client
        self._lock = threading.Lock()
        self.sandboxes: list[str] = []
        self.branches: list[tuple[str, str]] = []
        self.volumes: list[str] = []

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

    def add_volume(self, vol_id: str) -> None:
        with self._lock:
            self.volumes.append(vol_id)

    def remove_volume(self, vol_id: str) -> None:
        with self._lock:
            if vol_id in self.volumes:
                self.volumes.remove(vol_id)

    def cleanup_all(self) -> None:
        with self._lock:
            sbs = list(reversed(self.sandboxes))
            brs = list(reversed(self.branches))
            vols = list(reversed(self.volumes))
            self.sandboxes.clear()
            self.branches.clear()
            self.volumes.clear()

        if sbs:
            with ThreadPoolExecutor(max_workers=min(8, len(sbs))) as pool:
                list(pool.map(lambda s: self.client.sandbox_rm(s, check=False), sbs))
        for vol_id, br in brs:
            self.client.branch_rm(vol_id, br, check=False)
        for vol_id in vols:
            self.client.volume_rm(vol_id, check=False)


def summarize(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "p50_ms": None, "p95_ms": None, "mean_ms": None, "min_ms": None, "max_ms": None}
    s = sorted(values)

    def pct(p: float) -> float:
        if len(s) == 1:
            return s[0]
        idx = (len(s) - 1) * p
        lo = math.floor(idx)
        hi = math.ceil(idx)
        if lo == hi:
            return s[lo]
        return s[lo] + (s[hi] - s[lo]) * (idx - lo)

    return {
        "count": len(s),
        "p50_ms": round(pct(0.50), 2),
        "p95_ms": round(pct(0.95), 2),
        "mean_ms": round(sum(s) / len(s), 2),
        "min_ms": round(s[0], 2),
        "max_ms": round(s[-1], 2),
    }


def small_diff_cmd(tag: str) -> str:
    py = (
        "import pathlib, sys\n"
        "tag = sys.argv[1]\n"
        "root = pathlib.Path('/workspace')\n"
        "root.mkdir(parents=True, exist_ok=True)\n"
        "files = sorted(root.glob('d*/*.py'))[:5]\n"
        "for i, p in enumerate(files):\n"
        "    with p.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'# edit {tag} {i}\\n')\n"
        "for i in range(max(0, 5 - len(files))):\n"
        "    (root / f'small_{tag}_{i}.py').write_text(f'x = {i!r}\\n' * 100, encoding='utf-8')\n"
        "(root / f'new_{tag}.txt').write_text(('payload ' + tag + '\\n') * 256, encoding='utf-8')\n"
    )
    return f"python3 -c {shlex.quote(py)} {shlex.quote(tag)}"


def medium_diff_cmd(tag: str) -> str:
    py = (
        "import os, pathlib, sys\n"
        "tag = sys.argv[1]\n"
        "d = pathlib.Path('/workspace') / f'med_{tag}'\n"
        "d.mkdir(parents=True, exist_ok=True)\n"
        "payload = ('line_' + tag + '_' + ('x' * 64) + '\\n').encode('utf-8') * 48\n"
        "for i in range(500):\n"
        "    (d / f'f_{i:04d}.txt').write_bytes(payload)\n"
        "art = pathlib.Path('/workspace') / f'artifact_{tag}.bin'\n"
        "chunk = os.urandom(1024 * 1024)\n"
        "with art.open('wb') as f:\n"
        "    for _ in range(16):\n"
        "        f.write(chunk)\n"
    )
    return f"python3 -c {shlex.quote(py)} {shlex.quote(tag)}"


def run_l1(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print("[lifecycle] L1: volume create & sandbox boot/exec/teardown...", flush=True)
    guard = ResourceGuard(client)
    result: dict[str, Any] = {"volume_create_rootfs": None, "profiles": {}}
    try:
        base_info = client.volume_inspect(cfg.base_vol_id)
        image_ref = base_info.get("image_ref") or ""
        max_bytes = int((base_info.get("quota") or {}).get("max_bytes") or 68719476736)
        if image_ref:
            vol_create_ms: list[float] = []
            vc_samples = max(3, min(5, cfg.samples))
            for i in range(vc_samples):
                resp, ms = client.volume_create_rootfs(
                    f"{cfg.run_tag}-vc-{i}", image_ref, max_bytes, wait=True
                )
                vid = resp["volume"]["id"]
                guard.add_volume(vid)
                vol_create_ms.append(ms)
                client.volume_rm(vid, check=False)
                guard.remove_volume(vid)
            result["volume_create_rootfs"] = {
                "image_ref": image_ref,
                **summarize(vol_create_ms),
            }

        profiles = [
            ("W-Clean-rw", cfg.base_vol_id, False),
            ("W-Clean-ro", cfg.base_vol_id, True),
            ("W-Repo-rw", cfg.repo_vol_id, False),
            ("W-Repo-ro", cfg.repo_vol_id, True),
        ]
        for label, vol_id, ro in profiles:
            branch_ms: list[float] = []
            boot_ms: list[float] = []
            exec_ms: list[float] = []
            rm_ms: list[float] = []

            # Dedicated cold image-cache sample via unique 1-file commit on a scratch branch
            cold_br = f"{cfg.run_tag}-l1-cold-{label.lower()}"
            client.branch_create(vol_id, cold_br, "main")
            guard.add_branch(vol_id, cold_br)
            sb_prep, _ = client.sandbox_create(
                vol_id, cold_br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=False
            )
            guard.add_sandbox(sb_prep["id"])
            client.sandbox_exec(sb_prep["id"], f"echo {shlex.quote(cold_br)} > /tmp_marker_cold")
            client.sandbox_commit(sb_prep["id"], "cold marker", wait=True)
            client.sandbox_rm(sb_prep["id"], check=True)
            guard.remove_sandbox(sb_prep["id"])

            sb_cold, cold_boot_ms = client.sandbox_create(
                vol_id, cold_br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=ro
            )
            guard.add_sandbox(sb_cold["id"])
            client.sandbox_rm(sb_cold["id"], check=True)
            guard.remove_sandbox(sb_cold["id"])
            client.branch_rm(vol_id, cold_br, check=False)
            guard.remove_branch(vol_id, cold_br)

            # Warm samples on main commit
            for i in range(cfg.samples):
                br = f"{cfg.run_tag}-l1-{label.lower()}-{i}"
                _, b_ms = client.branch_create(vol_id, br, "main")
                guard.add_branch(vol_id, br)
                branch_ms.append(b_ms)

                sb, cr_ms = client.sandbox_create(
                    vol_id, br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib, read_only=ro
                )
                guard.add_sandbox(sb["id"])
                boot_ms.append(cr_ms)

                _, ex_ms = client.sandbox_exec(sb["id"], "true")
                exec_ms.append(ex_ms)

                del_ms = client.sandbox_rm(sb["id"], check=True)
                guard.remove_sandbox(sb["id"])
                rm_ms.append(del_ms)

                client.branch_rm(vol_id, br, check=False)
                guard.remove_branch(vol_id, br)

            result["profiles"][label] = {
                "cold_boot_ms": round(cold_boot_ms, 2),
                "branch_create": summarize(branch_ms),
                "sandbox_create": summarize(boot_ms),
                "exec_noop": summarize(exec_ms),
                "sandbox_rm": summarize(rm_ms),
            }
    finally:
        guard.cleanup_all()
    return result


def run_l2(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print("[lifecycle] L2: hot commit latency (small vs medium diff)...", flush=True)
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    try:
        for diff_kind, cmd_fn, count in (
            ("small_diff_32k", small_diff_cmd, cfg.samples),
            ("medium_diff_500files_16m", medium_diff_cmd, max(3, min(5, cfg.samples))),
        ):
            br = f"{cfg.run_tag}-l2-{diff_kind}"
            client.branch_create(cfg.repo_vol_id, br, "main")
            guard.add_branch(cfg.repo_vol_id, br)
            sb, _ = client.sandbox_create(
                cfg.repo_vol_id, br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
            )
            guard.add_sandbox(sb["id"])

            exec_ms_list: list[float] = []
            sync_ms_list: list[float] = []
            wait_ms_list: list[float] = []
            total_ready_ms_list: list[float] = []

            for i in range(count):
                _, ex_ms = client.sandbox_exec(sb["id"], cmd_fn(f"{diff_kind}-{i}"))
                exec_ms_list.append(ex_ms)
                ci, c_sync_ms = client.sandbox_commit(sb["id"], f"l2 {diff_kind} {i}", wait=False)
                _, c_wait_ms = client.wait_commit(cfg.repo_vol_id, ci["id"])
                sync_ms_list.append(c_sync_ms)
                wait_ms_list.append(c_wait_ms)
                total_ready_ms_list.append(c_sync_ms + c_wait_ms)

            client.sandbox_rm(sb["id"], check=True)
            guard.remove_sandbox(sb["id"])
            client.branch_rm(cfg.repo_vol_id, br, check=False)
            guard.remove_branch(cfg.repo_vol_id, br)

            out[diff_kind] = {
                "exec": summarize(exec_ms_list),
                "commit_sync_api": summarize(sync_ms_list),
                "commit_cache_wait": summarize(wait_ms_list),
                "commit_end_to_end": summarize(total_ready_ms_list),
            }
    finally:
        guard.cleanup_all()
    return out


def run_l3(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print(f"[lifecycle] L3: repeat cycles ({cfg.cycles} iterations, kept-open vs serial fork chain)...", flush=True)
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    try:
        # L3a: Kept-open checkpoint loop
        br_open = f"{cfg.run_tag}-l3a-open"
        client.branch_create(cfg.repo_vol_id, br_open, "main")
        guard.add_branch(cfg.repo_vol_id, br_open)
        sb, boot_ms = client.sandbox_create(
            cfg.repo_vol_id, br_open, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
        )
        guard.add_sandbox(sb["id"])

        l3a_exec: list[float] = []
        l3a_commit: list[float] = []
        for i in range(1, cfg.cycles + 1):
            _, ex_ms = client.sandbox_exec(sb["id"], small_diff_cmd(f"l3a-{i}"))
            _, cm_ms = client.sandbox_commit(sb["id"], f"l3a cycle {i}", wait=True)
            l3a_exec.append(ex_ms)
            l3a_commit.append(cm_ms)

        rm_ms = client.sandbox_rm(sb["id"], check=True)
        guard.remove_sandbox(sb["id"])
        client.branch_rm(cfg.repo_vol_id, br_open, check=False)
        guard.remove_branch(cfg.repo_vol_id, br_open)

        out["L3a_kept_open"] = {
            "cycles": cfg.cycles,
            "initial_boot_ms": round(boot_ms, 2),
            "final_rm_ms": round(rm_ms, 2),
            "exec": summarize(l3a_exec),
            "commit_ready": summarize(l3a_commit),
            "cycle_2_commit_ms": round(l3a_commit[1], 2) if len(l3a_commit) >= 2 else None,
            "cycle_last_commit_ms": round(l3a_commit[-1], 2) if l3a_commit else None,
        }

        # L3b: Serial fork chain (mutate -> fork --commit -> rm parent)
        cur_br = f"{cfg.run_tag}-l3b-0"
        client.branch_create(cfg.repo_vol_id, cur_br, "main")
        guard.add_branch(cfg.repo_vol_id, cur_br)
        cur_sb, _ = client.sandbox_create(
            cfg.repo_vol_id, cur_br, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
        )
        guard.add_sandbox(cur_sb["id"])

        l3b_exec: list[float] = []
        l3b_fork_commit: list[float] = []
        l3b_rm: list[float] = []
        created_branches = [cur_br]

        for i in range(1, cfg.cycles + 1):
            _, ex_ms = client.sandbox_exec(cur_sb["id"], small_diff_cmd(f"l3b-{i}"))
            next_br = f"{cfg.run_tag}-l3b-{i}"
            child_sb, fk_ms = client.sandbox_fork(
                cur_sb["id"],
                next_br,
                vcpu=cfg.sb_vcpu,
                mem_mib=cfg.sb_mem_mib,
                commit=True,
                message=f"l3b gen {i}",
            )
            guard.add_branch(cfg.repo_vol_id, next_br)
            guard.add_sandbox(child_sb["id"])
            created_branches.append(next_br)

            del_ms = client.sandbox_rm(cur_sb["id"], check=True)
            guard.remove_sandbox(cur_sb["id"])

            l3b_exec.append(ex_ms)
            l3b_fork_commit.append(fk_ms)
            l3b_rm.append(del_ms)
            cur_sb = child_sb

        client.sandbox_rm(cur_sb["id"], check=True)
        guard.remove_sandbox(cur_sb["id"])
        for br in reversed(created_branches):
            client.branch_rm(cfg.repo_vol_id, br, check=False)
            guard.remove_branch(cfg.repo_vol_id, br)

        out["L3b_serial_fork_chain"] = {
            "cycles": cfg.cycles,
            "exec": summarize(l3b_exec),
            "fork_with_commit": summarize(l3b_fork_commit),
            "parent_rm": summarize(l3b_rm),
            "cycle_2_fork_ms": round(l3b_fork_commit[1], 2) if len(l3b_fork_commit) >= 2 else None,
            "cycle_last_fork_ms": round(l3b_fork_commit[-1], 2) if l3b_fork_commit else None,
        }
    finally:
        guard.cleanup_all()
    return out


def run_l4(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print("[lifecycle] L4: scaling with commit depth (D=1,25,50) & branch count (B=1,50,200)...", flush=True)
    guard = ResourceGuard(client)
    out: dict[str, Any] = {"history_depth": {}, "branch_count": {}}
    probe_samples = max(3, min(5, cfg.samples))
    try:
        # 4a: Commit depth D = 1, 25, 50 on one branch
        depth_br = f"{cfg.run_tag}-l4-depth"
        client.branch_create(cfg.repo_vol_id, depth_br, "main")
        guard.add_branch(cfg.repo_vol_id, depth_br)
        sb, _ = client.sandbox_create(
            cfg.repo_vol_id, depth_br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib
        )
        guard.add_sandbox(sb["id"])

        cur_depth = 0
        for target_d in (1, 25, 50):
            while cur_depth < target_d:
                cur_depth += 1
                client.sandbox_exec(sb["id"], small_diff_cmd(f"d-{cur_depth}"))
                client.sandbox_commit(sb["id"], f"depth {cur_depth}", wait=True)
            client.sandbox_rm(sb["id"], check=True)
            guard.remove_sandbox(sb["id"])

            boot_list: list[float] = []
            commit_list: list[float] = []
            for j in range(probe_samples):
                pbr = f"{cfg.run_tag}-l4-d{target_d}-p{j}"
                client.branch_create(cfg.repo_vol_id, pbr, depth_br)
                guard.add_branch(cfg.repo_vol_id, pbr)
                psb, b_ms = client.sandbox_create(
                    cfg.repo_vol_id, pbr, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
                )
                guard.add_sandbox(psb["id"])
                boot_list.append(b_ms)
                client.sandbox_exec(psb["id"], small_diff_cmd(f"d{target_d}-probe-{j}"))
                _, c_ms = client.sandbox_commit(psb["id"], f"probe d={target_d}", wait=True)
                commit_list.append(c_ms)
                client.sandbox_rm(psb["id"], check=True)
                guard.remove_sandbox(psb["id"])
                client.branch_rm(cfg.repo_vol_id, pbr, check=False)
                guard.remove_branch(cfg.repo_vol_id, pbr)

            out["history_depth"][f"D={target_d}"] = {
                "sandbox_create": summarize(boot_list),
                "commit_ready": summarize(commit_list),
            }

            if target_d < 50:
                sb, _ = client.sandbox_create(
                    cfg.repo_vol_id, depth_br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib
                )
                guard.add_sandbox(sb["id"])

        client.branch_rm(cfg.repo_vol_id, depth_br, check=False)
        guard.remove_branch(cfg.repo_vol_id, depth_br)

        # 4b: Branch count B = 1, 50, 200
        fan_branches: list[str] = []
        for target_b in (1, 50, 200):
            while len(fan_branches) < target_b:
                idx = len(fan_branches) + 1
                bn = f"{cfg.run_tag}-l4-b-{idx}"
                client.branch_create(cfg.repo_vol_id, bn, "main")
                guard.add_branch(cfg.repo_vol_id, bn)
                fan_branches.append(bn)

            br_create_list: list[float] = []
            boot_list = []
            commit_list = []
            for j in range(probe_samples):
                pbr = f"{cfg.run_tag}-l4-b{target_b}-p{j}"
                _, bc_ms = client.branch_create(cfg.repo_vol_id, pbr, "main")
                guard.add_branch(cfg.repo_vol_id, pbr)
                br_create_list.append(bc_ms)
                psb, b_ms = client.sandbox_create(
                    cfg.repo_vol_id, pbr, vcpu=cfg.sb_vcpu, mem_mib=cfg.sb_mem_mib
                )
                guard.add_sandbox(psb["id"])
                boot_list.append(b_ms)
                client.sandbox_exec(psb["id"], small_diff_cmd(f"b{target_b}-probe-{j}"))
                _, c_ms = client.sandbox_commit(psb["id"], f"probe b={target_b}", wait=True)
                commit_list.append(c_ms)
                client.sandbox_rm(psb["id"], check=True)
                guard.remove_sandbox(psb["id"])
                client.branch_rm(cfg.repo_vol_id, pbr, check=False)
                guard.remove_branch(cfg.repo_vol_id, pbr)

            out["branch_count"][f"B={target_b}"] = {
                "branch_create": summarize(br_create_list),
                "sandbox_create": summarize(boot_list),
                "commit_ready": summarize(commit_list),
            }

        for bn in reversed(fan_branches):
            client.branch_rm(cfg.repo_vol_id, bn, check=False)
            guard.remove_branch(cfg.repo_vol_id, bn)
    finally:
        guard.cleanup_all()
    return out


def run_l5(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print("[lifecycle] L5: parallel fan-out sandbox fork throughput (K=1,4,8,16)...", flush=True)
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    try:
        src_br = f"{cfg.run_tag}-l5-src"
        client.branch_create(cfg.repo_vol_id, src_br, "main")
        guard.add_branch(cfg.repo_vol_id, src_br)
        src_sb, _ = client.sandbox_create(
            cfg.repo_vol_id, src_br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib, read_only=True
        )
        guard.add_sandbox(src_sb["id"])

        for mode_label, ro in (("rw", False), ("ro", True)):
            out[mode_label] = {}
            for k in (1, 4, 8, 16):
                barrier = threading.Barrier(k)
                latencies: list[float] = [0.0] * k
                child_ids: list[str] = [""] * k
                child_brs: list[str] = [f"{cfg.run_tag}-l5-{mode_label}-k{k}-{i}" for i in range(k)]
                errors: list[str] = []

                def worker(idx: int) -> None:
                    barrier.wait()
                    try:
                        sb, ms = client.sandbox_fork(
                            src_sb["id"],
                            child_brs[idx],
                            vcpu=cfg.conc_vcpu,
                            mem_mib=cfg.conc_mem_mib,
                            commit=False,
                            read_only=ro,
                        )
                        latencies[idx] = ms
                        child_ids[idx] = sb["id"]
                        guard.add_sandbox(sb["id"])
                        guard.add_branch(cfg.repo_vol_id, child_brs[idx])
                    except Exception as exc:
                        errors.append(str(exc))

                threads = [threading.Thread(target=worker, args=(i,)) for i in range(k)]
                t0 = time.perf_counter()
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()
                wall_s = time.perf_counter() - t0

                # Teardown children before next K
                live_ids = [cid for cid in child_ids if cid]
                if live_ids:
                    with ThreadPoolExecutor(max_workers=min(8, len(live_ids))) as pool:
                        list(pool.map(lambda s: client.sandbox_rm(s, check=False), live_ids))
                    for cid in live_ids:
                        guard.remove_sandbox(cid)
                for br in child_brs:
                    client.branch_rm(cfg.repo_vol_id, br, check=False)
                    guard.remove_branch(cfg.repo_vol_id, br)

                if errors:
                    raise RuntimeError(f"L5 {mode_label} K={k} failed: {errors[0]}")

                out[mode_label][f"K={k}"] = {
                    "k": k,
                    "wall_ms": round(wall_s * 1000.0, 2),
                    "throughput_ops_s": round(k / wall_s, 2) if wall_s > 0 else 0.0,
                    **summarize(latencies),
                }

        client.sandbox_rm(src_sb["id"], check=True)
        guard.remove_sandbox(src_sb["id"])
        client.branch_rm(cfg.repo_vol_id, src_br, check=False)
        guard.remove_branch(cfg.repo_vol_id, src_br)
    finally:
        guard.cleanup_all()
    return out


def run_l6(client: BowlClient, cfg: Config) -> dict[str, Any]:
    print("[lifecycle] L6: concurrent hot commits contention (K=1,2,4,8)...", flush=True)
    guard = ResourceGuard(client)
    out: dict[str, Any] = {}
    alone_ms: float | None = None
    try:
        for k in (1, 2, 4, 8):
            brs = [f"{cfg.run_tag}-l6-k{k}-{i}" for i in range(k)]
            sbs: list[str] = []
            for i, br in enumerate(brs):
                client.branch_create(cfg.repo_vol_id, br, "main")
                guard.add_branch(cfg.repo_vol_id, br)
                sb, _ = client.sandbox_create(
                    cfg.repo_vol_id, br, vcpu=cfg.conc_vcpu, mem_mib=cfg.conc_mem_mib
                )
                guard.add_sandbox(sb["id"])
                sbs.append(sb["id"])
                client.sandbox_exec(sb["id"], small_diff_cmd(f"l6-k{k}-{i}"))

            barrier = threading.Barrier(k)
            latencies: list[float] = [0.0] * k
            errors: list[str] = []

            def worker(idx: int) -> None:
                barrier.wait()
                try:
                    _, ms = client.sandbox_commit(sbs[idx], f"l6 k={k} idx={idx}", wait=True)
                    latencies[idx] = ms
                except Exception as exc:
                    errors.append(str(exc))

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(k)]
            t0 = time.perf_counter()
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            wall_s = time.perf_counter() - t0

            with ThreadPoolExecutor(max_workers=min(8, len(sbs))) as pool:
                list(pool.map(lambda s: client.sandbox_rm(s, check=False), sbs))
            for sid in sbs:
                guard.remove_sandbox(sid)
            for br in brs:
                client.branch_rm(cfg.repo_vol_id, br, check=False)
                guard.remove_branch(cfg.repo_vol_id, br)

            if errors:
                raise RuntimeError(f"L6 K={k} failed: {errors[0]}")

            stats = summarize(latencies)
            if k == 1:
                alone_ms = stats["mean_ms"]
            extra_wait_ms = max(0.0, (stats["max_ms"] or 0.0) - (alone_ms or 0.0)) if alone_ms else 0.0
            extra_ratio = round(extra_wait_ms / alone_ms, 2) if alone_ms and alone_ms > 0 else 0.0

            out[f"K={k}"] = {
                "k": k,
                "wall_ms": round(wall_s * 1000.0, 2),
                "commits_per_sec": round(k / wall_s, 2) if wall_s > 0 else 0.0,
                "alone_ms": alone_ms,
                "extra_wait_ms": round(extra_wait_ms, 2),
                "extra_wait_ratio": extra_ratio,
                **stats,
            }
    finally:
        guard.cleanup_all()
    return out


def fmt(v: Any, suffix: str = "") -> str:
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:.2f}{suffix}"
    return f"{v}{suffix}"


def render_markdown(data: dict[str, Any]) -> str:
    lines: list[str] = [
        "## Bowl Workspace / Volume Lifecycle Benchmark (`lifecycle`)",
        "",
        f"- **Timestamp (UTC)**: `{data['timestamp_utc']}`",
        f"- **Single-Sandbox Spec**: `{data['config']['sb_vcpu']} vCPU / {data['config']['sb_mem_mib']} MiB RAM`; "
        f"Concurrent Fan-Out Spec: `{data['config']['conc_vcpu']} vCPU / {data['config']['conc_mem_mib']} MiB RAM`",
        f"- **Samples / Cycles**: `samples={data['config']['samples']}`, `cycles={data['config']['cycles']}`",
        "",
    ]

    l1 = data["L1"]
    lines.append("### L1. Volume Create & Sandbox Boot / Exec / Teardown (ms)")
    lines.append("")
    vc = l1.get("volume_create_rootfs")
    if vc:
        lines.append(
            f"- `volume create --kind rootfs --pull-policy never --wait` (`{vc['image_ref']}`): "
            f"P50 `{fmt(vc['p50_ms'])}` ms, P95 `{fmt(vc['p95_ms'])}` ms, Mean `{fmt(vc['mean_ms'])}` ms"
        )
        lines.append("")
    lines += [
        "| Profile | Cold Boot (ms) | Branch Create P50 / P95 | Warm Boot P50 / P95 / Mean | Exec `true` P50 / P95 | Teardown (`rm`) P50 / P95 |",
        "| :--- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for prof, st in l1["profiles"].items():
        bc, sb, ex, rm = st["branch_create"], st["sandbox_create"], st["exec_noop"], st["sandbox_rm"]
        lines.append(
            f"| `{prof}` | {fmt(st['cold_boot_ms'])} | {fmt(bc['p50_ms'])} / {fmt(bc['p95_ms'])} | "
            f"{fmt(sb['p50_ms'])} / {fmt(sb['p95_ms'])} / {fmt(sb['mean_ms'])} | "
            f"{fmt(ex['p50_ms'])} / {fmt(ex['p95_ms'])} | {fmt(rm['p50_ms'])} / {fmt(rm['p95_ms'])} |"
        )
    lines.append("")

    l2 = data["L2"]
    lines += [
        "### L2. Hot Commit Latency by Dirty Diff Size (ms)",
        "",
        "| Workload | Exec P50 / P95 | Commit API Sync P50 / P95 | Cache Ready Wait P50 / P95 | End-to-End (`--wait`) P50 / P95 / Mean |",
        "| :--- | ---: | ---: | ---: | ---: |",
    ]
    for wk, st in l2.items():
        ex, cs, cw, ce = st["exec"], st["commit_sync_api"], st["commit_cache_wait"], st["commit_end_to_end"]
        lines.append(
            f"| `{wk}` | {fmt(ex['p50_ms'])} / {fmt(ex['p95_ms'])} | {fmt(cs['p50_ms'])} / {fmt(cs['p95_ms'])} | "
            f"{fmt(cw['p50_ms'])} / {fmt(cw['p95_ms'])} | {fmt(ce['p50_ms'])} / {fmt(ce['p95_ms'])} / {fmt(ce['mean_ms'])} |"
        )
    lines.append("")

    l3 = data["L3"]
    l3a = l3["L3a_kept_open"]
    l3b = l3["L3b_serial_fork_chain"]
    lines += [
        "### L3. Repeat Checkpoint & Serial Fork Cycles (20 iterations, ms)",
        "",
        "| Mode | Primary Op | P50 | P95 | Mean | Cycle 2 | Final Cycle |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: |",
        f"| `L3a` Kept-Open | `sandbox commit --wait` | {fmt(l3a['commit_ready']['p50_ms'])} | {fmt(l3a['commit_ready']['p95_ms'])} | {fmt(l3a['commit_ready']['mean_ms'])} | {fmt(l3a['cycle_2_commit_ms'])} | {fmt(l3a['cycle_last_commit_ms'])} |",
        f"| `L3b` Serial Fork Chain | `sandbox fork --commit` | {fmt(l3b['fork_with_commit']['p50_ms'])} | {fmt(l3b['fork_with_commit']['p95_ms'])} | {fmt(l3b['fork_with_commit']['mean_ms'])} | {fmt(l3b['cycle_2_fork_ms'])} | {fmt(l3b['cycle_last_fork_ms'])} |",
        "",
    ]

    l4 = data["L4"]
    lines += [
        "### L4. Scaling with History Depth & Branch Count (ms)",
        "",
        "| Axis | Scale | Branch Create P50 | Sandbox Boot P50 / P95 | Hot Commit (`--wait`) P50 / P95 |",
        "| :--- | :--- | ---: | ---: | ---: |",
    ]
    for k, st in l4["history_depth"].items():
        sb, cm = st["sandbox_create"], st["commit_ready"]
        lines.append(
            f"| History Depth | `{k}` | — | {fmt(sb['p50_ms'])} / {fmt(sb['p95_ms'])} | {fmt(cm['p50_ms'])} / {fmt(cm['p95_ms'])} |"
        )
    for k, st in l4["branch_count"].items():
        bc, sb, cm = st["branch_create"], st["sandbox_create"], st["commit_ready"]
        lines.append(
            f"| Branch Count | `{k}` | {fmt(bc['p50_ms'])} | {fmt(sb['p50_ms'])} / {fmt(sb['p95_ms'])} | {fmt(cm['p50_ms'])} / {fmt(cm['p95_ms'])} |"
        )
    lines.append("")

    l5 = data["L5"]
    lines += [
        "### L5. Parallel Fan-Out Sandbox Fork Throughput",
        "",
        "| Mode | Workers (K) | Wall Time (ms) | Throughput (sandboxes/s) | Worker P50 (ms) | Worker P95 (ms) | Worker Max (ms) |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for mode_label in ("rw", "ro"):
        for _, st in l5[mode_label].items():
            lines.append(
                f"| `{mode_label}` | {st['k']} | {fmt(st['wall_ms'])} | {fmt(st['throughput_ops_s'])} | "
                f"{fmt(st['p50_ms'])} | {fmt(st['p95_ms'])} | {fmt(st['max_ms'])} |"
            )
    lines.append("")

    l6 = data["L6"]
    lines += [
        "### L6. Concurrent Hot Commits Contention",
        "",
        "| Concurrent Sandboxes (K) | Wall Time (ms) | Commits/s | P50 (ms) | P95 (ms) | Slowest (ms) | Extra Wait Ratio |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for _, st in l6.items():
        lines.append(
            f"| {st['k']} | {fmt(st['wall_ms'])} | {fmt(st['commits_per_sec'])} | "
            f"{fmt(st['p50_ms'])} | {fmt(st['p95_ms'])} | {fmt(st['max_ms'])} | {fmt(st['extra_wait_ratio'], '×')} |"
        )
    lines.append("")
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bowl Workspace/Volume Lifecycle Benchmark (L1-L6)")
    p.add_argument("--base-vol", default="", help="Base rootfs volume ID (overrides BENCH_BASE_VOL_ID)")
    p.add_argument("--repo-vol", default="", help="Repo rootfs volume ID (overrides BENCH_REPO_VOL_ID)")
    p.add_argument(
        "--samples",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_SAMPLES", "10")),
        help="Latency sample count for L1/L2 (default: 10)",
    )
    p.add_argument(
        "--cycles",
        type=int,
        default=int(os.environ.get("BENCH_LIFECYCLE_CYCLES", "20")),
        help="Cycle count for L3 repeat loops (default: 20)",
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
                    "results_dir": str(cfg.results_dir),
                    "volumes_env": str(cfg.volumes_env),
                    "base_vol_id": cfg.base_vol_id,
                    "repo_vol_id": cfg.repo_vol_id,
                    "samples": cfg.samples,
                    "cycles": cfg.cycles,
                    "sb_vcpu": cfg.sb_vcpu,
                    "sb_mem_mib": cfg.sb_mem_mib,
                    "conc_vcpu": cfg.conc_vcpu,
                    "conc_mem_mib": cfg.conc_mem_mib,
                },
                indent=2,
            )
        )
        return 0

    if not cfg.base_vol_id or not cfg.repo_vol_id:
        print(
            "error: BENCH_BASE_VOL_ID and BENCH_REPO_VOL_ID are required "
            f"(env or {cfg.volumes_env})",
            file=sys.stderr,
        )
        return 2

    client = BowlClient(cfg.bowl_bin, cfg.bowl_sock)
    health = client.health()
    if health.get("driver") != "firecracker":
        print(
            f"warning: bowld driver is {health.get('driver')!r} (expected 'firecracker')",
            file=sys.stderr,
        )

    t_start = time.perf_counter()
    results = {
        "suite": "lifecycle",
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "health": health,
        "config": {
            "base_vol_id": cfg.base_vol_id,
            "repo_vol_id": cfg.repo_vol_id,
            "samples": cfg.samples,
            "cycles": cfg.cycles,
            "sb_vcpu": cfg.sb_vcpu,
            "sb_mem_mib": cfg.sb_mem_mib,
            "conc_vcpu": cfg.conc_vcpu,
            "conc_mem_mib": cfg.conc_mem_mib,
        },
        "L1": run_l1(client, cfg),
        "L2": run_l2(client, cfg),
        "L3": run_l3(client, cfg),
        "L4": run_l4(client, cfg),
        "L5": run_l5(client, cfg),
        "L6": run_l6(client, cfg),
    }
    client.wait_reclaim_idle(timeout_s=60.0)
    results["wall_time_s"] = round(time.perf_counter() - t_start, 2)

    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    json_path = cfg.results_dir / "lifecycle.json"
    md_path = cfg.results_dir / "lifecycle.md"
    json_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(results), encoding="utf-8")
    print(f"[lifecycle] done in {results['wall_time_s']}s -> {json_path}, {md_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
