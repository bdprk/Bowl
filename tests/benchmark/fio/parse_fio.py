#!/usr/bin/env python3
"""Parse fio --output-format=json files and compare Raw Disk vs Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

JOB_SPECS = [
    ("seq_write_1m", "Seq Write 1M (O_DIRECT, QD32x8, 32GiB 1-pass, end_fsync)", "bw", "write"),
    ("seq_read_1m", "Seq Read 1M (O_DIRECT, QD32x8, 32GiB 1-pass, cold)", "bw", "read"),
    ("seq_write_128k", "Seq Write 128K (O_DIRECT, QD32x8, 32GiB 1-pass, end_fsync)", "bw", "write"),
    ("seq_read_128k", "Seq Read 128K (O_DIRECT, QD32x8, 32GiB 1-pass, cold)", "bw", "read"),
    ("rand_write_4k_peak", "Rand Write 4K Peak (O_DIRECT, QD64x8, end_fsync)", "iops", "write"),
    ("rand_read_4k_peak", "Rand Read 4K Peak (O_DIRECT, QD64x8, cold)", "iops", "read"),
    ("rand_rw_4k_70_30", "Rand RW 4K 70/30 (O_DIRECT, QD64x8, end_fsync)", "iops", "mixed"),
    ("rand_read_4k_peak_uring", "Rand Read 4K Peak io_uring (O_DIRECT, QD64x8)", "iops", "read"),
    ("rand_read_4k_lat", "Rand Read 4K Latency (O_DIRECT, QD1x1, cold)", "lat", "read"),
    ("rand_read_4k_lat_uring", "Rand Read 4K Latency io_uring (O_DIRECT, QD1x1)", "lat", "read"),
    ("rand_write_4k_lat", "Rand Write 4K Latency (O_DIRECT, QD1x1, prealloc, end_fsync)", "lat", "write"),
    ("rand_write_4k_fdatasync_lat", "Rand Write 4K Durable (O_DIRECT, QD1x1, prealloc, fdatasync=1)", "lat_sync", "write"),
    ("seq_write_1m_buf", "Seq Write 1M Buffered 32GiB (psync, 8j, 1-pass, end_fsync)", "bw", "write"),
    ("seq_read_1m_buf", "Seq Read 1M Buffered 32GiB (psync, 8j, 1-pass, cold)", "bw", "read"),
    ("committed_seq_read_1m", "Committed Layer Seq Read 1M (O_DIRECT, QD32x8, 8GiB 1-pass, cold)", "bw", "read"),
    ("committed_rand_read_4k_peak", "Committed Layer Rand Read 4K Peak (O_DIRECT, QD64x8, cold)", "iops", "read"),
]


def _extract_dir(section: dict) -> dict:
    clat = section.get("clat_ns") or {}
    pct = clat.get("percentile") or {}
    bw_bytes = float(section.get("bw_bytes", 0.0))
    return {
        "bw_bytes": bw_bytes,
        "bw_mib_s": round(bw_bytes / 1048576.0, 2),
        "bw_mb_s": round(bw_bytes / 1000000.0, 2),
        "iops": round(float(section.get("iops", 0.0)), 1),
        "clat_mean_us": round(float(clat.get("mean", 0.0)) / 1000.0, 2),
        "clat_p50_us": round(float(pct.get("50.000000", 0.0)) / 1000.0, 2),
        "clat_p95_us": round(float(pct.get("95.000000", 0.0)) / 1000.0, 2),
        "clat_p99_us": round(float(pct.get("99.000000", 0.0)) / 1000.0, 2),
        "clat_p999_us": round(float(pct.get("99.900000", 0.0)) / 1000.0, 2),
    }


def _extract_sync(section: dict) -> dict:
    lat = section.get("lat_ns") or {}
    pct = lat.get("percentile") or {}
    return {
        "sync_mean_us": round(float(lat.get("mean", 0.0)) / 1000.0, 2),
        "sync_p50_us": round(float(pct.get("50.000000", 0.0)) / 1000.0, 2),
        "sync_p95_us": round(float(pct.get("95.000000", 0.0)) / 1000.0, 2),
        "sync_p99_us": round(float(pct.get("99.000000", 0.0)) / 1000.0, 2),
    }


def parse_job_file(path: Path) -> dict:
    if not path.exists():
        return {"skipped": True, "reason": "missing output file"}
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("skipped"):
        return {"skipped": True, "reason": data.get("reason", "skipped")}
    jobs = data.get("jobs") or []
    if not jobs:
        return {"skipped": True, "reason": "empty jobs array"}
    j = jobs[0]
    read_m = _extract_dir(j.get("read", {}))
    write_m = _extract_dir(j.get("write", {}))
    sync_m = _extract_sync(j.get("sync", {}))
    return {
        "skipped": False,
        "fio_version": data.get("fio version", ""),
        "read": read_m,
        "write": write_m,
        "sync": sync_m,
        "total_bw_mib_s": round(read_m["bw_mib_s"] + write_m["bw_mib_s"], 2),
        "total_bw_mb_s": round(read_m["bw_mb_s"] + write_m["bw_mb_s"], 2),
        "total_iops": round(read_m["iops"] + write_m["iops"], 1),
    }


def _fmt_ratio(sb_val: float, raw_val: float, pct: bool = True) -> str:
    if raw_val <= 0:
        return "N/A"
    if pct:
        return f"{(sb_val / raw_val) * 100.0:.1f}%"
    return f"{sb_val / raw_val:.2f}x"


def build_report(raw_dir: Path, sb_dir: Path) -> tuple[dict, str]:
    records = []
    for job_id, label, kind, direction in JOB_SPECS:
        raw_m = parse_job_file(raw_dir / f"{job_id}.json")
        sb_m = parse_job_file(sb_dir / f"{job_id}.json")
        records.append(
            {
                "job": job_id,
                "label": label,
                "kind": kind,
                "direction": direction,
                "raw": raw_m,
                "sandbox": sb_m,
            }
        )

    summary = {"benchmark": "fio", "jobs": records}

    md = [
        "## 2. Filesystem Performance Ceiling (`fio`)",
        "",
        "> **Cache & Durability Note**: Raw Disk `O_DIRECT` hits physical ESSD directly. For fair physical-disk parity, the `fio` suite starts `bowld` with `--volume-block-direct-io` (`BOWL_VOLUME_BLOCK_DIRECT_IO=true`, production default `false`) so `CoWDevice` `active.delta` bypasses the Host page cache via `O_DIRECT` and flushes on `VIRTIO_BLK_T_FLUSH` (`end_fsync=1` / `fdatasync=1`). Sequential throughput jobs run single-pass without `--time_based=1` to eliminate wrap-around cache hits and in-RAM overwrite coalescing; QD1 write jobs overwrite pre-written 1 GiB files (`--overwrite=1`) to isolate pure block overwrite + `fdatasync` latency from ext4 unwritten-extent journaling. Committed Layer read jobs run on a freshly booted `--ro` sandbox directly against `SharedImage` (`image-cache/*.meta` + `objectstore/*.data`). All read/mixed jobs drop **both** Guest and Host page caches prior to execution.",
        "",
        "### Throughput & Peak IOPS",
        "",
        "| Workload | Raw MiB/s | Sandbox MiB/s | Sandbox/Raw | Raw IOPS | Sandbox IOPS | Sandbox/Raw | Raw P99 (µs) | Sandbox P99 (µs) |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]

    for rec in records:
        if rec["kind"] not in ("bw", "iops"):
            continue
        r, s, d = rec["raw"], rec["sandbox"], rec["direction"]
        if r.get("skipped") or s.get("skipped"):
            reason = s.get("reason") if s.get("skipped") else r.get("reason")
            md.append(f"| {rec['label']} | SKIP | SKIP | {reason} | — | — | — | — | — |")
            continue
        if d == "mixed":
            r_bw, s_bw = r["total_bw_mib_s"], s["total_bw_mib_s"]
            r_iops, s_iops = r["total_iops"], s["total_iops"]
            r_p99 = max(r["read"]["clat_p99_us"], r["write"]["clat_p99_us"])
            s_p99 = max(s["read"]["clat_p99_us"], s["write"]["clat_p99_us"])
        else:
            r_bw, s_bw = r[d]["bw_mib_s"], s[d]["bw_mib_s"]
            r_iops, s_iops = r[d]["iops"], s[d]["iops"]
            r_p99, s_p99 = r[d]["clat_p99_us"], s[d]["clat_p99_us"]
        md.append(
            f"| {rec['label']} | {r_bw:.2f} | {s_bw:.2f} | {_fmt_ratio(s_bw, r_bw)} "
            f"| {r_iops:,.1f} | {s_iops:,.1f} | {_fmt_ratio(s_iops, r_iops)} "
            f"| {r_p99:,.1f} | {s_p99:,.1f} |"
        )

    md.extend(
        [
            "",
            "### Single-Stream QD1 4K Latency (`iodepth=1, numjobs=1`)",
            "",
            "| Workload | Raw IOPS | Sandbox IOPS | Raw Mean (µs) | Sandbox Mean (µs) | Overhead | Raw P50 / P95 / P99 (µs) | Sandbox P50 / P95 / P99 (µs) |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )

    for rec in records:
        if rec["kind"] not in ("lat", "lat_sync"):
            continue
        r, s, d = rec["raw"], rec["sandbox"], rec["direction"]
        if r.get("skipped") or s.get("skipped"):
            reason = s.get("reason") if s.get("skipped") else r.get("reason")
            md.append(f"| {rec['label']} | SKIP | SKIP | — | — | {reason} | — | — |")
            continue
        r_iops, s_iops = r[d]["iops"], s[d]["iops"]
        if rec["kind"] == "lat_sync":
            r_mean = r[d]["clat_mean_us"] + r["sync"]["sync_mean_us"]
            s_mean = s[d]["clat_mean_us"] + s["sync"]["sync_mean_us"]
            r_pcts = f"{r['sync']['sync_p50_us']:.1f} / {r['sync']['sync_p95_us']:.1f} / {r['sync']['sync_p99_us']:.1f} (sync)"
            s_pcts = f"{s['sync']['sync_p50_us']:.1f} / {s['sync']['sync_p95_us']:.1f} / {s['sync']['sync_p99_us']:.1f} (sync)"
        else:
            r_mean, s_mean = r[d]["clat_mean_us"], s[d]["clat_mean_us"]
            r_pcts = f"{r[d]['clat_p50_us']:.1f} / {r[d]['clat_p95_us']:.1f} / {r[d]['clat_p99_us']:.1f}"
            s_pcts = f"{s[d]['clat_p50_us']:.1f} / {s[d]['clat_p95_us']:.1f} / {s[d]['clat_p99_us']:.1f}"
        md.append(
            f"| {rec['label']} | {r_iops:,.1f} | {s_iops:,.1f} | {r_mean:,.2f} | {s_mean:,.2f} "
            f"| {_fmt_ratio(s_mean, r_mean, pct=False)} | {r_pcts} | {s_pcts} |"
        )

    md.append("")
    return summary, "\n".join(md)


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse fio JSON outputs.")
    parser.add_argument("--raw-dir", required=True, type=Path)
    parser.add_argument("--sandbox-dir", required=True, type=Path)
    parser.add_argument("--out-json", required=True, type=Path)
    parser.add_argument("--out-md", required=True, type=Path)
    args = parser.parse_args()

    summary, md = build_report(args.raw_dir, args.sandbox_dir)
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    args.out_md.write_text(md, encoding="utf-8")


if __name__ == "__main__":
    main()
