#!/usr/bin/env python3
"""Parse juicefs bench ASCII result tables and compare Raw Disk vs Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")

ITEMS = [
    ("Write big file", "write_big_mib_s"),
    ("Read big file", "read_big_mib_s"),
    ("Write small file", "write_small_files_s"),
    ("Read small file", "read_small_files_s"),
    ("Stat file", "stat_files_s"),
]

ITEM_PATTERN = "|".join(re.escape(name) for name, _ in ITEMS)
BORDERED_RE = re.compile(
    rf"^\|\s*({ITEM_PATTERN})\s*\|\s*([0-9.]+)\s+([A-Za-z/]+)\s*\|\s*([0-9.]+)\s+([A-Za-z/]+)\s*\|"
)
PLAIN_RE = re.compile(
    rf"^\s*({ITEM_PATTERN})\s+([0-9.]+)\s+([A-Za-z/]+)\s+([0-9.]+)\s+([A-Za-z/]+)\s*$"
)


def parse_jfs_file(path: Path) -> dict[str, dict]:
    if not path.exists():
        return {}
    clean = ANSI_RE.sub("", path.read_text(encoding="utf-8", errors="replace"))
    results: dict[str, dict] = {}
    for line in clean.splitlines():
        m = BORDERED_RE.match(line.strip()) or PLAIN_RE.match(line.strip())
        if m:
            results[m.group(1)] = {
                "value": float(m.group(2)),
                "unit": m.group(3),
                "cost": float(m.group(4)),
                "cost_unit": m.group(5),
            }
    return results


def build_report(
    raw_dir: Path, sb_dir: Path, threads: list[int], small_file_count: int = 1000
) -> tuple[dict, str]:
    runs = []
    for p in threads:
        raw_res = parse_jfs_file(raw_dir / f"p{p}.txt")
        sb_res = parse_jfs_file(sb_dir / f"p{p}.txt")
        rows = []
        for item_name, key in ITEMS:
            r = raw_res.get(item_name)
            s = sb_res.get(item_name)
            r_val = r["value"] if r else 0.0
            s_val = s["value"] if s else 0.0
            ratio_pct = round((s_val / r_val) * 100.0, 1) if r_val > 0 else None
            rows.append(
                {
                    "item": item_name,
                    "key": key,
                    "raw": r,
                    "sandbox": s,
                    "sandbox_pct_of_raw": ratio_pct,
                }
            )
        runs.append({"threads": p, "items": rows})

    summary = {"benchmark": "juicefs-bench", "runs": runs}

    md = [
        "## 4. Comprehensive FS Benchmark (`juicefs bench`)",
        "",
        "> **Symmetric Warm-VFS Benchmark Note**: Both Raw Disk and Bowl Sandbox run with `SKIP_DROP_CACHES=true` (and Bowl's production default buffered `active.delta`, `BOWL_VOLUME_BLOCK_DIRECT_IO=false`) as a symmetric warm-VFS application-level throughput reference. `juicefs bench` writes without `fsync()` and its built-in `drop_caches` omits a preceding `sync` and cannot drop Host caches from inside a Guest VM, which otherwise causes asymmetric dirty-page retention. For strict cold physical-disk I/O and durable small-file `fsync` (`-y`) comparisons, refer to the `fio` and `mdtest` suites.",
        "",
    ]

    for run in runs:
        md.extend(
            [
                f"### Concurrency `-p {run['threads']}` (`--block-size 1M --big-file-size 1G --small-file-size 128K --small-file-count {small_file_count}`, `SKIP_DROP_CACHES=true`)",
                "",
                "| Item | Raw Value | Raw Cost | Sandbox Value | Sandbox Cost | Sandbox / Raw |",
                "| :--- | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for row in run["items"]:
            r = row["raw"]
            s = row["sandbox"]
            r_val = f"{r['value']:,.2f} {r['unit']}" if r else "N/A"
            r_cost = f"{r['cost']:.2f} {r['cost_unit']}" if r else "N/A"
            s_val = f"{s['value']:,.2f} {s['unit']}" if s else "N/A"
            s_cost = f"{s['cost']:.2f} {s['cost_unit']}" if s else "N/A"
            pct = f"{row['sandbox_pct_of_raw']:.1f}%" if row["sandbox_pct_of_raw"] is not None else "N/A"
            md.append(f"| {row['item']} | {r_val} | {r_cost} | {s_val} | {s_cost} | {pct} |")
        md.append("")

    return summary, "\n".join(md)


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse juicefs bench outputs.")
    parser.add_argument("--raw-dir", required=True, type=Path)
    parser.add_argument("--sandbox-dir", required=True, type=Path)
    parser.add_argument("--threads", required=True, help="Space-separated thread counts")
    parser.add_argument("--small-file-count", type=int, default=1000)
    parser.add_argument("--out-json", required=True, type=Path)
    parser.add_argument("--out-md", required=True, type=Path)
    args = parser.parse_args()

    threads = [int(t) for t in args.threads.split()]
    summary, md = build_report(args.raw_dir, args.sandbox_dir, threads, args.small_file_count)
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    args.out_md.write_text(md, encoding="utf-8")


if __name__ == "__main__":
    main()
