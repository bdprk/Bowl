#!/usr/bin/env python3
"""Parse mdtest SUMMARY rate outputs and compare Raw Disk vs Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

CASE_SPECS = [
    ("flat_serial_np1", "Flat Dir Empty Files (np=1, -n 20000 -u)"),
    ("flat_parallel_np8", "Flat Dir Per-Rank Empty Files (np=8, -n 10000 -u)"),
    ("flat_shared_np8", "Flat Shared Dir Contention (np=8, -n 4000)"),
    ("tree_parallel_np8", "Hierarchical Tree (np=8, -z 3 -b 4 -I 50 -u)"),
    ("small_4k_sync_np8", "Small 4KiB Sync Files (np=8, -F -n 4000 -w 4096 -e 4096 -y -u)"),
]

OP_ORDER = [
    "Directory creation",
    "Directory stat",
    "Directory read",
    "Directory rename",
    "Directory removal",
    "File creation",
    "File stat",
    "File read",
    "File removal",
    "Tree creation",
    "Tree removal",
]

ROW_RE = re.compile(
    r"^\s*("
    + "|".join(re.escape(op) for op in OP_ORDER)
    + r")\s*:?\s+([0-9.]+)\s+([0-9.]+)\s+([0-9.]+)\s+([0-9.]+)"
)


def parse_mdtest_file(path: Path) -> dict[str, dict]:
    if not path.exists():
        return {}
    in_summary = False
    ops: dict[str, dict] = {}
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "SUMMARY rate" in line:
            in_summary = True
            continue
        if in_summary and "SUMMARY time" in line:
            break
        if not in_summary:
            continue
        m = ROW_RE.match(line)
        if m:
            ops[m.group(1)] = {
                "max_ops_sec": float(m.group(2)),
                "min_ops_sec": float(m.group(3)),
                "mean_ops_sec": float(m.group(4)),
                "stddev_ops_sec": float(m.group(5)),
            }
    return ops


def build_report(raw_dir: Path, sb_dir: Path) -> tuple[dict, str]:
    cases = []
    for case_id, label in CASE_SPECS:
        raw_ops = parse_mdtest_file(raw_dir / f"{case_id}.txt")
        sb_ops = parse_mdtest_file(sb_dir / f"{case_id}.txt")
        rows = []
        for op in OP_ORDER:
            r = raw_ops.get(op)
            s = sb_ops.get(op)
            if not r and not s:
                continue
            r_mean = r["mean_ops_sec"] if r else 0.0
            s_mean = s["mean_ops_sec"] if s else 0.0
            if r_mean == 0.0 and s_mean == 0.0:
                continue
            ratio_pct = round((s_mean / r_mean) * 100.0, 1) if r_mean > 0 else None
            rows.append(
                {
                    "operation": op,
                    "raw": r,
                    "sandbox": s,
                    "sandbox_pct_of_raw": ratio_pct,
                }
            )
        cases.append({"case": case_id, "label": label, "operations": rows})

    summary = {"benchmark": "mdtest", "cases": cases}

    md = [
        "## 3. Metadata Performance (`mdtest` / OpenMPI)",
        "",
        "> Values show `SUMMARY rate` **mean ops/sec** across 3 iterations (higher is better). OpenMPI is pinned to loopback + `vader` shared memory (`--mca btl self,vader,tcp --mca oob_tcp_if_include lo`).",
        "",
    ]

    for c in cases:
        md.extend(
            [
                f"### {c['label']}",
                "",
                "| Operation | Raw Mean (ops/s) | Raw Stddev | Sandbox Mean (ops/s) | Sandbox Stddev | Sandbox / Raw |",
                "| :--- | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for row in c["operations"]:
            r = row["raw"] or {"mean_ops_sec": 0.0, "stddev_ops_sec": 0.0}
            s = row["sandbox"] or {"mean_ops_sec": 0.0, "stddev_ops_sec": 0.0}
            pct = f"{row['sandbox_pct_of_raw']:.1f}%" if row["sandbox_pct_of_raw"] is not None else "N/A"
            md.append(
                f"| {row['operation']} | {r['mean_ops_sec']:,.1f} | {r['stddev_ops_sec']:,.1f} "
                f"| {s['mean_ops_sec']:,.1f} | {s['stddev_ops_sec']:,.1f} | {pct} |"
            )
        md.append("")

    return summary, "\n".join(md)


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse mdtest outputs.")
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
