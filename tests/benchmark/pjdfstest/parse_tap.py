#!/usr/bin/env python3
"""Parse prove -rv TAP logs from pjdfstest and compare Raw Disk vs Bowl Sandbox."""

from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path

FILE_HDR_RE = re.compile(r"^(?:.*/)?tests/([^/]+)/([^/\s]+\.t)\s+\.\.")
ASSERT_RE = re.compile(r"^(not ok|ok)\s+(\d+)(.*)$")
FOOTER_RE = re.compile(r"BENCH_ELAPSED_NS=(\d+)\s+BENCH_EXIT_CODE=(\d+)")
SKIP_DIR_RE = re.compile(r"#\s*skip\b", re.IGNORECASE)
TODO_DIR_RE = re.compile(r"#\s*todo\b", re.IGNORECASE)


def parse_tap(path: Path) -> dict:
    groups: dict[str, dict] = defaultdict(
        lambda: {
            "scripts": set(),
            "passed": 0,
            "failed": 0,
            "skipped": 0,
            "todo": 0,
            "failed_ids": [],
        }
    )
    current_group = None
    current_script = None
    elapsed_ns = 0
    exit_code = 0

    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line:
            continue

        m_footer = FOOTER_RE.search(line)
        if m_footer:
            elapsed_ns = int(m_footer.group(1))
            exit_code = int(m_footer.group(2))
            continue

        m_hdr = FILE_HDR_RE.match(line)
        if m_hdr:
            current_group = m_hdr.group(1)
            current_script = f"{current_group}/{m_hdr.group(2)}"
            groups[current_group]["scripts"].add(current_script)
            continue

        if current_group is None:
            continue

        m_assert = ASSERT_RE.match(line)
        if m_assert:
            status, num, rest = m_assert.group(1), m_assert.group(2), m_assert.group(3)
            g = groups[current_group]
            if TODO_DIR_RE.search(rest):
                g["todo"] += 1
            elif SKIP_DIR_RE.search(rest):
                g["skipped"] += 1
            elif status == "ok":
                g["passed"] += 1
            else:
                g["failed"] += 1
                g["failed_ids"].append(f"{current_script}#{num}")

    serialized_groups = {}
    totals = {"scripts": 0, "passed": 0, "failed": 0, "skipped": 0, "todo": 0}
    all_failed: list[str] = []

    for name in sorted(groups.keys()):
        g = groups[name]
        entry = {
            "scripts": len(g["scripts"]),
            "passed": g["passed"],
            "failed": g["failed"],
            "skipped": g["skipped"],
            "todo": g["todo"],
            "failed_ids": g["failed_ids"],
        }
        serialized_groups[name] = entry
        for k in totals:
            totals[k] += entry[k]
        all_failed.extend(g["failed_ids"])

    return {
        "elapsed_sec": round(elapsed_ns / 1e9, 3),
        "exit_code": exit_code,
        "totals": totals,
        "failed_ids": sorted(all_failed),
        "groups": serialized_groups,
    }


def build_report(raw: dict, sb: dict) -> tuple[dict, str]:
    raw_fail_set = set(raw["failed_ids"])
    sb_fail_set = set(sb["failed_ids"])
    sb_only_failures = sorted(sb_fail_set - raw_fail_set)
    raw_only_failures = sorted(raw_fail_set - sb_fail_set)

    ratio = (
        round(sb["elapsed_sec"] / raw["elapsed_sec"], 3)
        if raw["elapsed_sec"] > 0
        else None
    )

    all_groups = sorted(set(raw["groups"].keys()) | set(sb["groups"].keys()))
    group_rows = []
    for grp in all_groups:
        rg = raw["groups"].get(
            grp, {"scripts": 0, "passed": 0, "failed": 0, "skipped": 0, "failed_ids": []}
        )
        sg = sb["groups"].get(
            grp, {"scripts": 0, "passed": 0, "failed": 0, "skipped": 0, "failed_ids": []}
        )
        sb_only_grp = sorted(set(sg["failed_ids"]) - set(rg["failed_ids"]))
        group_rows.append(
            {
                "group": grp,
                "scripts": max(rg["scripts"], sg["scripts"]),
                "raw_passed": rg["passed"],
                "raw_failed": rg["failed"],
                "raw_skipped": rg["skipped"],
                "sandbox_passed": sg["passed"],
                "sandbox_failed": sg["failed"],
                "sandbox_skipped": sg["skipped"],
                "sandbox_only_failures": sb_only_grp,
            }
        )

    summary = {
        "benchmark": "pjdfstest",
        "raw": raw,
        "sandbox": sb,
        "comparison": {
            "duration_ratio_sandbox_over_raw": ratio,
            "sandbox_only_failures_count": len(sb_only_failures),
            "sandbox_only_failures": sb_only_failures,
            "raw_only_failures_count": len(raw_only_failures),
            "raw_only_failures": raw_only_failures,
            "groups": group_rows,
        },
    }

    lines = [
        "## 1. POSIX Compliance (`pjdfstest`)",
        "",
        "### Summary",
        "",
        "| Metric | Raw Disk (ext4) | Bowl Sandbox (rootfs) | Ratio / Delta |",
        "| :--- | ---: | ---: | ---: |",
        f"| Total Scripts | {raw['totals']['scripts']} | {sb['totals']['scripts']} | {sb['totals']['scripts'] - raw['totals']['scripts']:+d} |",
        f"| Assertions Passed | {raw['totals']['passed']} | {sb['totals']['passed']} | {sb['totals']['passed'] - raw['totals']['passed']:+d} |",
        f"| Assertions Failed | {raw['totals']['failed']} | {sb['totals']['failed']} | {sb['totals']['failed'] - raw['totals']['failed']:+d} |",
        f"| Assertions Skipped | {raw['totals']['skipped']} | {sb['totals']['skipped']} | {sb['totals']['skipped'] - raw['totals']['skipped']:+d} |",
        f"| Bowl-Only Regressions | — | {len(sb_only_failures)} | `sandbox_fail - raw_fail` |",
        f"| Total Duration (s) | {raw['elapsed_sec']:.2f} | {sb['elapsed_sec']:.2f} | {f'{ratio:.2f}x' if ratio is not None else 'N/A'} |",
        "",
        "### Per-Group Breakdown",
        "",
        "| POSIX Group | Scripts | Raw Pass | Raw Fail | Raw Skip | Sandbox Pass | Sandbox Fail | Sandbox Skip | Bowl-Only Fails |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in group_rows:
        lines.append(
            f"| `{r['group']}` | {r['scripts']} | {r['raw_passed']} | {r['raw_failed']} | {r['raw_skipped']} "
            f"| {r['sandbox_passed']} | {r['sandbox_failed']} | {r['sandbox_skipped']} | {len(r['sandbox_only_failures'])} |"
        )

    if sb_only_failures:
        lines.extend(["", "### Bowl-Only Failing Assertions", ""])
        for fid in sb_only_failures[:50]:
            lines.append(f"- `{fid}`")
        if len(sb_only_failures) > 50:
            lines.append(f"- ... ({len(sb_only_failures) - 50} more in `pjdfstest.json`)")
    lines.append("")

    return summary, "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse pjdfstest TAP results.")
    parser.add_argument("--raw", required=True, type=Path)
    parser.add_argument("--sandbox", required=True, type=Path)
    parser.add_argument("--out-json", required=True, type=Path)
    parser.add_argument("--out-md", required=True, type=Path)
    args = parser.parse_args()

    raw = parse_tap(args.raw)
    sb = parse_tap(args.sandbox)
    summary, md = build_report(raw, sb)

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    args.out_md.write_text(md, encoding="utf-8")


if __name__ == "__main__":
    main()
