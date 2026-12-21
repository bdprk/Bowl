#!/usr/bin/env python3
"""Compute before/after Prometheus metrics deltas and attribution reports for Bowl benchmarks."""

import argparse
from collections import defaultdict
import json
import math
import os
import sys


KNOWN_GAUGE_NAMES = {
    "bowl_vhostblk_inflight",
    "bowl_ext4blk_image_cache_total",
    "bowl_ext4blk_image_cache_idle",
    "bowl_pgx_pool_acquired_conns",
    "bowl_pgx_pool_idle_conns",
    "bowl_pgx_pool_total_conns",
    "bowl_pgx_pool_max_conns",
    "bowl_task_queue_depth",
    "bowl_go_goroutines",
    "bowl_go_heap_alloc_bytes",
    "bowl_go_heap_objects",
}


def parse_labels(raw):
    """Parse Prometheus label list inside `{...}`, respecting quoted escapes and braces."""
    labels = {}
    i = 0
    n = len(raw)
    while i < n:
        while i < n and raw[i] in " \t,":
            i += 1
        if i >= n:
            break
        eq = raw.find("=", i)
        if eq == -1:
            break
        key = raw[i:eq].strip()
        i = eq + 1
        while i < n and raw[i] in " \t":
            i += 1
        if i >= n or raw[i] != '"':
            break
        i += 1
        chars = []
        while i < n:
            ch = raw[i]
            if ch == "\\" and i + 1 < n:
                nxt = raw[i + 1]
                if nxt == "n":
                    chars.append("\n")
                elif nxt == '"':
                    chars.append('"')
                elif nxt == "\\":
                    chars.append("\\")
                else:
                    chars.append(nxt)
                i += 2
            elif ch == '"':
                i += 1
                break
            else:
                chars.append(ch)
                i += 1
        if key:
            labels[key] = "".join(chars)
    return labels


def parse_sample_line(line):
    """Parse one Prometheus sample line into (name, labels_dict, float_value) or None."""
    n = len(line)
    i = 0
    while i < n and line[i] not in " \t{":
        i += 1
    if i == 0:
        return None
    name = line[:i]
    labels = {}
    if i < n and line[i] == "{":
        i += 1
        start = i
        in_quote = False
        escaped = False
        while i < n:
            ch = line[i]
            if in_quote:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    in_quote = False
            else:
                if ch == '"':
                    in_quote = True
                elif ch == "}":
                    break
            i += 1
        if i >= n or line[i] != "}":
            return None
        labels = parse_labels(line[start:i])
        i += 1
    rest = line[i:].strip()
    if not rest:
        return None
    val_token = rest.split()[0]
    try:
        value = float(val_token)
    except ValueError:
        return None
    return name, labels, value


def parse_prometheus_file(path):
    """Parse a Prometheus text exposition file into types and sample series."""
    types = {}
    raw_samples = []
    with open(path, encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line:
                continue
            if line.startswith("#"):
                if line.startswith("# TYPE "):
                    parts = line.split()
                    if len(parts) >= 4:
                        types[parts[2]] = parts[3]
                continue
            parsed = parse_sample_line(line)
            if parsed is not None:
                raw_samples.append(parsed)

    hist_bases = {name for name, mtype in types.items() if mtype == "histogram"}
    for name, labels, _ in raw_samples:
        if name.endswith("_bucket") and "le" in labels:
            hist_bases.add(name[:-7])

    scalars = {}
    histograms = defaultdict(lambda: {"buckets": {}, "count": 0.0, "sum": 0.0})

    for name, labels, value in raw_samples:
        if name.endswith("_bucket") and "le" in labels and name[:-7] in hist_bases:
            base = name[:-7]
            try:
                le_val = float(labels["le"])
            except ValueError:
                continue
            key_labels = tuple(sorted((k, v) for k, v in labels.items() if k != "le"))
            histograms[(base, key_labels)]["buckets"][le_val] = value
            continue
        if name.endswith("_count") and name[:-6] in hist_bases:
            base = name[:-6]
            key_labels = tuple(sorted(labels.items()))
            histograms[(base, key_labels)]["count"] = value
            continue
        if name.endswith("_sum") and name[:-4] in hist_bases:
            base = name[:-4]
            key_labels = tuple(sorted(labels.items()))
            histograms[(base, key_labels)]["sum"] = value
            continue

        key_labels = tuple(sorted(labels.items()))
        scalars[(name, key_labels)] = value

    return {
        "types": types,
        "scalars": scalars,
        "histograms": dict(histograms),
    }


def is_gauge(name, types):
    mtype = types.get(name)
    if mtype == "gauge":
        return True
    if mtype == "counter":
        return False
    return name in KNOWN_GAUGE_NAMES


def safe_float(val):
    if val is None or math.isnan(val):
        return 0.0
    return val


def num_val(val):
    """Return int if value is an exact whole number, otherwise rounded float."""
    if abs(val - round(val)) < 1e-9:
        return int(round(val))
    return round(val, 6)


def compute_histogram_delta(before_h, after_h):
    before_buckets = before_h["buckets"] if before_h else {}
    after_buckets = after_h["buckets"] if after_h else {}
    all_les = sorted(set(before_buckets.keys()) | set(after_buckets.keys()))

    delta_buckets = {}
    prev_cum = 0.0
    for le in all_les:
        a = safe_float(after_buckets.get(le, 0.0))
        b = safe_float(before_buckets.get(le, 0.0))
        d = max(0.0, a - b)
        if d < prev_cum:
            d = prev_cum
        delta_buckets[le] = d
        prev_cum = d

    a_count = safe_float(after_h["count"]) if after_h else 0.0
    b_count = safe_float(before_h["count"]) if before_h else 0.0
    delta_count = max(0.0, a_count - b_count)

    a_sum = safe_float(after_h["sum"]) if after_h else 0.0
    b_sum = safe_float(before_h["sum"]) if before_h else 0.0
    delta_sum = max(0.0, a_sum - b_sum)

    if delta_count == 0.0 and math.inf in delta_buckets and delta_buckets[math.inf] > 0.0:
        delta_count = delta_buckets[math.inf]
    if math.inf not in delta_buckets and delta_count > 0.0:
        delta_buckets[math.inf] = max(prev_cum, delta_count)

    return {
        "buckets": delta_buckets,
        "count": delta_count,
        "sum": delta_sum,
    }


def merge_histograms(hists):
    all_les = sorted({le for h in hists for le in h["buckets"].keys()})
    merged_buckets = {}
    for le in all_les:
        total_at_le = 0.0
        for h in hists:
            b = h["buckets"]
            if le in b:
                total_at_le += b[le]
            else:
                # Carry forward the highest cumulative bucket <= le.
                lower = [k for k in b.keys() if k <= le]
                if lower:
                    total_at_le += b[max(lower)]
        merged_buckets[le] = total_at_le
    return {
        "buckets": merged_buckets,
        "count": sum(h["count"] for h in hists),
        "sum": sum(h["sum"] for h in hists),
    }


def histogram_quantile(hist, phi):
    """Standard Prometheus histogram_quantile linear interpolation."""
    buckets = hist["buckets"]
    total = buckets.get(math.inf, hist["count"])
    if total <= 0.0:
        return None
    finite = sorted((le, c) for le, c in buckets.items() if not math.isinf(le))
    if not finite:
        return None

    rank = phi * total
    prev_le = 0.0
    prev_c = 0.0
    for le, c in finite:
        if c >= rank:
            bucket_count = c - prev_c
            if bucket_count <= 0.0:
                return le
            return prev_le + (le - prev_le) * ((rank - prev_c) / bucket_count)
        prev_le = le
        prev_c = c
    return finite[-1][0]


def summarize_histogram(hist):
    count = hist["count"]
    sum_sec = hist["sum"]
    if count <= 0.0:
        return {
            "count": 0,
            "sum_seconds": 0.0,
            "mean_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
        }
    p50 = histogram_quantile(hist, 0.50)
    p95 = histogram_quantile(hist, 0.95)
    p99 = histogram_quantile(hist, 0.99)
    return {
        "count": num_val(count),
        "sum_seconds": round(sum_sec, 6),
        "mean_ms": round((sum_sec / count) * 1000.0, 3),
        "p50_ms": round(p50 * 1000.0, 3) if p50 is not None else None,
        "p95_ms": round(p95 * 1000.0, 3) if p95 is not None else None,
        "p99_ms": round(p99 * 1000.0, 3) if p99 is not None else None,
    }


def compute_diff(before, after):
    types = dict(before["types"])
    types.update(after["types"])

    counters = {}
    gauges = {}
    all_scalar_keys = sorted(set(before["scalars"].keys()) | set(after["scalars"].keys()))
    for key in all_scalar_keys:
        name, _ = key
        b_val = safe_float(before["scalars"].get(key, 0.0))
        a_val = safe_float(after["scalars"].get(key, 0.0))
        if is_gauge(name, types):
            gauges[key] = {
                "before": b_val,
                "after": a_val,
                "delta": a_val - b_val,
            }
        else:
            counters[key] = max(0.0, a_val - b_val)

    histograms = {}
    all_hist_keys = sorted(set(before["histograms"].keys()) | set(after["histograms"].keys()))
    for key in all_hist_keys:
        histograms[key] = compute_histogram_delta(
            before["histograms"].get(key),
            after["histograms"].get(key),
        )

    return {
        "types": types,
        "counters": counters,
        "gauges": gauges,
        "histograms": histograms,
    }


def labels_dict(label_tuple):
    return dict(label_tuple)


def build_http_summary(diff):
    by_class = {}
    class_hists = defaultdict(list)

    for (name, ltuple), delta in diff["counters"].items():
        if name != "bowl_http_requests_total":
            continue
        ld = labels_dict(ltuple)
        cls = ld.get("class", "unknown")
        route = ld.get("route", "unknown")
        status_cls = ld.get("status_class", "unknown")
        entry = by_class.setdefault(cls, {
            "requests_total": 0.0,
            "by_status_class": defaultdict(float),
            "by_route": {},
        })
        entry["requests_total"] += delta
        entry["by_status_class"][status_cls] += delta
        r_entry = entry["by_route"].setdefault(route, {
            "requests_total": 0.0,
            "by_status_class": defaultdict(float),
            "latency": None,
        })
        r_entry["requests_total"] += delta
        r_entry["by_status_class"][status_cls] += delta

    for (name, ltuple), hist in diff["histograms"].items():
        if name != "bowl_http_request_duration_seconds":
            continue
        ld = labels_dict(ltuple)
        cls = ld.get("class", "unknown")
        route = ld.get("route", "unknown")
        entry = by_class.setdefault(cls, {
            "requests_total": 0.0,
            "by_status_class": defaultdict(float),
            "by_route": {},
        })
        class_hists[cls].append(hist)
        r_entry = entry["by_route"].setdefault(route, {
            "requests_total": 0.0,
            "by_status_class": defaultdict(float),
            "latency": None,
        })
        r_entry["latency"] = summarize_histogram(hist)

    if not by_class:
        return None

    out = {}
    ordered_classes = [c for c in ("control", "fuse") if c in by_class]
    ordered_classes += sorted(c for c in by_class if c not in ("control", "fuse"))
    for cls in ordered_classes:
        entry = by_class[cls]
        merged = merge_histograms(class_hists[cls]) if class_hists[cls] else {"buckets": {}, "count": 0.0, "sum": 0.0}
        routes_out = {}
        for route in sorted(entry["by_route"].keys()):
            r_entry = entry["by_route"][route]
            routes_out[route] = {
                "requests_total": num_val(r_entry["requests_total"]),
                "by_status_class": {k: num_val(v) for k, v in sorted(r_entry["by_status_class"].items())},
                "latency": r_entry["latency"],
            }
        out[cls] = {
            "requests_total": num_val(entry["requests_total"]),
            "by_status_class": {k: num_val(v) for k, v in sorted(entry["by_status_class"].items())},
            "latency": summarize_histogram(merged),
            "by_route": routes_out,
        }
    return out


def build_op_layer(diff, ops_metric, bytes_metric, dur_metric):
    ops_by_op = defaultdict(lambda: {"ops": 0.0, "errors": 0.0, "bytes": 0.0, "latency": None})
    found = False

    for (name, ltuple), delta in diff["counters"].items():
        if name == ops_metric:
            found = True
            ld = labels_dict(ltuple)
            op = ld.get("op", "all")
            result = ld.get("result", "ok")
            ops_by_op[op]["ops"] += delta
            if result not in ("ok", "success", ""):
                ops_by_op[op]["errors"] += delta
        elif name == bytes_metric:
            found = True
            ld = labels_dict(ltuple)
            op = ld.get("op", "all")
            ops_by_op[op]["bytes"] += delta

    for (name, ltuple), hist in diff["histograms"].items():
        if name == dur_metric:
            found = True
            ld = labels_dict(ltuple)
            op = ld.get("op", "all")
            ops_by_op[op]["latency"] = summarize_histogram(hist)

    if not found:
        return None

    return {
        op: {
            "ops": num_val(v["ops"]),
            "errors": num_val(v["errors"]),
            "bytes": num_val(v["bytes"]),
            "latency": v["latency"],
        }
        for op, v in sorted(ops_by_op.items())
    }


def build_storage_summary(diff):
    storage = {}

    vhost_ops = build_op_layer(
        diff,
        "bowl_vhostblk_ops_total",
        "bowl_vhostblk_bytes_total",
        "bowl_vhostblk_op_duration_seconds",
    )
    vhost_inflight = None
    for (name, _), g in diff["gauges"].items():
        if name == "bowl_vhostblk_inflight":
            vhost_inflight = num_val(g["after"])
    if vhost_ops is not None or vhost_inflight is not None:
        storage["vhostblk"] = {
            "ops": vhost_ops or {},
            "inflight": vhost_inflight,
        }

    ext4_reads = defaultdict(float)
    ext4_writes = None
    ext4_cow_faults = None
    ext4_bytes = defaultdict(float)
    ext4_errors = defaultdict(float)
    ext4_latency = {}
    ext4_cache = {}
    ext4_found = False

    for (name, ltuple), delta in diff["counters"].items():
        if not name.startswith("bowl_ext4blk_"):
            continue
        ext4_found = True
        ld = labels_dict(ltuple)
        if name == "bowl_ext4blk_reads_total":
            ext4_reads[ld.get("source", "unknown")] += delta
        elif name == "bowl_ext4blk_writes_total":
            ext4_writes = (ext4_writes or 0.0) + delta
        elif name == "bowl_ext4blk_cow_faults_total":
            ext4_cow_faults = (ext4_cow_faults or 0.0) + delta
        elif name == "bowl_ext4blk_bytes_total":
            ext4_bytes[ld.get("op", "all")] += delta
        elif name == "bowl_ext4blk_errors_total":
            ext4_errors[ld.get("op", "all")] += delta

    for (name, ltuple), hist in diff["histograms"].items():
        if not name.startswith("bowl_ext4blk_"):
            continue
        ext4_found = True
        ld = labels_dict(ltuple)
        if "op" in ld:
            op = ld["op"]
        elif "read" in name:
            op = "read"
        elif "write" in name:
            op = "write"
        else:
            op = name.removeprefix("bowl_ext4blk_")
        ext4_latency[op] = summarize_histogram(hist)

    for (name, _), g in diff["gauges"].items():
        if name == "bowl_ext4blk_image_cache_total":
            ext4_found = True
            ext4_cache["total"] = num_val(g["after"])
        elif name == "bowl_ext4blk_image_cache_idle":
            ext4_found = True
            ext4_cache["idle"] = num_val(g["after"])

    if ext4_found:
        delta_hit = ext4_reads.get("delta_hit", 0.0)
        meta_cache_hit = ext4_reads.get("meta_cache_hit", 0.0)
        obj_miss = ext4_reads.get("objectstore_miss", 0.0)
        cache_hits = delta_hit + meta_cache_hit
        total_reads = sum(ext4_reads.values())
        hit_ratio = (cache_hits / total_reads) if total_reads > 0.0 else None

        storage["ext4blk"] = {
            "reads_by_source": {k: num_val(v) for k, v in sorted(ext4_reads.items())},
            "reads_total": num_val(total_reads),
            "cache_hits": num_val(cache_hits),
            "objectstore_misses": num_val(obj_miss),
            "cache_hit_ratio": round(hit_ratio, 6) if hit_ratio is not None else None,
            "cache_hit_pct": round(hit_ratio * 100.0, 2) if hit_ratio is not None else None,
            "writes_total": num_val(ext4_writes) if ext4_writes is not None else 0,
            "cow_faults_total": num_val(ext4_cow_faults) if ext4_cow_faults is not None else 0,
            "bytes": {k: num_val(v) for k, v in sorted(ext4_bytes.items())},
            "errors": {k: num_val(v) for k, v in sorted(ext4_errors.items())},
            "latency": {k: ext4_latency[k] for k in sorted(ext4_latency.keys())},
            "image_cache": ext4_cache,
        }

    obj_ops = build_op_layer(
        diff,
        "bowl_objectstore_ops_total",
        "bowl_objectstore_bytes_total",
        "bowl_objectstore_op_duration_seconds",
    )
    if obj_ops is not None:
        storage["objectstore"] = {"ops": obj_ops}

    return storage or None


def build_pg_and_tasks_summary(diff):
    pg = {}
    for (name, _), g in diff["gauges"].items():
        if name.startswith("bowl_pgx_pool_"):
            short = name.removeprefix("bowl_pgx_pool_")
            pg[short] = num_val(g["after"])
    for (name, _), delta in diff["counters"].items():
        if name.startswith("bowl_pgx_pool_"):
            short = name.removeprefix("bowl_pgx_pool_")
            pg[short] = num_val(delta)

    tasks_by_kind = {}
    queue_depth = {}
    for (name, ltuple), delta in diff["counters"].items():
        if name == "bowl_task_runs_total":
            ld = labels_dict(ltuple)
            kind = ld.get("kind", "unknown")
            status = ld.get("status", "unknown")
            entry = tasks_by_kind.setdefault(kind, {
                "runs_total": 0.0,
                "by_status": defaultdict(float),
                "latency": None,
            })
            entry["runs_total"] += delta
            entry["by_status"][status] += delta
    for (name, ltuple), hist in diff["histograms"].items():
        if name == "bowl_task_duration_seconds":
            ld = labels_dict(ltuple)
            kind = ld.get("kind", "unknown")
            entry = tasks_by_kind.setdefault(kind, {
                "runs_total": 0.0,
                "by_status": defaultdict(float),
                "latency": None,
            })
            entry["latency"] = summarize_histogram(hist)
    for (name, ltuple), g in diff["gauges"].items():
        if name == "bowl_task_queue_depth":
            ld = labels_dict(ltuple)
            queue_depth[ld.get("status", "unknown")] = num_val(g["after"])

    out = {}
    if pg:
        out["pgx_pool"] = pg
    if tasks_by_kind or queue_depth:
        out["tasks"] = {
            "by_kind": {
                kind: {
                    "runs_total": num_val(v["runs_total"]),
                    "by_status": {sk: num_val(sv) for sk, sv in sorted(v["by_status"].items())},
                    "latency": v["latency"],
                }
                for kind, v in sorted(tasks_by_kind.items())
            },
            "queue_depth": {k: queue_depth[k] for k in sorted(queue_depth.keys())},
        }
    return out or None


def build_go_runtime_summary(diff):
    rt = {}
    gauge_map = {
        "bowl_go_goroutines": "goroutines",
        "bowl_go_heap_alloc_bytes": "heap_alloc_bytes",
        "bowl_go_heap_objects": "heap_objects",
    }
    for (name, _), g in diff["gauges"].items():
        if name in gauge_map:
            rt[gauge_map[name]] = {
                "before": num_val(g["before"]),
                "after": num_val(g["after"]),
                "delta": num_val(g["delta"]),
            }
    for (name, _), delta in diff["counters"].items():
        if name == "bowl_go_gc_cycles_total":
            rt["gc_cycles_delta"] = num_val(delta)
        elif name == "bowl_go_gc_pause_seconds_total":
            rt["gc_pause_seconds_delta"] = round(delta, 6)
            rt["gc_pause_ms_delta"] = round(delta * 1000.0, 3)
        elif name == "bowl_go_gc_pauses_total":
            rt["gc_pauses_delta"] = num_val(delta)
    if "gc_pause_seconds_delta" not in rt:
        for (name, _), hist in diff["histograms"].items():
            if name == "bowl_go_gc_pause_seconds":
                rt["gc_pause_seconds_delta"] = round(hist["sum"], 6)
                rt["gc_pause_ms_delta"] = round(hist["sum"] * 1000.0, 3)
                rt["gc_pause_latency"] = summarize_histogram(hist)
    return rt or None


def fmt_ms(val):
    if val is None:
        return "-"
    return f"{val:.2f}"


def fmt_bytes(b):
    if b is None:
        return "-"
    v = float(b)
    sign = "-" if v < 0 else ""
    v = abs(v)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if v < 1024.0 or unit == "TiB":
            if unit == "B":
                return f"{sign}{int(round(v))} B"
            return f"{sign}{v:.2f} {unit}"
        v /= 1024.0
    return f"{sign}{v:.2f} TiB"


def fmt_kv(mapping):
    if not mapping:
        return "-"
    return ", ".join(f"{k}={v}" for k, v in mapping.items())


def render_markdown(report):
    suite = report.get("suite")
    title = f"### Observability Metrics Attribution (`{suite}`)" if suite else "### Observability Metrics Attribution"
    lines = [title, ""]
    has_section = False

    http_data = report.get("http")
    if http_data:
        has_section = True
        lines.extend([
            "#### HTTP (`control` vs `fuse`)",
            "",
            "| Class | Requests | Status Breakdown | Obs | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) |",
            "| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |",
        ])
        for cls, info in http_data.items():
            lat = info.get("latency") or {}
            lines.append(
                f"| `{cls}` | {info['requests_total']} | {fmt_kv(info.get('by_status_class'))} "
                f"| {lat.get('count', 0)} | {fmt_ms(lat.get('mean_ms'))} | {fmt_ms(lat.get('p50_ms'))} "
                f"| {fmt_ms(lat.get('p95_ms'))} | {fmt_ms(lat.get('p99_ms'))} |"
            )
        lines.append("")

    storage = report.get("storage")
    if storage:
        has_section = True
        lines.extend(["#### Block & Storage Layers", ""])

        vhost = storage.get("vhostblk")
        if vhost:
            inflight_str = f" (inflight after: `{vhost['inflight']}`)" if vhost.get("inflight") is not None else ""
            lines.extend([
                f"**`vhost-user-blk`**{inflight_str}",
                "",
                "| Op | Ops | Errors | Bytes | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) |",
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
            ])
            for op, info in vhost.get("ops", {}).items():
                lat = info.get("latency") or {}
                lines.append(
                    f"| `{op}` | {info['ops']} | {info['errors']} | {fmt_bytes(info['bytes'])} "
                    f"| {fmt_ms(lat.get('mean_ms'))} | {fmt_ms(lat.get('p50_ms'))} "
                    f"| {fmt_ms(lat.get('p95_ms'))} | {fmt_ms(lat.get('p99_ms'))} |"
                )
            lines.append("")

        ext4 = storage.get("ext4blk")
        if ext4:
            hit_pct = f"{ext4['cache_hit_pct']:.2f}%" if ext4.get("cache_hit_pct") is not None else "n/a"
            reads_src = ext4.get("reads_by_source", {})
            delta_hit = reads_src.get("delta_hit", 0)
            meta_hit = reads_src.get("meta_cache_hit", 0)
            obj_miss = reads_src.get("objectstore_miss", 0)
            cache_info = ext4.get("image_cache", {})
            cache_str = (
                f"total={cache_info.get('total', '-')}, idle={cache_info.get('idle', '-')}"
                if cache_info else "-"
            )
            bytes_str = ", ".join(f"{k}={fmt_bytes(v)}" for k, v in ext4.get("bytes", {}).items()) or "-"
            lines.extend([
                "**`ext4blk`**",
                "",
                "| Metric | Value |",
                "| --- | --- |",
                f"| Read Cache Hit Ratio | **{hit_pct}** (`delta_hit={delta_hit}`, `meta_cache_hit={meta_hit}`, `objectstore_miss={obj_miss}`) |",
                f"| Writes / CoW Faults | `{ext4.get('writes_total', 0)}` writes / `{ext4.get('cow_faults_total', 0)}` CoW faults |",
                f"| Bytes | {bytes_str} |",
                f"| Image Cache (after) | `{cache_str}` |",
            ])
            if ext4.get("errors"):
                lines.append(f"| Errors | `{fmt_kv(ext4['errors'])}` |")
            lines.append("")
            if ext4.get("latency"):
                lines.extend([
                    "| ext4blk Op | Obs | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) |",
                    "| --- | ---: | ---: | ---: | ---: | ---: |",
                ])
                for op, lat in ext4["latency"].items():
                    lines.append(
                        f"| `{op}` | {lat.get('count', 0)} | {fmt_ms(lat.get('mean_ms'))} "
                        f"| {fmt_ms(lat.get('p50_ms'))} | {fmt_ms(lat.get('p95_ms'))} | {fmt_ms(lat.get('p99_ms'))} |"
                    )
                lines.append("")

        obj = storage.get("objectstore")
        if obj:
            lines.extend([
                "**`objectstore`**",
                "",
                "| Op | Ops | Errors | Bytes | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) |",
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
            ])
            for op, info in obj.get("ops", {}).items():
                lat = info.get("latency") or {}
                lines.append(
                    f"| `{op}` | {info['ops']} | {info['errors']} | {fmt_bytes(info['bytes'])} "
                    f"| {fmt_ms(lat.get('mean_ms'))} | {fmt_ms(lat.get('p50_ms'))} "
                    f"| {fmt_ms(lat.get('p95_ms'))} | {fmt_ms(lat.get('p99_ms'))} |"
                )
            lines.append("")

    pg_tasks = report.get("pg_and_tasks")
    if pg_tasks:
        has_section = True
        lines.extend(["#### PostgreSQL Pool & Outbox Tasks", ""])
        pg = pg_tasks.get("pgx_pool")
        if pg:
            lines.extend([
                "| Acquired | Idle | Total | Max | Empty Acquires (delta) |",
                "| ---: | ---: | ---: | ---: | ---: |",
                f"| {pg.get('acquired_conns', '-')} | {pg.get('idle_conns', '-')} "
                f"| {pg.get('total_conns', '-')} | {pg.get('max_conns', '-')} "
                f"| {pg.get('empty_acquire_total', '-')} |",
                "",
            ])
        tasks = pg_tasks.get("tasks")
        if tasks:
            if tasks.get("by_kind"):
                lines.extend([
                    "| Task Kind | Runs | Status Breakdown | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) |",
                    "| --- | ---: | --- | ---: | ---: | ---: | ---: |",
                ])
                for kind, info in tasks["by_kind"].items():
                    lat = info.get("latency") or {}
                    lines.append(
                        f"| `{kind}` | {info['runs_total']} | {fmt_kv(info.get('by_status'))} "
                        f"| {fmt_ms(lat.get('mean_ms'))} | {fmt_ms(lat.get('p50_ms'))} "
                        f"| {fmt_ms(lat.get('p95_ms'))} | {fmt_ms(lat.get('p99_ms'))} |"
                    )
                lines.append("")
            if tasks.get("queue_depth"):
                lines.append(f"- **Task Queue Depth (after)**: `{fmt_kv(tasks['queue_depth'])}`")
                lines.append("")

    go_rt = report.get("go_runtime")
    if go_rt:
        has_section = True
        lines.extend([
            "#### Go Runtime",
            "",
            "| Metric | Value |",
            "| --- | --- |",
        ])
        if "goroutines" in go_rt:
            g = go_rt["goroutines"]
            lines.append(f"| Goroutines | `{g['before']}` -> `{g['after']}` (delta `{g['delta']:+}`) |")
        if "heap_alloc_bytes" in go_rt:
            h = go_rt["heap_alloc_bytes"]
            lines.append(f"| Heap Alloc | `{fmt_bytes(h['before'])}` -> `{fmt_bytes(h['after'])}` (delta `{fmt_bytes(h['delta'])}`) |")
        if "gc_cycles_delta" in go_rt:
            lines.append(f"| GC Cycles (delta) | `{go_rt['gc_cycles_delta']}` |")
        if "gc_pause_ms_delta" in go_rt:
            lines.append(f"| GC Pause Total (delta) | `{go_rt['gc_pause_ms_delta']:.3f} ms` |")
        lines.append("")

    if not has_section:
        lines.extend(["_No Bowl observability metrics recorded._", ""])

    return "\n".join(lines)


def build_raw_metrics_payload(diff):
    counters_out = {}
    for (name, ltuple), delta in diff["counters"].items():
        counters_out.setdefault(name, []).append({
            "labels": labels_dict(ltuple),
            "delta": num_val(delta),
        })
    gauges_out = {}
    for (name, ltuple), g in diff["gauges"].items():
        gauges_out.setdefault(name, []).append({
            "labels": labels_dict(ltuple),
            "before": num_val(g["before"]),
            "after": num_val(g["after"]),
            "delta": num_val(g["delta"]),
        })
    histograms_out = {}
    for (name, ltuple), hist in diff["histograms"].items():
        histograms_out.setdefault(name, []).append({
            "labels": labels_dict(ltuple),
            **summarize_histogram(hist),
        })
    return {
        "counters": counters_out,
        "gauges": gauges_out,
        "histograms": histograms_out,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Compute Prometheus metrics diff and attribution report between two scrapes."
    )
    parser.add_argument("before_prom", help="Path to before-suite Prometheus text snapshot")
    parser.add_argument("after_prom", help="Path to after-suite Prometheus text snapshot")
    parser.add_argument("out_json", help="Path to output JSON report")
    parser.add_argument("out_md", help="Path to output Markdown report")
    parser.add_argument("--suite", default="", help="Optional benchmark suite name")
    args = parser.parse_args(argv)

    before = parse_prometheus_file(args.before_prom)
    after = parse_prometheus_file(args.after_prom)
    diff = compute_diff(before, after)

    report = {
        "suite": args.suite or None,
        "http": build_http_summary(diff),
        "storage": build_storage_summary(diff),
        "pg_and_tasks": build_pg_and_tasks_summary(diff),
        "go_runtime": build_go_runtime_summary(diff),
        "metrics": build_raw_metrics_payload(diff),
    }

    for path in (args.out_json, args.out_md):
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)

    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.write("\n")

    with open(args.out_md, "w", encoding="utf-8") as f:
        f.write(render_markdown(report))

    return 0


if __name__ == "__main__":
    sys.exit(main())
