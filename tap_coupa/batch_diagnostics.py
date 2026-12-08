"""Per-batch memory and payload metrics for invoice sync (HGI-11807; remove when resolved)."""

from __future__ import annotations

import json
import logging
import os
import resource
import subprocess
import sys
from typing import Any, Dict, List, Optional


def process_rss_bytes() -> int:
    """Current resident set size for this process.

    Linux reads VmRSS. macOS `ru_maxrss` is a high-water mark, so a local run
    would look like a leak; `ps` is the current size there instead.
    """
    try:
        with open("/proc/self/status", encoding="utf-8") as proc_status:
            for line in proc_status:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        pass
    if sys.platform == "darwin":
        try:
            out = subprocess.check_output(
                ["ps", "-o", "rss=", "-p", str(os.getpid())],
                text=True,
            )
            return int(out.strip()) * 1024
        except (OSError, ValueError):
            pass
    return process_rss_peak_bytes()


def process_rss_peak_bytes() -> int:
    """High-water mark RSS since process start (stays up after memory is freed)."""
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return int(rss)
    return int(rss) * 1024


def _first_stat_value(text: str, key: str) -> Optional[int]:
    for line in text.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0] == key:
            return int(parts[1])
    return None


def container_memory_bytes() -> Dict[str, int]:
    """ECS/cgroup usage for this container, including sibling processes like target-parquet.

    `cgroup_bytes` is the limit the OOM killer watches (includes file cache).
    `cgroup_anon_bytes` is anonymous memory, closer to process heaps.
    Empty when not running under cgroup (local macOS).
    """
    measured: Dict[str, int] = {}
    for path in (
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ):
        try:
            with open(path, encoding="utf-8") as cgroup_file:
                measured["cgroup_bytes"] = int(cgroup_file.read().strip())
            break
        except OSError:
            continue
    for path, key in (
        ("/sys/fs/cgroup/memory.stat", "anon"),
        ("/sys/fs/cgroup/memory/memory.stat", "rss"),
    ):
        try:
            with open(path, encoding="utf-8") as stat_file:
                anon = _first_stat_value(stat_file.read(), key)
            if anon is not None:
                measured["cgroup_anon_bytes"] = anon
            break
        except OSError:
            continue
    return measured


def memory_sample() -> Dict[str, int]:
    """Tap RSS, process peak RSS, and container memory when cgroup files exist."""
    sample = {
        "rss_bytes": process_rss_bytes(),
        "rss_peak_bytes": process_rss_peak_bytes(),
    }
    sample.update(container_memory_bytes())
    return sample


def flush_diagnostic_logs() -> None:
    """Push diagnostic lines out before a section that can be SIGKILLed."""
    seen = set()
    for log in (logging.getLogger(), logging.getLogger("tap_coupa")):
        for handler in log.handlers:
            if id(handler) in seen:
                continue
            seen.add(id(handler))
            handler.flush()
    sys.stderr.flush()


def invoice_batch_payload_stats(records: List[dict]) -> Dict[str, Any]:
    """Summarize JSON heaviness for a page batch of invoice dicts."""
    sized = []  # type: List[tuple]
    for record in records:
        if not isinstance(record, dict):
            continue
        invoice_id = record.get("id")
        lines = record.get("invoice-lines") or []
        line_count = len(lines) if isinstance(lines, list) else 0
        attachments = record.get("attachments") or []
        att_count = len(attachments) if isinstance(attachments, list) else 0
        json_bytes = len(json.dumps(record, default=str).encode("utf-8"))
        sized.append((json_bytes, line_count, att_count, invoice_id))

    if not sized:
        return {"record_count": 0}

    sized.sort(reverse=True)
    json_bytes_only = [s[0] for s in sized]
    p95_idx = max(0, len(json_bytes_only) // 20)
    heavy = [
        {
            "id": s[3],
            "json_bytes": s[0],
            "invoice_line_count": s[1],
            "attachment_count": s[2],
        }
        for s in sized[:3]
    ]
    return {
        "record_count": len(sized),
        "json_bytes_sum": sum(json_bytes_only),
        "json_bytes_max": json_bytes_only[0],
        "json_bytes_p95": json_bytes_only[p95_idx],
        "invoice_line_count_max": max(s[1] for s in sized),
        "attachment_count_max": max(s[2] for s in sized),
        "with_image_scan": sum(
            1 for r in records if isinstance(r, dict) and r.get("image-scan")
        ),
        "heavy_invoices_top3": heavy,
    }


def merge_download_stats(target: Dict[str, Any], prefix: str, file_bytes: int) -> None:
    """Accumulate per-file download byte counts into *target*."""
    total_key = f"{prefix}_bytes_total"
    max_key = f"{prefix}_bytes_max"
    files_key = f"{prefix}_files"
    target[files_key] = target.get(files_key, 0) + 1
    target[total_key] = target.get(total_key, 0) + file_bytes
    target[max_key] = max(target.get(max_key, 0), file_bytes)