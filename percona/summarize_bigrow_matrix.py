#!/usr/bin/env python3
"""Extract final sysbench and Raft monitor metrics from a matrix output tree."""

import csv
import re
import statistics
import sys
from pathlib import Path


def field(pattern, text, name):
    match = re.search(pattern, text, re.MULTILINE)
    if not match:
        raise ValueError("missing %s in command.log" % name)
    return match.group(1)


def parse_intervals(path):
    qps = []
    if not path.exists():
        return qps
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        parts = line.split("\t", 1)
        if len(parts) != 2:
            continue
        match = re.search(r"qps:\s*([0-9]+(?:\.[0-9]+)?)", parts[1])
        if match:
            qps.append(float(match.group(1)))
    return qps


def main(root):
    root = Path(root)
    status_path = root / "matrix-status.tsv"
    if not status_path.exists():
        raise SystemExit("missing %s" % status_path)

    rows = []
    with status_path.open(newline="", encoding="utf-8") as fh:
        for status in csv.DictReader(fh, delimiter="\t"):
            log_path = Path(status["out_dir"]) / "command.log"
            text = log_path.read_text(encoding="utf-8", errors="replace")
            qps = field(r"^\s*queries:\s+\d+\s+\(([0-9.]+) per sec\.\)", text, "QPS")
            tps = field(r"^\s*transactions:\s+\d+\s+\(([0-9.]+) per sec\.\)", text, "TPS")
            avg = field(r"^\s*avg:\s+([0-9.]+)$", text, "average latency")
            maximum = field(r"^\s*max:\s+([0-9.]+)$", text, "maximum latency")
            p99 = field(r"^\s*99th percentile:\s+([0-9.]+)$", text, "p99 latency")
            errors = field(r"^\s*ignored errors:\s+(\d+)", text, "ignored errors")
            runtime = field(r"^\s*total time:\s+([0-9.]+)s", text, "runtime")
            lag_values = [int(v) for v in re.findall(r"max_apply_lag=(\d+)", text)]
            unknown_values = [int(v) for v in re.findall(r"unknown_delta=(\d+)", text)]
            interval_qps = parse_intervals(Path(status["out_dir"]) / "client-intervals.tsv")
            rows.append(
                {
                    "scenario": status["scenario"],
                    "row_length_bytes": int(status["row_length_bytes"]),
                    "threads": int(status["threads"]),
                    "rc": int(status["rc"]),
                    "qps": float(qps),
                    "tps": float(tps),
                    "avg_ms": float(avg),
                    "p99_ms": float(p99),
                    "max_ms": float(maximum),
                    "runtime_s": float(runtime),
                    "ignored_errors": int(errors),
                    "interval_samples": len(interval_qps),
                    "interval_qps_mean": statistics.mean(interval_qps) if interval_qps else 0.0,
                    "max_apply_lag": max(lag_values) if lag_values else "",
                    "unknown_delta_max": max(unknown_values) if unknown_values else "",
                    "start_utc": status["start_utc"],
                    "end_utc": status["end_utc"],
                    "out_dir": status["out_dir"],
                }
            )

    fields = list(rows[0]) if rows else []
    output = root / "matrix-results.tsv"
    with output.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, delimiter="\t")
        writer.writeheader()
        writer.writerows(rows)
    print("%s: %d scenarios" % (output, len(rows)))
    for row in rows:
        if row["rc"] != 0 or row["ignored_errors"] != 0:
            print("FAILED %s row=%s threads=%s rc=%s errors=%s" % (
                row["scenario"], row["row_length_bytes"], row["threads"],
                row["rc"], row["ignored_errors"]))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: summarize_bigrow_matrix.py <matrix-output-dir>")
    main(sys.argv[1])
