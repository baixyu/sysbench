#!/usr/bin/env python3
"""Render the two workload QPS charts from matrix-results.tsv as SVG."""

import csv
import math
import sys
from pathlib import Path

W, H = 960, 560
LEFT, RIGHT, TOP, BOTTOM = 92, 34, 126, 76
PLOT_W, PLOT_H = W - LEFT - RIGHT, H - TOP - BOTTOM
GRID, AXIS, TITLE, SUBTITLE = "#e4e8ef", "#596273", "#172033", "#5b6474"
COLORS = {
    65536: "#2563eb",
    131072: "#16a34a",
    524288: "#dc2626",
    1048576: "#9333ea",
}
LABELS = {65536: "64 KB", 131072: "128 KB", 524288: "512 KB", 1048576: "1024 KB"}
THREADS = [8, 16, 32, 64, 128]


def esc(value):
    return (str(value).replace("&", "&amp;").replace("<", "&lt;")
            .replace(">", "&gt;").replace('"', "&quot;"))


def compact(value):
    if value >= 1000:
        return ("%.1fk" % (value / 1000.0)).replace(".0k", "k")
    return "%g" % value


def ticks(maximum):
    maximum = max(maximum, 1.0) * 1.05
    raw = maximum / 4.0
    magnitude = 10 ** math.floor(math.log10(raw))
    step = next(m * magnitude for m in (1, 2, 2.5, 5, 10) if m * magnitude >= raw)
    top = math.ceil(maximum / step) * step
    values = []
    value = 0.0
    while value <= top + step * 1e-8:
        values.append(value)
        value += step
    return values


def render(rows, workload, output):
    by_point = {(r["row_length_bytes"], r["threads"]): r for r in rows
                if r["scenario"] == workload
                and int(r.get("rc", "0")) == 0
                and int(r.get("ignored_errors", "0")) == 0}
    required = [(length, threads) for length in COLORS for threads in THREADS]
    if not by_point:
        raise ValueError("%s has no successful scenarios" % workload)
    present_lengths = [length for length in COLORS
                       if any((length, thread) in by_point for thread in THREADS)]

    maximum = max(float(row["qps"]) for row in by_point.values())
    y_ticks = ticks(maximum)
    y_top = y_ticks[-1]
    sx = lambda i: LEFT + i * PLOT_W / (len(THREADS) - 1)
    sy = lambda value: TOP + PLOT_H - value / y_top * PLOT_H

    label = "只写" if workload == "write" else "更新 c_varchar 二级索引"
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d">' % (W, H, W, H),
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        '<text x="%d" y="34" text-anchor="middle" font-family="Arial,sans-serif" font-size="22" font-weight="600" fill="%s">%s QPS by row length and concurrency</text>' % (W // 2, TITLE, esc(label)),
        '<text x="%d" y="58" text-anchor="middle" font-family="Arial,sans-serif" font-size="13" fill="%s">Sysbench queries/s; 180 s per scenario; successful: %d/20</text>' % (W // 2, SUBTITLE, len(by_point)),
        '<text x="%d" y="78" text-anchor="middle" font-family="Arial,sans-serif" font-size="12" fill="%s">Gaps indicate failed or not yet run scenarios; thread categories equally spaced</text>' % (W // 2, SUBTITLE),
    ]

    for value in y_ticks:
        y = sy(value)
        parts.append('<line x1="%d" y1="%.2f" x2="%d" y2="%.2f" stroke="%s" stroke-width="1"/>' % (LEFT, y, W - RIGHT, y, GRID))
        parts.append('<text x="%d" y="%.2f" text-anchor="end" font-family="Arial,sans-serif" font-size="12" fill="%s">%s</text>' % (LEFT - 12, y + 4, AXIS, compact(value)))

    for i, thread in enumerate(THREADS):
        x = sx(i)
        parts.append('<line x1="%.2f" y1="%d" x2="%.2f" y2="%d" stroke="%s" stroke-width="1"/>' % (x, TOP, x, H - BOTTOM, GRID))
        parts.append('<text x="%.2f" y="%d" text-anchor="middle" font-family="Arial,sans-serif" font-size="12" fill="%s">%d</text>' % (x, H - BOTTOM + 22, AXIS, thread))

    legend_step = 140
    legend_start = LEFT + (PLOT_W - legend_step * len(present_lengths)) // 2
    for index, length in enumerate(present_lengths):
        x0 = legend_start + index * legend_step
        parts.append('<line x1="%d" y1="101" x2="%d" y2="101" stroke="%s" stroke-width="3"/>' % (x0, x0 + 24, COLORS[length]))
        parts.append('<text x="%d" y="105" font-family="Arial,sans-serif" font-size="12" fill="%s">%s</text>' % (x0 + 31, AXIS, LABELS[length]))

    for length in present_lengths:
        color = COLORS[length]
        points = []
        segments = []
        segment = []
        for i, thread in enumerate(THREADS):
            row = by_point.get((length, thread))
            if row is None:
                if segment:
                    segments.append(segment)
                    segment = []
                continue
            x, y = sx(i), sy(float(row["qps"]))
            point = (x, y, row)
            points.append(point)
            segment.append(point)
        if segment:
            segments.append(segment)
        for line in segments:
            if len(line) < 2:
                continue
            poly = " ".join("%.2f,%.2f" % (x, y) for x, y, _ in line)
            parts.append('<polyline fill="none" stroke="%s" stroke-width="2.2" points="%s"/>' % (color, poly))
        for x, y, row in points:
            parts.append('<circle cx="%.2f" cy="%.2f" r="4" fill="%s"><title>%s, %d threads: QPS %.2f, TPS %.2f</title></circle>' % (x, y, color, LABELS[length], row["threads"], float(row["qps"]), float(row["tps"])))

    parts.extend([
        '<text x="%d" y="%d" text-anchor="middle" font-family="Arial,sans-serif" font-size="13" fill="%s">Threads</text>' % (LEFT + PLOT_W // 2, H - 22, AXIS),
        '<text x="18" y="%d" text-anchor="middle" font-family="Arial,sans-serif" font-size="13" fill="%s" transform="rotate(-90 18 %d)">QPS (queries/s)</text>' % (TOP + PLOT_H // 2, AXIS, TOP + PLOT_H // 2),
        '<desc>Each point is sysbench final queries per second for one successful 180 second scenario. Missing points were failed or not yet run.</desc>',
        '</svg>',
    ])
    Path(output).write_text("\n".join(parts) + "\n", encoding="utf-8")
    print(output)


def main(argv):
    if len(argv) != 2:
        raise SystemExit("usage: plot_bigrow_matrix_qps.py <matrix-results.tsv>")
    with open(argv[1], newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh, delimiter="\t"))
    for row in rows:
        row["row_length_bytes"] = int(row["row_length_bytes"])
        row["threads"] = int(row["threads"])
        row["qps"] = float(row["qps"])
        row["tps"] = float(row["tps"])
    output_dir = Path(argv[1]).resolve().parent / "figures"
    output_dir.mkdir(exist_ok=True)
    render(rows, "write", output_dir / "bigrow_write_qps_completed.svg")
    render(rows, "update_index", output_dir / "bigrow_update_index_qps_completed.svg")


if __name__ == "__main__":
    main(sys.argv)
