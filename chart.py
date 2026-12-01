#!/usr/bin/env python3
"""Draws the README's benchmark charts from the CSVs of bench.sh and memory.sh.

    python3 chart.py    # output/bench.csv, output/memory.csv -> asserts/*.svg

Each SVG has its own background and switches to dark colors with the
viewer's color scheme. Standard library only; a missing CSV is skipped.
"""
import csv
import math
import os
import sys

FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif"
STYLE = """
  .bg { fill: #ffffff; stroke: #d0d7de; }
  .t1 { fill: #1f2328; } .t2 { fill: #59636e; }
  .grid { stroke: #d8dee4; } .axis { stroke: #8c959f; }
  .redis { fill: #f47230; } .rotom { fill: #257de0; }
  @media (prefers-color-scheme: dark) {
    .bg { fill: #0d1117; stroke: #3d444d; }
    .t1 { fill: #f0f6fc; } .t2 { fill: #9198a1; }
    .grid { stroke: #262c36; } .axis { stroke: #656c76; }
    .redis { fill: #e76624; } .rotom { fill: #338ced; }
  }
  text { font-family: %s; font-size: 12px; }
""" % FONT

BAR, GAP, ROW = 10, 2, 32  # bar height, gap between a row's bars, row pitch


def esc(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def nice_max(v):
    """The smallest round number at least v, and its tick step."""
    mag = 10 ** math.floor(math.log10(v))
    steps = ((1, 4), (1.2, 4), (1.5, 3), (2, 4), (2.5, 5), (3, 3), (4, 4), (5, 5), (6, 3), (8, 4), (10, 5))
    for m, ticks in steps:
        if m * mag >= v:
            return m * mag, m * mag / ticks
    raise ValueError(v)


def fmt(v, unit=""):
    if v >= 1e6:
        s = "%gM" % round(v / 1e6, 2)
    elif v >= 1e3:
        s = "%gk" % round(v / 1e3, 1)
    else:
        s = "%g" % round(v, 2)
    return s + unit


def bar(x, y, w, cls, title):
    """A horizontal bar, square at the baseline, rounded at the data end."""
    r = min(4, BAR / 2, w)
    d = "M%.1f,%.1f h%.1f a%g,%g 0 0 1 %g,%g v%.1f a%g,%g 0 0 1 %g,%g h%.1f z" % (
        x, y, w - r, r, r, r, r, BAR - 2 * r, r, r, -r, r, -(w - r))
    return '<path class="%s" d="%s"><title>%s</title></path>' % (cls, d, esc(title))


def panel(x, y, w, title, rows, unit):
    """rows: (label, redis, rotom, ratio). Bars scale to this panel's max."""
    top, label_room = y + 22, 44  # room right of the longest bar for "2.40x"
    vmax, step = nice_max(max(max(r[1], r[2]) for r in rows))
    plot_w = w - label_room
    sx = lambda v: plot_w * v / vmax
    bottom = top + ROW * len(rows)
    out = ['<text class="t1" x="%g" y="%g" font-weight="600">%s</text>' % (x, y + 10, esc(title))]
    t = 0.0
    while t <= vmax + 1e-9:
        gx = x + sx(t)
        out.append('<line class="%s" x1="%.1f" y1="%g" x2="%.1f" y2="%g"/>'
                   % ("axis" if t == 0 else "grid", gx, top - 4, gx, bottom))
        out.append('<text class="t2" x="%.1f" y="%g" text-anchor="middle" font-size="11">%s</text>'
                   % (gx, bottom + 15, fmt(t)))
        t += step
    for i, (label, redis, rotom, ratio) in enumerate(rows):
        ry = top + i * ROW + (ROW - 2 * BAR - GAP) / 2 - 4
        out.append(bar(x, ry, sx(redis), "redis", "%s Redis: %s" % (label, fmt(redis, unit))))
        out.append(bar(x, ry + BAR + GAP, sx(rotom), "rotom",
                       "%s rotom: %s (%.2fx)" % (label, fmt(rotom, unit), ratio)))
        out.append('<text class="t1" x="%.1f" y="%.1f" font-size="11">%.2fx</text>'
                   % (x + sx(max(redis, rotom)) + 6, ry + BAR + GAP / 2 + 4, ratio))
    return out, bottom + 22


def legend(x, y, redis_name):
    out = []
    for cls, name in (("redis", redis_name), ("rotom", "rotom")):
        out.append('<rect class="%s" x="%g" y="%g" width="10" height="10" rx="2"/>' % (cls, x, y - 9))
        out.append('<text class="t1" x="%g" y="%g">%s</text>' % (x + 15, y, esc(name)))
        x += 24 + 7 * len(name)
    return out


def svg(path, w, h, body, label):
    with open(path, "w") as f:
        f.write('<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" '
                'viewBox="0 0 %d %d" role="img" aria-label="%s">\n<style>%s</style>\n'
                % (w, h, w, h, esc(label), STYLE))
        f.write('<rect class="bg" x="0.5" y="0.5" width="%d" height="%d" rx="6"/>\n' % (w - 1, h - 1))
        f.write("\n".join(body) + "\n</svg>\n")
    print("wrote", path)


def read(path):
    if not os.path.exists(path):
        print("skipped %s: not found" % path, file=sys.stderr)
        return None
    with open(path) as f:
        return list(csv.DictReader(f))


def bench_charts(rows, redis_name):
    pipelines = sorted({int(r["pipeline"]) for r in rows})
    commands = list(dict.fromkeys(r["command"] for r in rows))
    by = {(int(r["pipeline"]), r["command"]): r for r in rows}
    charts = (
        ("bench-throughput.svg", "requests per second, higher is better", "redis_rps", "rotom_rps", ""),
        ("bench-latency.svg", "p99 latency in ms, lower is better", "redis_p99_ms", "rotom_p99_ms", " ms"),
    )
    pad, label_w, gutter = 20, 52, 28
    w = 960
    pw = (w - 2 * pad - label_w - gutter * (len(pipelines) - 1)) / len(pipelines)
    for name, note, rk, ok, unit in charts:
        body = legend(pad, pad + 10, redis_name)
        body.append('<text class="t2" x="%g" y="%g" text-anchor="end">%s</text>' % (w - pad, pad + 10, note))
        y0, h = pad + 30, 0
        for j, p in enumerate(pipelines):
            data = []
            for c in commands:
                r = by[(p, c)]
                redis, rotom = float(r[rk]), float(r[ok])
                # bench.sh's ratio is of the unrounded medians
                ratio = float(r["rotom/redis"]) if rk == "redis_rps" else rotom / redis
                data.append((c, redis, rotom, ratio))
            x = pad + label_w + j * (pw + gutter)
            out, h = panel(x, y0, pw, "pipeline %d" % p, data, unit)
            body += out
        for i, c in enumerate(commands):
            body.append('<text class="t2" x="%g" y="%g" text-anchor="end">%s</text>'
                        % (pad + label_w - 10, y0 + 22 + i * ROW + ROW / 2, esc(c)))
        svg(os.path.join("asserts", name), w, h + pad - 4, body, "rotom vs Redis, " + note)


MEMORY_LABELS = {
    "string": "string, 16 B", "string-100": "string, 100 B", "string-int": "string, integer",
    "string-ttl": "string with TTL", "hash-small": "hash, small", "hash-large": "hash, large",
    "list-small": "list, small", "list-large": "list, large", "set-small": "set, small",
    "set-int": "set of integers", "set-large": "set, large", "zset-small": "zset, small",
    "zset-large": "zset, large",
}


def memory_chart(rows, redis_name):
    # idle connections are KBs, not bytes per element: they stay in the table
    rows = [r for r in rows if r["test"] in MEMORY_LABELS]
    pad, label_w, w = 20, 110, 720
    note = "bytes per element, lower is better"
    body = legend(pad, pad + 10, redis_name)
    body.append('<text class="t2" x="%g" y="%g" text-anchor="end">%s</text>' % (w - pad, pad + 10, note))
    y0 = pad + 30
    data = [(MEMORY_LABELS[r["test"]], float(r["redis_per_elem"]), float(r["rotom_per_elem"]),
             float(r["ratio"])) for r in rows]
    out, h = panel(pad + label_w, y0, w - 2 * pad - label_w, "RSS growth after loading", data, " B")
    body += out
    for i, (label, *_) in enumerate(data):
        body.append('<text class="t2" x="%g" y="%g" text-anchor="end">%s</text>'
                    % (pad + label_w - 10, y0 + 22 + i * ROW + ROW / 2, esc(label)))
    svg(os.path.join("asserts", "memory.svg"), w, h + pad - 4, body, "rotom vs Redis memory, " + note)


def main():
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    redis_name = "Redis " + os.environ["REDIS_VERSION"] if os.environ.get("REDIS_VERSION") else "Redis"
    bench = read("output/bench.csv")
    if bench:
        bench_charts(bench, redis_name)
    memory = read("output/memory.csv")
    if memory:
        memory_chart(memory, redis_name)


if __name__ == "__main__":
    main()
