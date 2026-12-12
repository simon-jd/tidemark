"""Summarize the preregistered series after tmbench -verify."""
from collections import defaultdict
from itertools import product
from pathlib import Path
from statistics import median
import csv
import json
import math
import sys

WORK = ("W-A", "W-B", "W-C", "W-W", "W-T")
SIZES = (256, 4096)
CLIENTS = (1, 8, 32, 128)
SYSTEMS = ("tidemark", "etcd")
POINTS = tuple(product(WORK, SIZES, CLIENTS))
METRICS = ("ops_per_s", "p50_us", "p99_us", "p999_us", "server_cpu_percent", "client_cpu_percent")


def interval(values, digits):
    fmt = lambda x: f"{x:,.{digits}f}"
    return f"{fmt(median(values))} [{fmt(min(values))}–{fmt(max(values))}]"


def ratio(a, b):
    return median(a) / median(b)


def validate(records):
    keys = {(r["workload"], r["value_bytes"], r["concurrency"], r["backend"], r["rep"]) for r in records}
    expected = set(product(WORK, SIZES, CLIENTS, SYSTEMS, (1, 2, 3)))
    if keys != expected or len(records) != len(expected):
        raise ValueError("need exactly three independent trials of every point and system")
    for r in records:
        if (r["warmup_ms"], r["duration_ms"]) != (15000, 60000) or r["operations"] <= 0:
            raise ValueError("incomplete trial")
        if r["operations"] != sum(r[k] for k in ("reads", "puts", "transactions")):
            raise ValueError("operation total mismatch")
        if not all(math.isfinite(r[k]) and r[k] >= 0 for k in METRICS):
            raise ValueError("invalid metric")


def chart(data, key):
    latency = key == "p99_us"
    title = "p99 latency" if latency else "Throughput"
    unit = "ms" if latency else "ops/s"
    scale = 0.001 if latency else 1
    out = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1040" height="1130" viewBox="0 0 1040 1130" role="img">',
        f'<title>{title} versus concurrent clients, median and full range of three trials</title>',
        '<rect width="1040" height="1130" fill="#f7f9fb"/>',
        '<g font-family="Arial, Helvetica, sans-serif" font-size="14" fill="#15283b">',
        f'<text x="28" y="42" font-weight="bold" font-size="26">{title} ({unit})</text>',
        '<text x="28" y="70" fill="#526779">Medians with observed ranges · Three trials · One host</text>',
    ]
    colors = ("#00695e", "#a54916")
    for j, label in enumerate(("Tidemark", "etcd 3.6.17")):
        x = 684 + j*160
        out.extend([f'<line x1="{x}" x2="{x+28}" y1="39" y2="39" stroke="{colors[j]}" stroke-width="3"/>',
                    f'<text x="{x+37}" y="44" font-weight="bold" fill="{colors[j]}">{label}</text>'])
    for j, text in enumerate(("256 B per value", "4 KiB per value")):
        out.append(f'<text x="{305+480*j}" y="106" font-size="17" font-weight="bold" text-anchor="middle">{text}</text>')
    for row, run in enumerate(WORK):
        y = 132 + row*191
        # Columns share a scale within each workload. This preserves relative height.
        hi = max(v for size, c, backend in product(SIZES, CLIENTS, SYSTEMS)
                 for v in data[(run,size,c,backend)][key])*scale
        factor = 10**math.floor(math.log10(hi))
        ceil = math.ceil(hi/factor*1.1)*factor
        out.append(f'<text x="22" y="{y+60}" font-size="16" font-weight="bold">{run}</text>')
        for col, size in enumerate(SIZES):
            x = 137 + col*478
            height, width = 128, 370
            ordinate = lambda v: y+height-height*v/ceil
            for i in range(3):
                value = ceil*i/2
                ypos = ordinate(value)
                text = (f"{value:,.2f}" if latency else f"{value:,.0f}")
                out.append(f'<line x1="{x}" y1="{ypos}" x2="{x+width}" y2="{ypos}" stroke="#c5d3df"/>')
                out.append(f'<text fill="#526779" x="{x-8}" y="{ypos+5}" text-anchor="end">{text}</text>')
            for j, backend in enumerate(SYSTEMS):
                color = colors[j]
                points = []
                for i,c in enumerate(CLIENTS):
                    xpos = x+10+i*(width-20)/3 + (j*2-1)*2
                    obs = [v*scale for v in data[(run,size,c,backend)][key]]
                    low, high, mid = map(ordinate, (min(obs),max(obs),median(obs)))
                    points.append(f"{xpos:.2f},{mid:.2f}")
                    out.append(f'<path stroke="{color}" fill="none" d="M{xpos},{low}V{high} M{xpos-5},{low}h10 M{xpos-5},{high}h10"/>')
                    out.append(f'<circle cx="{xpos}" cy="{mid}" r="4.4" fill="{color}"><title>{backend} · {run} · {size} B · c={c} · {interval(obs, 3 if latency else 0)} {unit}</title></circle>')
                    if j==0:
                        out.append(f'<text fill="#506077" x="{xpos+2}" y="{y+height+22}" text-anchor="middle">{c}</text>')
                coords = " ".join(points)
                out.append(f'<polyline stroke="{color}" points="{coords}" fill="none" stroke-width="2.6"/>')
    out.append('<text x="520" y="1105" font-size="16" text-anchor="middle">Concurrent clients (categorical)</text></g></svg>')
    return "\n".join(out)+"\n"


def report(directory):
    raw = directory / "raw"
    records = [json.loads(path.read_text()) for path in sorted(raw.glob("*.json"))]
    validate(records)
    data = defaultdict(lambda: defaultdict(list))
    for r in records:
        p = (r["workload"],r["value_bytes"],r["concurrency"],r["backend"])
        for key in METRICS:
            data[p][key].append(r[key])
    with (directory/"trials.csv").open("w",newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)
    for key,name in (("ops_per_s","throughput"),("p99_us","latency")):
        (directory/f"{name}.svg").write_text(chart(data,key))
    lines = []
    ratios = []
    for point in POINTS:
        p = data[point+("tidemark",)]
        q = data[point+("etcd",)]
        ratios.append((point,ratio(p["ops_per_s"],q["ops_per_s"]),ratio(p["p99_us"],q["p99_us"])))
        for system in SYSTEMS:
            row = data[point+(system,)]
            values = [interval(row[k],1 if "cpu" in k else 0) for k in METRICS]
            lines.append("| "+" | ".join([point[0],str(point[1]),str(point[2]),system]+values)+" |")
    fastest = max(ratios,key=lambda p:p[1])
    slowest = min(ratios,key=lambda p:p[1])
    def label(t):
        return f"{t[0][0]}, {t[0][1]:,} B, concurrency {t[0][2]}"
    wins=sum(row[1]>1 for row in ratios)
    better=sum(row[2]<1 for row in ratios)
    comparisons=[]
    for size in SIZES:
        for workload in WORK:
            selected=[r for r in ratios if r[0][:2]==(workload,size)]
            comparisons.append(f"| {workload} | {size:,} | "+" | ".join(f"{r[1]:.2f}× / {r[2]:.2f}×" for r in selected)+" |")
    body=f"""# Three-node KV results

The [preregistered series](PREREG.md) completed 240 timed trials, 120 per system. Tidemark had higher median throughput at **{wins} of 40** points and lower median p99 at **{better} of 40**. The ratio of Tidemark to etcd median throughput ranged from {slowest[1]:.2f}× at {label(slowest)} to {fastest[1]:.2f}× at {label(fastest)}.

All three servers shared one physical device and used loopback. Results include each system's client path. Tidemark stores the current value, session replies and application metadata. etcd maintains MVCC history and the driver requests logical compaction every 50,000 revisions. An affected call includes the latency of the compaction RPC. No single measured difference isolates the cost of a particular subsystem.

![Throughput by workload and concurrency](throughput.svg)

![p99 latency by workload and concurrency](latency.svg)

See [measurements and limitations](observations.md) for the build identifiers, interpretation and any incomplete attempts.

## Relative results

Each cell is the ratio of medians, Tidemark divided by etcd, for throughput followed by p99 latency. A throughput ratio above one or a latency ratio below one favors Tidemark.

| Load | Bytes | c=1 | c=8 | c=32 | c=128 |
| --- | ---: | ---: | ---: | ---: | ---: |
"""+"\n".join(comparisons)+"""

## Measured values

Medians are followed by observed [minimum–maximum] over the three runs. Latency is in microseconds. Server CPU sums the three nodes and 100% represents one logical CPU. Client CPU is reported separately. The [trial CSV](trials.csv) preserves exact throughput, counts, durations and CPU ticks. The [raw directory](raw/) contains the corresponding JSON and compressed HDR V2 histograms.

| Load | Bytes | c | System | ops/s | p50 µs | p99 µs | p99.9 µs | Server CPU % | Client CPU % |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
"""+"\n".join(lines)+"""

## Reproduce

From the benchmark module run `make fetch` and `make run` with `TM_DATA` set to a scratch directory. Choose an unused output directory with `BENCH_ARGS='--out /path/to/results/raw'`. Run `../bin/tmbench -verify -out /path/to/results/raw`, then `python3 score.py /path/to/results` to rebuild the tables and charts. Keep the system settings and trial order in the preregistration.
"""
    (directory/"README.md").write_text(body)
    print(wins,better,slowest,fastest)


if __name__=="__main__":
    report(Path(sys.argv[1]))
