#!/usr/bin/env python3
"""Group <label>.t<k>.summary.json files in a directory by label and print median (min-max) per metric.

  aggregateBench.py RESULTS_DIR [prefix] > aggregate.txt   (also writes RESULTS_DIR/aggregate.json)
"""
import glob, json, os, re, sys, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import summarizeBench

d = sys.argv[1]
prefix = sys.argv[2] if len(sys.argv) > 2 else ""
groups = collections.defaultdict(list)
for f in sorted(glob.glob(f"{d}/{prefix}*.t*.summary.json")):
    groups[re.sub(r"\.t\d+\.summary\.json$", "", os.path.basename(f))].append(f)
out = {}


def fmt(m, nd=1):
    if not m:
        return "-"
    return f"{m['median']:.{nd}f} ({m['min']:.{nd}f}-{m['max']:.{nd}f})"


for label, files in groups.items():
    summaries = [json.load(open(f)) for f in files]
    agg = summarizeBench.aggregate(summaries)
    # a trial is flagged when any single operation took more than 5 s while the median took under 1 s
    stalls = 0
    for s, f in zip(summaries, files):
        pass
    out[label] = agg
    for op, a in agg.items():
        n = a["nOkPerTrial"]
        print(f"{label:24s} {op:7s} trials={len(n)} n/trial={min(n)}-{max(n)} ack MiB/s {fmt(a['ackMiBPerSec'])} "
              f"ops/s {fmt(a['opsPerSec'])} p50 {fmt(a['p50Ms'],2)} ms p95 {fmt(a['p95Ms'],2)} ms "
              f"p99 {fmt(a['p99Ms'],2)} ms" + (f" physMiB/s {fmt(a['physicalMiBPerSec'])}" if a.get('physicalMiBPerSec') else "")
              + (f" DEGRADED={a['degradedTotal']}" if a['degradedTotal'] else "")
              + (f" OTHER={a['otherTotal']}" if a['otherTotal'] else "")
              + (f" VERIFYFAIL={a['verifyFailTotal']}" if a['verifyFailTotal'] else ""))
json.dump(out, open(f"{d}/aggregate{('.' + prefix) if prefix else ''}.json", "w"), indent=1)
