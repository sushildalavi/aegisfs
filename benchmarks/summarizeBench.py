#!/usr/bin/env python3
"""Recompute benchmark numbers from the raw per-operation CSV written by aegisBench.

  summarizeBench.py trial FILE.csv [FILE.csv ...]   one JSON summary per CSV on stdout
  summarizeBench.py aggregate SUMMARY.json [...]    median (min-max) over trials, grouped by --group

Percentiles are nearest-rank over operations whose status is OK. p99 is only reported for n >= 100.
Wall time for a phase is the span from the earliest operation start to the latest operation end across
all clients in that phase. Throughput is OK bytes / wall; the physical figure multiplies each OK create
by the `committed` replica count the reply carried.
"""
import csv, json, math, sys, statistics, collections

MIB = 1024 * 1024


def nearestRank(sortedVals, p):
    n = len(sortedVals)
    return sortedVals[max(1, math.ceil(p / 100.0 * n)) - 1]


def summarizeCsv(path):
    byOp = collections.defaultdict(list)
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            byOp[r["op"]].append(r)
    out = {"csv": path, "ops": {}}
    for op, rows in byOp.items():
        if op.startswith("warm"):
            continue
        ok = [r for r in rows if r["status"] == "OK"]
        lat = sorted(int(r["latencyNs"]) for r in ok)
        start = min(int(r["startOffsetNs"]) for r in rows)
        end = max(int(r["startOffsetNs"]) + int(r["latencyNs"]) for r in rows)
        wall = (end - start) / 1e9
        okBytes = sum(int(r["size"]) for r in ok)
        d = {
            "nTotal": len(rows), "nOk": len(ok),
            "nDegraded": sum(1 for r in rows if r["status"] == "DEGRADED"),
            "nOther": sum(1 for r in rows if r["status"] not in ("OK", "DEGRADED")),
            "okBytes": okBytes, "wallSec": wall,
            "opsPerSec": len(ok) / wall if wall > 0 else None,
            "ackMiBPerSec": okBytes / MIB / wall if wall > 0 else None,
            "verifyFail": sum(1 for r in rows if r["verified"] == "0"),
            "clients": len({r["clientThread"] for r in rows}),
        }
        if lat:
            d["latencyMs"] = {"p50": nearestRank(lat, 50) / 1e6, "p95": nearestRank(lat, 95) / 1e6,
                              "n": len(lat), "min": lat[0] / 1e6, "max": lat[-1] / 1e6}
            if len(lat) >= 100:
                d["latencyMs"]["p99"] = nearestRank(lat, 99) / 1e6
        if op == "create":
            rep = [(int(r["size"]), int(r["committed"] or 0)) for r in ok]
            d["replicaBytes"] = sum(s * c for s, c in rep)
            d["meanCommitted"] = sum(c for _, c in rep) / len(rep) if rep else None
            d["physicalMiBPerSec"] = d["replicaBytes"] / MIB / wall if wall > 0 else None
        out["ops"][op] = d
    return out


def med(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return {"median": statistics.median(vals), "min": min(vals), "max": max(vals), "trials": len(vals)}


def aggregate(summaries):
    agg = {}
    ops = {op for s in summaries for op in s["ops"]}
    for op in sorted(ops):
        ds = [s["ops"][op] for s in summaries if op in s["ops"]]
        a = {"nOkPerTrial": [d["nOk"] for d in ds], "nTotalPerTrial": [d["nTotal"] for d in ds],
             "degradedTotal": sum(d["nDegraded"] for d in ds), "otherTotal": sum(d["nOther"] for d in ds),
             "verifyFailTotal": sum(d["verifyFail"] for d in ds)}
        for k in ("opsPerSec", "ackMiBPerSec", "physicalMiBPerSec", "meanCommitted"):
            a[k] = med([d.get(k) for d in ds])
        for p in ("p50", "p95", "p99"):
            a[p + "Ms"] = med([d.get("latencyMs", {}).get(p) for d in ds])
        agg[op] = a
    return agg


if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    if sys.argv[1] == "trial":
        for p in sys.argv[2:]:
            print(json.dumps(summarizeCsv(p)))
    elif sys.argv[1] == "aggregate":
        print(json.dumps(aggregate([json.load(open(p)) for p in sys.argv[2:]]), indent=1))
