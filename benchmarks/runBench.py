#!/usr/bin/env python3
"""Starts a fresh process-local cluster, runs aegisBench against it, records metadata, tears down.

  runBench.py --out DIR --label L --nodes N [--rf 3] [--insecure] [--base-port 9800]
              --mode createGet|mixed --size BYTES --clients C --ops N --warmup W [--trials T]
              [--spread]   (clients use entry nodes round-robin instead of node0 only)

Each trial gets a new cluster with empty data directories (removed afterwards). Writes, per trial,
<out>/<label>.t<k>.csv, <label>.t<k>.summary.json and <label>.t<k>.meta.json. Nothing is tuned.
"""
import argparse, json, os, resource, shutil, subprocess, sys, time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import summarizeBench

BIN = os.environ.get("AEGISFS_BIN", f"{ROOT}/build-bench/aegisfs")
BENCH = os.environ.get("AEGISBENCH_BIN", f"{ROOT}/build-bench/aegisBench")
WORK = os.environ.get("AEGISBENCH_WORK", "/tmp/aegisBenchWork")


def cpuSeconds(pid):
    r = subprocess.run(["ps", "-o", "cputime=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    if not r:
        return 0.0
    t = 0.0
    for part in r.split(":"):
        t = t * 60 + float(part)
    return t


def creds(insecure):
    env = dict(os.environ)
    if not insecure:
        out = subprocess.run([f"{ROOT}/scripts/devCreds.sh"], capture_output=True, text=True, check=True).stdout
        for line in out.splitlines():
            k, v = line.replace("export ", "").split("=", 1)
            env[k] = v.strip("'")
    else:
        env["AEGISFS_INSECURE"] = "1"
    return env


def startCluster(n, rf, env, basePort, runDir):
    procs = []
    for i in range(n):
        d = f"{runDir}/node{i}"
        os.makedirs(d, exist_ok=True)
        cmd = [BIN, "serve", "--data", d, "--host", "127.0.0.1", "--port", str(basePort + i),
               "--id", f"node{i}", "--rf", str(rf)]
        if i:
            cmd += ["--seeds", f"127.0.0.1:{basePort}"]
        procs.append(subprocess.Popen(cmd, stdout=open(f"{runDir}/node{i}.log", "w"), stderr=subprocess.STDOUT, env=env))
    for _ in range(120):
        r = subprocess.run([BIN, "--entry", f"127.0.0.1:{basePort}", "listMemIds"], capture_output=True, text=True, env=env)
        if r.stdout.count(" ALIVE ") == n:
            break
        time.sleep(0.5)
    else:
        raise RuntimeError("cluster did not become ALIVE")
    time.sleep(2)  # let membership settle
    return procs


def stopCluster(procs):
    for p in procs:
        p.terminate()
    for p in procs:
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--nodes", type=int, required=True)
    ap.add_argument("--rf", type=int, default=3)
    ap.add_argument("--insecure", action="store_true")
    ap.add_argument("--base-port", type=int, default=9800)
    ap.add_argument("--mode", default="createGet")
    ap.add_argument("--size", type=int, default=1024)
    ap.add_argument("--clients", type=int, default=1)
    ap.add_argument("--ops", type=int, default=100)
    ap.add_argument("--warmup", type=int, default=5)
    ap.add_argument("--duration", type=int, default=0)
    ap.add_argument("--trials", type=int, default=1)
    ap.add_argument("--spread", action="store_true")
    ap.add_argument("--post-listing", action="store_true", help="record per-node listStore count and du")
    ap.add_argument("--stall-sec", type=int, default=0,
                    help="if the driver runs longer than this, take `sample` stack captures of it and every node")
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    if a.base_port < 9800:
        sys.exit("ports below 9800 are off limits")
    os.makedirs(a.out, exist_ok=True)
    env = creds(a.insecure)
    for k in range(a.trials):
        tag = f"{a.label}.t{k}"
        runDir = f"{WORK}/{tag}"
        shutil.rmtree(runDir, ignore_errors=True)
        os.makedirs(runDir)
        entries = ",".join(f"127.0.0.1:{a.base_port + (i if a.spread else 0)}" for i in range(a.nodes if a.spread else 1))
        load0 = os.getloadavg()
        procs = startCluster(a.nodes, a.rf, env, a.base_port, runDir)
        cpu0 = [cpuSeconds(p.pid) for p in procs]
        cmd = [BENCH, "--entries", entries, "--out", a.out, "--tag", tag, "--mode", a.mode, "--run-id", tag,
               "--scratch", f"{runDir}/scratch", "--size", str(a.size), "--threads", str(a.clients),
               "--ops", str(a.ops), "--warmup", str(a.warmup), "--seed", str(a.seed + k)]
        if a.duration:
            cmd += ["--duration", str(a.duration)]
        if a.insecure:
            cmd.append("--insecure")
        ru0 = resource.getrusage(resource.RUSAGE_CHILDREN)
        t = time.time()
        stalled = False
        if a.stall_sec:
            drv = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
            try:
                so, se = drv.communicate(timeout=a.stall_sec)
            except subprocess.TimeoutExpired:
                stalled = True
                sd = f"{a.out}/{tag}.stall"
                os.makedirs(sd, exist_ok=True)
                subprocess.run(["ps", "-axo", "pid,stat,%cpu,time,command"], stdout=open(f"{sd}/ps.txt", "w"))
                subprocess.run(["vm_stat"], stdout=open(f"{sd}/vm_stat.txt", "w"))
                sp = [subprocess.Popen(["sample", str(p.pid), "5", "-file", f"{sd}/node{i}.sample.txt"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for i, p in enumerate(procs)]
                sp.append(subprocess.Popen(["sample", str(drv.pid), "5", "-file", f"{sd}/driver.sample.txt"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
                for q in sp:
                    q.wait()
                for i in range(a.nodes):
                    shutil.copy(f"{runDir}/node{i}.log", f"{sd}/node{i}.log")
                so, se = drv.communicate()
            r = subprocess.CompletedProcess(cmd, drv.returncode, so, se)
        else:
            r = subprocess.run(cmd, capture_output=True, text=True, env=env)
        elapsed = time.time() - t
        ru1 = resource.getrusage(resource.RUSAGE_CHILDREN)
        cpu1 = [cpuSeconds(p.pid) for p in procs]
        load1 = os.getloadavg()
        du = subprocess.run(["du", "-sk", runDir], capture_output=True, text=True).stdout.split()[0]
        listing = {}
        if a.post_listing:
            for i in range(a.nodes):
                ls = subprocess.run([BIN, "--entry", f"127.0.0.1:{a.base_port + i}", "listStore"], capture_output=True, text=True, env=env).stdout
                cnt = [int(l.split("=")[1]) for l in ls.splitlines() if l.startswith("count=")]
                # bytes on disk of the node's data dir, excluding tmp/ (du -sk of files/ plus node.id)
                kib = int(subprocess.run(["du", "-sk", f"{runDir}/node{i}/files"], capture_output=True, text=True).stdout.split()[0])
                listing[f"node{i}"] = {"files": cnt[0] if cnt else None, "diskKiB": kib}
        stopCluster(procs)
        meta = {"label": a.label, "trial": k, "cmd": " ".join(cmd), "driverStdout": r.stdout.strip(),
                "driverStderr": r.stderr.strip()[-500:], "rc": r.returncode, "wallSec": elapsed,
                "nodes": a.nodes, "rf": a.rf, "insecure": a.insecure, "clients": a.clients, "size": a.size,
                "entries": entries, "loadAvgBefore": load0, "loadAvgAfter": load1,
                "nodeCpuSecTotal": sum(cpu1) - sum(cpu0), "nodeCpuSecEach": [c1 - c0 for c0, c1 in zip(cpu0, cpu1)],
                "driverCpuSec": (ru1.ru_utime + ru1.ru_stime) - (ru0.ru_utime + ru0.ru_stime),
                "stalled": stalled, "diskKiBAfter": int(du), "listing": listing}
        json.dump(meta, open(f"{a.out}/{tag}.meta.json", "w"), indent=1)
        shutil.rmtree(runDir, ignore_errors=True)
        if r.returncode != 0 or not os.path.exists(f"{a.out}/{tag}.csv"):
            print(f"{tag}: FAILED rc={r.returncode} {r.stderr[-300:]}", flush=True)
            continue
        s = summarizeBench.summarizeCsv(f"{a.out}/{tag}.csv")
        json.dump(s, open(f"{a.out}/{tag}.summary.json", "w"), indent=1)
        brief = {op: (round(d["ackMiBPerSec"], 2), round(d["opsPerSec"], 1), d["nOk"], d["nTotal"]) for op, d in s["ops"].items()}
        print(f"{tag}: {brief} cpu={meta['nodeCpuSecTotal']:.1f}s load={load1[0]:.2f}", flush=True)


if __name__ == "__main__":
    main()
