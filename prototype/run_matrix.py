"""Measure every placement arm for every query instance (ground truth for oracle, baselines, replay).

Usage: python run_matrix.py <data_dir> <out.jsonl> [instances_per_template] [timeout_s]
Resumable: skips (template, instance, arm) records already present in <out.jsonl>.
"""
import hashlib
import json
import os
import platform
import random
import statistics
import sys
import time
import warnings

warnings.filterwarnings("ignore")
import datafusion
import duckdb
import sqlglot

import adaplace as A
from workload import ORDERED, T, instance

data_dir, out = sys.argv[1], sys.argv[2]
K = int(sys.argv[3]) if len(sys.argv) > 3 else 8
TIMEOUT = float(sys.argv[4]) if len(sys.argv) > 4 else 120.0
SEED = 2026

cat = A.Catalog(data_dir)
schema = cat.sqlglot_schema()
ex = A.Executor(cat, timeout_s=TIMEOUT)
sf = json.load(open(os.path.join(data_dir, "manifest.json")))["sf"]

done = set()
if os.path.exists(out):
    for line in open(out):
        r = json.loads(line)
        if r.get("kind") == "run":
            done.add((r["template"], r["inst"], r["arm"]))
else:
    with open(out, "w") as f:
        f.write(json.dumps({"kind": "meta", "sf": sf, "python": platform.python_version(),
                            "duckdb": duckdb.__version__, "datafusion": datafusion.__version__,
                            "sqlglot": sqlglot.__version__, "sqlite": A.sqlite3.sqlite_version,
                            "platform": platform.platform(), "cpu_threads": os.cpu_count(),
                            "timeout_s": TIMEOUT, "seed": SEED, "K": K}) + "\n")

# warm-up: touch every engine once
for arm in (A.Arm("duckdb"), A.Arm("datafusion"), A.Arm("sqlite", "duckdb")):
    ex.execute(A.decompose(instance("Q6", random.Random(0)), cat), arm, schema)

rng = random.Random(SEED)
order_rng = random.Random(SEED + 1)
for tname in T:
    for k in range(K):
        sql = instance(tname, rng)
        d = A.decompose(sql, cat)
        arms = A.enumerate_arms(d, cat) + [A.Arm("sqlite", "duckdb", pushdown=False)]
        order_rng.shuffle(arms)
        for arm in arms:
            if (tname, k, arm.name) in done:
                continue
            rec = {"kind": "run", "sf": sf, "template": tname, "inst": k, "sql": sql, "arm": arm.name,
                   "root": arm.root, "lake_engine": arm.lake_engine, "sip": arm.sip, "pushdown": arm.pushdown,
                   "est_cost": A.estimate_cost(d, arm, cat)}
            reps, timings = [], []
            try:
                for rep in range(3):
                    res, tm = ex.execute(d, arm, schema)
                    reps.append(tm["total"])
                    timings.append(tm)
                    if tm["total"] > 3.0:
                        break
                rec.update(status="ok", runtimes=reps, median=statistics.median(reps), timing=timings[0],
                           result_hash=hashlib.sha1(repr(A.normalise(res, tname in ORDERED)).encode()).hexdigest(),
                           result_rows=res.num_rows)
            except A.Timeout:
                rec.update(status="timeout", runtimes=reps, median=TIMEOUT)
            except Exception as e:  # recorded, never silently dropped
                rec.update(status="error", error=f"{type(e).__name__}: {str(e)[:300]}")
            with open(out, "a") as f:
                f.write(json.dumps(rec, default=str) + "\n")
            print(f"sf{sf:g} {tname} #{k} {arm.name:26} {rec['status']} {rec.get('median', float('nan')):.3f}s", flush=True)
